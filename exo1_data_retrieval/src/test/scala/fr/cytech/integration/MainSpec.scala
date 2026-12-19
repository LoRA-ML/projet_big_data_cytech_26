package fr.cytech.integration

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.nio.file.{Files, Path, Paths}
import java.time.LocalDateTime
import java.util.Comparator

/**
 * Tests unitaires de l'exercice 1 (MainLocal / MainRemote), sans aucun service tiers :
 * ni RustFS, ni serveur de la NYC TLC, ni réseau.
 *
 * Les méthodes de nommage publiques des deux programmes sont appelées directement :
 * MainLocal et MainRemote sont des `App`, mais appeler une de leurs méthodes n'exécute
 * pas le corps du programme (session Spark, téléchargement, envoi vers RustFS).
 */
class MainSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  /** Les 20 colonnes yellow_tripdata de la NYC TLC utilisées par le pipeline (contrat de l'exo 2). */
  private val nycTaxiSchema = StructType(Seq(
    StructField("VendorID", IntegerType),
    StructField("tpep_pickup_datetime", TimestampNTZType),
    StructField("tpep_dropoff_datetime", TimestampNTZType),
    StructField("passenger_count", LongType),
    StructField("trip_distance", DoubleType),
    StructField("RatecodeID", LongType),
    StructField("store_and_fwd_flag", StringType),
    StructField("PULocationID", IntegerType),
    StructField("DOLocationID", IntegerType),
    StructField("payment_type", LongType),
    StructField("fare_amount", DoubleType),
    StructField("extra", DoubleType),
    StructField("mta_tax", DoubleType),
    StructField("tip_amount", DoubleType),
    StructField("tolls_amount", DoubleType),
    StructField("improvement_surcharge", DoubleType),
    StructField("total_amount", DoubleType),
    StructField("congestion_surcharge", DoubleType),
    StructField("Airport_fee", DoubleType),
    StructField("cbd_congestion_fee", DoubleType)
  ))

  private def trip(vendor: Int, distance: Double): Row = Row(
    vendor, LocalDateTime.parse("2026-08-15T10:30:00"), LocalDateTime.parse("2026-08-15T10:52:00"),
    1L, distance, 1L, "N", 161, 237, 1L,
    17.7, 0.0, 0.5, 3.0, 0.0, 1.0, 26.45, 2.5, 0.0, 0.75
  )

  // ---------------------------------------------------------------------------
  // Session Spark locale et dossier temporaire
  // ---------------------------------------------------------------------------

  private lazy val spark: SparkSession = SparkSession.builder()
    .appName("MainSpec")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  private lazy val tempDir: Path = Files.createTempDirectory("exo1-test")

  private def taxiDf(rows: Row*) =
    spark.createDataFrame(spark.sparkContext.parallelize(rows), nycTaxiSchema)

  override def afterAll(): Unit = {
    try {
      spark.stop()
      if (Files.exists(tempDir)) {
        val s = Files.walk(tempDir)
        try s.sorted(Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p)) finally s.close()
      }
    } finally super.afterAll()
  }

  // ---------------------------------------------------------------------------
  // Année / mois (arguments du programme ou variables FILE_YEAR / FILE_MONTH)
  // ---------------------------------------------------------------------------

  test("l'année et le mois passés en arguments priment sur les valeurs par défaut") {
    MainLocal.parseYearMonth(Seq("2025", "3"), "2026", "8") shouldBe (2025, 3)
    MainRemote.parseYearMonth(Seq("2025", "3"), "2026", "8") shouldBe (2025, 3)
  }

  test("sans argument, l'année et le mois par défaut (env / .env) sont utilisés") {
    MainLocal.parseYearMonth(Seq.empty, "2026", "8") shouldBe (2026, 8)
    MainRemote.parseYearMonth(Seq.empty, "2026", "8") shouldBe (2026, 8)
  }

  test("avec seulement l'année en argument, le mois par défaut est utilisé") {
    MainLocal.parseYearMonth(Seq("2024"), "2026", "8") shouldBe (2024, 8)
    MainRemote.parseYearMonth(Seq("2024"), "2026", "8") shouldBe (2024, 8)
  }

  test("un mois écrit avec un zéro devant (\"08\") est accepté") {
    MainLocal.parseYearMonth(Seq("2026", "08"), "2000", "1") shouldBe (2026, 8)
  }

  test("une valeur par défaut n'est pas évaluée si l'argument correspondant est fourni") {
    def fail(): String = throw new IllegalStateException("ne doit pas être évaluée")
    MainLocal.parseYearMonth(Seq("2026", "8"), fail(), fail()) shouldBe (2026, 8)
  }

  test("une année ou un mois non numérique est refusé") {
    a[NumberFormatException] should be thrownBy MainLocal.parseYearMonth(Seq("deux-mille", "8"), "2026", "8")
    a[NumberFormatException] should be thrownBy MainRemote.parseYearMonth(Seq("2026", "août"), "2026", "8")
  }

  // ---------------------------------------------------------------------------
  // Format du mois et nom du fichier
  // ---------------------------------------------------------------------------

  test("le mois est écrit sur 2 chiffres et l'année sur 4 dans le nom du fichier") {
    MainLocal.tlcFileName(2026, 8) shouldBe "yellow_tripdata_2026-08.parquet"
    MainLocal.tlcFileName(2026, 12) shouldBe "yellow_tripdata_2026-12.parquet"
    MainLocal.tlcFileName(2009, 1) shouldBe "yellow_tripdata_2009-01.parquet"
  }

  test("les 12 mois d'une année donnent 12 noms de fichier distincts et bien formés") {
    val names = (1 to 12).map(m => MainLocal.tlcFileName(2025, m))

    names.distinct should have size 12
    all(names) should fullyMatch regex """yellow_tripdata_2025-(0[1-9]|1[0-2])\.parquet"""
  }

  test("MainLocal et MainRemote produisent les mêmes noms de fichier, URL et partitions") {
    for (y <- Seq(2009, 2024, 2026); m <- 1 to 12) {
      MainRemote.tlcFileName(y, m) shouldBe MainLocal.tlcFileName(y, m)
      MainRemote.tlcSourceUrl(y, m) shouldBe MainLocal.tlcSourceUrl(y, m)
      MainRemote.rustfsPartition("b", y, m) shouldBe MainLocal.rustfsPartition("b", y, m)
    }
  }

  test("le chemin local pointe vers data/raw à la racine du projet") {
    MainLocal.localRawPath(2026, 8) shouldBe "../data/raw/yellow_tripdata_2026-08.parquet"
    Paths.get(MainLocal.localRawPath(2026, 8)).getParent.getFileName.toString shouldBe "raw"
  }

  // ---------------------------------------------------------------------------
  // URL du site de la TLC
  // ---------------------------------------------------------------------------

  test("l'URL de téléchargement TLC est correcte pour un mois donné") {
    MainLocal.tlcSourceUrl(2026, 8) shouldBe
      "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-08.parquet"
  }

  test("l'URL TLC est une URI HTTPS valide, sur le bon hôte, finissant par le nom du fichier") {
    for (m <- 1 to 12) {
      val uri = URI.create(MainRemote.tlcSourceUrl(2024, m))
      uri.getScheme shouldBe "https"
      uri.getHost shouldBe "d37ci6vzurychx.cloudfront.net"
      uri.getPath shouldBe s"/trip-data/${MainRemote.tlcFileName(2024, m)}"
      uri.getQuery shouldBe null
    }
  }

  // ---------------------------------------------------------------------------
  // Chemins RustFS (S3A) et endpoint
  // ---------------------------------------------------------------------------

  test("la partition RustFS suit le format nyc_raw/year=<aaaa>/month=<m> (mois sans zéro)") {
    MainLocal.rustfsPartition("spark-projet", 2026, 8) shouldBe "s3a://spark-projet/nyc_raw/year=2026/month=8/"
    MainLocal.rustfsPartition("spark-projet", 2026, 11) shouldBe "s3a://spark-projet/nyc_raw/year=2026/month=11/"
  }

  test("le chemin RustFS est une URI s3a dont l'hôte est le bucket") {
    val uri = URI.create(MainRemote.rustfsPartition("mon-bucket", 2026, 8))
    uri.getScheme shouldBe "s3a"
    uri.getHost shouldBe "mon-bucket"
    uri.getPath shouldBe "/nyc_raw/year=2026/month=8/"
  }

  test("l'endpoint S3 est normalisé avec exactement un '/' final") {
    for (normalize <- Seq[String => String](MainLocal.normalizeEndpoint, MainRemote.normalizeEndpoint)) {
      normalize("http://localhost:9000") shouldBe "http://localhost:9000/"
      normalize("http://localhost:9000/") shouldBe "http://localhost:9000/"
      normalize("http://rustfs:9000") shouldBe "http://rustfs:9000/"
    }
  }

  // ---------------------------------------------------------------------------
  // DataFrame au schéma NYC taxi
  // ---------------------------------------------------------------------------

  test("un DataFrame au schéma NYC taxi a 20 colonnes, avec les bons noms et types") {
    val df = taxiDf(trip(2, 3.2))

    df.columns.length shouldBe 20
    df.columns.toSeq shouldBe nycTaxiSchema.fieldNames.toSeq
    df.schema("tpep_pickup_datetime").dataType shouldBe TimestampNTZType // dates sans fuseau, comme dans les fichiers TLC
    df.schema("VendorID").dataType shouldBe IntegerType
    df.schema("store_and_fwd_flag").dataType shouldBe StringType
    df.count() shouldBe 1
  }

  // ---------------------------------------------------------------------------
  // Lecture / écriture parquet
  // ---------------------------------------------------------------------------

  test("écriture puis relecture parquet : mêmes colonnes, même schéma, mêmes données") {
    val df = taxiDf(trip(1, 1.5), trip(2, 3.2), trip(7, 12.0))
    val path = tempDir.resolve("roundtrip").toString

    df.write.mode("overwrite").parquet(path)
    val read = spark.read.parquet(path)

    read.columns.length shouldBe 20
    read.schema.map(f => f.name -> f.dataType) shouldBe df.schema.map(f => f.name -> f.dataType)
    read.count() shouldBe 3
    read.orderBy("VendorID").collect() shouldBe df.orderBy("VendorID").collect()
  }

  test("l'écriture en mode overwrite remplace la partition au lieu d'ajouter des doublons") {
    val path = MainLocal.rustfsPartition("bucket", 2026, 8)
      .replace("s3a://bucket/", tempDir.toUri.toString + "lake/") // même arborescence, en local

    taxiDf(trip(1, 1.0), trip(2, 2.0)).write.mode("overwrite").parquet(path)
    taxiDf(trip(6, 6.0)).write.mode("overwrite").parquet(path)

    spark.read.parquet(path).select("VendorID").collect().map(_.getInt(0)) shouldBe Array(6)
  }

  test("relire le dossier nyc_raw ajoute les colonnes de partition year et month") {
    val lake = tempDir.resolve("lake-partitions").toUri.toString
    taxiDf(trip(1, 1.0)).write.mode("overwrite").parquet(s"$lake/nyc_raw/year=2026/month=7/")
    taxiDf(trip(2, 2.0), trip(2, 3.0)).write.mode("overwrite").parquet(s"$lake/nyc_raw/year=2026/month=8/")

    val all = spark.read.parquet(s"$lake/nyc_raw")

    all.columns should contain allOf("year", "month")
    all.columns.length shouldBe 22
    all.filter("year = 2026 AND month = 8").count() shouldBe 2
  }

  test("un fichier parquet unique (comme ceux de la TLC) se relit avec spark.read.parquet") {
    val dir = tempDir.resolve("single")
    taxiDf(trip(1, 1.0), trip(2, 2.0)).coalesce(1).write.mode("overwrite").parquet(dir.toString)
    val part = Files.list(dir).filter(_.getFileName.toString.endsWith(".parquet")).findFirst().get
    val file = Files.copy(part, tempDir.resolve(MainLocal.tlcFileName(2026, 8)))

    val read = spark.read.parquet(file.toString)

    Files.isRegularFile(file) shouldBe true
    read.count() shouldBe 2
    read.columns.length shouldBe 20
  }

  test("le fichier TLC déjà téléchargé dans data/raw (s'il existe) contient les colonnes NYC taxi") {
    val local = Paths.get(MainLocal.localRawPath(2026, 8))
    assume(Files.exists(local), s"$local absent : test ignoré")

    val df = spark.read.parquet(local.toString)

    // La TLC peut ajouter des colonnes (ex. request_source dans les fichiers 2026) :
    // on vérifie que les 20 colonnes utilisées par le pipeline sont présentes avec le bon type.
    df.columns.length should be >= 20
    nycTaxiSchema.fields.foreach { f =>
      withClue(s"colonne ${f.name} : ") { df.schema(f.name).dataType shouldBe f.dataType }
    }
  }
}

package fr.cytech.integration

import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.{ByteArrayOutputStream, PrintStream}

import Trip.ts

/**
 * Tests unitaires de la branche 1 (Main.cleanData) : règles de validation du
 * contrat NYC TLC, séparation valides / rejetées et écriture des 4 sorties.
 *
 * Main est un `App` : son corps (session Spark, lecture RustFS, MySQL...) n'est exécuté
 * que par main(). Appeler directement cleanData / readDfStats ne déclenche donc
 * aucun accès à l'infrastructure ; les sorties sont écrites dans des dossiers temporaires.
 */
class CleanDataSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  private val Year = 2026
  private val Month = 8

  /** Chemins de sortie de cleanData, dans un dossier temporaire propre à l'appel. */
  private case class Outputs(rejected: String, cleaned: String, interimRejected: String, interimClean: String)

  private def newOutputs(): Outputs = {
    val dir = newTempDir("clean-data")
    Outputs(
      rejected = dir.resolve("nyc_rejected").toString,
      cleaned = dir.resolve("nyc_clean").toString,
      interimRejected = dir.resolve("interim_rejected").toString,
      interimClean = dir.resolve("interim_clean").toString
    )
  }

  private def clean(trips: Seq[Trip], out: Outputs = newOutputs()): (DataFrame, Outputs) = {
    val valid = Main.cleanData(trips.toDF(), out.rejected, out.cleaned,
      out.interimRejected, out.interimClean, Year, Month)
    (valid, out)
  }

  /** Raisons de rejet de chaque course, dans l'ordre (chaîne vide = course valide). */
  private def reasonsOf(trips: Seq[Trip]): Seq[String] = {
    val withId = trips.zipWithIndex
    val (_, out) = clean(trips)
    // Les courses rejetées sont retrouvées grâce à leur distance (unique par course)
    val rejected = spark.read.parquet(out.rejected)
      .select("trip_distance", "reject_reasons").as[(Double, String)].collect().toMap
    withId.map { case (t, _) => rejected.getOrElse(t.trip_distance.get, "") }
  }

  /** Raison(s) de rejet d'une course seule. */
  private def reasonsOf(trip: Trip): String = {
    val (_, out) = clean(Seq(trip))
    val rows = spark.read.parquet(out.rejected).select("reject_reasons").as[String].collect()
    rows.headOption.getOrElse("")
  }

  // ---------------------------------------------------------------------------
  // Course valide et structure des sorties
  // ---------------------------------------------------------------------------

  test("une course conforme au contrat est conservée et aucune ligne n'est rejetée") {
    val (valid, out) = clean(Seq(Trip()))

    valid.count() shouldBe 1
    spark.read.parquet(out.rejected).count() shouldBe 0
  }

  test("le DataFrame renvoyé garde exactement les colonnes d'origine (sans reject_reasons)") {
    val input = Seq(Trip()).toDF()
    val (valid, _) = clean(Seq(Trip()))

    valid.columns should contain theSameElementsInOrderAs input.columns
    valid.columns should not contain "reject_reasons"
  }

  test("les lignes rejetées sont écrites avec la colonne reject_reasons") {
    val (_, out) = clean(Seq(Trip(VendorID = Some(3))))
    val rejected = spark.read.parquet(out.rejected)

    rejected.columns should contain("reject_reasons")
    rejected.count() shouldBe 1
  }

  test("valides et rejetées sont écrites à la fois dans le Data Lake et dans le miroir data/interim") {
    val trips = Seq(
      Trip(trip_distance = Some(1.0)),
      Trip(trip_distance = Some(2.0)),
      Trip(trip_distance = Some(3.0), fare_amount = Some(-5.0))
    )
    val (valid, out) = clean(trips)

    valid.count() shouldBe 2
    spark.read.parquet(out.cleaned).count() shouldBe 2
    spark.read.parquet(out.interimClean).count() shouldBe 2
    spark.read.parquet(out.rejected).count() shouldBe 1
    spark.read.parquet(out.interimRejected).count() shouldBe 1

    spark.read.parquet(out.cleaned).select("trip_distance").as[Double].collect() should
      contain theSameElementsAs Seq(1.0, 2.0)
    spark.read.parquet(out.rejected).select("trip_distance").as[Double].collect() shouldBe Array(3.0)
  }

  test("chaque course se retrouve soit dans les valides soit dans les rejetées (aucune perte, aucun doublon)") {
    val trips = (1 to 20).map { i =>
      Trip(trip_distance = Some(i.toDouble), VendorID = Some(if (i % 3 == 0) 5 else 1))
    }
    val (valid, out) = clean(trips)

    val nbValid = valid.count()
    val nbRejected = spark.read.parquet(out.rejected).count()
    nbValid shouldBe 14
    nbRejected shouldBe 6
    (nbValid + nbRejected) shouldBe trips.size
  }

  test("un nouvel appel écrase les sorties précédentes (job rejouable, pas de doublon)") {
    val out = newOutputs()
    clean(Seq(Trip(trip_distance = Some(1.0)), Trip(trip_distance = Some(2.0))), out)
    clean(Seq(Trip(trip_distance = Some(3.0))), out)

    spark.read.parquet(out.cleaned).select("trip_distance").as[Double].collect() shouldBe Array(3.0)
    spark.read.parquet(out.interimClean).count() shouldBe 1
  }

  test("un DataFrame vide produit des sorties vides") {
    val (valid, out) = clean(Seq.empty)

    valid.count() shouldBe 0
    spark.read.parquet(out.cleaned).count() shouldBe 0
    spark.read.parquet(out.rejected).count() shouldBe 0
  }

  // ---------------------------------------------------------------------------
  // Une règle violée -> le nom exact de la règle dans reject_reasons
  // ---------------------------------------------------------------------------

  private val singleRuleViolations: Seq[(String, Trip)] = Seq(
    "vendor_invalid" -> Trip(VendorID = Some(3)),
    "dates_invalid" -> Trip(tpep_dropoff_datetime = Some(ts("2026-08-15 10:00:00"))),
    "period_invalid" -> Trip(
      tpep_pickup_datetime = Some(ts("2026-07-31 23:50:00")),
      tpep_dropoff_datetime = Some(ts("2026-08-01 00:10:00"))),
    "passengers_invalid" -> Trip(passenger_count = Some(-1L)),
    "distance_invalid" -> Trip(trip_distance = Some(-0.5)),
    "ratecode_invalid" -> Trip(RatecodeID = Some(7L)),
    "flag_invalid" -> Trip(store_and_fwd_flag = Some("X")),
    "pu_zone_invalid" -> Trip(PULocationID = Some(266)),
    "do_zone_invalid" -> Trip(DOLocationID = Some(0)),
    "payment_invalid" -> Trip(payment_type = Some(7L)),
    "fare_invalid" -> Trip(fare_amount = Some(-1.0)),
    "extra_invalid" -> Trip(extra = Some(-1.0)),
    "mta_invalid" -> Trip(mta_tax = Some(-0.5)),
    "tip_invalid" -> Trip(tip_amount = Some(-2.0)),
    "tolls_invalid" -> Trip(tolls_amount = Some(-6.94)),
    "improvement_invalid" -> Trip(improvement_surcharge = Some(-1.0)),
    "total_invalid" -> Trip(total_amount = Some(-26.45)),
    "congestion_invalid" -> Trip(congestion_surcharge = Some(-2.5)),
    "airport_invalid" -> Trip(Airport_fee = Some(-1.75)),
    "cbd_congestion_invalid" -> Trip(cbd_congestion_fee = Some(-0.75))
  )

  test("chacune des 20 règles du contrat rejette la course avec son propre nom") {
    // Un seul passage Spark : une course par règle, identifiée par sa distance
    // (sauf distance_invalid, testée séparément car elle modifie la distance)
    val cases = singleRuleViolations.filterNot(_._1 == "distance_invalid").zipWithIndex.map {
      case ((rule, trip), i) => rule -> trip.copy(trip_distance = Some(100.0 + i))
    }
    val reasons = reasonsOf(cases.map(_._2))

    cases.map(_._1).zip(reasons).foreach { case (expected, actual) =>
      withClue(s"règle $expected : ") { actual shouldBe expected }
    }
    reasonsOf(Trip(trip_distance = Some(-0.5))) shouldBe "distance_invalid"
    singleRuleViolations.map(_._1).distinct should have size 20
  }

  test("plusieurs règles violées sont toutes listées, séparées par des virgules, dans l'ordre du contrat") {
    val trip = Trip(VendorID = Some(4), trip_distance = Some(-1.0), tip_amount = Some(-1.0))

    reasonsOf(trip) shouldBe "vendor_invalid,distance_invalid,tip_invalid"
  }

  // ---------------------------------------------------------------------------
  // Valeurs limites autorisées par le contrat
  // ---------------------------------------------------------------------------

  test("codes fournisseur autorisés : 1, 2, 6 et 7 uniquement") {
    val vendors = Seq(1, 2, 6, 7, 0, 3, 4, 5, 8)
    val trips = vendors.zipWithIndex.map { case (v, i) => Trip(VendorID = Some(v), trip_distance = Some(i.toDouble)) }

    reasonsOf(trips) shouldBe Seq("", "", "", "", "vendor_invalid", "vendor_invalid",
      "vendor_invalid", "vendor_invalid", "vendor_invalid")
  }

  test("RatecodeID autorisés : 1 à 6 et 99 (inconnu)") {
    val codes = Seq(1L, 2L, 3L, 4L, 5L, 6L, 99L, 0L, 7L, 98L)
    val trips = codes.zipWithIndex.map { case (c, i) => Trip(RatecodeID = Some(c), trip_distance = Some(i.toDouble)) }

    reasonsOf(trips) shouldBe Seq.fill(7)("") ++ Seq.fill(3)("ratecode_invalid")
  }

  test("types de paiement autorisés : 0 à 6") {
    val codes = (0L to 7L)
    val trips = codes.zipWithIndex.map { case (c, i) => Trip(payment_type = Some(c), trip_distance = Some(i.toDouble)) }

    reasonsOf(trips) shouldBe Seq.fill(7)("") :+ "payment_invalid"
  }

  test("zones de prise en charge et de dépose : bornes 1 et 265 incluses") {
    val trips = Seq(
      Trip(PULocationID = Some(1), DOLocationID = Some(265), trip_distance = Some(1.0)),
      Trip(PULocationID = Some(265), DOLocationID = Some(1), trip_distance = Some(2.0)),
      Trip(PULocationID = Some(0), trip_distance = Some(3.0)),
      Trip(DOLocationID = Some(266), trip_distance = Some(4.0))
    )

    reasonsOf(trips) shouldBe Seq("", "", "pu_zone_invalid", "do_zone_invalid")
  }

  test("store_and_fwd_flag : seuls Y et N sont acceptés (sensible à la casse)") {
    val trips = Seq("Y", "N", "y", "", "YES").zipWithIndex.map { case (f, i) =>
      Trip(store_and_fwd_flag = Some(f), trip_distance = Some(i.toDouble))
    }

    reasonsOf(trips) shouldBe Seq("", "", "flag_invalid", "flag_invalid", "flag_invalid")
  }

  test("les montants, la distance et le nombre de passagers à 0 sont acceptés") {
    val trip = Trip(passenger_count = Some(0L), trip_distance = Some(0.0), fare_amount = Some(0.0),
      extra = Some(0.0), mta_tax = Some(0.0), tip_amount = Some(0.0), tolls_amount = Some(0.0),
      improvement_surcharge = Some(0.0), total_amount = Some(0.0), congestion_surcharge = Some(0.0),
      Airport_fee = Some(0.0), cbd_congestion_fee = Some(0.0))

    reasonsOf(trip) shouldBe ""
  }

  test("une dépose au même instant que la prise en charge est rejetée (durée nulle)") {
    reasonsOf(Trip(tpep_dropoff_datetime = Trip().tpep_pickup_datetime)) shouldBe "dates_invalid"
  }

  // ---------------------------------------------------------------------------
  // Période du fichier (correction 1)
  // ---------------------------------------------------------------------------

  test("période : les courses démarrant au tout début et à la toute fin du mois sont valides") {
    val trips = Seq(
      Trip(tpep_pickup_datetime = Some(ts("2026-08-01 00:00:00")),
        tpep_dropoff_datetime = Some(ts("2026-08-01 00:15:00")), trip_distance = Some(1.0)),
      // finit le mois suivant mais démarre dans le mois : valide
      Trip(tpep_pickup_datetime = Some(ts("2026-08-31 23:59:59")),
        tpep_dropoff_datetime = Some(ts("2026-09-01 00:20:00")), trip_distance = Some(2.0))
    )

    reasonsOf(trips) shouldBe Seq("", "")
  }

  test("période : une course d'un autre mois ou d'une autre année est rejetée") {
    val trips = Seq(
      Trip(tpep_pickup_datetime = Some(ts("2026-09-01 00:00:00")),
        tpep_dropoff_datetime = Some(ts("2026-09-01 00:10:00")), trip_distance = Some(1.0)),
      Trip(tpep_pickup_datetime = Some(ts("2025-08-15 10:00:00")),
        tpep_dropoff_datetime = Some(ts("2025-08-15 10:10:00")), trip_distance = Some(2.0)),
      Trip(tpep_pickup_datetime = Some(ts("2008-12-31 23:00:00")),
        tpep_dropoff_datetime = Some(ts("2008-12-31 23:30:00")), trip_distance = Some(3.0))
    )

    reasonsOf(trips) shouldBe Seq.fill(3)("period_invalid")
  }

  test("période : le mois contrôlé est celui passé en paramètre") {
    val out = newOutputs()
    val trip = Trip(tpep_pickup_datetime = Some(ts("2026-01-10 08:00:00")),
      tpep_dropoff_datetime = Some(ts("2026-01-10 08:30:00")))

    val valid = Main.cleanData(Seq(trip).toDF(), out.rejected, out.cleaned,
      out.interimRejected, out.interimClean, 2026, 1)

    valid.count() shouldBe 1
  }

  // ---------------------------------------------------------------------------
  // Valeurs NULL : tolérées sur les champs facultatifs, rejetées sinon
  // ---------------------------------------------------------------------------

  test("NULL toléré sur les champs facultatifs (passagers, RatecodeID, flag, congestion, aéroport)") {
    val trips = Seq(
      Trip(passenger_count = None, trip_distance = Some(1.0)),
      Trip(RatecodeID = None, trip_distance = Some(2.0)),
      Trip(store_and_fwd_flag = None, trip_distance = Some(3.0)),
      Trip(congestion_surcharge = None, trip_distance = Some(4.0)),
      Trip(Airport_fee = None, trip_distance = Some(5.0)),
      Trip(passenger_count = None, RatecodeID = None, store_and_fwd_flag = None,
        congestion_surcharge = None, Airport_fee = None, trip_distance = Some(6.0))
    )

    reasonsOf(trips) shouldBe Seq.fill(6)("")
  }

  test("NULL rejeté sur les champs obligatoires, avec le nom de la règle concernée") {
    val trips = Seq(
      "vendor_invalid" -> Trip(VendorID = None),
      "pu_zone_invalid" -> Trip(PULocationID = None),
      "do_zone_invalid" -> Trip(DOLocationID = None),
      "payment_invalid" -> Trip(payment_type = None),
      "fare_invalid" -> Trip(fare_amount = None),
      "extra_invalid" -> Trip(extra = None),
      "mta_invalid" -> Trip(mta_tax = None),
      "tip_invalid" -> Trip(tip_amount = None),
      "tolls_invalid" -> Trip(tolls_amount = None),
      "improvement_invalid" -> Trip(improvement_surcharge = None),
      "total_invalid" -> Trip(total_amount = None),
      "cbd_congestion_invalid" -> Trip(cbd_congestion_fee = None)
    ).zipWithIndex.map { case ((rule, t), i) => rule -> t.copy(trip_distance = Some(i.toDouble)) }

    reasonsOf(trips.map(_._2)) shouldBe trips.map(_._1)
  }

  test("NULL sur la distance est rejeté") {
    val (valid, out) = clean(Seq(Trip(trip_distance = None)))

    valid.count() shouldBe 0
    spark.read.parquet(out.rejected).select("reject_reasons").as[String].collect() shouldBe
      Array("distance_invalid")
  }

  test("NULL sur les dates de prise en charge : dates et période invalides") {
    reasonsOf(Trip(tpep_pickup_datetime = None)) shouldBe "dates_invalid,period_invalid"
  }

  // ---------------------------------------------------------------------------
  // readDfStats
  // ---------------------------------------------------------------------------

  test("readDfStats affiche le nombre de lignes, de colonnes et les min/max des mesures") {
    val df = Seq(
      Trip(passenger_count = Some(1L), trip_distance = Some(1.5), fare_amount = Some(10.0)),
      Trip(passenger_count = Some(4L), trip_distance = Some(12.25), fare_amount = Some(55.0))
    ).toDF()

    val buffer = new ByteArrayOutputStream()
    Console.withOut(new PrintStream(buffer, true, "UTF-8")) {
      Main.readDfStats(df)
    }
    val printed = buffer.toString("UTF-8")

    printed should include("Lignes :2")
    printed should include(s"Colonnes :${df.columns.length}")
    printed should include("min_passengers")
    printed should include("max_total_amount")
    printed should include("12.25")
    printed should include("55.0")
  }
}

package fr.cytech.integration

import org.apache.spark.sql.{SparkSession,DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.Column
import io.github.cdimascio.dotenv.Dotenv


object Main extends App {
  // Accès RustFS identiques à docker-compose.yml : lus dans le .env à la racine du projet
  // (répertoire "../" car le programme s'exécute depuis exo2_data_ingestion/)
  private val dotenv = Dotenv.configure()
    .directory("../")
    .filename(".env")
    .ignoreIfMissing()
    .load()
  // Les variables d'environnement priment sur le .env : dans le conteneur Airflow
  // (réseau docker), S3_ENDPOINT_URL=http://rustfs:9000 et non localhost.
  private def cfg(key: String, default: String): String =
    sys.env.getOrElse(key, dotenv.get(key, default))
  private val s3AccessKey = cfg("S3_ACCESS_KEY", "rustfsadmin")
  private val s3SecretKey = cfg("S3_SECRET_KEY", "rustfsadmin")
  private val s3Endpoint = cfg("S3_ENDPOINT_URL", "http://localhost:9000").stripSuffix("/") + "/"
  private val bucket = cfg("S3_BUCKET", "spark-projet")

  // Master : spark-submit (-Dspark.master / SPARK_MASTER) prime, sinon local[*] (sbt run local)
  private val master = Option(System.getProperty("spark.master"))
    .orElse(sys.env.get("SPARK_MASTER"))
    .getOrElse("local[*]")

  // Session Spark configurée avec avec accès à RustFS
  private val spark = SparkSession.builder()
    .appName("Exercice2")
    .master(master)
    .config("spark.sql.session.timeZone", "UTC")
    .config("fs.s3a.access.key", s3AccessKey)
    .config("fs.s3a.secret.key", s3SecretKey)
    .config("fs.s3a.endpoint", s3Endpoint)
    .config("fs.s3a.path.style.access", "true")
    .config("fs.s3a.connection.ssl.enable", "false")
    .config("fs.s3a.attempts.maximum", "1")
    .config("fs.s3a.connection.establish.timeout", "15000")
    .config("fs.s3a.connection.timeout", "15000")
    .getOrCreate()

  spark.sparkContext.setLogLevel("WARN")

  // Mois traité : sert à construire les chemins et à contrôler la période des courses.
  // (Noms fileYear/fileMonth pour ne pas masquer les fonctions Spark year() et month())
  // Année/mois : arguments du programme (runMain ... 2026 8), sinon variables d'env
  // FILE_YEAR/FILE_MONTH (ex. DAG Airflow), sinon défaut.
  private val fileYear = args.headOption.map(_.toInt).getOrElse(cfg("FILE_YEAR", "2026").toInt)
  private val fileMonth = args.lift(1).map(_.toInt).getOrElse(cfg("FILE_MONTH", "8").toInt)

  // récupérer les données parquet depuis le bucket RustFS via S3A
  private val rawDf = spark.read.parquet(f"s3a://$bucket/nyc_raw/year=$fileYear/month=$fileMonth")
  println("======== Dataframe original ===========")
  readDfStats(rawDf)

  // Correction : un dossier par mois (format year=.../month=...) pour conserver l'historique.
  // Lire ensuite nyc_clean/ entier ajoute automatiquement les colonnes year et month.
  private val cleanedUrl = s"s3a://$bucket/nyc_clean/year=$fileYear/month=$fileMonth/"
  private val rejectedUrl = s"s3a://$bucket/nyc_rejected/year=$fileYear/month=$fileMonth/"

  // Mirror local dans data/interim comme dans le template du projet
  private val interimCleanUrl = s"../data/interim/nyc_clean/year=$fileYear/month=$fileMonth/"
  private val interimRejectedUrl = s"../data/interim/nyc_rejected/year=$fileYear/month=$fileMonth/"

  val cleanDf = cleanData(rawDf, rejectedUrl, cleanedUrl, interimRejectedUrl, interimCleanUrl, fileYear, fileMonth)
  println("======== Dataframe nettoyé ===========")
  readDfStats(cleanDf)

  println("======== Rejets ===========")
  displayRejectedLines(rejectedUrl)

  // Branche 2 dans le même job : le DataFrame validé est transmis en mémoire
  println("======== Branche 2 : ingestion MySQL ===========")
  ParquetToDB.writeToWarehouse(spark, cleanDf, fileYear, fileMonth)

  def readDfStats(df: DataFrame): Unit = {
    println(s"Lignes :${df.count()}")
    println(s"Colonnes :${df.columns.length}")

    println("Statistiques des colonnes :")
    df.select(
      // Min et max de passagers
      min("passenger_count").as("min_passengers"),
      max("passenger_count").as("max_passengers"),

      // Min et max de distance parcourue
      min("trip_distance").as("min_trip_distance"),
      max("trip_distance").as("max_trip_distance"),

      // Min et max pour les coûts
      min("fare_amount").as("min_fare_amount"),
      max("fare_amount").as("max_fare_amount"),
      min("tip_amount").as("min_tip_amount"),
      max("tip_amount").as("max_tip_amount"),
      min("total_amount").as("min_total_amount"),
      max("total_amount").as("max_total_amount"),
    ).show(truncate = false)
  }

  /**
   * Prend un DataFrame en entrée et renvoie ce DataFrame mais
   * contenant les données nettoyées selon le contrat NYC TLC.
   *
   * Le résultat est écrit à la fois dans le Data Lake RustFS (cleanedUrl / rejectedUrl)
   * et en local dans data/interim (interimCleanUrl / interimRejectedUrl) : données
   * intermédiaires transformées, avant la forme finale canonique de data/processed.
   */
  def cleanData(df: DataFrame, rejectedUrl: String, cleanedUrl: String,
                interimRejectedUrl: String, interimCleanUrl: String,
                fileYear: Int, fileMonth: Int): DataFrame = {

    // Liste des règles de validation définies à partir du contrat NYC TLC.
    // Chaque élément est un tuple composé de :
    // - une String : le nom de la règle, utilisé pour identifier une erreur ;
    // - une Column : une condition Spark qui doit être vraie pour que
    //   la ligne soit considérée comme valide sur ce critère.

    // champs facultatifs. Un NULL est toléré (donnée non renseignée, cas prévu
    // par le contrat, ex. RatecodeID 99 = Null/unknown), mais une valeur renseignée
    // doit respecter le contrat. Les champs obligatoires restent rejetés si NULL.
    def optional(column: String, cond: Column): Column = col(column).isNull || cond

    val rules: Seq[(String, Column)] = Seq(
      "vendor_invalid" -> col("VendorID").isin(1, 2, 6, 7),
      "dates_invalid" -> (col("tpep_pickup_datetime") < col("tpep_dropoff_datetime")),
      // Correction 1 : la course doit démarrer dans le mois du fichier
      "period_invalid" -> (year(col("tpep_pickup_datetime")) === fileYear &&
        month(col("tpep_pickup_datetime")) === fileMonth),
      "passengers_invalid" -> optional("passenger_count", col("passenger_count") >= 0),
      "distance_invalid" -> (col("trip_distance") >= 0),
      "ratecode_invalid" -> optional("RatecodeID", col("RatecodeID").isin(1, 2, 3, 4, 5, 6, 99)),
      "flag_invalid" -> optional("store_and_fwd_flag", col("store_and_fwd_flag").isin("Y", "N")),
      "pu_zone_invalid" -> col("PULocationID").between(1, 265),
      "do_zone_invalid" -> col("DOLocationID").between(1, 265),
      "payment_invalid" -> col("payment_type").isin(0, 1, 2, 3, 4, 5, 6),
      "fare_invalid" -> (col("fare_amount") >= 0),
      "extra_invalid" -> (col("extra") >= 0),
      "mta_invalid" -> (col("mta_tax") >=0),
      "tip_invalid" -> (col("tip_amount") >= 0),
      "tolls_invalid" -> (col("tolls_amount") >= 0),
      "improvement_invalid" -> (col("improvement_surcharge") >= 0),
      "total_invalid" -> (col("total_amount") >= 0),
      "congestion_invalid" -> optional("congestion_surcharge", col("congestion_surcharge") >= 0),
      "airport_invalid" -> optional("Airport_fee", col("Airport_fee") >= 0),
      "cbd_congestion_invalid" -> (col("cbd_congestion_fee") >= 0)
    )

    // Pour chaque règle, on construit une expression Spark :
    // Si la condition est vraie, on renvoie null : aucune erreur n'est associée à cette règle.
    // Si la condition est fausse OU si son résultat est null -> on renvoie le nom de la règle :
    // la ligne est considérée comme invalide sur ce critère.
    // when(...).otherwise(...) construit une expression conditionnelle Spark.
    val failedRules = rules.map { case (name, cond) =>
      // coalesce(cond, lit(false)) remplace un résultat null par false.
      when(coalesce(cond, lit(false)), lit(null)).otherwise(lit(name)
      )
    }

    // On ajoute une colonne "reject_reasons" au DataFrame.
    // concat_ws(",", ...) concatène les noms des règles échouées (séparés par virgules)
    // Cette fonction ignore les valeurs null :
    // - si aucune règle n'échoue, la chaîne obtenue est vide
    // - si une règle échoue, son nom apparaît dans la chaîne
    // - si plusieurs règles échouent, leurs noms sont concaténés
    //
    // Exemple : "vendor_invalid,distance_invalid"
    //
    // cache() demande à Spark de conserver le résultat calculé en cache
    // afin de pouvoir le réutiliser dans plusieurs opérations.
    val checked = df
      .withColumn("reject_reasons", concat_ws(",", failedRules: _*))
      .cache()

    // On conserve les lignes pour lesquelles aucune règle n'a échoué
    val valid = checked
      .filter(col("reject_reasons") === "")
      .drop("reject_reasons") // suppression de la colonne temporaire

    // On conserve les lignes pour lesquelles au moins une règle a échoué.
    // La colonne "reject_reasons" est conservée pour permettre d'identifier
    // les raisons du rejet de chaque ligne.
    val rejected = checked.filter(col("reject_reasons") =!= "")

    // Ecrire les données valides en parquet dans le stockage S3.
    valid.write.mode("overwrite").parquet(cleanedUrl)

    // Ecrire les données rejetées dans un répertoire distinct
    // La colonne "reject_reasons" permet de comprendre pourquoi chaque ligne
    // a été rejetée et facilite les contrôles ou corrections ultérieurs.
    rejected.write.mode("overwrite").parquet(rejectedUrl)

    // Mirror local dans data/interim (données intermédiaires transformées, comme indiqué dans le sujet)
    // (crée les dossiers parents si ils n'existent pas déjà)
    valid.write.mode("overwrite").parquet(interimCleanUrl)
    rejected.write.mode("overwrite").parquet(interimRejectedUrl)

    valid
  }

  /**
   * Voir les lignes rejetées : exemple des 20 premières,
   * et compter les raisons de rejet
   * @param parquetUrl chemin S3A du dossier parquet contenant les lignes rejetées
   */
  def displayRejectedLines(parquetUrl: String): Unit = {
    // voir les lignes rejetées
    val rejected_rows = spark.read.parquet(parquetUrl)
    rejected_rows
      .select("reject_reasons", "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "trip_distance", "fare_amount", "total_amount", "payment_type")
      .show(20, truncate = false)

    rejected_rows
      .select(explode(split(col("reject_reasons"), ",")).as("rule"))
      .groupBy("rule")
      .count()
      .orderBy(desc("count"))
      .show(truncate = false)
  }

  spark.stop()
}
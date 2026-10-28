package fr.cytech.integration

import org.apache.spark.sql.{SparkSession,DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.Column


object Main extends App {
  // Session Spark configurée avec avec accès à RustFS
  private val spark = SparkSession.builder()
    .appName("Exercice2")
    .master("local[*]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("fs.s3a.access.key", "rustfsadmin")
    .config("fs.s3a.secret.key", "rustfsadmin")
    .config("fs.s3a.endpoint", "http://localhost:9000/")
    .config("fs.s3a.path.style.access", "true")
    .config("fs.s3a.connection.ssl.enable", "false")
    .config("fs.s3a.attempts.maximum", "1")
    .config("fs.s3a.connection.establish.timeout", "15000")
    .config("fs.s3a.connection.timeout", "15000")
    .getOrCreate()

  spark.sparkContext.setLogLevel("WARN")

  // récupérer le fichier parquet depuis le bucket RustFS via S3A
  private val rawDf = spark.read.parquet("s3a://spark-projet/nyc_raw/")
  println("======== Dataframe original ===========")
  readDfStats(rawDf)

  private val cleanedUrl = "s3a://spark-projet/nyc_clean/"
  private val rejectedUrl = "s3a://spark-projet/nyc_rejected/"

  val cleanDf = cleanData(rawDf, rejectedUrl, cleanedUrl)
  println("======== Dataframe nettoyé ===========")
  readDfStats(cleanDf)

  println("======== Rejets ===========")
  displayRejectedLines(rejectedUrl)

  def readDfStats(df: DataFrame): Unit = {
    println(s"Lignes :${df.count()}")
    println(s"Colonnes :${df.columns.length}")

    println("Statistiques des colonnes :")
    df.select(
      // Min et max de passagers
      min("passenger_count").as("min_passengers"),
      max("passenger_count").as("max_passengers"),

      // Min et max de distance parcourue
      min("trip_distance").as("trip_distance"),
      max("trip_distance").as("trip_distance"),

      // Min et max pour les coûts
      min("fare_amount").as("fare_amount"),
      max("fare_amount").as("fare_amount"),
      min("tip_amount").as("tip_amount"),
      max("tip_amount").as("tip_amount"),
      min("total_amount").as("total_amount"),
      max("total_amount").as("total_amount"),
    ).show(truncate = false)
  }

  /**
   * Prend un DataFrame en entrée et renvoie ce DataFrame mais
   * contenant les données nettoyées selon le contrat NYC TLC.
   */
  def cleanData(df: DataFrame, rejectedUrl: String, cleanedUrl: String): DataFrame = {

    // Liste des règles de validation définies à partir du contrat NYC TLC.
    // Chaque élément est un tuple composé de :
    // - une String : le nom de la règle, utilisé pour identifier une erreur ;
    // - une Column : une condition Spark qui doit être vraie pour que
    //   la ligne soit considérée comme valide sur ce critère.
    val rules: Seq[(String, Column)] = Seq(
      "vendor_invalid" -> col("VendorID").isin(1, 2, 6, 7),
      "dates_invalid" -> (col("tpep_pickup_datetime") < col("tpep_dropoff_datetime")),
      "passengers_invalid" -> (col("passenger_count") >= 0),
      "distance_invalid" -> (col("trip_distance") >= 0),
      "ratecode_invalid" -> col("RatecodeID").isin(1, 2, 3, 4, 5, 6, 99),
      "flag_invalid" -> col("store_and_fwd_flag").isin("Y", "N"),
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
      "congestion_invalid" -> (col("congestion_surcharge") >= 0),
      "airport_invalid" -> (col("airport_fee") >= 0),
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

    valid
  }

  /**
   * Voir les lignes rejectées : exemple des 20 premières,
   * et compter les raisons de rejet
   * @param String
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
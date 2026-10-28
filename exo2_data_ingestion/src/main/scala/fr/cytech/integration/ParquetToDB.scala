package fr.cytech.integration

import org.apache.spark.sql.{SparkSession,DataFrame}
import org.apache.spark.sql.functions._
import io.github.cdimascio.dotenv.Dotenv
import org.apache.spark.sql.SaveMode

object ParquetToDB extends App {
  // Session Spark configurée avec avec accès à RustFS
  private val spark = SparkSession.builder()
    .appName("Exercice2-Branche2")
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

  // pour récupérer les variables d'auth d'un .env
  private val dotenv = Dotenv.configure()
    .directory("../")
    .filename(".env")
    .ignoreIfMissing()
    .load()
  private val dbHost = dotenv.get("DB_HOST", "localhost")
  private val dbPort = dotenv.get("DB_PORT", "3306")
  private val dbDatabase = dotenv.get("DB_DATABASE", "nyc_taxi_dw")
  private val dbUser = dotenv.get("DB_USER", "root")
  private val dbPassword = dotenv.get("DB_PASSWORD", "")

  // Paramètres MySQL
  private val jdbcUrl =
    s"jdbc:mysql://$dbHost:$dbPort/$dbDatabase" +
      "?rewriteBatchedStatements=true" +
      "&connectionTimeZone=UTC" +
      "&useSSL=false" +
      "&allowPublicKeyRetrieval=true"

  // récupérer le fichier parquet depuis le bucket RustFS via S3A
  private val cleanDf = spark.read.parquet("s3a://spark-projet/nyc_clean/")
  private val sourceCount = cleanDf.count() // nombre de lignes du parquet nettoyé

  /*
    Transformation des données parquet pour correspondre aux colonnes de la table SQL fact_trip

    trip_id est en AUTO_INCREMENT et trip_duration_seconds est une colonne générée
    donc on ne les fournit pas.
   */
  def decimal(name: String) = col(name).cast("decimal(10,2)") // formater les colonnes censées être des nombres décimaux
  def dateKey(name: String) = date_format(col(name), "yyyyMMdd").cast("int") // format la clé primaire d'une date
  def timeKey(name : String) = (hour(col(name)) * 60 + minute(col(name))).cast("smallint")

  // Dataframe prêt à insérer dans fact_trip
  private val factDf: DataFrame = cleanDf.select(
    // Foreign keys
    col("VendorID").cast("tinyint").as("vendor_id"),
    col("RatecodeID").cast("tinyint").as("ratecode_id"),
    col("payment_type").cast("tinyint").as("payment_type_key"),
    col("PULocationID").cast("smallint").as("pickup_location_id"),
    col("DOLocationID").cast("smallint").as("dropoff_location_id"),
    dateKey("tpep_pickup_datetime").as("pickup_date_key"),
    timeKey("tpep_pickup_datetime").as("pickup_time_key"),
    dateKey("tpep_dropoff_datetime").as("dropoff_date_key"),
    timeKey("tpep_dropoff_datetime").as("dropoff_time_key"),

    // Dimensions dégénérées
    col("tpep_pickup_datetime").as("pickup_datetime"),
    col("tpep_dropoff_datetime").as("dropoff_datetime"),
    col("store_and_fwd_flag"),

    // Mesures
    col("passenger_count").cast("tinyint").as("passenger_count"),
    decimal("trip_distance").as("trip_distance"),
    decimal("fare_amount").as("fare_amount"),
    decimal("extra").as("extra"),
    decimal("mta_tax").as("mta_tax"),
    decimal("tip_amount").as("tip_amount"),
    decimal("tolls_amount").as("tolls_amount"),
    decimal("improvement_surcharge").as("improvement_surcharge"),
    decimal("total_amount").as("total_amount"),
    decimal("congestion_surcharge").as("congestion_surcharge"),
    decimal("airport_fee").as("airport_fee"),
    decimal("cbd_congestion_fee").as("cbd_congestion_fee")
  )

  /*
    Ecriture des données vers la table fact_trip.
    IMPORTANT : Les dimensions doivent déjà avoir été chargées via creation.sql / insertion.sql
    (avec taxi_zone_lookup.csv pour la table dim_location)
    Note : Environ 2 millions de lignes dans le parquet nettoyé <=> 2 millions d'insertions
   */
  factDf.repartition(8) // 8 connexions de Spark vers JDBC en parallèle pour insérer les données + vite
        .write
        .format("jdbc")
        .option("url", jdbcUrl)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", "fact_trip")
        .option("user", dbUser)
        .option("password", dbPassword)
        .option("batchsize", 20000) // batchs de 20 000 lignes
        .option("isolationLevel", "NONE")
        .mode(SaveMode.Append)
        .save()

  // Verification : nombre de lignes du parquet nettoyé (source) vs de la table fact_trip
  private val dbCount = spark.read
    .format("jdbc")
    .option("url", jdbcUrl)
    .option("driver", "com.mysql.cj.jdbc.Driver")
    .option("query", "SELECT COUNT(*) AS n FROM fact_trip")
    .option("user", dbUser)
    .option("password", dbPassword)
    .load()
    .first()
    .getLong(0)

  private val diff = sourceCount - dbCount
  println(s"Lignes parquet : $sourceCount | Lignes fact_trip : $dbCount | Différence : $diff")

  spark.stop()
}
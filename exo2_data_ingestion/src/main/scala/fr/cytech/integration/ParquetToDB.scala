package fr.cytech.integration

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import io.github.cdimascio.dotenv.Dotenv

import java.sql.DriverManager

/**
 * Branche 2 : transformation en mémoire du DataFrame validé par la branche 1,
 * puis ingestion dans la table de faits fact_trip du Data Warehouse MySQL.
 * [1] N'est plus un programme autonome : appelé par Main (un seul job Spark).
 */
object ParquetToDB {

  // pour récupérer les variables d'auth d'un .env
  private val dotenv = Dotenv.configure()
    .directory("../")
    .filename(".env")
    .ignoreIfMissing()
    .load()
  // Les variables d'environnement priment sur le .env : dans le conteneur Airflow
  // (réseau docker), DB_HOST=mysql et DB_PORT=3306 (le .env contient localhost:3307).
  private def cfg(key: String, default: String): String =
    sys.env.getOrElse(key, dotenv.get(key, default))
  private val dbHost = cfg("DB_HOST", "localhost")
  private val dbPort = cfg("DB_PORT", "3307")
  private val dbDatabase = cfg("DB_DATABASE", "nyc_taxi_dw")
  private val dbUser = cfg("DB_ROOT_USER", "root")
  private val dbPassword = cfg("DB_ROOT_PASSWORD", "rootpassword")

  // Paramètres MySQL
  private val jdbcUrl =
    s"jdbc:mysql://$dbHost:$dbPort/$dbDatabase" +
      "?rewriteBatchedStatements=true" +
      "&connectionTimeZone=UTC" +
      "&useSSL=false" +
      "&allowPublicKeyRetrieval=true"
  // URL réservée au chargement en masse : vérification des clés étrangères désactivée
  // pour la session d'insertion uniquement. L'intégrité est garantie en amont par la
  // validation de la branche 1 (codes autorisés, zones 1..265, période du mois).
  // Les contraintes CHECK de fact_trip restent actives.
  private val jdbcUrlBulkLoad = jdbcUrl + "&sessionVariables=foreign_key_checks=0"

  def decimal(name: String) = col(name).cast("decimal(10,2)") // formater les colonnes censées être des nombres décimaux
  def dateKey(name: String) = date_format(col(name), "yyyyMMdd").cast("int") // format la clé primaire d'une date
  def timeKey(name : String) = (hour(col(name)) * 60 + minute(col(name))).cast("smallint")

  /**
   * Insère les courses validées d'un mois dans fact_trip.
   *
   * @param spark     session Spark active
   * @param cleanDf   DataFrame validé par la branche 1 (en mémoire)
   * @param fileYear  année du mois traité
   * @param fileMonth mois traité
   */
  def writeToWarehouse(spark: SparkSession, cleanDf: DataFrame, fileYear: Int, fileMonth: Int): Unit = {

    /*
      Transformation des données pour correspondre aux colonnes de la table SQL fact_trip.
      trip_id est en AUTO_INCREMENT et trip_duration_seconds est une colonne générée
      donc on ne les fournit pas.
     */
    val factDf: DataFrame = cleanDf.select(
      // Foreign keys
      col("VendorID").cast("tinyint").as("vendor_id"),
      // [2] RatecodeID facultatif (option B) : NULL -> 99 = "Null/unknown" dans dim_ratecode
      coalesce(col("RatecodeID"), lit(99)).cast("tinyint").as("ratecode_id"),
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
      decimal("Airport_fee").as("airport_fee"),
      decimal("cbd_congestion_fee").as("cbd_congestion_fee")
    )

    // [3] Job rejouable : on ne traite que le mois courant (la règle period_invalid
    // de la branche 1 garantit que toutes les courses démarrent dans ce mois).
    val firstDateKey = fileYear * 10000 + fileMonth * 100 + 1
    val lastDateKey = fileYear * 10000 + fileMonth * 100 + 31

    // Suppression des courses du mois déjà présentes avant de les réinsérer
    val conn = DriverManager.getConnection(jdbcUrl, dbUser, dbPassword)
    try {
      val stmt = conn.prepareStatement("DELETE FROM fact_trip WHERE pickup_date_key BETWEEN ? AND ?")
      stmt.setInt(1, firstDateKey)
      stmt.setInt(2, lastDateKey)
      val deleted = stmt.executeUpdate()
      println(s"Lignes du mois $fileYear-$fileMonth supprimées avant réinsertion : $deleted")
    } finally {
      conn.close()
    }

    val sourceCount = factDf.count() // nombre de lignes du DataFrame validé

    /*
      Ecriture des données vers la table fact_trip.
      IMPORTANT : Les dimensions doivent déjà avoir été chargées via init_db.sh
      (creation.sql, load_dim_location.sql avec taxi_zone_lookup.csv, insertion.sql)
      [5] Note : environ 3,3 millions de lignes validées par mois <=> 3,3 millions d'insertions
     */
    factDf.repartition(8) // 8 connexions de Spark vers JDBC en parallèle pour insérer les données + vite
      .write
      .format("jdbc")
      .option("url", jdbcUrlBulkLoad)
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .option("dbtable", "fact_trip")
      .option("user", dbUser)
      .option("password", dbPassword)
      .option("batchsize", 20000) // batchs de 20 000 lignes
      .option("isolationLevel", "NONE")
      .mode(SaveMode.Append)
      .save()

    // Vérification : lignes validées du mois (source) vs lignes du mois dans fact_trip
    val dbCount = spark.read
      .format("jdbc")
      .option("url", jdbcUrl)
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .option("query",
        s"SELECT COUNT(*) AS n FROM fact_trip WHERE pickup_date_key BETWEEN $firstDateKey AND $lastDateKey")
      .option("user", dbUser)
      .option("password", dbPassword)
      .load()
      .first()
      .getLong(0)

    val diff = sourceCount - dbCount
    println(s"Lignes validées : $sourceCount | Lignes fact_trip (mois) : $dbCount | Différence : $diff")
  }
}
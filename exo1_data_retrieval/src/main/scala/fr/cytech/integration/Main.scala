package fr.cytech.integration

import org.apache.spark.sql.{SparkSession,DataFrame}

object Main extends App {
  // Session Spark configurée avec avec accès à RustFS
  private val spark = SparkSession.builder()
    .appName("Exercice1")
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

  // Récupérer le dataframe contenant les données le fichier spark (local : stocké dans ../data/raw)
  private val df = spark.read.parquet("../data/raw/yellow_tripdata_2026-08.parquet")
  println(s"Lignes :${df.count()}")
  println(s"Colonnes :${df.columns.length}")
  println("Données (5 premières lignes) :")
  df.show(5)
  println("Schéma des données :")
  df.printSchema()

  // Télécharger le parquet vers RustFS
  df.write.mode("overwrite").parquet("s3a://spark-projet/nyc_raw/")

  spark.stop()
}
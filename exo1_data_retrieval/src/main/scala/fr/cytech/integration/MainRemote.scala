package fr.cytech.integration

import org.apache.spark.sql.{SparkSession,DataFrame}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.IOUtils

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration

/** VERSION REMOTE
 * Télécharge les données parquet des trajets de taxi jaune de NYC,
 * depuis le serveur de la NYC TLC SANS PASSER PAR LE STOCKAGE LOCAL
 * et envoie directement vers le Data Lake RustFS (bucket `spark-project`, dossier `nyc_raw/`.
 * Chemin complet : `spark-projet/nyc_raw/`.
 *
 * Attention : n'éxecuter que un seul des deux programmes parmis `MainLocal` et `MainRemote`
 */
object MainRemote extends App {
  // Session Spark configurée avec avec accès à RustFS
  private val spark = SparkSession.builder()
    .appName("Exercice1-Remote")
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

  // télécharger le parquet directement depuis le site de la TLC vers RustFS,
  // sans passer par data/raw. Le fichier est copié octet par octet (fichier d'origine intact).
  private val fileName = "yellow_tripdata_2026-08.parquet"
  private val sourceUrl = s"https://d37ci6vzurychx.cloudfront.net/trip-data/$fileName"
  private val targetPath = new Path(s"s3a://spark-projet/nyc_raw/$fileName")

  // Configuration Hadoop qui reprend les options fs.s3a.* définies dans la session Spark
  private val hadoopConf = new Configuration(spark.sparkContext.hadoopConfiguration)
  spark.conf.getAll.foreach { case (k, v) => if (k.startsWith("fs.s3a.")) hadoopConf.set(k, v) }

  private val httpClient = HttpClient.newBuilder()
    .followRedirects(HttpClient.Redirect.NORMAL)
    .connectTimeout(Duration.ofSeconds(30))
    .build()

  // Le serveur de la TLC peut refuser les requêtes sans User-Agent (HTTP 403)
  private val request = HttpRequest.newBuilder(URI.create(sourceUrl))
    .header("User-Agent", "Mozilla/5.0")
    .GET()
    .build()

  private val response = httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream())

  if (response.statusCode() != 200) {
    response.body().close()
    spark.stop()
    throw new RuntimeException(s"Téléchargement impossible ($sourceUrl) : HTTP ${response.statusCode()}")
  }

  // Flux HTTP -> flux d'écriture S3A (RustFS). copyBytes ferme les deux flux à la fin.
  private val fs = targetPath.getFileSystem(hadoopConf)
  IOUtils.copyBytes(response.body(), fs.create(targetPath, true), 1024 * 1024, true)
  println(s"Fichier téléchargé directement dans RustFS : $targetPath (${fs.getFileStatus(targetPath).getLen} octets)")

  spark.stop()
}
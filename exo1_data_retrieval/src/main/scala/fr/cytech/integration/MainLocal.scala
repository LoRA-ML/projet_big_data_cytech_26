package fr.cytech.integration

import org.apache.spark.sql.{SparkSession,DataFrame}

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Paths, StandardCopyOption}
import java.time.Duration

/** VERSION LOCALE
 * Télécharge les données parquet des trajets de taxi jaune de NYC,
 * depuis le serveur de la NYC TLC et les stocke
 * EN LOCAL à `data/raw/yellow_tripdata_2026-08.parquet`, avant de les envoyer
 * (depuis le local) vers le Data Lake RustFS (bucket `spark-projet`,
 * sous-dossier du mois `nyc_raw/year=.../month=.../`).
 *
 * L'écriture Spark est en mode overwrite sur la partition du mois uniquement :
 * `MainLocal` et `MainRemote` ne peuvent jamais laisser les deux formes des
 * données dans la même partition (pas de doublon possible côté exo2).
 */
object MainLocal extends App {
  // Session Spark configurée avec avec accès à RustFS
  private val spark = SparkSession.builder()
    .appName("Exercice1-Local")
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

  private val fileYear = 2026
  private val fileMonth = 8

  // Télécharger le parquet depuis le site de la TLC vers le dossier local data/raw.
  // Le fichier est copié octet par octet (fichier d'origine intact).
  private val fileName = f"yellow_tripdata_$fileYear%04d-$fileMonth%02d.parquet"
  private val sourceUrl = s"https://d37ci6vzurychx.cloudfront.net/trip-data/$fileName"
  private val localPath = s"../data/raw/$fileName"
  private val rustfsLocation= s"s3a://spark-projet/nyc_raw/year=$fileYear/month=$fileMonth/"
  private val localFile = Paths.get(localPath)

  // Récupérer le parquet depuis le serveur de la TLC que si on ne l'a pas déjà en local
  // (size > 0 : si jamais le fichier existe mais est incomplet/corrompu car téléchargement avait été interrompu)
  if (Files.exists(localFile) && Files.size(localFile) > 0) {
    println(s"Fichier déjà présent en local, téléchargement ignoré : $localPath (${Files.size(localFile)} octets)")
  } else {
    val httpClient = HttpClient.newBuilder()
      .followRedirects(HttpClient.Redirect.NORMAL)
      .connectTimeout(Duration.ofSeconds(30))
      .build()

    // Le serveur de la TLC peut refuser les requêtes sans User-Agent (HTTP 403)
    val request = HttpRequest.newBuilder(URI.create(sourceUrl))
      .header("User-Agent", "Mozilla/5.0")
      .GET()
      .build()

    val response = httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream())

    if (response.statusCode() != 200) {
      response.body().close()
      spark.stop()
      throw new RuntimeException(s"Téléchargement impossible ($sourceUrl) : HTTP ${response.statusCode()}")
    }

    // Flux HTTP -> fichier local (data/raw). Files.copy streame le contenu et ferme les deux côtés.
    Files.createDirectories(localFile.getParent)
    Files.copy(response.body(), localFile, StandardCopyOption.REPLACE_EXISTING)
    println(s"Fichier téléchargé en local : $localPath (${Files.size(localFile)} octets)")
  }
  // Récupérer le dataframe contenant les données le fichier parquet local
  private val df = spark.read.parquet(localPath)
  println(s"Lignes :${df.count()}")
  println(s"Colonnes :${df.columns.length}")
  println("Données (5 premières lignes) :")
  df.show(5)
  println("Schéma des données :")
  df.printSchema()

  // Télécharger le parquet vers RustFS
  df.write.mode("overwrite").parquet(rustfsLocation)
  println(s"Données parquet transférées vers RustFS : $rustfsLocation")

  spark.stop()
}
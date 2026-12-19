package fr.cytech.integration

import org.apache.spark.sql.{SparkSession,DataFrame}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import io.github.cdimascio.dotenv.Dotenv

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Paths, StandardCopyOption}
import java.time.Duration

import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.{CreateBucketRequest, HeadBucketRequest, S3Exception}

/** VERSION LOCALE
 * Télécharge les données parquet des trajets de taxi jaune de NYC,
 * depuis le serveur de la NYC TLC et les stocke
 * EN LOCAL à `data/raw/yellow_tripdata_2026-08.parquet`, avant de les envoyer
 * (depuis le local) vers le Data Lake RustFS (bucket défini par S3_BUCKET dans le .env,
 * `spark-projet` par défaut, sous-dossier du mois `nyc_raw/year=.../month=.../`).
 * Le bucket est créé automatiquement s'il n'existe pas encore.
 *
 * L'écriture Spark est en mode overwrite sur la partition du mois uniquement :
 * `MainLocal` et `MainRemote` ne peuvent jamais laisser les deux formes des
 * données dans la même partition (pas de doublon possible côté exo2).
 */
object MainLocal extends App {
  // Accès RustFS identiques à docker-compose.yml : lus dans le .env à la racine du projet
  // (répertoire "../" car le programme s'exécute depuis exo1_data_retrieval/)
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
  private val s3Endpoint = normalizeEndpoint(cfg("S3_ENDPOINT_URL", "http://localhost:9000"))
  private val bucket = cfg("S3_BUCKET", "spark-projet")

  // Master : spark-submit (-Dspark.master / SPARK_MASTER) prime, sinon local[*] (sbt run local)
  private val master = Option(System.getProperty("spark.master"))
    .orElse(sys.env.get("SPARK_MASTER"))
    .getOrElse("local[*]")

  // Session Spark configurée avec avec accès à RustFS
  private val spark = SparkSession.builder()
    .appName("Exercice1-Local")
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

  // Création du bucket s'il n'existe pas déjà (sinon NoSuchBucket error)
  // mais S3AFileSystem.exists() sur la racine du bucket ne détecte pas un bucket
  // absent (pas de HeadBucket) -> on fait un vrai HeadBucket via le SDK AWS
  ensureBucket()

  private def ensureBucket(): Unit = {
    val client = S3Client.builder()
      .endpointOverride(URI.create(s3Endpoint))
      .region(Region.US_EAST_1)
      .credentialsProvider(StaticCredentialsProvider.create(
        AwsBasicCredentials.create(s3AccessKey, s3SecretKey)))
      .forcePathStyle(true)
      .build()
    try {
      client.headBucket(HeadBucketRequest.builder().bucket(bucket).build())
    } catch {
      case _: S3Exception => // 404 NoSuchBucket
        client.createBucket(CreateBucketRequest.builder().bucket(bucket).build())
        println(s"Bucket créé dans RustFS : s3a://$bucket/")
    } finally {
      client.close()
    }
  }

  // Année/mois du fichier traité : arguments du programme (runMain ... 2026 8),
  // sinon variables d'env FILE_YEAR/FILE_MONTH (ex. DAG Airflow), sinon défaut.
  private val (fileYear, fileMonth) = parseYearMonth(args.toSeq, cfg("FILE_YEAR", "2026"), cfg("FILE_MONTH", "8"))

  // Télécharger le parquet depuis le site de la TLC vers le dossier local data/raw.
  // Le fichier est copié octet par octet (fichier d'origine intact).
  private val fileName = tlcFileName(fileYear, fileMonth)
  private val sourceUrl = tlcSourceUrl(fileYear, fileMonth)
  private val localPath = localRawPath(fileYear, fileMonth)
  private val rustfsLocation = rustfsPartition(bucket, fileYear, fileMonth)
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

  // ---------------------------------------------------------------------------
  // Nommage des fichiers et chemins (publics pour les tests unitaires).
  // Ce sont des def et non des val : dans un `App`, les val du corps ne sont
  // initialisées qu'à l'exécution de main(), elles seraient null dans un test.
  // ---------------------------------------------------------------------------

  /** Année/mois : arguments du programme, sinon valeurs par défaut (env / .env). */
  def parseYearMonth(args: Seq[String], defaultYear: => String, defaultMonth: => String): (Int, Int) =
    (args.headOption.getOrElse(defaultYear).toInt, args.lift(1).getOrElse(defaultMonth).toInt)

  /** Nom du fichier publié par la TLC, ex. yellow_tripdata_2026-08.parquet (mois sur 2 chiffres). */
  def tlcFileName(year: Int, month: Int): String = f"yellow_tripdata_$year%04d-$month%02d.parquet"

  /** URL de téléchargement du fichier du mois sur le serveur de la TLC. */
  def tlcSourceUrl(year: Int, month: Int): String =
    s"https://d37ci6vzurychx.cloudfront.net/trip-data/${tlcFileName(year, month)}"

  /** Chemin local du fichier téléchargé (data/raw, relatif à exo1_data_retrieval/). */
  def localRawPath(year: Int, month: Int): String = s"../data/raw/${tlcFileName(year, month)}"
  /** Partition du mois dans le Data Lake : s3a://<bucket>/nyc_raw/year=<aaaa>/month=<m>/ */
  def rustfsPartition(bucket: String, year: Int, month: Int): String =
    s"s3a://$bucket/nyc_raw/year=$year/month=$month/"

  /** Endpoint S3 avec exactement un '/' final. */
  def normalizeEndpoint(endpoint: String): String = endpoint.stripSuffix("/") + "/"
}
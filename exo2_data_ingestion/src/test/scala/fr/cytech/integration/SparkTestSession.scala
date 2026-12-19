package fr.cytech.integration

import org.apache.spark.sql.SparkSession
import org.scalatest.{BeforeAndAfterAll, Suite}

import java.nio.file.{Files, Path}
import java.util.Comparator

/** Session Spark locale partagée par une suite de tests, et dossiers temporaires. */
trait SparkTestSession extends BeforeAndAfterAll { self: Suite =>

  @transient lazy val spark: SparkSession = SparkSession.builder()
    .appName(getClass.getSimpleName)
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  private var tempDirs: List[Path] = Nil

  /** Crée un dossier temporaire supprimé à la fin de la suite. */
  def newTempDir(prefix: String = "exo2-test"): Path = {
    val dir = Files.createTempDirectory(prefix)
    tempDirs ::= dir
    dir
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    try {
      spark.stop()
      tempDirs.foreach(deleteRecursively)
    } finally super.afterAll()
  }

  private def deleteRecursively(dir: Path): Unit =
    if (Files.exists(dir)) {
      val stream = Files.walk(dir)
      try stream.sorted(Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p))
      finally stream.close()
    }
}

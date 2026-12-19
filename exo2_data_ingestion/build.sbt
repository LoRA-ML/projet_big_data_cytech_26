ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "exo2_data_ingestion"
  )

// https://mvnrepository.com/artifact/org.apache.spark/spark-core
libraryDependencies += "org.apache.spark" %% "spark-core" % "4.2.0"
// https://mvnrepository.com/artifact/org.apache.spark/spark-sql
libraryDependencies += "org.apache.spark" %% "spark-sql" % "4.2.0"
// Source: https://mvnrepository.com/artifact/org.apache.spark/spark-hadoop-cloud
libraryDependencies += "org.apache.spark" %% "spark-hadoop-cloud" % "4.2.0"
// Rajout pour récupérer les variables d'un .env
libraryDependencies += "io.github.cdimascio" % "dotenv-java" % "3.2.0"
// Connecteur mysql
libraryDependencies += "com.mysql" % "mysql-connector-j" % "8.4.0"

// run/runMain forkés : l'app Spark s'exécute dans une JVM dédiée
// Évite les erreurs liées à Hadoop lors de l'arrêt de l'app
// (NoClassDefFoundError ShutdownHookManager$2) en run non forké
// notamment lorsque SBT ferme ses classloaders avant l'exécution des hooks d'arrêt de Hadoop
Compile / run / fork := true
Compile / runMain / fork := true

// Autorise une Heap mémoire de 4Go et accès aux classes internes de Java (nécessaire pour certaines
// libs Hadoop/Spark avec Java 17+)
Compile / run / javaOptions ++= Seq("-Xmx4g", "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED")
Compile / runMain / javaOptions ++= Seq("-Xmx4g", "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED")

// ---------------------------------------------------------------------------
// Tests unitaires (sbt test)
// ---------------------------------------------------------------------------

// Source: https://mvnrepository.com/artifact/org.scalatest/scalatest
libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.19" % Test

// Les tests Spark tournent dans une JVM dédiée (mêmes raisons que pour run/runMain)
Test / fork := true
Test / parallelExecution := false

// Ouvertures de modules nécessaires à Spark 4 sous Java 17+, fuseau horaire fixé
// pour que les dates des jeux de test ne dépendent pas de la machine.
Test / javaOptions ++= Seq(
  "-Xmx2g",
  "-Duser.timezone=UTC",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)

// Les variables d'environnement priment sur le .env : on isole les tests de
// l'infrastructure réelle. Le port 1 est fermé -> aucun accès possible au vrai MySQL
// (writeToWarehouse commence par un DELETE sur fact_trip).
Test / envVars := Map(
  "DB_HOST" -> "127.0.0.1",
  "DB_PORT" -> "1",
  "DB_DATABASE" -> "nyc_taxi_dw_test",
  "S3_ENDPOINT_URL" -> "http://127.0.0.1:1",
  "S3_BUCKET" -> "bucket-test"
)

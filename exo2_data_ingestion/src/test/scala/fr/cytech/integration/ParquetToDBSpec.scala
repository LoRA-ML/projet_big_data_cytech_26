package fr.cytech.integration

import org.apache.spark.sql.types.{DecimalType, IntegerType, ShortType}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.sql.SQLException

import Trip.ts

/**
 * Tests unitaires de la branche 2 (ParquetToDB) : fonctions de transformation des
 * colonnes vers le format de fact_trip, et comportement si le Data Warehouse est injoignable.
 *
 * test.sbt fait pointer DB_HOST/DB_PORT vers un port fermé : les tests ne touchent
 * jamais la vraie base MySQL.
 */
class ParquetToDBSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  private val timestamps = Seq(
    ts("2026-08-01 00:00:00"),
    ts("2026-08-15 10:30:45"),
    ts("2026-08-31 23:59:59"),
    ts("2026-12-05 07:05:00")
  ).toDF("t")

  test("dateKey : clé de date au format entier yyyyMMdd (dim_date)") {
    val result = timestamps.select(ParquetToDB.dateKey("t").as("k"))

    result.schema("k").dataType shouldBe IntegerType
    result.as[Int].collect() shouldBe Array(20260801, 20260815, 20260831, 20261205)
  }

  test("timeKey : minute de la journée (heure * 60 + minute), secondes ignorées") {
    val result = timestamps.select(ParquetToDB.timeKey("t").as("k"))

    result.schema("k").dataType shouldBe ShortType
    result.as[Short].collect() shouldBe Array[Short](0, 630, 1439, 425)
  }

  test("timeKey reste dans l'intervalle [0, 1439] sur toutes les minutes d'une journée") {
    val day = spark.range(0, 24 * 60)
      .selectExpr("timestamp_seconds(1785542400 + id * 60) AS t") // 2026-08-01T00:00:00Z
      .select(ParquetToDB.timeKey("t").as("k"))
      .as[Short].collect().map(_.toInt)

    day.toSeq shouldBe (0 until 24 * 60)
  }

  test("dateKey et timeKey renvoient NULL pour une date NULL") {
    val df = Seq(Option.empty[java.sql.Timestamp]).toDF("t")
    val row = df.select(ParquetToDB.dateKey("t"), ParquetToDB.timeKey("t")).head()

    row.isNullAt(0) shouldBe true
    row.isNullAt(1) shouldBe true
  }

  test("decimal : conversion en DECIMAL(10,2), arrondi à 2 décimales") {
    val df = Seq(17.7, 3.14159, 2.678, 0.0, 99999999.99).toDF("x")
    val result = df.select(ParquetToDB.decimal("x").as("d"))

    result.schema("d").dataType shouldBe DecimalType(10, 2)
    result.as[java.math.BigDecimal].collect().map(_.toPlainString) shouldBe
      Array("17.70", "3.14", "2.68", "0.00", "99999999.99")
  }

  test("decimal conserve NULL (champs facultatifs comme Airport_fee)") {
    val df = Seq(Option.empty[Double], Some(1.75)).toDF("x")
    val result = df.select(ParquetToDB.decimal("x")).collect()

    result(0).isNullAt(0) shouldBe true
    result(1).getDecimal(0).toPlainString shouldBe "1.75"
  }

  test("writeToWarehouse échoue immédiatement si MySQL est injoignable, sans lancer l'écriture Spark") {
    val cleanDf = Seq(Trip()).toDF()
    val jobsBefore = spark.sparkContext.statusTracker.getJobIdsForGroup(null).length

    an[SQLException] should be thrownBy {
      ParquetToDB.writeToWarehouse(spark, cleanDf, 2026, 8)
    }
    // La connexion (DELETE du mois) précède count() et l'écriture JDBC : aucun job Spark lancé
    spark.sparkContext.statusTracker.getJobIdsForGroup(null).length shouldBe jobsBefore
  }
}

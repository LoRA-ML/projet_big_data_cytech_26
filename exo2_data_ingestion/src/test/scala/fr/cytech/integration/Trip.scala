package fr.cytech.integration

import java.sql.Timestamp

/**
 * Une course au format des fichiers yellow_tripdata de la NYC TLC (mêmes noms et
 * mêmes types de colonnes). Les valeurs par défaut décrivent une course valide
 * du mois 2026-08 : chaque test ne modifie que le champ qu'il veut éprouver.
 */
case class Trip(
  VendorID: Option[Int] = Some(2),
  tpep_pickup_datetime: Option[Timestamp] = Some(Trip.ts("2026-08-15 10:30:00")),
  tpep_dropoff_datetime: Option[Timestamp] = Some(Trip.ts("2026-08-15 10:52:00")),
  passenger_count: Option[Long] = Some(1L),
  trip_distance: Option[Double] = Some(3.2),
  RatecodeID: Option[Long] = Some(1L),
  store_and_fwd_flag: Option[String] = Some("N"),
  PULocationID: Option[Int] = Some(161),
  DOLocationID: Option[Int] = Some(237),
  payment_type: Option[Long] = Some(1L),
  fare_amount: Option[Double] = Some(17.7),
  extra: Option[Double] = Some(0.0),
  mta_tax: Option[Double] = Some(0.5),
  tip_amount: Option[Double] = Some(3.0),
  tolls_amount: Option[Double] = Some(0.0),
  improvement_surcharge: Option[Double] = Some(1.0),
  total_amount: Option[Double] = Some(26.45),
  congestion_surcharge: Option[Double] = Some(2.5),
  Airport_fee: Option[Double] = Some(0.0),
  cbd_congestion_fee: Option[Double] = Some(0.75)
)

object Trip {
  /** Timestamp à partir de "yyyy-MM-dd HH:mm:ss" (la JVM de test est en UTC). */
  def ts(s: String): Timestamp = Timestamp.valueOf(s)
}

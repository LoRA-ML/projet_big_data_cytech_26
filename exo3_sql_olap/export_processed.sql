-- Export du jeu de données canonique dans data/processed
-- Table plate obtenue par dénormalisation du modèle en étoile :
-- fact_trip jointe à toutes ses dimensions (lieux, fournisseur, tarif, paiement,
-- date et heure de prise en charge).
-- Les colonnes nullable sont aplaties (IFNULL) pour produire un CSV propre.
-- Exécuté par export_processed.sh

SELECT
    f.trip_id,
    f.pickup_datetime,
    f.dropoff_datetime,
    f.pickup_date_key,
    dp.full_date            AS pickup_date,
    dp.day_name             AS pickup_day_name,
    dp.is_weekend           AS pickup_is_weekend,
    f.pickup_time_key,
    tp.day_period           AS pickup_day_period,
    f.dropoff_date_key,
    f.dropoff_time_key,
    v.vendor_id,
    v.vendor_name,
    r.ratecode_id,
    r.ratecode_name,
    p.payment_type_key,
    p.payment_type_name,
    pu.location_id          AS pickup_location_id,
    pu.borough              AS pickup_borough,
    pu.zone_name            AS pickup_zone,
    pu.service_zone         AS pickup_service_zone,
    dl.location_id          AS dropoff_location_id,
    dl.borough              AS dropoff_borough,
    dl.zone_name            AS dropoff_zone,
    dl.service_zone         AS dropoff_service_zone,
    IFNULL(f.store_and_fwd_flag, '')     AS store_and_fwd_flag,
    IFNULL(f.passenger_count, 0)         AS passenger_count,
    f.trip_distance,
    f.fare_amount,
    f.extra,
    f.mta_tax,
    f.tip_amount,
    f.tolls_amount,
    f.improvement_surcharge,
    IFNULL(f.congestion_surcharge, 0)    AS congestion_surcharge,
    IFNULL(f.airport_fee, 0)             AS airport_fee,
    f.cbd_congestion_fee,
    f.total_amount,
    f.trip_duration_seconds
FROM fact_trip f
         JOIN dim_vendor       v  ON f.vendor_id           = v.vendor_id
         JOIN dim_ratecode     r  ON f.ratecode_id         = r.ratecode_id
         JOIN dim_payment_type p  ON f.payment_type_key    = p.payment_type_key
         JOIN dim_location     pu ON f.pickup_location_id  = pu.location_id
         JOIN dim_location     dl ON f.dropoff_location_id = dl.location_id
         JOIN dim_date         dp ON f.pickup_date_key     = dp.date_key
         JOIN dim_time         tp ON f.pickup_time_key     = tp.time_key
ORDER BY f.pickup_datetime;

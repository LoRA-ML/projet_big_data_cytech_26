-- =========================================
-- NYC Yellow Taxi Data Warehouse
-- MySQL 8.0.16+
-- =========================================
-- Choix de l'architecture : Modèle en étoile
-- Justification :
-- * Dimensions peu hiérarchisées, petites et plates, les normaliser en sous-tables n'économise quasiment rien en stockage
--       * type de tarif, mode de paiement, fournisseur : juste un ID
--       * Lieu : id, borough, zone, service_zone
--       * Temps : date, heure, jour, mois, jour férié
-- * La table est massive, avec une étoile : une seule jointure par dimension au lieu de jointures en cascade avec le flocon


DROP DATABASE IF EXISTS nyc_taxi_dw;
CREATE DATABASE nyc_taxi_dw
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_0900_ai_ci;
USE nyc_taxi_dw;

-- =====================================================================
-- 1. DIMENSIONS
-- =====================================================================

-- ---------- dim_vendor (VendorID in 1,2,6,7) --------------------------
CREATE TABLE dim_vendor (
    vendor_id TINYINT UNSIGNED NOT NULL PRIMARY KEY,
    vendor_name VARCHAR(60) NOT NULL,
    CONSTRAINT ck_vendor_valid CHECK (vendor_id IN (1, 2, 6, 7))
) ENGINE=InnoDB;

-- ---------- dim_ratecode (RatecodeID in 1..6, 99) ---------------------
CREATE TABLE dim_ratecode (
    ratecode_id TINYINT UNSIGNED NOT NULL PRIMARY KEY,
    ratecode_name VARCHAR(40) NOT NULL,
    CONSTRAINT ck_ratecode_valid CHECK (ratecode_id IN (1, 2, 3, 4, 5, 6, 99))
) ENGINE=InnoDB;

-- ---------- dim_payment_type (payment_type in 0..6) -------------------
CREATE TABLE dim_payment_type (
    payment_type_key  TINYINT UNSIGNED NOT NULL PRIMARY KEY,
    payment_type_name VARCHAR(30) NOT NULL,
    CONSTRAINT ck_payment_valid CHECK (payment_type_key IN (0, 1, 2, 3, 4, 5, 6))
) ENGINE=InnoDB;

-- ---------- dim_location (zones TLC 1..265) ---------------------------
-- Rôle double dans la table de faits : prise en charge (PU) / dépose (DO).
-- À alimenter depuis taxi_zone_lookup.csv (LocationID, Borough, Zone, service_zone).
CREATE TABLE dim_location (
    location_id  SMALLINT UNSIGNED NOT NULL PRIMARY KEY,
    borough VARCHAR(30) NULL,
    zone_name VARCHAR(80) NULL,
    service_zone VARCHAR(30) NULL,
    CONSTRAINT ck_location_range CHECK (location_id BETWEEN 1 AND 265)
) ENGINE=InnoDB;

-- ---------- dim_date --------------------------------------------------
CREATE TABLE dim_date (
    date_key INT UNSIGNED NOT NULL PRIMARY KEY, -- format YYYYMMDD
    full_date DATE NOT NULL,
    year_num SMALLINT NOT NULL,
    quarter_num TINYINT NOT NULL,
    month_num TINYINT NOT NULL,
    month_name VARCHAR(10) NOT NULL,
    day_of_month TINYINT NOT NULL,
    day_of_week TINYINT NOT NULL, -- 1 = lundi ... 7 = dimanche
    day_name VARCHAR(10) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    CONSTRAINT uq_dim_date_full_date UNIQUE (full_date)
) ENGINE=InnoDB;

-- ---------- dim_time (granularité minute) -----------------------------
CREATE TABLE dim_time (
    time_key SMALLINT UNSIGNED NOT NULL PRIMARY KEY, -- minute du jour : 0..1439
    hour_num TINYINT UNSIGNED NOT NULL,
    minute_num TINYINT UNSIGNED NOT NULL,
    time_label CHAR(5) NOT NULL, -- 'HH:MM'
    day_period VARCHAR(10) NOT NULL,  -- Night / Morning / Afternoon / Evening
    CONSTRAINT ck_time_key CHECK (time_key BETWEEN 0 AND 1439)
) ENGINE=InnoDB;

-- =====================================================================
-- 2. TABLE DE FAITS (grain : une course)
-- =====================================================================
CREATE TABLE fact_trip (
                           trip_id               BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,

    -- Clés étrangères vers les dimensions
                           vendor_id             TINYINT UNSIGNED  NOT NULL,
                           ratecode_id           TINYINT UNSIGNED  NOT NULL,
                           payment_type_key      TINYINT UNSIGNED  NOT NULL,
                           pickup_location_id    SMALLINT UNSIGNED NOT NULL,
                           dropoff_location_id   SMALLINT UNSIGNED NOT NULL,
                           pickup_date_key       INT UNSIGNED      NOT NULL,
                           pickup_time_key       SMALLINT UNSIGNED NOT NULL,
                           dropoff_date_key      INT UNSIGNED      NOT NULL,
                           dropoff_time_key      SMALLINT UNSIGNED NOT NULL,

    -- Dimensions dégénérées
                           pickup_datetime        DATETIME          NOT NULL,  -- tpep_pickup_datetime
                           dropoff_datetime       DATETIME          NOT NULL,  -- tpep_dropoff_datetime
                           store_and_fwd_flag     CHAR(1)           NULL,

    -- Mesures
                           passenger_count        TINYINT UNSIGNED  NULL,
                           trip_distance          DECIMAL(10,2)     NOT NULL,  -- miles
                           fare_amount            DECIMAL(10,2)     NOT NULL,
                           extra                  DECIMAL(10,2)     NOT NULL,
                           mta_tax                DECIMAL(10,2)     NOT NULL,
                           tip_amount             DECIMAL(10,2)     NOT NULL,
                           tolls_amount           DECIMAL(10,2)     NOT NULL,
                           improvement_surcharge  DECIMAL(10,2)     NOT NULL,
                           total_amount           DECIMAL(10,2)     NOT NULL,
                           congestion_surcharge   DECIMAL(10,2)     NULL,
                           airport_fee            DECIMAL(10,2)     NULL,
                           cbd_congestion_fee     DECIMAL(10,2)     NOT NULL,

    -- Mesure dérivée
                           trip_duration_seconds  INT GENERATED ALWAYS AS
                               (TIMESTAMPDIFF(SECOND, pickup_datetime, dropoff_datetime)) VIRTUAL,

    -- Intégrité référentielle
                           CONSTRAINT fk_trip_vendor      FOREIGN KEY (vendor_id)           REFERENCES dim_vendor (vendor_id),
                           CONSTRAINT fk_trip_ratecode    FOREIGN KEY (ratecode_id)         REFERENCES dim_ratecode (ratecode_id),
                           CONSTRAINT fk_trip_payment     FOREIGN KEY (payment_type_key)     REFERENCES dim_payment_type (payment_type_key),
                           CONSTRAINT fk_trip_pu_location FOREIGN KEY (pickup_location_id)  REFERENCES dim_location (location_id),
                           CONSTRAINT fk_trip_do_location FOREIGN KEY (dropoff_location_id) REFERENCES dim_location (location_id),
                           CONSTRAINT fk_trip_pu_date     FOREIGN KEY (pickup_date_key)      REFERENCES dim_date (date_key),
                           CONSTRAINT fk_trip_pu_time     FOREIGN KEY (pickup_time_key)      REFERENCES dim_time (time_key),
                           CONSTRAINT fk_trip_do_date     FOREIGN KEY (dropoff_date_key)     REFERENCES dim_date (date_key),
                           CONSTRAINT fk_trip_do_time     FOREIGN KEY (dropoff_time_key)     REFERENCES dim_time (time_key),

    -- Règles de qualité (équivalentes aux règles Spark)
                           CONSTRAINT ck_dates_valid        CHECK (pickup_datetime < dropoff_datetime),
                           CONSTRAINT ck_passengers_valid   CHECK (passenger_count >= 0),
                           CONSTRAINT ck_distance_valid     CHECK (trip_distance >= 0),
                           CONSTRAINT ck_flag_valid         CHECK (store_and_fwd_flag IN ('Y', 'N')),
                           CONSTRAINT ck_pu_zone_valid      CHECK (pickup_location_id BETWEEN 1 AND 265),
                           CONSTRAINT ck_do_zone_valid      CHECK (dropoff_location_id BETWEEN 1 AND 265),
                           CONSTRAINT ck_fare_valid         CHECK (fare_amount >= 0),
                           CONSTRAINT ck_extra_valid        CHECK (extra >= 0),
                           CONSTRAINT ck_mta_valid          CHECK (mta_tax >= 0),
                           CONSTRAINT ck_tip_valid          CHECK (tip_amount >= 0),
                           CONSTRAINT ck_tolls_valid        CHECK (tolls_amount >= 0),
                           CONSTRAINT ck_improvement_valid  CHECK (improvement_surcharge >= 0),
                           CONSTRAINT ck_total_valid        CHECK (total_amount >= 0),
                           CONSTRAINT ck_congestion_valid   CHECK (congestion_surcharge >= 0),
                           CONSTRAINT ck_airport_valid      CHECK (airport_fee >= 0),
                           CONSTRAINT ck_cbd_congestion_valid CHECK (cbd_congestion_fee >= 0)
) ENGINE=InnoDB;

-- Index complémentaires pour les analyses fréquentes
-- (InnoDB crée déjà un index sur chaque clé étrangère)
CREATE INDEX idx_trip_pickup_datetime ON fact_trip (pickup_datetime);
CREATE INDEX idx_trip_pu_do_zone      ON fact_trip (pickup_location_id, dropoff_location_id);
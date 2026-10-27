-- =========================================
-- NYC Yellow Taxi Data Warehouse
-- MySQL 8.0.16+
-- =========================================

USE nyc_taxi_dw;

-- =====================================================================
-- 1. DIMENSIONS
-- =====================================================================

-- ---------- dim_vendor (VendorID in 1,2,6,7) --------------------------
INSERT INTO dim_vendor (vendor_id, vendor_name) VALUES
    (1, 'Creative Mobile Technologies, LLC'),
    (2, 'Curb Mobility, LLC'),
    (6, 'Myle Technologies Inc'),
    (7, 'Helix');

-- ---------- dim_ratecode (RatecodeID in 1..6, 99) ---------------------
INSERT INTO dim_ratecode (ratecode_id, ratecode_name) VALUES
    (1, 'Standard rate'),
    (2, 'JFK'),
    (3, 'Newark'),
    (4, 'Nassau or Westchester'),
    (5, 'Negotiated fare'),
    (6, 'Group ride'),
    (99, 'Null/unknown');

-- ---------- dim_payment_type (payment_type in 0..6) -------------------

INSERT INTO dim_payment_type (payment_type_key, payment_type_name) VALUES
    (0, 'Flex Fare trip'),
    (1, 'Credit card'),
    (2, 'Cash'),
    (3, 'No charge'),
    (4, 'Dispute'),
    (5, 'Unknown'),
    (6, 'Voided trip');

-- ---------- dim_location (zones TLC 1..265) ---------------------------
-- MODIFIER AVEC LE BON CHEMIN ABSOLU là où taxi_zone_lookup.csv se situe
LOAD DATA LOCAL INFILE '/home/cytech/IdeaProjects/projet_big_data_cytech_26/data/taxi_zone_lookup.csv'
INTO TABLE dim_location
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\r\n'
IGNORE 1 LINES -- sauter la première ligne du CSV (headers)
(location_id, borough, zone_name, service_zone);

-- ---------- dim_date --------------------------------------------------
-- Alimentation : 2009-01-01 -> 2026-09-01
-- ~6500 jours = lignes
SET SESSION cte_max_recursion_depth = 7000;

INSERT INTO dim_date (
    date_key,
    full_date,
    year_num,
    quarter_num,
    month_num,
    month_name,
    day_of_month,
    day_of_week,
    day_name,
    is_weekend
)
WITH RECURSIVE d (dt) AS (
    SELECT DATE('2009-01-01')
    UNION ALL
    SELECT DATE_ADD(dt, INTERVAL 1 DAY)
    FROM d
    WHERE dt < DATE('2026-09-01')
)
SELECT
    CAST(DATE_FORMAT(dt, '%Y%m%d') AS UNSIGNED),
    dt,
    YEAR(dt),
    QUARTER(dt),
    MONTH(dt),
    MONTHNAME(dt),
    DAY(dt),
    WEEKDAY(dt) + 1,
    DAYNAME(dt),
    WEEKDAY(dt) >= 5
FROM d;

-- ---------- dim_time (granularité minute) -----------------------------
-- Génération des 1 440 minutes d'une journée
SET SESSION cte_max_recursion_depth = 2000;

INSERT INTO dim_time (time_key, hour_num, minute_num, time_label, day_period)
WITH RECURSIVE t (m) AS (
    SELECT 0
    UNION ALL
    SELECT m + 1 FROM t WHERE m < 1439
)
SELECT
    m,
    m DIV 60,
    m MOD 60,
    CONCAT(LPAD(m DIV 60, 2, '0'), ':', LPAD(m MOD 60, 2, '0')),
    CASE
        WHEN m DIV 60 < 6  THEN 'Night'
        WHEN m DIV 60 < 12 THEN 'Morning'
        WHEN m DIV 60 < 18 THEN 'Afternoon'
        ELSE 'Evening'
        END
FROM t;
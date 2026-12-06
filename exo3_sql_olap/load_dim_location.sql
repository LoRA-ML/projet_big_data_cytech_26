-- ---------- dim_location (zones TLC de 1 à 265) ---------------------------
SET GLOBAL local_infile = 1;

LOAD DATA LOCAL INFILE '$CSV_PATH'
INTO TABLE dim_location
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\r\n'
IGNORE 1 LINES -- sauter la première ligne du CSV (headers)
(location_id, borough, zone_name, service_zone);

SET GLOBAL local_infile = 0;
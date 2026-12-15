-- ---------- dim_location (zones TLC de 1 à 265) ---------------------------
SET GLOBAL local_infile = 1;

-- Fins de ligne : toujours '\n' ici.
-- init_db.sh charge une COPIE du CSV normalisée en LF (tr -d '\r'), donc ce
-- script fonctionne que taxi_zone_lookup.csv soit en CRLF (Windows) ou LF (Linux).
-- Ne PAS remettre '\r\n' : avec des champs entre guillemets, un '\r' après la
-- quote fermante fait dérailler le parseur (le '\n' n'est plus reconnu comme
-- fin de ligne).
LOAD DATA LOCAL INFILE '$CSV_PATH'
INTO TABLE dim_location
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 LINES -- sauter la première ligne du CSV (headers)
(location_id, borough, zone_name, service_zone);

SET GLOBAL local_infile = 0;
-- Nombre de courses et chiffre d'affaires par arrondissement de prise en charge,
-- avec une ligne TOTAL pour vérifier qu'aucune course ne se perd dans la jointure
SELECT
    IF(GROUPING(l.borough), 'TOTAL', l.borough) AS arrondissement_depart,
    COUNT(*)                                     AS nb_courses,
    ROUND(SUM(f.total_amount), 2)                AS chiffre_affaires,
    ROUND(AVG(f.total_amount), 2)                AS panier_moyen
FROM fact_trip f
         JOIN dim_location l ON f.pickup_location_id = l.location_id
GROUP BY l.borough WITH ROLLUP
ORDER BY GROUPING(l.borough), chiffre_affaires DESC;

-- Répartition des courses par jour de semaine et tranche horaire.
-- Août 2026 compte 5 samedis, dimanches et lundis contre 4 pour les autres jours :
-- la moyenne par jour corrige ce biais.
SELECT
    d.day_of_week,
    d.day_name,
    t.day_period,
    COUNT(*)                                           AS nb_courses,
    ROUND(COUNT(*) / COUNT(DISTINCT d.date_key), 0)    AS moyenne_par_jour
FROM fact_trip f
         JOIN dim_date d ON f.pickup_date_key = d.date_key
         JOIN dim_time t ON f.pickup_time_key = t.time_key
GROUP BY d.day_of_week, d.day_name, t.day_period
ORDER BY d.day_of_week, FIELD(t.day_period, 'Night', 'Morning', 'Afternoon', 'Evening');

-- Pourboire moyen et taux de pourboire par mode de paiement
SELECT
    p.payment_type_key,
    p.payment_type_name,
    COUNT(*)                                                         AS nb_courses,
    ROUND(AVG(f.tip_amount), 2)                                      AS pourboire_moyen,
    ROUND(100 * SUM(f.tip_amount) / NULLIF(SUM(f.fare_amount), 0), 1) AS taux_pourboire_pct
FROM fact_trip f
         JOIN dim_payment_type p ON f.payment_type_key = p.payment_type_key
GROUP BY p.payment_type_key, p.payment_type_name
ORDER BY nb_courses DESC;

-- Top 10 des trajets arrondissement de départ -> arrondissement d'arrivée.
-- dim_location est jointe deux fois (role-playing dimension).
SELECT
    pu.borough                       AS arrondissement_depart,
    dl.borough                       AS arrondissement_arrivee,
    COUNT(*)                         AS nb_courses,
    ROUND(AVG(f.trip_distance), 2)   AS distance_moyenne_miles,
    ROUND(AVG(f.total_amount), 2)    AS prix_moyen
FROM fact_trip f
         JOIN dim_location pu ON f.pickup_location_id  = pu.location_id
         JOIN dim_location dl ON f.dropoff_location_id = dl.location_id
GROUP BY pu.borough, dl.borough
ORDER BY nb_courses DESC
LIMIT 10;
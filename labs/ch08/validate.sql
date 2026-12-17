-- Migration validation by hand: the source (the public table, standing in for the old warehouse) against the copy.
-- Column aggregates plus a fingerprint of every row's key columns (an order-independent XOR of row hashes).
WITH src AS (SELECT * FROM `bigquery-public-data.london_bicycles.cycle_hire`),
     dst AS (SELECT * FROM `{project}.{core}.trips_history`)
SELECT 'source' AS side, COUNT(*) AS n, SUM(duration) AS sum_duration, MIN(start_date) AS first_start,
       MAX(start_date) AS last_start, COUNT(DISTINCT bike_id) AS bikes,
       BIT_XOR(FARM_FINGERPRINT(FORMAT('%d|%t|%d|%d|%d', rental_id, start_date, IFNULL(duration, -1),
                                        IFNULL(bike_id, -1), IFNULL(start_station_id, -1)))) AS fingerprint
FROM src
UNION ALL
SELECT 'copy', COUNT(*), SUM(duration), MIN(start_date), MAX(start_date), COUNT(DISTINCT bike_id),
       BIT_XOR(FARM_FINGERPRINT(FORMAT('%d|%t|%d|%d|%d', rental_id, start_date, IFNULL(duration, -1),
                                        IFNULL(bike_id, -1), IFNULL(start_station_id, -1))))
FROM dst
ORDER BY side DESC;

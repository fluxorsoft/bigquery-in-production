-- The star's fact: one row per trip, only keys and measures. 2022 from the real history, the source's station
-- ids translated to Northlight's dock ids through the key map (NULL when no dock matches).
CREATE OR REPLACE TABLE `{project}.{scratch}.fact_trips` (
  rental_id INT64, bike_id INT64, start_dock_id INT64, end_dock_id INT64, start_day DATE, start_hour INT64,
  start_date TIMESTAMP, duration_s INT64, source_start_id INT64,
  FOREIGN KEY (start_dock_id) REFERENCES `{project}.{scratch}.dim_dock`(dock_id) NOT ENFORCED,
  FOREIGN KEY (start_day) REFERENCES `{project}.{scratch}.dim_date`(day) NOT ENFORCED)
PARTITION BY start_day
CLUSTER BY start_dock_id
AS
SELECT h.rental_id, h.bike_id, ks.dock_id, ke.dock_id, DATE(h.start_date), EXTRACT(HOUR FROM h.start_date),
       h.start_date, h.duration, h.start_station_id
FROM `{project}.{core}.trips_history` AS h
LEFT JOIN `{project}.{scratch}.dock_key_map` AS ks ON ks.source_id = h.start_station_id
LEFT JOIN `{project}.{scratch}.dock_key_map` AS ke ON ke.source_id = h.end_station_id
WHERE h.start_date >= TIMESTAMP '2022-01-01' AND h.start_date < TIMESTAMP '2023-01-01'

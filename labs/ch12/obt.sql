-- One big table: the same trips with every attribute a report needs already joined in, distance included.
CREATE OR REPLACE TABLE `{project}.{scratch}.trips_obt`
PARTITION BY start_day
CLUSTER BY start_zone_id
AS
SELECT
  f.rental_id, f.bike_id, f.start_day, f.start_hour, f.start_date, f.duration_s,
  d.weekday, d.is_weekend, d.month,
  f.start_dock_id, s.dock_name AS start_dock_name, s.zone_id AS start_zone_id, sz.zone_name AS start_zone_name,
  f.end_dock_id, e.dock_name AS end_dock_name, e.zone_id AS end_zone_id, ez.zone_name AS end_zone_name,
  ROUND(ST_DISTANCE(s.location, e.location)) AS distance_m
FROM `{project}.{scratch}.fact_trips` AS f
JOIN `{project}.{scratch}.dim_date` AS d ON d.day = f.start_day
LEFT JOIN `{project}.{scratch}.dim_dock` AS s ON s.dock_id = f.start_dock_id
LEFT JOIN `{project}.{scratch}.dim_zone` AS sz ON sz.zone_id = s.zone_id
LEFT JOIN `{project}.{scratch}.dim_dock` AS e ON e.dock_id = f.end_dock_id
LEFT JOIN `{project}.{scratch}.dim_zone` AS ez ON ez.zone_id = e.zone_id

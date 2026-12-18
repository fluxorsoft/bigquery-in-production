-- The nested model: one row per start zone and day, its trips inside as an ARRAY of STRUCTs.
CREATE OR REPLACE TABLE `{project}.{scratch}.zone_days_nested`
PARTITION BY start_day
CLUSTER BY start_zone_id
AS
SELECT
  start_zone_id, ANY_VALUE(start_zone_name) AS start_zone_name, start_day, ANY_VALUE(weekday) AS weekday,
  COUNT(*) AS trip_count,
  ARRAY_AGG(STRUCT(rental_id, bike_id, start_hour, start_date, duration_s, start_dock_id, end_dock_id,
                   end_zone_id, distance_m) ORDER BY start_date) AS trips
FROM `{project}.{scratch}.trips_obt`
GROUP BY start_zone_id, start_day

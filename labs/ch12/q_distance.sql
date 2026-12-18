-- Trip length: median straight-line distance between start and end dock, weekday mornings 7 to 9, per start zone
-- (ST_DISTANCE on the docks' points, computed when the one big table was built), December 2022.
SELECT start_zone_name AS zone, COUNT(*) AS trips,
       APPROX_QUANTILES(distance_m, 2)[OFFSET(1)] AS median_m,
       ROUND(AVG(duration_s) / 60, 1) AS avg_minutes
FROM `{project}.{scratch}.trips_obt`
WHERE start_day BETWEEN '2022-12-01' AND '2022-12-31' AND NOT is_weekend AND start_hour BETWEEN 7 AND 9
  AND start_dock_id != end_dock_id AND start_zone_name IS NOT NULL
GROUP BY zone
ORDER BY trips DESC
LIMIT 5

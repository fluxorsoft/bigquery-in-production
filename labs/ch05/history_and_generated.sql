-- The real London history and Northlight's generated trips read together: same columns, so UNION ALL works.
WITH t AS (
  SELECT 'history' AS source, start_date, duration, start_station_id
  FROM `{project}.{core}.trips_history`
  WHERE start_date >= TIMESTAMP '2022-12-01' AND start_date < TIMESTAMP '2022-12-15'
  UNION ALL
  SELECT 'generated', start_date, duration, start_station_id
  FROM `{project}.{core}.trips`
)
SELECT source, MIN(DATE(start_date)) AS first_day, MAX(DATE(start_date)) AS last_day,
       COUNT(*) AS trips, COUNT(DISTINCT DATE(start_date)) AS days,
       COUNT(*) / COUNT(DISTINCT DATE(start_date)) AS per_day,
       APPROX_QUANTILES(duration, 2)[OFFSET(1)] AS median_s,
       COUNT(DISTINCT start_station_id) AS stations
FROM t
GROUP BY source
ORDER BY source DESC;

-- The same question on the one big table: no joins.
SELECT COALESCE(start_zone_name, 'no zone') AS zone, start_hour AS hour, COUNT(*) AS trips
FROM `{project}.{scratch}.trips_obt`
WHERE start_day BETWEEN '2022-12-01' AND '2022-12-31'
GROUP BY zone, hour
ORDER BY trips DESC
LIMIT 3

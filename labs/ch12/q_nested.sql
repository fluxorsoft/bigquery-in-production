-- The same question on the nested model: unnest the day's trips to get the hour.
SELECT COALESCE(n.start_zone_name, 'no zone') AS zone, t.start_hour AS hour, COUNT(*) AS trips
FROM `{project}.{scratch}.zone_days_nested` AS n, UNNEST(n.trips) AS t
WHERE n.start_day BETWEEN '2022-12-01' AND '2022-12-31'
GROUP BY zone, hour
ORDER BY trips DESC
LIMIT 3

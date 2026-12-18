-- One zone, one week: trips per hour in zone z-13 (Northlight Central), 7 to 13 June 2021.
SELECT EXTRACT(HOUR FROM start_date) AS hour, COUNT(*) AS trips, ROUND(AVG(duration) / 60, 1) AS avg_minutes
FROM `{project}.{scratch}.{name}`
WHERE start_date >= TIMESTAMP '2021-06-07' AND start_date < TIMESTAMP '2021-06-14'
  AND start_zone_id = 'z-13'
GROUP BY hour
ORDER BY trips DESC
LIMIT 3

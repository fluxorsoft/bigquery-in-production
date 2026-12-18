-- The same question asked of the materialized view itself: the view already holds the hourly sums and counts.
SELECT EXTRACT(HOUR FROM hour) AS hour_of_day,
       ROUND(SUM(sum_bikes) / SUM(readings), 2) AS avg_bikes,
       SUM(empty_readings) AS empty_readings
FROM `{project}.{scratch}.dock_hourly`
WHERE dock_id IN (191, 303, 307, 300, 213)
GROUP BY hour_of_day
ORDER BY empty_readings DESC
LIMIT 3

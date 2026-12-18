-- Average bikes per dock per hour of the day, central docks, from the base table: smart tuning may answer it
-- from the materialized view without being told to.
SELECT EXTRACT(HOUR FROM TIMESTAMP_TRUNC(ts, HOUR)) AS hour_of_day,
       ROUND(SUM(bikes_available) / COUNT(*), 2) AS avg_bikes,
       COUNTIF(bikes_available = 0) AS empty_readings
FROM `{project}.{scratch}.dock_status`
WHERE dock_id IN (191, 303, 307, 300, 213)
GROUP BY hour_of_day
ORDER BY empty_readings DESC
LIMIT 3

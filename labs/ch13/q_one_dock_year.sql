-- One dock, the whole year: trips per month from dock 191.
SELECT FORMAT_TIMESTAMP('%Y-%m', start_date) AS month, COUNT(*) AS trips
FROM `{project}.{scratch}.{name}`
WHERE start_station_id = 191
GROUP BY month
ORDER BY trips DESC
LIMIT 3

-- Rides per start station in June 2022: the busiest five. The same query on every table of the chapter.
SELECT start_station_id, COUNT(*) AS rides
FROM `{table}`
WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'
GROUP BY start_station_id
ORDER BY rides DESC
LIMIT 5

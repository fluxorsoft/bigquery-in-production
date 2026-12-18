-- The five busiest start docks of June 2022 with their zone and average ride, in classic SQL.
SELECT d.zone_id, h.start_station_id AS dock_id, COUNT(*) AS trips, ROUND(AVG(h.duration) / 60, 1) AS avg_minutes
FROM `{project}.{core}.trips_history` AS h
JOIN `{project}.{scratch}.dock_zone` AS d ON d.dock_id = h.start_station_id
WHERE h.start_date >= TIMESTAMP '2022-06-01' AND h.start_date < TIMESTAMP '2022-07-01'
GROUP BY d.zone_id, dock_id
HAVING COUNT(*) > 1000
ORDER BY trips DESC
LIMIT 5

-- The question to tune: the busiest dock-to-dock routes of 2021 with both docks' names and zones.
SELECT s.name AS from_dock, e.name AS to_dock, COUNT(*) AS trips, ROUND(AVG(h.duration) / 60, 1) AS avg_minutes
FROM `{project}.{core}.trips_history` AS h
JOIN `{project}.{core}.stations` AS s ON s.id = h.start_station_id
JOIN `{project}.{core}.stations` AS e ON e.id = h.end_station_id
WHERE h.start_date >= TIMESTAMP '2021-01-01' AND h.start_date < TIMESTAMP '2022-01-01'
  AND h.start_station_id != h.end_station_id
GROUP BY from_dock, to_dock
ORDER BY trips DESC
LIMIT 3

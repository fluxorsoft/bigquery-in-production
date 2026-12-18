-- One change: aggregate on the dock ids first, then look up the names of the few routes left.
WITH routes AS (
  SELECT start_station_id, end_station_id, COUNT(*) AS trips, ROUND(AVG(duration) / 60, 1) AS avg_minutes
  FROM `{project}.{core}.trips_history`
  WHERE start_date >= TIMESTAMP '2021-01-01' AND start_date < TIMESTAMP '2022-01-01'
    AND start_station_id != end_station_id
  GROUP BY start_station_id, end_station_id
  ORDER BY trips DESC
  LIMIT 3
)
SELECT s.name AS from_dock, e.name AS to_dock, r.trips, r.avg_minutes
FROM routes AS r
JOIN `{project}.{core}.stations` AS s ON s.id = r.start_station_id
JOIN `{project}.{core}.stations` AS e ON e.id = r.end_station_id
ORDER BY r.trips DESC

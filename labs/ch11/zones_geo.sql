-- Docks as points, zones as polygons: docks and area per zone, and each zone's busiest dock of June 2022.
WITH june AS (
  SELECT start_station_id AS dock_id, COUNT(*) AS rides
  FROM `{project}.{core}.trips_history`
  WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'
  GROUP BY dock_id
)
SELECT
  z.zone_id,
  z.name,
  ROUND(ST_AREA(z.boundary) / 1e6, 2) AS km2,
  COUNT(d.dock_id) AS docks,
  SUM(j.rides) AS rides_june_2022,
  ARRAY_AGG(STRUCT(d.name, j.rides) ORDER BY j.rides DESC LIMIT 1)[OFFSET(0)].name AS busiest_dock
FROM `{project}.{core}.zones` AS z
JOIN `{project}.{scratch}.docks` AS d ON ST_CONTAINS(z.boundary, d.location)
LEFT JOIN june AS j USING (dock_id)
GROUP BY z.zone_id, z.name, km2
ORDER BY rides_june_2022 DESC
LIMIT 5

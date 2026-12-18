-- The same answer from the nested table: each ride's points are already together, in order.
SELECT
  ride_id,
  ROUND(ST_LENGTH(ST_MAKELINE(ARRAY(SELECT ST_GEOGPOINT(p.lon, p.lat) FROM UNNEST(points) AS p ORDER BY p.ts)))
        / 1000, 2) AS km,
  (SELECT MIN(p.battery_pct) FROM UNNEST(points) AS p) AS lowest_battery
FROM `{project}.{scratch}.rides_nested`
ORDER BY km DESC, ride_id
LIMIT 3

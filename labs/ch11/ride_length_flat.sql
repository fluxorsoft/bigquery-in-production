-- Ride length and lowest battery per ride from the flat table: one row per GPS point, grouped back into rides.
SELECT
  ride_id,
  ROUND(ST_LENGTH(ST_MAKELINE(ARRAY_AGG(ST_GEOGPOINT(lon, lat) ORDER BY ts))) / 1000, 2) AS km,
  MIN(battery_pct) AS lowest_battery
FROM `{project}.{scratch}.positions_flat`
GROUP BY ride_id
ORDER BY km DESC, ride_id
LIMIT 3

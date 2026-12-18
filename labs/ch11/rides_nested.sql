-- One row per ride with its GPS points inside: an ARRAY of STRUCTs, in time order.
CREATE OR REPLACE TABLE `{project}.{scratch}.rides_nested`
CLUSTER BY vehicle_id
AS
SELECT
  ride_id,
  ANY_VALUE(vehicle_id) AS vehicle_id,
  ANY_VALUE(vehicle_type) AS vehicle_type,
  MIN(ts) AS started_at,
  MAX(ts) AS ended_at,
  ARRAY_AGG(STRUCT(ts, lat, lon, speed_kmh, battery_pct) ORDER BY ts) AS points
FROM `{project}.{scratch}.positions_flat`
GROUP BY ride_id

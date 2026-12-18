-- Trips per zone per hour from the real history, every hour present (zeros filled), 2022-05-02 to 2022-06-28.
-- Training: up to Sunday 2022-06-26 23:00. Held out: Monday 27 and Tuesday 28 June 2022 (48 hours).
-- (Not later: from mid-September 2022 the history uses new station ids that cycle_stations does not have.)
CREATE OR REPLACE TABLE `{project}.{scratch}.zone_hourly` AS
WITH zs AS (
  SELECT s.id AS station_id, z.zone_id
  FROM `{project}.{core}.stations` s
  JOIN `{project}.{core}.zones` z ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude))
),
counts AS (
  SELECT zs.zone_id, TIMESTAMP_TRUNC(t.start_date, HOUR) AS hour, COUNT(*) AS trips
  FROM `{project}.{core}.trips_history` t
  JOIN zs ON zs.station_id = t.start_station_id
  WHERE t.start_date >= TIMESTAMP '2022-05-02' AND t.start_date < TIMESTAMP '2022-06-29'
  GROUP BY 1, 2
),
grid AS (
  SELECT zone_id, hour
  FROM (SELECT DISTINCT zone_id FROM zs),
       UNNEST(GENERATE_TIMESTAMP_ARRAY(TIMESTAMP '2022-05-02', TIMESTAMP '2022-06-28 23:00:00', INTERVAL 1 HOUR)) AS hour
)
SELECT g.zone_id, g.hour, IFNULL(c.trips, 0) AS trips
FROM grid g
LEFT JOIN counts c USING (zone_id, hour)

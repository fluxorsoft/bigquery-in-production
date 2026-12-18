-- The source changed its keys: from 12 September 2022 the history numbers its stations differently (ids from 959
-- up to 3,000,061 that are not in the stations table). A key map gives every source id seen in 2022 the dock it
-- means: by name first (the names stayed), else by id while the old numbering was in use.
CREATE OR REPLACE TABLE `{project}.{scratch}.dock_key_map` AS
WITH seen AS (
  SELECT start_station_id AS source_id, start_station_name AS source_name, COUNT(*) AS trips
  FROM `{project}.{core}.trips_history`
  WHERE start_date >= TIMESTAMP '2022-01-01' AND start_date < TIMESTAMP '2023-01-01'
  GROUP BY 1, 2
  UNION ALL
  SELECT end_station_id, end_station_name, COUNT(*)
  FROM `{project}.{core}.trips_history`
  WHERE start_date >= TIMESTAMP '2022-01-01' AND start_date < TIMESTAMP '2023-01-01'
  GROUP BY 1, 2
),
matched AS (
  SELECT seen.source_id, seen.trips,
         COALESCE(by_name.id, IF(seen.source_id < 900, by_id.id, NULL)) AS dock_id,
         IF(by_name.id IS NOT NULL, 'name', IF(seen.source_id < 900 AND by_id.id IS NOT NULL, 'old id', NULL)) AS how
  FROM seen
  LEFT JOIN `{project}.{core}.stations` AS by_name ON by_name.name = seen.source_name
  LEFT JOIN `{project}.{core}.stations` AS by_id ON by_id.id = seen.source_id
)
SELECT source_id,
       ARRAY_AGG(STRUCT(dock_id, how) IGNORE NULLS ORDER BY IF(dock_id IS NULL, 0, trips) DESC LIMIT 1)[OFFSET(0)].*
FROM matched
GROUP BY source_id

-- Every active dock should fall in exactly one of the 30 zones.
WITH docks AS (
  SELECT id, ST_GEOGPOINT(longitude, latitude) AS point
  FROM `{project}.{core}.stations`
  WHERE removal_date IS NULL
),
hits AS (
  SELECT d.id, COUNT(z.zone_id) AS zones
  FROM docks AS d
  LEFT JOIN `{project}.{core}.zones` AS z ON ST_CONTAINS(z.boundary, d.point)
  GROUP BY d.id
),
per_zone AS (
  SELECT z.zone_id, COUNT(d.id) AS docks
  FROM `{project}.{core}.zones` AS z
  LEFT JOIN docks AS d ON ST_CONTAINS(z.boundary, d.point)
  GROUP BY z.zone_id
)
SELECT
  (SELECT COUNT(*) FROM hits) AS docks,
  (SELECT COUNTIF(zones = 1) FROM hits) AS in_one,
  (SELECT COUNTIF(zones = 0) FROM hits) AS in_none,
  (SELECT COUNTIF(zones > 1) FROM hits) AS in_two,
  (SELECT MIN(docks) FROM per_zone) AS min_docks,
  (SELECT MAX(docks) FROM per_zone) AS max_docks,
  (SELECT SUM(ST_AREA(boundary)) / 1e6 FROM `{project}.{core}.zones`) AS km2;

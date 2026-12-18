-- Reading each type back: STRUCT fields with a dot, JSON with a path, RANGE with its functions, GEOGRAPHY with ST_*.
SELECT
  dock_id,
  name,
  capacity.docks AS docks,                                   -- a STRUCT field
  JSON_VALUE(source_extra, '$.locked') AS locked,            -- a JSON path, as a STRING
  BOOL(source_extra.temporary) AS temporary,                 -- JSON field access, then a typed conversion
  RANGE_START(in_service) AS installed_on,
  RANGE_END(in_service) AS removed_on,                       -- NULL: still in service
  RANGE_CONTAINS(in_service, DATE '2022-06-15') AS open_june_2022,
  ROUND(ST_X(location), 5) AS lon,
  ROUND(ST_Y(location), 5) AS lat,
  ST_ASTEXT(location) AS wkt
FROM `{project}.{scratch}.docks`
WHERE dock_id IN (1, 14, 191)
ORDER BY dock_id

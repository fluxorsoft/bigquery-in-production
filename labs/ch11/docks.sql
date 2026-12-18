-- Northlight's docks as one table that uses most of BigQuery's types: the 800 London stations (public places, as
-- published), each a GEOGRAPHY point, its life as a RANGE<DATE>, its counts as a STRUCT, its zone, and the fields
-- that vary from source to source kept as JSON.
CREATE OR REPLACE TABLE `{project}.{scratch}.docks` (
  dock_id      INT64 NOT NULL OPTIONS (description = 'The station id as published'),
  name         STRING,
  zone_id      STRING,
  location     GEOGRAPHY,
  in_service   RANGE<DATE> OPTIONS (description = 'Installed to removed; an open end means still in service'),
  capacity     STRUCT<docks INT64, bikes INT64, empty INT64>,
  terminal     STRING,
  source_extra JSON,
  loaded_at    TIMESTAMP,
  PRIMARY KEY (dock_id) NOT ENFORCED
)
OPTIONS (description = 'Chapter 11: docks with GEOGRAPHY, RANGE, STRUCT and JSON')
AS
SELECT
  s.id AS dock_id,
  s.name,
  z.zone_id,
  ST_GEOGPOINT(s.longitude, s.latitude) AS location,
  RANGE(s.install_date, s.removal_date) AS in_service,
  STRUCT(s.docks_count AS docks, s.bikes_count AS bikes, s.nbEmptyDocks AS empty) AS capacity,
  s.terminal_name AS terminal,
  TO_JSON(STRUCT(s.installed, s.locked, s.temporary)) AS source_extra,
  CURRENT_TIMESTAMP() AS loaded_at
FROM `{project}.{core}.stations` AS s
LEFT JOIN `{project}.{core}.zones` AS z
  ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude))

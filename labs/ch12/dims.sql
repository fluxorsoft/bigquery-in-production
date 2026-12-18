-- The star's dimensions. dim_dock: every London station as a Northlight dock, with its zone and location.
CREATE OR REPLACE TABLE `{project}.{scratch}.dim_dock` (
  dock_id INT64 NOT NULL, dock_name STRING, zone_id STRING, location GEOGRAPHY, docks INT64,
  PRIMARY KEY (dock_id) NOT ENFORCED)
AS
SELECT s.id, s.name, z.zone_id, ST_GEOGPOINT(s.longitude, s.latitude), s.docks_count
FROM `{project}.{core}.stations` AS s
LEFT JOIN `{project}.{core}.zones` AS z ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude));

CREATE OR REPLACE TABLE `{project}.{scratch}.dim_zone` (
  zone_id STRING NOT NULL, zone_name STRING, boundary GEOGRAPHY, PRIMARY KEY (zone_id) NOT ENFORCED)
AS SELECT zone_id, name, boundary FROM `{project}.{core}.zones`;

-- dim_date: one row per day of 2022, made with GENERATE_DATE_ARRAY (no source table needed)
CREATE OR REPLACE TABLE `{project}.{scratch}.dim_date` (
  day DATE NOT NULL, weekday STRING, is_weekend BOOL, month INT64, quarter INT64,
  PRIMARY KEY (day) NOT ENFORCED)
AS
SELECT d, FORMAT_DATE('%A', d), EXTRACT(DAYOFWEEK FROM d) IN (1, 7), EXTRACT(MONTH FROM d), EXTRACT(QUARTER FROM d)
FROM UNNEST(GENERATE_DATE_ARRAY('2022-01-01', '2022-12-31')) AS d;

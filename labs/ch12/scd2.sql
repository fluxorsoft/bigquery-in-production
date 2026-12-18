-- Slowly changing dimension, type 2: a dock that moves or changes size keeps its old row (closed) and gets a new
-- one. The changes arrive as a small table; one MERGE closes the old versions, one INSERT adds the new ones.
CREATE OR REPLACE TABLE `{project}.{scratch}.dim_dock_scd2` AS
SELECT dock_id, dock_name, zone_id, location, docks,
       DATE '2010-01-01' AS valid_from, DATE '9999-12-31' AS valid_to, TRUE AS is_current
FROM `{project}.{scratch}.dim_dock`;

-- Invented changes for the lab: dock 14 grows from 45 to 60 docking points; dock 191 moves 150 m east.
CREATE OR REPLACE TEMP TABLE changes AS
SELECT dock_id, dock_name, zone_id,
       IF(dock_id = 191, ST_GEOGPOINT(ST_X(location) + 0.00216, ST_Y(location)), location) AS location,
       IF(dock_id = 14, 60, docks) AS docks, DATE '2022-07-01' AS changed_on
FROM `{project}.{scratch}.dim_dock` WHERE dock_id IN (14, 191);

MERGE `{project}.{scratch}.dim_dock_scd2` AS t
USING changes AS c
ON t.dock_id = c.dock_id AND t.is_current
WHEN MATCHED THEN UPDATE SET valid_to = DATE_SUB(c.changed_on, INTERVAL 1 DAY), is_current = FALSE;

INSERT INTO `{project}.{scratch}.dim_dock_scd2`
SELECT dock_id, dock_name, zone_id, location, docks, changed_on, DATE '9999-12-31', TRUE FROM changes;

-- Each dock's zone, worked out once (800 rows) so the trips join on an id, not on ST_CONTAINS per trip.
CREATE OR REPLACE TABLE `{project}.{scratch}.dock_zone` AS
SELECT s.id AS dock_id, z.zone_id
FROM `{project}.{core}.stations` AS s
JOIN `{project}.{core}.zones` AS z ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude))

-- Chapter 27: a three-step CTAS chain, so the lineage graph has something to show.
-- June 2022 from the real history -> trips per station per day -> the ten busiest stations.
CREATE OR REPLACE TABLE `{project}.{scratch}.ch27_trips_2022_06` AS
SELECT rental_id, bike_id, start_date, end_date, start_station_id, end_station_id, duration
FROM `{project}.{core}.trips_history`
WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01';

CREATE OR REPLACE TABLE `{project}.{scratch}.ch27_station_day` AS
SELECT start_station_id AS dock_id, DATE(start_date) AS day, COUNT(*) AS trips, SUM(duration) AS ride_seconds
FROM `{project}.{scratch}.ch27_trips_2022_06`
GROUP BY dock_id, day;

CREATE OR REPLACE TABLE `{project}.{scratch}.ch27_busiest_docks` AS
SELECT d.dock_id, s.name, SUM(d.trips) AS trips
FROM `{project}.{scratch}.ch27_station_day` AS d
JOIN `{project}.{core}.stations` AS s ON s.id = d.dock_id
GROUP BY d.dock_id, s.name
ORDER BY trips DESC
LIMIT 10;

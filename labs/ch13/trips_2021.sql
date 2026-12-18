-- 2021 from the real history with each trip's start zone, three times: no layout, partitioned by day, and
-- partitioned by day and clustered by start zone and dock (the lab fills in the layout line below).
CREATE OR REPLACE TABLE `{project}.{scratch}.{name}`
{layout}
AS
SELECT h.rental_id, h.bike_id, h.duration, h.start_date, h.end_date, h.start_station_id, h.end_station_id,
       COALESCE(z.zone_id, 'none') AS start_zone_id
FROM `{project}.{core}.trips_history` AS h
LEFT JOIN `{project}.{scratch}.dock_zone` AS z ON z.dock_id = h.start_station_id
WHERE h.start_date >= TIMESTAMP '2021-01-01' AND h.start_date < TIMESTAMP '2022-01-01'

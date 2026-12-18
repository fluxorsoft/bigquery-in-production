-- The same question in pipe syntax: each step reads top to bottom, in the order it runs.
FROM `{project}.{core}.trips_history` AS h
|> WHERE h.start_date >= TIMESTAMP '2022-06-01' AND h.start_date < TIMESTAMP '2022-07-01'
|> JOIN `{project}.{scratch}.dock_zone` AS d ON d.dock_id = h.start_station_id
|> AGGREGATE COUNT(*) AS trips, ROUND(AVG(h.duration) / 60, 1) AS avg_minutes
   GROUP BY d.zone_id, h.start_station_id AS dock_id
|> WHERE trips > 1000
|> ORDER BY trips DESC
|> LIMIT 5

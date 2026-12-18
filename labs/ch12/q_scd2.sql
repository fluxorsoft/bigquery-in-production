-- Each trip joined to the version of its dock that was valid on the day: dock 14's size in June and in July.
SELECT f.start_dock_id AS dock_id, FORMAT_DATE('%Y-%m', f.start_day) AS month, d.docks AS docking_points,
       COUNT(*) AS trips, ROUND(COUNT(*) / d.docks / 30, 1) AS trips_per_point_per_day
FROM `{project}.{scratch}.fact_trips` AS f
JOIN `{project}.{scratch}.dim_dock_scd2` AS d
  ON d.dock_id = f.start_dock_id AND f.start_day BETWEEN d.valid_from AND d.valid_to
WHERE f.start_dock_id = 14 AND f.start_day BETWEEN '2022-06-01' AND '2022-07-30'
GROUP BY dock_id, month, docking_points
ORDER BY month

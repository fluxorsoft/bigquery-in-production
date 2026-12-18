-- Trips per start zone per hour, December 2022: the star (fact joined to its dimensions).
SELECT COALESCE(z.zone_name, 'no zone') AS zone, f.start_hour AS hour, COUNT(*) AS trips
FROM `{project}.{scratch}.fact_trips` AS f
LEFT JOIN `{project}.{scratch}.dim_dock` AS d ON d.dock_id = f.start_dock_id
LEFT JOIN `{project}.{scratch}.dim_zone` AS z ON z.zone_id = d.zone_id
WHERE f.start_day BETWEEN '2022-12-01' AND '2022-12-31'
GROUP BY zone, hour
ORDER BY trips DESC
LIMIT 3

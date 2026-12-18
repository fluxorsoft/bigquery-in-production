-- Each bike's last trip of June 2022 with QUALIFY (no subquery needed), the three bikes that ended last.
SELECT bike_id, end_date, end_station_id
FROM `{project}.{core}.trips_history`
WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'
QUALIFY ROW_NUMBER() OVER (PARTITION BY bike_id ORDER BY end_date DESC) = 1
ORDER BY end_date DESC, bike_id
LIMIT 3

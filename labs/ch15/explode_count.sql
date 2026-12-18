-- A self-join on the dock alone (1 to 7 June 2022) that only counts: every trip meets every other trip from its
-- dock, but BigQuery may see that only the count is needed.
SELECT COUNT(*) AS pairs
FROM `{project}.{core}.trips_history` AS a
JOIN `{project}.{core}.trips_history` AS b
  ON a.start_station_id = b.start_station_id
WHERE a.start_date >= TIMESTAMP '2022-06-01' AND a.start_date < TIMESTAMP '2022-06-08'
  AND b.start_date >= TIMESTAMP '2022-06-01' AND b.start_date < TIMESTAMP '2022-06-08'

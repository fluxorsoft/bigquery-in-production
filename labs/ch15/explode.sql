-- A join that explodes: every pair of trips that started at the same dock in the same week (1 to 7 June 2022),
-- and the widest gap between two starts at one dock. Each pair is built, because each pair's gap is needed.
SELECT COUNT(*) AS pairs, MAX(TIMESTAMP_DIFF(b.start_date, a.start_date, SECOND)) AS widest_gap_s
FROM `{project}.{core}.trips_history` AS a
JOIN `{project}.{core}.trips_history` AS b
  ON a.start_station_id = b.start_station_id
WHERE a.start_date >= TIMESTAMP '2022-06-01' AND a.start_date < TIMESTAMP '2022-06-08'
  AND b.start_date >= TIMESTAMP '2022-06-01' AND b.start_date < TIMESTAMP '2022-06-08'

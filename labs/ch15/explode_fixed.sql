-- The same two numbers without building the pairs: per dock, count, first and last start; then combine.
SELECT SUM(n * n) AS pairs, MAX(TIMESTAMP_DIFF(last_start, first_start, SECOND)) AS widest_gap_s
FROM (
  SELECT start_station_id, COUNT(*) AS n, MIN(start_date) AS first_start, MAX(start_date) AS last_start
  FROM `{project}.{core}.trips_history`
  WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-06-08'
  GROUP BY start_station_id
)

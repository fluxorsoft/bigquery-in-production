-- A bike's previous trip (LAG over each bike's trips in time order): did it start where it last ended? When it did
-- not, something moved it between rides (a van, a repair, or a gap in the data). June 2022.
WITH ordered AS (
  SELECT bike_id, start_date, start_station_id, end_station_id,
         LAG(end_station_id) OVER (PARTITION BY bike_id ORDER BY start_date) AS previous_end,
         LAG(end_date) OVER (PARTITION BY bike_id ORDER BY start_date) AS previous_end_at
  FROM `{project}.{core}.trips_history`
  WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'
)
SELECT COUNT(*) AS trips_with_a_previous,
       COUNTIF(start_station_id != previous_end) AS moved_between_rides,
       ROUND(100 * COUNTIF(start_station_id != previous_end) / COUNT(*), 1) AS pct_moved,
       ROUND(APPROX_QUANTILES(TIMESTAMP_DIFF(start_date, previous_end_at, MINUTE), 2)[OFFSET(1)]) AS median_idle_minutes
FROM ordered
WHERE previous_end IS NOT NULL

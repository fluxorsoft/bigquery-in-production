-- A SQL UDF, a table-valued function and a stored procedure in the scratch dataset.
CREATE OR REPLACE FUNCTION `{project}.{scratch}.fare_pence`(seconds INT64, is_member BOOL)
RETURNS INT64
AS (IF(is_member, 0, 165) * CAST(CEIL(seconds / 1800) AS INT64))
OPTIONS (description = 'Invented classic-bike fare: 165 pence a started 30 minutes, members ride free');

CREATE OR REPLACE TABLE FUNCTION `{project}.{scratch}.trips_from_dock`(dock INT64, from_day DATE, to_day DATE)
AS
SELECT rental_id, bike_id, start_date, end_station_id, duration
FROM `{project}.{core}.trips_history`
WHERE start_station_id = dock
  AND start_date >= TIMESTAMP(from_day) AND start_date < TIMESTAMP(DATE_ADD(to_day, INTERVAL 1 DAY));

CREATE OR REPLACE TABLE `{project}.{scratch}.daily_dock_counts` (
  day DATE, dock_id INT64, trips INT64, updated_at TIMESTAMP)
PARTITION BY day;

-- A procedure that (re)builds one day's counts with MERGE: safe to run twice.
CREATE OR REPLACE PROCEDURE `{project}.{scratch}.refresh_day`(run_day DATE, OUT changed INT64)
BEGIN
  MERGE `{project}.{scratch}.daily_dock_counts` AS t
  USING (
    SELECT DATE(start_date) AS day, start_station_id AS dock_id, COUNT(*) AS trips
    FROM `{project}.{core}.trips_history`
    WHERE start_date >= TIMESTAMP(run_day) AND start_date < TIMESTAMP(DATE_ADD(run_day, INTERVAL 1 DAY))
    GROUP BY day, dock_id
  ) AS s
  ON t.day = s.day AND t.dock_id = s.dock_id
  WHEN MATCHED AND t.trips != s.trips THEN UPDATE SET trips = s.trips, updated_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED BY TARGET THEN INSERT (day, dock_id, trips, updated_at)
    VALUES (s.day, s.dock_id, s.trips, CURRENT_TIMESTAMP())
  WHEN NOT MATCHED BY SOURCE AND t.day = run_day THEN DELETE;
  SET changed = @@row_count;
END;

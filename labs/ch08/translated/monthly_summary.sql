-- Translation time: 2026-12-17T23:32:37.759406Z
-- Translation job ID: 8fb4c624-f41d-4512-b0e3-71272c1a5b5a
-- Source: gs://your-project-id-northlight-raw/migration/ch08/1797550352/input/monthly_summary.sql
-- Translated from: Teradata
-- Translated to: BigQuery

/* Northlight's old warehouse (Teradata): a summary table rebuilt every month. */
CREATE TABLE `your-project-id`.northlight.trips_monthly
(
  trip_month DATE,
  start_station_id INT64,
  trips INT64,
  total_minutes NUMERIC(31, 2)
)
CLUSTER BY start_station_id;
INSERT INTO `your-project-id`.northlight.trips_monthly 
  SELECT
      date_trunc(CAST(/* expression of unknown or erroneous type */ trips_history.start_date as DATE), MONTH),
      trips_history.start_station_id AS start_station_id,
      count(*),
      CAST(ROUND(sum(trips_history.duration) / NUMERIC '60.00', 2, 'ROUND_HALF_EVEN') as NUMERIC)
    FROM
      `your-project-id`.northlight.trips_history
    WHERE extract(YEAR from CAST(trips_history.start_date as TIMESTAMP)) = 2022
    GROUP BY 1, 2
;

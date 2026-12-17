-- Translation time: 2026-12-17T23:32:37.759406Z
-- Translation job ID: 8fb4c624-f41d-4512-b0e3-71272c1a5b5a
-- Source: gs://your-project-id-northlight-raw/migration/ch08/1797550352/input/busiest_stations.sql
-- Translated from: Teradata
-- Translated to: BigQuery

/* Northlight's old warehouse (Teradata): the ten busiest start stations in June 2022. */
SELECT
    trips_history.start_station_id,
    trips_history.start_station_name,
    count(*) AS trips,
    coalesce(avg(trips_history.duration), 0.0) / 60 AS avg_minutes
  FROM
    `your-project-id`.northlight.trips_history
  WHERE CAST(/* expression of unknown or erroneous type */ trips_history.start_date as DATE) BETWEEN DATE '2022-06-01' AND DATE '2022-06-30'
  GROUP BY 1, 2
ORDER BY
  3 DESC
LIMIT 10;

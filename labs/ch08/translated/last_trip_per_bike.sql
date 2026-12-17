-- Translation time: 2026-12-17T23:32:37.759406Z
-- Translation job ID: 8fb4c624-f41d-4512-b0e3-71272c1a5b5a
-- Source: gs://your-project-id-northlight-raw/migration/ch08/1797550352/input/last_trip_per_bike.sql
-- Translated from: Teradata
-- Translated to: BigQuery

/* Northlight's old warehouse (Teradata): each bike's last trip in 2022, and how long ago its first was. */
SELECT
    trips_history.bike_id,
    concat(trips_history.start_station_name, ' -> ', trips_history.end_station_name) AS route,
    trips_history.start_date,
    date_diff(CAST(/* expression of unknown or erroneous type */ trips_history.start_date as DATE), DATE '2022-01-01', DAY) AS days_into_year,
    date_add(CAST(/* expression of unknown or erroneous type */ trips_history.start_date as DATE), interval 1 MONTH) AS service_due
  FROM
    `your-project-id`.northlight.trips_history
  WHERE trips_history.start_date >= TIMESTAMP '2022-01-01 00:00:00'
   AND trips_history.start_date < TIMESTAMP '2023-01-01 00:00:00'
   AND upper(trips_history.start_station_name) LIKE '%HYDE PARK%'
  QUALIFY row_number() OVER (PARTITION BY bike_id ORDER BY start_date DESC) = 1
;

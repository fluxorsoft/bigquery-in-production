/* Northlight's old warehouse (Teradata): each bike's last trip in 2022, and how long ago its first was. */
SELECT
    bike_id,
    start_station_name || ' -> ' || end_station_name AS route,
    start_date,
    (CAST(start_date AS DATE) - DATE '2022-01-01') AS days_into_year,
    ADD_MONTHS(CAST(start_date AS DATE), 1) AS service_due
FROM northlight.trips_history
WHERE start_date >= TIMESTAMP '2022-01-01 00:00:00'
  AND start_date <  TIMESTAMP '2023-01-01 00:00:00'
  AND start_station_name (NOT CASESPECIFIC) LIKE '%hyde park%'
QUALIFY ROW_NUMBER() OVER (PARTITION BY bike_id ORDER BY start_date DESC) = 1;

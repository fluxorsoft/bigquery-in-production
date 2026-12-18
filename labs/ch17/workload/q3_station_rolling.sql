-- Trips per station per day, then a 28-day rolling average and the station's busiest day against it.
WITH daily AS (
  SELECT start_station_id AS station_id, DATE(start_date) AS day, COUNT(*) AS trips
  FROM `{project}.{core}.trips_history` GROUP BY 1, 2
), rolling AS (
  SELECT station_id, day, trips,
         AVG(trips) OVER (PARTITION BY station_id ORDER BY UNIX_DATE(day) RANGE BETWEEN 27 PRECEDING AND CURRENT ROW) AS avg28
  FROM daily
)
SELECT COUNT(*) AS station_days, COUNTIF(trips > 3 * avg28) AS spikes,
       ROUND(MAX(trips / avg28), 1) AS biggest_ratio
FROM rolling WHERE avg28 >= 5

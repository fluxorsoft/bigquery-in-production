-- The busiest station pairs per year, with duration percentiles and distinct bikes: big GROUP BY, COUNT DISTINCT.
WITH pairs AS (
  SELECT EXTRACT(YEAR FROM start_date) AS year, start_station_id, end_station_id, COUNT(*) AS trips,
         COUNT(DISTINCT bike_id) AS bikes, APPROX_QUANTILES(duration, 4)[OFFSET(2)] AS median_s
  FROM `{project}.{core}.trips_history`
  WHERE end_station_id IS NOT NULL AND start_station_id <> end_station_id
  GROUP BY year, start_station_id, end_station_id
)
SELECT * FROM pairs
QUALIFY ROW_NUMBER() OVER (PARTITION BY year ORDER BY trips DESC) <= 3
ORDER BY year, trips DESC

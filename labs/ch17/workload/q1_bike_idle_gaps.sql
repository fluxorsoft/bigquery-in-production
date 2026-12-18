-- Northlight's fleet question: how long does a bike stand idle between two trips, by year?
-- One window over every trip of every bike (83 million rows): a heavy shuffle by bike_id.
SELECT year, COUNT(*) AS gaps,
       APPROX_QUANTILES(idle_min, 100)[OFFSET(50)] AS median_idle_min,
       APPROX_QUANTILES(idle_min, 100)[OFFSET(90)] AS p90_idle_min
FROM (
  SELECT EXTRACT(YEAR FROM start_date) AS year,
         TIMESTAMP_DIFF(start_date, LAG(end_date) OVER (PARTITION BY bike_id ORDER BY start_date), MINUTE) AS idle_min
  FROM `{project}.{core}.trips_history`
)
WHERE idle_min BETWEEN 0 AND 60 * 24 * 30
GROUP BY year ORDER BY year

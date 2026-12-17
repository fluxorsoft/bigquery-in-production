/* Northlight's old warehouse (Teradata): the ten busiest start stations in June 2022. */
SEL TOP 10
    start_station_id,
    start_station_name,
    COUNT(*) AS trips,
    ZEROIFNULL(AVG(duration)) / 60 AS avg_minutes
FROM northlight.trips_history
WHERE CAST(start_date AS DATE) BETWEEN DATE '2022-06-01' AND DATE '2022-06-30'
GROUP BY 1, 2
ORDER BY 3 DESC;

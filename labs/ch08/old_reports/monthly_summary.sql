/* Northlight's old warehouse (Teradata): a summary table rebuilt every month. */
CREATE MULTISET TABLE northlight.trips_monthly ,NO FALLBACK
(
    trip_month DATE FORMAT 'YYYY-MM-DD',
    start_station_id INTEGER,
    trips INTEGER,
    total_minutes DECIMAL(18,2)
)
PRIMARY INDEX (start_station_id);

INSERT INTO northlight.trips_monthly
SEL
    TRUNC(CAST(start_date AS DATE), 'MM'),
    start_station_id,
    COUNT(*),
    SUM(duration) / 60.00
FROM northlight.trips_history
WHERE EXTRACT(YEAR FROM start_date) = 2022
GROUP BY 1, 2;

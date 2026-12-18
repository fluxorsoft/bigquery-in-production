-- Hourly dock availability, kept up to date by BigQuery: an incremental materialized view over the readings.
CREATE MATERIALIZED VIEW `{project}.{scratch}.dock_hourly`
PARTITION BY DATE(hour)
CLUSTER BY dock_id
OPTIONS (enable_refresh = TRUE, refresh_interval_minutes = 30)
AS
SELECT dock_id, TIMESTAMP_TRUNC(ts, HOUR) AS hour,
       COUNT(*) AS readings, SUM(bikes_available) AS sum_bikes, MIN(bikes_available) AS min_bikes,
       COUNTIF(bikes_available = 0) AS empty_readings
FROM `{project}.{scratch}.dock_status`
GROUP BY dock_id, hour

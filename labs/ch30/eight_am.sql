-- "Which zones need bikes at 8 tomorrow morning?": the five busiest zones at 8 am on Monday 27 June 2022.
SELECT a.zone_id, a.trips AS actual, r.forecast_value AS arima, t.forecast_value AS timesfm
FROM `{project}.{scratch}.zone_hourly` a
JOIN `{project}.{scratch}.forecast_arima` r USING (zone_id, hour)
JOIN `{project}.{scratch}.forecast_timesfm` t USING (zone_id, hour)
WHERE a.hour = TIMESTAMP '2022-06-27 08:00:00'
ORDER BY a.trips DESC
LIMIT 5

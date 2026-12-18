-- The next 48 hours for every zone, with a 90% prediction interval.
CREATE OR REPLACE TABLE `{project}.{scratch}.forecast_arima` AS
SELECT zone_id, forecast_timestamp AS hour, forecast_value,
       prediction_interval_lower_bound AS lower_bound, prediction_interval_upper_bound AS upper_bound
FROM ML.FORECAST(MODEL `{project}.{scratch}.arima_zone_hourly`, STRUCT(48 AS horizon, 0.9 AS confidence_level))

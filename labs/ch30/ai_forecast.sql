-- The same 48 hours with the built-in TimesFM model: no CREATE MODEL, the history goes straight in.
CREATE OR REPLACE TABLE `{project}.{scratch}.forecast_timesfm` AS
SELECT zone_id, forecast_timestamp AS hour, forecast_value,
       prediction_interval_lower_bound AS lower_bound, prediction_interval_upper_bound AS upper_bound
FROM AI.FORECAST(
  (SELECT zone_id, hour, trips FROM `{project}.{scratch}.zone_hourly` WHERE hour < TIMESTAMP '2022-06-27'),
  data_col => 'trips',
  timestamp_col => 'hour',
  id_cols => ['zone_id'],
  horizon => 48,
  confidence_level => 0.9)

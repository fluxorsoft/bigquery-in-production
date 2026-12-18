-- One ARIMA_PLUS model per zone (30 time series), trained on eight weeks of hours up to Sunday 2022-06-26.
CREATE OR REPLACE MODEL `{project}.{scratch}.arima_zone_hourly`
OPTIONS (
  model_type = 'ARIMA_PLUS',
  time_series_timestamp_col = 'hour',
  time_series_data_col = 'trips',
  time_series_id_col = 'zone_id',
  data_frequency = 'HOURLY',
  horizon = 48,
  holiday_region = 'GB',
  auto_arima = TRUE
) AS
SELECT zone_id, hour, trips
FROM `{project}.{scratch}.zone_hourly`
WHERE hour < TIMESTAMP '2022-06-27'

-- Both forecasts against the 48 real hours (Monday 27 and Tuesday 28 June 2022), all 30 zones.
WITH actual AS (
  SELECT zone_id, hour, trips FROM `{project}.{scratch}.zone_hourly` WHERE hour >= TIMESTAMP '2022-06-27'
),
f AS (
  SELECT 'ARIMA_PLUS' AS method, zone_id, hour, forecast_value, lower_bound, upper_bound
  FROM `{project}.{scratch}.forecast_arima`
  UNION ALL
  SELECT 'TimesFM', zone_id, hour, forecast_value, lower_bound, upper_bound
  FROM `{project}.{scratch}.forecast_timesfm`
)
SELECT method,
       AVG(ABS(f.forecast_value - a.trips)) AS mae,
       SQRT(AVG(POW(f.forecast_value - a.trips, 2))) AS rmse,
       AVG(IF(a.trips BETWEEN f.lower_bound AND f.upper_bound, 1, 0)) AS coverage,
       SUM(f.forecast_value) AS forecast_total,
       SUM(a.trips) AS actual_total
FROM f
JOIN actual a USING (zone_id, hour)
GROUP BY method
ORDER BY method

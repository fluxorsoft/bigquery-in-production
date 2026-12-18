-- The 48 real hours checked against the eight weeks before them with TimesFM: which zone-hours were unusual?
SELECT *
FROM AI.DETECT_ANOMALIES(
  (SELECT zone_id, hour, trips FROM `{project}.{scratch}.zone_hourly` WHERE hour < TIMESTAMP '2022-06-27'),
  (SELECT zone_id, hour, trips FROM `{project}.{scratch}.zone_hourly` WHERE hour >= TIMESTAMP '2022-06-27'),
  data_col => 'trips',
  timestamp_col => 'hour',
  id_cols => ['zone_id'],
  anomaly_prob_threshold => 0.95)

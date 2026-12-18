{{ config(
    partition_by={'field': 'day', 'data_type': 'date'},
    cluster_by=['vehicle_type']
) }}

SELECT
  bike_id,
  vehicle_type,
  DATE(start_at) AS day,
  COUNT(*) AS trips,
  CAST(ROUND(SUM(duration_s) / 60) AS INT64) AS minutes_ridden,
  ROUND(LEAST(SUM(duration_s) / 86400, 1), 4) AS utilisation
FROM {{ ref('stg_trips') }}
WHERE DATE(start_at) <= DATE '{{ var("until_day") }}'
GROUP BY bike_id, vehicle_type, day

{{ config(
    materialized='incremental',
    unique_key=['zone_id', 'hour'],
    incremental_strategy='merge',
    partition_by={'field': 'hour', 'data_type': 'timestamp', 'granularity': 'day'},
    cluster_by=['zone_id']
) }}

SELECT
  start_zone AS zone_id,
  TIMESTAMP_TRUNC(start_at, HOUR) AS hour,
  COUNT(*) AS trips,
  COUNTIF(is_member) AS member_trips,
  CAST(ROUND(AVG(duration_s)) AS INT64) AS avg_duration_s,
  SUM(price_pence) AS revenue_pence
FROM {{ ref('stg_trips') }}
WHERE DATE(start_at) <= DATE '{{ var("until_day") }}'
{% if is_incremental() %}
  AND start_at >= (SELECT TIMESTAMP_ADD(MAX(hour), INTERVAL 1 HOUR) FROM {{ this }})
{% endif %}
GROUP BY zone_id, hour

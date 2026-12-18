{{ config(
    partition_by={'field': 'day', 'data_type': 'date'},
    cluster_by=['zone_id']
) }}

WITH moves AS (
  SELECT start_dock AS dock_id, DATE(start_at) AS day, -1 AS ridden, 0 AS van FROM {{ ref('stg_trips') }}
  UNION ALL
  SELECT end_dock, DATE(end_at), 1, 0 FROM {{ ref('stg_trips') }}
  UNION ALL
  SELECT from_dock, DATE(started_at), 0, -bikes_moved FROM {{ source('northlight_landing', 'rebalancing_jobs') }}
  UNION ALL
  SELECT to_dock, DATE(started_at), 0, bikes_moved FROM {{ source('northlight_landing', 'rebalancing_jobs') }}
)
SELECT
  m.dock_id,
  d.zone_id,
  m.day,
  COUNTIF(m.ridden = -1) AS departures,
  COUNTIF(m.ridden = 1) AS arrivals,
  SUM(m.van) AS van_net,
  SUM(m.ridden) + SUM(m.van) AS net
FROM moves AS m
JOIN {{ ref('stg_docks') }} AS d USING (dock_id)
WHERE m.day <= DATE '{{ var("until_day") }}'
GROUP BY m.dock_id, d.zone_id, m.day

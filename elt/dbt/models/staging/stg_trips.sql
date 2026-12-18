SELECT
  t.rental_id,
  t.bike_id,
  t.vehicle_type,
  t.is_member,
  t.start_date AS start_at,
  t.end_date AS end_at,
  t.duration AS duration_s,
  t.price_pence,
  t.start_station_id AS start_dock,
  t.end_station_id AS end_dock,
  a.zone_id AS start_zone,
  b.zone_id AS end_zone
FROM {{ source('northlight', 'trips') }} AS t
LEFT JOIN {{ ref('stg_docks') }} AS a ON a.dock_id = t.start_station_id
LEFT JOIN {{ ref('stg_docks') }} AS b ON b.dock_id = t.end_station_id

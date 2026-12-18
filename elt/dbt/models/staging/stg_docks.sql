{{ config(materialized='table') }}

SELECT s.id AS dock_id, s.name AS dock_name, s.docks_count, z.zone_id
FROM {{ source('northlight', 'stations') }} AS s
JOIN {{ source('northlight', 'zones') }} AS z
  ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude))

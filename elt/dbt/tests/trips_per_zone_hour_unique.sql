-- One row per zone and hour (Dataform: assertions.uniqueKey on the same table)
SELECT zone_id, hour, COUNT(*) AS n
FROM {{ ref('trips_per_zone_hour') }}
GROUP BY zone_id, hour
HAVING COUNT(*) > 1

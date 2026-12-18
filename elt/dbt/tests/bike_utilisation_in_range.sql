-- Utilisation is a share of the day (Dataform: assertions.rowConditions on the same table)
SELECT * FROM {{ ref('bike_utilisation') }} WHERE NOT (utilisation BETWEEN 0 AND 1)

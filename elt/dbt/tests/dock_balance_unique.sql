-- One row per dock and day (Dataform: assertions.uniqueKey on the same table)
SELECT dock_id, day, COUNT(*) AS n FROM {{ ref('dock_balance') }} GROUP BY dock_id, day HAVING COUNT(*) > 1

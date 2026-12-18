-- Each trip priced at the fare valid on its day: RANGE_CONTAINS picks the right row.
SELECT FORMAT_DATE('%Y-%m', f.start_day) AS month, r.pence_per_30_min, COUNT(*) AS trips,
       SUM(r.pence_per_30_min * CAST(CEIL(f.duration_s / 1800) AS INT64)) / 100 AS gbp_if_all_paid
FROM `{project}.{scratch}.fact_trips` AS f
JOIN `{project}.{scratch}.fares` AS r ON RANGE_CONTAINS(r.valid, f.start_day)
WHERE f.start_day BETWEEN '2022-08-01' AND '2022-09-30'
GROUP BY month, r.pence_per_30_min
ORDER BY month

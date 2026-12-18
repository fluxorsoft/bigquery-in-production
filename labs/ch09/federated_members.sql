-- Trips in December 2026 by membership plan: BigQuery's trips joined with the operational PostgreSQL's
-- memberships, read live through EXTERNAL_QUERY (the inner query runs in PostgreSQL).
SELECT m.plan, COUNT(*) AS trips, ROUND(AVG(t.duration) / 60, 1) AS avg_minutes
FROM `{project}.{core}.trips` AS t
JOIN EXTERNAL_QUERY('{project}.eu.{conn}',
  '''SELECT rider_id, plan FROM memberships WHERE status = 'active' ''') AS m
  USING (rider_id)
WHERE t.start_date >= TIMESTAMP '2026-12-01'
GROUP BY m.plan
ORDER BY trips DESC

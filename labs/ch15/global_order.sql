-- A window with no PARTITION BY: every row of 2022 numbered in one order. One worker must see all of them.
SELECT MAX(n) AS rows_numbered
FROM (
  SELECT ROW_NUMBER() OVER (ORDER BY start_date, rental_id) AS n
  FROM `{project}.{core}.trips_history`
  WHERE start_date >= TIMESTAMP '2022-01-01' AND start_date < TIMESTAMP '2023-01-01'
)

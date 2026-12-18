-- Skew on purpose: number each dock's trips in time order, but every trip from Hyde Park Corner (dock 191) and its
-- neighbours goes to one window partition, as if one busy zone held all of them. June to August 2021.
SELECT MAX(n) AS longest_partition
FROM (
  SELECT ROW_NUMBER() OVER (PARTITION BY {key} ORDER BY start_date) AS n
  FROM `{project}.{core}.trips_history`
  WHERE start_date >= TIMESTAMP '2021-06-01' AND start_date < TIMESTAMP '2021-09-01'
)

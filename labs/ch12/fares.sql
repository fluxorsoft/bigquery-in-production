-- Fares that change: each fare valid for a RANGE<DATE>. The fares are invented for the lab (the public history
-- has no prices): a classic bike costs 165 pence a 30 minutes until 31 August 2022, then 175.
CREATE OR REPLACE TABLE `{project}.{scratch}.fares` AS
SELECT * FROM UNNEST([
  STRUCT('classic' AS product, 165 AS pence_per_30_min, RANGE(DATE '2022-01-01', DATE '2022-09-01') AS valid),
  STRUCT('classic', 175, RANGE(DATE '2022-09-01', NULL))
]);

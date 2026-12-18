-- Northlight's app logs, generated in SQL (no table read; GENERATE_ARRAY stops at about a million elements, so
-- two arrays are crossed): 2 million lines, each with a request id, a rider id
-- (pseudonymous, r-000000 to r-011999), an endpoint, a status and a message.
CREATE OR REPLACE TABLE `{project}.{scratch}.app_logs` AS
SELECT
  TIMESTAMP_ADD(TIMESTAMP '2026-12-14', INTERVAL CAST(n * 0.4 AS INT64) SECOND) AS ts,
  FORMAT('req-%08d', n) AS request_id,
  FORMAT('r-%06d', MOD(n * 7919, 12000)) AS rider_id,
  ['unlock', 'lock', 'pay', 'login', 'map', 'report'][OFFSET(MOD(n, 6))] AS endpoint,
  IF(MOD(n, 97) = 0, 500, IF(MOD(n, 13) = 0, 404, 200)) AS status,
  FORMAT('%s dock d-%04d bike %d %s', ['unlock', 'lock', 'pay', 'login', 'map', 'report'][OFFSET(MOD(n, 6))],
         MOD(n, 800), 300001 + MOD(n * 31, 6000),
         IF(MOD(n, 97) = 0, 'error: payment partner timeout', 'ok')) AS message
FROM UNNEST(GENERATE_ARRAY(0, 1999)) AS a, UNNEST(GENERATE_ARRAY(1, 1000)) AS b, UNNEST([a * 1000 + b]) AS n

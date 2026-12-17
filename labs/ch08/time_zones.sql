-- The trap of time zones on the real history: the same trips counted by UTC date and by London date.
-- The public data stores start_date as a TIMESTAMP; London is UTC+1 in summer (BST), UTC+0 in winter.
SELECT day,
       COUNTIF(DATE(start_date) = day) AS by_utc_date,
       COUNTIF(DATE(start_date, 'Europe/London') = day) AS by_london_date
FROM `{project}.{core}.trips_history`,
     UNNEST([DATE '2022-06-15', DATE '2022-12-15']) AS day
WHERE start_date >= TIMESTAMP '2022-06-14' AND start_date < TIMESTAMP '2022-06-17'
   OR start_date >= TIMESTAMP '2022-12-14' AND start_date < TIMESTAMP '2022-12-17'
GROUP BY day
ORDER BY day;

-- Chapter 31: AI.AGG reads many rows and writes one answer per group.
SELECT channel, COUNT(*) AS rows_read,
  AI.AGG(text, 'In at most three short bullet points, what are these riders complaining about most?',
         connection_id => '{connection}', endpoint => '{endpoint}') AS summary
FROM `{project}.{scratch}.ch31_feedback`
WHERE rating <= 2
GROUP BY channel
ORDER BY channel;

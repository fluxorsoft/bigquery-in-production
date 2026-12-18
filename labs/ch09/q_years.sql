-- All 83 million rides: rides and riding hours per year. Reads two columns of every row.
SELECT EXTRACT(YEAR FROM start_date) AS year, COUNT(*) AS rides, ROUND(SUM(duration) / 3600) AS hours
FROM `{table}`
GROUP BY year
ORDER BY year

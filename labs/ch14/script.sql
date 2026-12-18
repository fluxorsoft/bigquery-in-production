-- A script: variables, a loop over days, a procedure call per day, and an error caught.
DECLARE d DATE DEFAULT '2022-06-01';
DECLARE n INT64;
DECLARE total INT64 DEFAULT 0;
WHILE d <= '2022-06-07' DO
  CALL `{project}.{scratch}.refresh_day`(d, n);
  SET total = total + n;
  SET d = DATE_ADD(d, INTERVAL 1 DAY);
END WHILE;
BEGIN
  SELECT ERROR('a deliberate failure inside the script');
EXCEPTION WHEN ERROR THEN
  SELECT 'caught: ' || @@error.message AS caught;
END;
SELECT total AS rows_changed_in_seven_days, (SELECT COUNT(*) FROM `{project}.{scratch}.daily_dock_counts`) AS rows_now;

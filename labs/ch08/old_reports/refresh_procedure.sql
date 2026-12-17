/* Northlight's old warehouse (Teradata): a stored procedure that refreshes one month. */
REPLACE PROCEDURE northlight.refresh_month (IN p_month DATE)
BEGIN
    DECLARE v_rows INTEGER;
    DELETE FROM northlight.trips_monthly WHERE trip_month = p_month;
    INSERT INTO northlight.trips_monthly
    SEL TRUNC(CAST(start_date AS DATE), 'MM'), start_station_id, COUNT(*), SUM(duration) / 60.00
    FROM northlight.trips_history
    WHERE TRUNC(CAST(start_date AS DATE), 'MM') = p_month
    GROUP BY 1, 2;
    SET v_rows = ACTIVITY_COUNT;
    IF v_rows = 0 THEN
        SIGNAL SQLSTATE '75000' SET MESSAGE_TEXT = 'no trips for this month';
    END IF;
END;

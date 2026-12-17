-- Translation time: 2026-12-17T23:32:37.759406Z
-- Translation job ID: 8fb4c624-f41d-4512-b0e3-71272c1a5b5a
-- Source: gs://your-project-id-northlight-raw/migration/ch08/1797550352/input/refresh_procedure.sql
-- Translated from: Teradata
-- Translated to: BigQuery

/* Northlight's old warehouse (Teradata): a stored procedure that refreshes one month. */
CREATE OR REPLACE PROCEDURE northlight.refresh_month(p_month DATE)
  BEGIN
    DECLARE _ROW_COUNT INT64;
    DECLARE v_rows INT64;
    DELETE FROM `your-project-id`.northlight.trips_monthly WHERE trip_month = p_month;
    INSERT INTO `your-project-id`.northlight.trips_monthly 
      SELECT
          date_trunc(CAST(/* expression of unknown or erroneous type */ trips_history.start_date as DATE), MONTH),
          trips_history.start_station_id AS start_station_id,
          count(*),
          CAST(ROUND(sum(trips_history.duration) / NUMERIC '60.00', 2, 'ROUND_HALF_EVEN') as NUMERIC)
        FROM
          `your-project-id`.northlight.trips_history
        WHERE date_trunc(CAST(/* expression of unknown or erroneous type */ trips_history.start_date as DATE), MONTH) = p_month
        GROUP BY 1, 2
    ;
    SET _ROW_COUNT = @@row_count;
    SET v_rows = _ROW_COUNT;
    IF v_rows = 0 THEN
      RAISE USING MESSAGE = 'SQL_STATE_75000';
    END IF;
  END;

"""Chapter 14, modern GoogleSQL: the steps run.sh calls one by one (python modern_sql.py <step>).

Pipe syntax next to classic SQL; reusing a column alias; window functions (a bike's previous trip) and QUALIFY;
SQL, JavaScript and Python UDFs; a table-valued function; a procedure with MERGE called from a script with a loop
and an exception handler; multi-statement transactions, committed and rolled back.
"""
import os
import statistics
import sys

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, run, size, sql_file

P = config.PROJECT
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
RUN = os.environ.get("BQP_LAB_START", "0")
DS = "nl_scratch_ch14"
CORE = config.CORE


def _t(name):
    return f"{P}.{DS}.{name}"


def _sql(f):
    return sql_file(os.path.join(HERE, f), scratch=DS, core=CORE)


def _try(c, sql, label, **cfg):
    try:
        return run(c, sql, label, **cfg)
    except exceptions.GoogleAPICallError as e:
        print(f"{label}: REFUSED {err(e)[:300]}")
        return None, None


def _median(c, sql, label, n=3):
    rs, rows = [], None
    for _ in range(n):
        job = c.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False, labels={"lab": "ch14"}))
        rows = list(job.result())
        rs.append((job.total_bytes_processed, job.total_bytes_billed, job.slot_millis or 0, len(job.query_plan)))
    print(f"  {label:8} processed {size(rs[0][0]):>9}  billed {size(rs[0][1]):>9}  slot_ms median"
          f" {statistics.median(x[2] for x in rs):,.0f}  stages {rs[0][3]}")
    return rows


def dataset():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    c.create_dataset(ds, exists_ok=True)
    run(c, sql_file(os.path.join(REPO, "labs", "ch13", "dock_zone.sql"), scratch=DS, core=CORE),
        "dock_zone (chapter 13's dock_zone.sql)")
    print(f"scratch dataset {DS} in {config.BQ_LOCATION}")


def pipe():
    c = clients.bq()
    print("the five busiest docks of June 2022, classic (classic.sql) and pipe (pipe.sql), 3 runs each:")
    a = _median(c, _sql("classic.sql"), "classic")
    b = _median(c, _sql("pipe.sql"), "pipe")
    print(f"  same answer: {[tuple(r.values()) for r in a] == [tuple(r.values()) for r in b]}")
    for r in a:
        print(f"  {r.zone_id} dock {r.dock_id:>4}: {r.trips:,} trips, {r.avg_minutes} min")
    # reusing an alias
    _try(c, f"""SELECT duration / 60 AS minutes, minutes * 2 AS doubled FROM `{P}.{CORE}.trips_history`
      WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-06-02' LIMIT 1""",
         "classic: an alias used again in the same SELECT list")
    _, rows = _try(c, f"""FROM `{P}.{CORE}.trips_history`
      |> WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-06-02'
      |> EXTEND duration / 60 AS minutes
      |> EXTEND ROUND(minutes * 2, 1) AS doubled
      |> SELECT rental_id, ROUND(minutes, 1) AS minutes, doubled
      |> ORDER BY rental_id
      |> LIMIT 1""", "pipe: EXTEND, then the new column used in the next step")
    if rows:
        print(f"  {dict(rows[0])}")


def windows():
    c = clients.bq()
    _, rows = run(c, _sql("bike_moves.sql"), "bike_moves.sql: LAG over each bike's trips")
    r = rows[0]
    print(f"  June 2022: {r.trips_with_a_previous:,} trips with a previous trip; {r.moved_between_rides:,}"
          f" ({r.pct_moved}%) started at a different dock from where the bike last ended; median idle"
          f" {r.median_idle_minutes:.0f} minutes")
    _, rows = run(c, _sql("last_trip_qualify.sql"), "last_trip_qualify.sql: QUALIFY ROW_NUMBER() = 1")
    for r in rows:
        print(f"  bike {r.bike_id}: last trip ended {r.end_date:%Y-%m-%d %H:%M} at dock {r.end_station_id}")


def routines():
    c = clients.bq()
    run(c, _sql("routines.sql"), "routines.sql: SQL UDF, table function, table, procedure (one script)")
    _, rows = run(c, f"""SELECT `{_t('fare_pence')}`(1700, FALSE) AS short_payg, `{_t('fare_pence')}`(1900, FALSE) AS
        just_over, `{_t('fare_pence')}`(5000, TRUE) AS member""", "SQL UDF fare_pence")
    print(f"  {dict(rows[0])}")
    _, rows = run(c, f"""SELECT COUNT(*) AS trips, COUNT(DISTINCT bike_id) AS bikes
      FROM `{_t('trips_from_dock')}`(191, '2022-06-01', '2022-06-30')""", "table function trips_from_dock(191, June 2022)")
    print(f"  {dict(rows[0])}")
    _try(c, f"""CREATE OR REPLACE FUNCTION `{_t('heading_js')}`(dx FLOAT64, dy FLOAT64) RETURNS FLOAT64
      LANGUAGE js AS r'''return (Math.atan2(dx, dy) * 180 / Math.PI + 360) % 360;'''""", "JavaScript UDF")
    _try(c, f"""CREATE OR REPLACE FUNCTION `{_t('heading_py')}`(dx FLOAT64, dy FLOAT64) RETURNS FLOAT64
      LANGUAGE python OPTIONS (entry_point = 'heading', runtime_version = 'python-3.11')
      AS r'''
import math
def heading(dx, dy):
    return (math.degrees(math.atan2(dx, dy)) + 360) % 360
'''""", "Python UDF")
    q = f"""SELECT h.rental_id,
        ROUND(`{_t('heading_js')}`(e.longitude - s.longitude, e.latitude - s.latitude)) AS js_heading,
        ROUND(`{_t('heading_py')}`(e.longitude - s.longitude, e.latitude - s.latitude)) AS py_heading
      FROM `{P}.{CORE}.trips_history` AS h
      JOIN `{P}.{CORE}.stations` AS s ON s.id = h.start_station_id
      JOIN `{P}.{CORE}.stations` AS e ON e.id = h.end_station_id
      WHERE h.start_date >= TIMESTAMP '2022-06-01 08:00:00' AND h.start_date < TIMESTAMP '2022-06-01 08:01:00'
      ORDER BY h.rental_id LIMIT 3"""
    job, rows = _try(c, q, "JavaScript and Python UDFs on three trips")
    for r in rows or []:
        print(f"  trip {r.rental_id}: heading {r.js_heading} (js), {r.py_heading} (python)")


def _children(c, job):
    return sorted(c.list_jobs(parent_job=job.job_id), key=lambda j: j.created)


def script():
    c = clients.bq()
    for n in (1, 2):
        job, rows = run(c, _sql("script.sql"), f"script.sql, run {n}: WHILE loop, CALL refresh_day, EXCEPTION")
        kids = _children(c, job)
        print(f"  {len(kids)} child jobs: " + ", ".join(sorted({k.statement_type or '?' for k in kids})))
        for k in kids:
            if k.statement_type == "SELECT" and "caught" in k.query:
                print(f"  {list(k.result())[0].caught}")
        print(f"  {dict(rows[0])}")


def transactions():
    c = clients.bq()
    t = _t("daily_dock_counts")
    before = run(c, f"SELECT day, COUNT(*) AS n, SUM(trips) AS trips FROM `{t}` WHERE day IN ('2022-06-01', '2022-06-02')"
                    " GROUP BY day ORDER BY day")[1]
    print("  before: " + ", ".join(f"{r.day}: {r.n} rows, {r.trips:,} trips" for r in before))
    run(c, f"""BEGIN TRANSACTION;
      DELETE FROM `{t}` WHERE day = '2022-06-01' AND trips < 10;
      UPDATE `{t}` SET updated_at = CURRENT_TIMESTAMP() WHERE day = '2022-06-01';
      COMMIT TRANSACTION;""", "transaction 1: DELETE and UPDATE, COMMIT")
    job, rows = run(c, f"""BEGIN
      BEGIN TRANSACTION;
      DELETE FROM `{t}` WHERE day = '2022-06-02';
      SELECT ERROR('the van feed is late: stop before the counts are half rebuilt');
      COMMIT TRANSACTION;
    EXCEPTION WHEN ERROR THEN
      ROLLBACK TRANSACTION;
      SELECT 'rolled back: ' || @@error.message AS outcome;
    END;""", "transaction 2: DELETE, then an error, ROLLBACK in the handler")
    print(f"  {rows[0].outcome}")
    after = run(c, f"SELECT day, COUNT(*) AS n, SUM(trips) AS trips FROM `{t}` WHERE day IN ('2022-06-01', '2022-06-02')"
                   " GROUP BY day ORDER BY day")[1]
    print("  after: " + ", ".join(f"{r.day}: {r.n} rows, {r.trips:,} trips" for r in after))
    _try(c, f"""BEGIN TRANSACTION;
      CREATE TEMP TABLE x AS SELECT 1 AS a;
      COMMIT TRANSACTION;""", "transaction 3: a TEMP table inside a transaction")
    _try(c, f"""BEGIN TRANSACTION;
      CREATE TABLE `{t}_copy` AS SELECT * FROM `{t}`;
      COMMIT TRANSACTION;""", "transaction 4: CREATE TABLE inside a transaction")


def jobs():
    c = clients.bq()
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)}) AND parent_job_id IS NULL
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch14')
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs, billed {r.billed or 0:,} bytes ({size(r.billed or 0)}),"
              f" slot time {(r.slot_ms or 0) / 3600000:.2f} slot-hours")


def teardown():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted")
    print(f"datasets named {DS}*: {[x.dataset_id for x in c.list_datasets() if x.dataset_id.startswith(DS)]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

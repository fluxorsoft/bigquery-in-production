"""Chapter 12, modelling Northlight: the steps run.sh calls one by one (python modelling.py <step>).

The same 2022 trips from the real London history modelled three ways (a star schema, one big table, a nested model),
the same question asked of each (trips per zone per hour, December 2022) and measured; trip length from the docks'
points; a type 2 slowly changing dimension for docks that move or grow; fares valid for a date RANGE.
"""
import os
import statistics
import sys

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import run, size, sql_file

P = config.PROJECT
HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.environ.get("BQP_LAB_START", "0")
DS = "nl_scratch_ch12"
CORE = config.CORE


def _t(name):
    return f"{P}.{DS}.{name}"


def _sql(name):
    return sql_file(os.path.join(HERE, name), scratch=DS, core=CORE)


def _median(c, sql, label, n=3):
    rs, rows = [], None
    for _ in range(n):
        job = c.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False, labels={"lab": "ch12"}))
        rows = list(job.result())
        rs.append((job.total_bytes_processed, job.total_bytes_billed, job.slot_millis or 0,
                   (job.ended - job.started).total_seconds(), len(job.query_plan)))
    print(f"  {label:16} processed {size(rs[0][0]):>9}  billed {size(rs[0][1]):>9}  slot_ms "
          f"{' / '.join(f'{x[2]:,}' for x in rs)} (median {statistics.median(x[2] for x in rs):,.0f})"
          f"  elapsed median {statistics.median(x[3] for x in rs):.1f} s  stages {rs[0][4]}")
    return rows


def dataset():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    c.create_dataset(ds, exists_ok=True)
    print(f"scratch dataset {DS} in {config.BQ_LOCATION}")


def build():
    c = clients.bq()
    run(c, _sql("dims.sql"), "dims.sql: dim_dock, dim_zone, dim_date (one script)")
    _, rows = run(c, f"""SELECT FORMAT_DATE('%Y-%m', DATE(h.start_date)) AS month, COUNT(*) AS trips,
        COUNTIF(s.id IS NULL) AS not_in_stations, MIN(h.start_station_id) AS min_id, MAX(h.start_station_id) AS max_id
      FROM `{P}.{CORE}.trips_history` AS h LEFT JOIN `{P}.{CORE}.stations` AS s ON s.id = h.start_station_id
      WHERE h.start_date >= TIMESTAMP '2022-08-01' GROUP BY month ORDER BY month""",
                  "the history's station ids against the stations table, month by month")
    for r in rows:
        print(f"  {r.month}: {r.trips:>9,} trips, {r.not_in_stations:>9,} with a station id not in stations,"
              f" ids {r.min_id} to {r.max_id:,}")
    run(c, _sql("key_map.sql"), "key_map.sql: source station id to dock id, by name")
    _, rows = run(c, f"""SELECT how, COUNT(*) AS source_ids FROM `{_t('dock_key_map')}` GROUP BY how ORDER BY how""")
    print("  " + ", ".join(f"{r.how or 'no match'}: {r.source_ids} source ids" for r in rows))
    run(c, _sql("fact_trips.sql"), "fact_trips.sql: 2022 from the real history, keys mapped")
    run(c, _sql("obt.sql"), "obt.sql: one big table")
    run(c, _sql("nested.sql"), "nested.sql: one row per zone and day")
    print("the three models:")
    for name in ("fact_trips", "dim_dock", "dim_zone", "dim_date", "trips_obt", "zone_days_nested"):
        t = c.get_table(_t(name))
        print(f"  {name:17} {t.num_rows:>11,} rows  {len(t.schema):>2} columns  {size(t.num_bytes):>10} logical")
    _, rows = run(c, f"""SELECT COUNTIF(start_zone_id IS NULL) AS no_zone, COUNT(*) AS trips
      FROM `{_t('trips_obt')}`""")
    print(f"  2022: {rows[0].trips:,} trips; {rows[0].no_zone:,} still without a dock or zone after the key map")


def compare():
    c = clients.bq()
    print("trips per zone per hour, December 2022 (q_star.sql, q_obt.sql, q_nested.sql), 3 runs each, cache off:")
    answers = {}
    for label, f in (("star", "q_star.sql"), ("one big table", "q_obt.sql"), ("nested", "q_nested.sql")):
        sql = _sql(f)
        answers[label] = _median(c, sql, label)
        body = [ln for ln in sql.splitlines() if ln.strip() and not ln.strip().startswith("--")]
        print(f"  {'':16} query text: {len(body)} lines, {sum(ln.count('JOIN') for ln in body)} joins")
    first = answers["star"]
    print(f"  same answer from all three: {all([tuple(r.values()) for r in a] == [tuple(r.values()) for r in first] for a in answers.values())}")
    for r in first:
        print(f"  {r.zone:22} {r.hour:>2}:00  {r.trips:,} trips")


def geography():
    c = clients.bq()
    _, rows = run(c, _sql("q_distance.sql"), "q_distance.sql: ST_DISTANCE, weekday mornings")
    for r in rows:
        print(f"  {r.zone:22} {r.trips:>6,} trips  median {r.median_m:>6,.0f} m  {r.avg_minutes} min on average")


def scd():
    c = clients.bq()
    run(c, _sql("scd2.sql"), "scd2.sql: type 2 dimension, MERGE closes, INSERT adds")
    _, rows = run(c, f"""SELECT dock_id, docks, ROUND(ST_X(location), 5) AS lon, valid_from, valid_to, is_current
      FROM `{_t('dim_dock_scd2')}` WHERE dock_id IN (14, 191) ORDER BY dock_id, valid_from""")
    for r in rows:
        print(f"  dock {r.dock_id:>3}: {r.docks} points, lon {r.lon}, {r.valid_from} to {r.valid_to}, current {r.is_current}")
    _, rows = run(c, _sql("q_scd2.sql"), "q_scd2.sql: each trip with the dock version of its day")
    for r in rows:
        print(f"  dock {r.dock_id} {r.month}: {r.docking_points} points, {r.trips:,} trips,"
              f" {r.trips_per_point_per_day} trips a point a day")
    run(c, _sql("fares.sql"), "fares.sql: fares valid for a RANGE<DATE>")
    _, rows = run(c, _sql("q_fares.sql"), "q_fares.sql: RANGE_CONTAINS")
    for r in rows:
        print(f"  {r.month}: {r.pence_per_30_min} pence a 30 minutes, {r.trips:,} trips, GBP {r.gbp_if_all_paid:,.2f}"
              f" if every trip paid the fare")


def jobs():
    c = clients.bq()
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)}) AND parent_job_id IS NULL
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch12')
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

"""Chapter 16, pre-computed and accelerated: the steps run.sh calls one by one (python accelerated.py <step>).

A week of dock readings every 5 minutes; an incremental materialized view of hourly availability (smart tuning,
new rows, refresh, max_staleness, a non-incremental definition); a search index over 2 million app log lines and
SEARCH; BI Engine (1 GiB in EU for a few minutes, preferred tables only); the result cache.
"""
import datetime as dt
import json
import os
import statistics
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq
from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config, gen
from northlight.clients import err, rest, run, size, sql_file

P = config.PROJECT
HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.environ.get("BQP_LAB_START", "0")
DS = "nl_scratch_ch16"
CORE = config.CORE
BI = f"https://bigqueryreservation.googleapis.com/v1/projects/{P}/locations/{config.BQ_LOCATION}/biReservation"
BI_GIB_HOUR = 0.0499       # BI Engine in EU, USD per GiB-hour (Billing Catalog, spike check 11)
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch16-{RUN}.json")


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


def _q(c, sql, **cfg):
    cfg.setdefault("use_query_cache", False)
    job = c.query(sql, job_config=bigquery.QueryJobConfig(labels={"lab": "ch16"}, **cfg))
    rows = list(job.result())
    return job, rows


def _mv_stats(job):
    q = job._properties.get("statistics", {}).get("query", {})
    mvs = q.get("materializedViewStatistics", {}).get("materializedView", [])
    return "; ".join(f"{m.get('tableReference', {}).get('tableId')}: chosen={m.get('chosen', False)}"
                     + (f", rejected {m.get('rejectedReason')}" if m.get("rejectedReason") else "")
                     + (f", bytes saved {int(m.get('estimatedBytesSaved', 0)):,}" if m.get("estimatedBytesSaved") else "")
                     for m in mvs) or "no materialized view considered"


def _line(job):
    el = (job.ended - job.started).total_seconds()
    return (f"processed {size(job.total_bytes_processed)}, billed {size(job.total_bytes_billed)},"
            f" slot_ms {job.slot_millis or 0:,}, {el:.1f} s, cache_hit {job.cache_hit}")


def _load_readings(c, start, ticks, every_s, label):
    rows = c.query(f"SELECT id, name, latitude, longitude, docks_count, removal_date FROM `{P}.{CORE}.stations`",
                   job_config=bigquery.QueryJobConfig(labels={"lab": "ch16"})).result()
    sts = gen.active_stations(dict(r) for r in rows)
    cols = {k: [] for k in ("dock_id", "ts", "bikes_available", "ebikes_available", "empty_docks", "status")}
    for e in gen.dock_status(sts, start, ticks, every_s):
        for k in cols:
            cols[k].append(e[k])
    table = pa.table(cols)
    path = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch16-{RUN}.parquet")
    pq.write_table(table, path)
    with open(path, "rb") as f:
        job = c.load_table_from_file(f, _t("dock_status"), job_config=bigquery.LoadJobConfig(
            source_format="PARQUET", write_disposition="WRITE_APPEND", labels={"lab": "ch16"}))
        job.result()
    os.remove(path)
    print(f"{label}: {job.output_rows:,} readings ({len(sts)} docks, every {every_s // 60} minutes) loaded, billed 0")


def dataset():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    c.create_dataset(ds, exists_ok=True)
    run(c, f"""CREATE OR REPLACE TABLE `{_t('dock_status')}` (dock_id INT64, ts TIMESTAMP, bikes_available INT64,
      ebikes_available INT64, empty_docks INT64, status STRING) PARTITION BY DATE(ts) CLUSTER BY dock_id""")
    _load_readings(c, dt.datetime(2026, 12, 7, tzinfo=gen.UTC), 7 * 288, 300, "a week of dock readings, 7 to 13 December")
    t = c.get_table(_t("dock_status"))
    print(f"dock_status: {t.num_rows:,} rows, {size(t.num_bytes)} logical")


def mv():
    c = clients.bq()
    run(c, _sql("dock_hourly_mv.sql"), "CREATE MATERIALIZED VIEW dock_hourly (incremental)")
    t0 = time.time()
    while time.time() - t0 < 600:
        _, rows = run(c, f"""SELECT last_refresh_time, refresh_watermark FROM `{P}.{DS}.INFORMATION_SCHEMA.MATERIALIZED_VIEWS`
          WHERE table_name = 'dock_hourly'""")
        if rows and rows[0].last_refresh_time:
            break
        time.sleep(15)
    print(f"  first refresh seen after {time.time() - t0:.0f} s: last_refresh_time set, watermark {rows[0].refresh_watermark}")
    mt = c.get_table(_t("dock_hourly"))
    print(f"  dock_hourly: {mt.num_rows:,} rows, {size(mt.num_bytes)} (from {c.get_table(_t('dock_status')).num_rows:,} readings)")
    print("q_hourly.sql asks the BASE table; three runs, cache off:")
    for i in range(3):
        job, rows = _q(c, _sql("q_hourly.sql"))
        print(f"  run {i + 1}: {_line(job)}; {_mv_stats(job)}")
    print(f"  answer: {[tuple(r.values()) for r in rows]}")
    print("the same question with FOR SYSTEM_TIME AS OF on the base table:")
    job, rows3 = _q(c, _sql("q_hourly.sql").replace(f"`{_t('dock_status')}`",
                                                   f"`{_t('dock_status')}` FOR SYSTEM_TIME AS OF CURRENT_TIMESTAMP()"))
    print(f"  {_line(job)}; {_mv_stats(job)}")
    print(f"  same answer: {[tuple(r.values()) for r in rows3] == [tuple(r.values()) for r in rows]}")
    print("the same question asked of the view itself:")
    job, rows4 = _q(c, _sql("q_hourly_mv.sql"))
    print(f"  {_line(job)}; {_mv_stats(job)}")
    print(f"  same answer: {[tuple(r.values()) for r in rows4] == [tuple(r.values()) for r in rows]}")


def new_rows():
    c = clients.bq()
    _load_readings(c, dt.datetime(2026, 12, 14, tzinfo=gen.UTC), 288, 300, "one more day, 14 December")
    job, rows = _q(c, _sql("q_hourly.sql"))
    print(f"q_hourly.sql straight after the new rows: {_line(job)}; {_mv_stats(job)}")
    run(c, f"CALL BQ.REFRESH_MATERIALIZED_VIEW('{_t('dock_hourly')}')", "CALL BQ.REFRESH_MATERIALIZED_VIEW")
    job, rows2 = _q(c, _sql("q_hourly.sql"))
    print(f"q_hourly.sql after the refresh: {_line(job)}; {_mv_stats(job)}")
    print(f"  same answer before and after the refresh: {[tuple(r.values()) for r in rows] == [tuple(r.values()) for r in rows2]}")
    _, r = run(c, f"""SELECT last_refresh_time, refresh_watermark FROM `{P}.{DS}.INFORMATION_SCHEMA.MATERIALIZED_VIEWS`
      WHERE table_name = 'dock_hourly'""")
    print(f"  refresh watermark now {r[0].refresh_watermark}")


def staleness():
    c = clients.bq()
    run(c, f"""ALTER MATERIALIZED VIEW `{_t('dock_hourly')}` SET OPTIONS (max_staleness = INTERVAL '4:0:0' HOUR TO SECOND)""",
        "ALTER MATERIALIZED VIEW ... max_staleness = 4 hours")
    before = run(c, f"SELECT SUM(readings) AS n FROM `{_t('dock_hourly')}`")[1][0].n
    _load_readings(c, dt.datetime(2026, 12, 15, tzinfo=gen.UTC), 12, 300, "one more hour, 15 December 00:00 to 01:00")
    job, rows = _q(c, f"SELECT SUM(readings) AS n FROM `{_t('dock_hourly')}`")
    print(f"readings counted by the view: {before:,} before the new hour, {rows[0].n:,} after it (inside max_staleness):"
          f" {_line(job)}")
    base = run(c, f"SELECT COUNT(*) AS n FROM `{_t('dock_status')}`")[1][0].n
    print(f"  the base table holds {base:,}: the view answered from its last refresh, without reading the new rows")
    # a definition that cannot be incremental
    _try(c, f"""CREATE MATERIALIZED VIEW `{_t('dock_ranked')}` AS
      SELECT dock_id, ts, bikes_available,
             RANK() OVER (PARTITION BY dock_id ORDER BY bikes_available) AS rank_in_dock
      FROM `{_t('dock_status')}`""", "a view with a window function, as incremental")
    _try(c, f"""CREATE MATERIALIZED VIEW `{_t('dock_ranked')}`
      OPTIONS (allow_non_incremental_definition = TRUE, max_staleness = INTERVAL '4:0:0' HOUR TO SECOND,
               enable_refresh = TRUE, refresh_interval_minutes = 240) AS
      SELECT dock_id, ts, bikes_available,
             RANK() OVER (PARTITION BY dock_id ORDER BY bikes_available) AS rank_in_dock
      FROM `{_t('dock_status')}`""", "the same with allow_non_incremental_definition and max_staleness")


def _search_index_status(c):
    _, rows = run(c, f"""SELECT index_name, index_status, coverage_percentage, total_logical_bytes, total_storage_bytes,
        unindexed_row_count FROM `{P}.{DS}.INFORMATION_SCHEMA.SEARCH_INDEXES`""")
    return rows[0] if rows else None


def search():
    c = clients.bq()
    run(c, _sql("app_logs.sql"), "app_logs.sql: 2 million log lines made in SQL")
    t = c.get_table(_t("app_logs"))
    print(f"  app_logs: {t.num_rows:,} rows, {size(t.num_bytes)} logical")
    run(c, f"CREATE SEARCH INDEX logs_idx ON `{_t('app_logs')}` (ALL COLUMNS)", "CREATE SEARCH INDEX ... (ALL COLUMNS)")
    t0 = time.time()
    r = None
    while time.time() - t0 < 300:
        r = _search_index_status(c)
        if r and (r.coverage_percentage or 0) >= 100:
            break
        time.sleep(20)
    print(f"  after {time.time() - t0:.0f} s: status {r.index_status}, coverage {r.coverage_percentage}%,"
          f" unindexed rows {r.unindexed_row_count}, index size"
          f" {size(r.total_storage_bytes or 0)}")
    rider = "r-004242"
    for label, where in (("SEARCH, bare token", f"SEARCH(l, '{rider}')"),
                         ("SEARCH(app_logs, `rider`)", f"SEARCH(l, '`{rider}`')"),
                         ("SEARCH on one column", f"SEARCH(rider_id, '`{rider}`')"),
                         ("rider_id = rider", f"rider_id = '{rider}'"),
                         ("LIKE on the message", "message LIKE '%payment partner timeout%' AND rider_id = '" + rider + "'")):
        try:
            job, rows = _q(c, f"SELECT COUNT(*) AS n FROM `{_t('app_logs')}` AS l WHERE {where}")
        except exceptions.GoogleAPICallError as e:
            print(f"  {label:28} REFUSED {err(e)[:200]}")
            continue
        ss = job._properties.get("statistics", {}).get("query", {}).get("searchStatistics", {})
        reasons = "; ".join(x.get("code", "") for x in ss.get("indexUnusedReasons", []))
        print(f"  {label:28} {rows[0].n:>4} rows  {_line(job)}; index {ss.get('indexUsageMode', 'n/a')}"
              + (f" ({reasons})" if reasons else ""))


def bi_engine():
    c = clients.bq()
    st, cur = rest("GET", BI)
    print(f"BI Engine reservation in {config.BQ_LOCATION} before: HTTP {st}, size {int(cur.get('size', 0)) if st == 200 else '?'}")
    if st == 200 and int(cur.get("size", 0)) > 0:
        print("  a BI Engine reservation already exists in this project: left alone, step skipped")
        return
    q = f"""SELECT status, EXTRACT(HOUR FROM ts) AS hour, COUNT(*) AS readings, ROUND(AVG(empty_docks), 2) AS avg_empty
      FROM `{_t('dock_status')}` GROUP BY status, hour ORDER BY readings DESC LIMIT 3"""
    print("without BI Engine, three runs, cache off:")
    for _ in range(3):
        job, _ = _q(c, q)
        print(f"  {_line(job)}; BI Engine {job._properties['statistics']['query'].get('biEngineStatistics', {}).get('biEngineMode', 'n/a')}")
    body = {"size": str(2**30), "preferredTables": [{"projectId": P, "datasetId": DS, "tableId": "dock_status"}]}
    t_on = time.time()
    json.dump({"on": t_on}, open(STATE, "w"))
    st, r = rest("PATCH", BI, body, params={"updateMask": "size,preferredTables"})
    print(f"BI Engine 1 GiB, preferred table dock_status only: HTTP {st}, size {r.get('size')} at"
          f" {time.strftime('%H:%M:%S', time.gmtime())} UTC")
    print("with BI Engine, a run every 20 seconds for 2 minutes, cache off:")
    _bi_runs(c, q, t_on, 6)
    body["preferredTables"].append({"projectId": P, "datasetId": DS, "tableId": "dock_hourly"})
    st, r = rest("PATCH", BI, body, params={"updateMask": "preferredTables"})
    print(f"preferred tables now dock_status and its materialized view dock_hourly: HTTP {st}")
    print("a run every 20 seconds for 3 minutes, cache off:")
    _bi_runs(c, q, t_on, 9)
    bi_off()


def _bi_runs(c, q, t_on, n):
    for _ in range(n):
        time.sleep(20)
        job, _ = _q(c, q)
        bi = job._properties["statistics"]["query"].get("biEngineStatistics", {})
        reasons = "; ".join(f"{x.get('code')}: {x.get('message', '')[:200]}" for x in bi.get("biEngineReasons", []))
        print(f"  +{time.time() - t_on:3.0f} s {_line(job)}; BI Engine {bi.get('biEngineMode', 'n/a')}"
              f" {bi.get('accelerationMode', '')}" + (f" ({reasons})" if reasons else ""))


def bi_off():
    st, r = rest("PATCH", BI, {"size": "0", "preferredTables": []}, params={"updateMask": "size,preferredTables"})
    d = json.load(open(STATE)) if os.path.exists(STATE) else {}
    if d.get("on"):
        mins = (time.time() - d["on"]) / 60
        print(f"BI Engine set to 0: HTTP {st}; it was on about {mins:.1f} minutes: about USD {mins / 60 * BI_GIB_HOUR:.4f}")
        os.remove(STATE)
    else:
        print(f"BI Engine set to 0: HTTP {st}")


def cache():
    c = clients.bq()
    q = f"SELECT dock_id, MIN(bikes_available) AS low FROM `{_t('dock_status')}` WHERE dock_id = 191 GROUP BY dock_id"
    for label, sql in (("first run", q), ("same text again", q),
                       ("with CURRENT_TIMESTAMP()", q.replace("MIN(bikes_available) AS low", "MIN(bikes_available) AS low, CURRENT_TIMESTAMP() AS asked"))):
        job, _ = _q(c, sql, use_query_cache=True)
        print(f"  {label:26} {_line(job)}")
    run(c, f"INSERT INTO `{_t('dock_status')}` (dock_id, ts, bikes_available) VALUES (191, CURRENT_TIMESTAMP(), 5)")
    job, _ = _q(c, q, use_query_cache=True)
    print(f"  {'after a write to the table':26} {_line(job)}")


def jobs():
    c = clients.bq()
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)}) AND parent_job_id IS NULL
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch16')
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs, billed {r.billed or 0:,} bytes ({size(r.billed or 0)}),"
              f" slot time {(r.slot_ms or 0) / 3600000:.2f} slot-hours")


def teardown():
    st, cur = rest("GET", BI)
    if st == 200 and any(t.get("datasetId") == DS for t in cur.get("preferredTables", [])):
        bi_off()
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted")
    print(f"datasets named {DS}*: {[x.dataset_id for x in c.list_datasets() if x.dataset_id.startswith(DS)]}")
    st, cur = rest("GET", BI)
    print(f"BI Engine reservation in {config.BQ_LOCATION}: size {int(cur.get('size', 0)) if st == 200 else '?'},"
          f" preferred tables {cur.get('preferredTables', []) if st == 200 else '?'}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

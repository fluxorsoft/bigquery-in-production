"""Chapter 15, reading a query plan: the steps run.sh calls one by one (python query_plans.py <step>).

Measure, find the stage that hurts, change one thing: the execution plan of a real query read stage by stage from
the job; one change measured; skew made on purpose; a join that explodes and its fix; a window over everything;
what the history-based optimiser reports; a short query run without a job.
"""
import os
import statistics
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, size, sql_file

P = config.PROJECT
HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.environ.get("BQP_LAB_START", "0")
CORE = config.CORE


def _sql(f, **kw):
    return sql_file(os.path.join(HERE, f), core=CORE, **kw)


def _job(c, sql, **cfg):
    cfg.setdefault("use_query_cache", False)
    job = c.query(sql, job_config=bigquery.QueryJobConfig(labels={"lab": "ch15"}, maximum_bytes_billed=20 * 2**30, **cfg))
    rows = list(job.result())
    return job, rows


def _line(job):
    el = (job.ended - job.started).total_seconds()
    return (f"processed {size(job.total_bytes_processed)}, billed {size(job.total_bytes_billed)},"
            f" slot_ms {job.slot_millis:,}, elapsed {el:.1f} s, {len(job.query_plan)} stages")


def _plan(job, steps=True):
    print(f"  {'stage':28} {'in':>6} {'records read':>13} {'written':>11} {'slot_ms':>9} {'wait/read/compute/write max ms':>32}"
          f" {'shuffle':>10} {'spilled':>8}")
    for s in job.query_plan:
        print(f"  {s.name[:28]:28} {s.parallel_inputs or 0:>6} {s.records_read or 0:>13,} {s.records_written or 0:>11,}"
              f" {s.slot_ms or 0:>9,} {f'{s.wait_ms_max}/{s.read_ms_max}/{s.compute_ms_max}/{s.write_ms_max}':>32}"
              f" {size(s.shuffle_output_bytes or 0):>10} {size(s.shuffle_output_bytes_spilled or 0):>8}")
        if steps:
            for st in s.steps[:3]:
                print(f"      {st.kind}: {'; '.join(st.substeps)[:110]}")


def plan():
    c = clients.bq()
    job, rows = _job(c, _sql("busiest_pairs.sql"))
    print(f"busiest_pairs.sql (2021, three tables): {_line(job)}")
    for r in rows:
        print(f"  {r.from_dock} -> {r.to_dock}: {r.trips:,} trips, {r.avg_minutes} min")
    _plan(job)
    worst = max(job.query_plan, key=lambda s: s.slot_ms or 0)
    print(f"the stage that hurts: {worst.name} with {worst.slot_ms:,} of {job.slot_millis:,} slot-ms")
    print("one change (busiest_pairs_v2.sql: aggregate on ids, then join the names), 3 runs each, cache off:")
    for f in ("busiest_pairs.sql", "busiest_pairs_v2.sql"):
        res = [_job(c, _sql(f)) for _ in range(3)]
        j = res[0][0]
        print(f"  {f:22} processed {size(j.total_bytes_processed)}, slot_ms"
              f" {' / '.join(f'{x[0].slot_millis:,}' for x in res)} (median {statistics.median(x[0].slot_millis for x in res):,.0f}),"
              f" shuffle {size(sum(s.shuffle_output_bytes or 0 for s in j.query_plan))}, {len(j.query_plan)} stages;"
              f" answer {[(r.trips) for r in res[0][1]]}")


def skew():
    c = clients.bq()
    print("ROW_NUMBER() over June to August 2021, partitioned two ways (skew.sql):")
    for label, key in (("by dock (balanced)", "start_station_id"),
                       ("docks 1 to 300 in one partition", "IF(start_station_id <= 300, 0, start_station_id)")):
        job, rows = _job(c, _sql("skew.sql", key=key))
        print(f"  {label}: {_line(job)}; longest partition {rows[0].longest_partition:,} rows")
        s = max(job.query_plan, key=lambda x: x.compute_ms_max or 0)
        print(f"    busiest stage {s.name}: compute max {s.compute_ms_max:,} ms against average {s.compute_ms_avg:,} ms"
              f" ({(s.compute_ms_max or 0) / max(s.compute_ms_avg or 1, 1):.0f} times); spilled"
              f" {size(s.shuffle_output_bytes_spilled or 0)}")


def explode():
    c = clients.bq()
    for f in ("explode_count.sql", "explode.sql", "explode_fixed.sql"):
        job, rows = _job(c, _sql(f))
        gap = getattr(rows[0], "widest_gap_s", None) if "widest_gap_s" in rows[0].keys() else None
        print(f"{f}: {_line(job)}; pairs {rows[0].pairs:,}" + (f", widest gap {gap:,} s" if gap is not None else ""))
        _plan(job, steps=False)


def global_order():
    c = clients.bq()
    job, rows = _job(c, _sql("global_order.sql"))
    print(f"global_order.sql (ROW_NUMBER() OVER (ORDER BY ...), 2022): {_line(job)}; {rows[0].rows_numbered:,} rows")
    _plan(job, steps=False)
    job, rows = _job(c, _sql("skew.sql", key="start_station_id").replace("2021-06-01", "2022-01-01").replace(
        "2021-09-01", "2023-01-01"))
    print(f"the same rows with PARTITION BY dock: {_line(job)}")


def history_based():
    c = clients.bq()
    sql = _sql("busiest_pairs.sql")
    for n in (1, 2, 3):
        job, _ = _job(c, sql)
        qi = job._properties.get("statistics", {}).get("query", {}).get("queryInfo", {})
        print(f"run {n}: slot_ms {job.slot_millis:,}, elapsed {(job.ended - job.started).total_seconds():.1f} s;"
              f" queryInfo: {qi.get('optimizationDetails') or qi or 'none reported'}")
    from northlight.clients import run
    _, rows = run(c, f"""SELECT job_id, query_info.optimization_details AS details
      FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
      WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
        AND query_info.optimization_details IS NOT NULL
        AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch15')
      ORDER BY creation_time DESC LIMIT 3""")
    print(f"INFORMATION_SCHEMA.JOBS rows from this lab with optimization_details: {len(rows)}")
    for r in rows:
        print(f"  {str(r.details)[:300]}")


def short_query():
    sql = f"SELECT COUNT(*) AS docks FROM `{P}.{CORE}.stations` WHERE removal_date IS NULL"
    c_opt = bigquery.Client(project=P, credentials=clients.creds(), location=config.BQ_LOCATION,
                            default_job_creation_mode="JOB_CREATION_OPTIONAL")
    c_std = clients.bq()
    for label, c in (("job always created", c_std), ("JOB_CREATION_OPTIONAL", c_opt)):
        times = []
        for _ in range(3):
            t0 = time.time()
            it = c.query_and_wait(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False, labels={"lab": "ch15"}))
            rows = list(it)
            times.append(time.time() - t0)
        print(f"  {label:22} answer {rows[0].docks}; job_id {it.job_id}; query_id {'set' if getattr(it, 'query_id', None) else None};"
              f" round trip from the laptop {' / '.join(f'{t:.2f}' for t in times)} s (median {statistics.median(times):.2f})")


def jobs():
    c = clients.bq()
    from northlight.clients import run
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms, COUNTIF(job_creation_reason.code IS NULL) AS jobless
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)}) AND parent_job_id IS NULL
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch15')
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs, billed {r.billed or 0:,} bytes ({size(r.billed or 0)}),"
              f" slot time {(r.slot_ms or 0) / 3600000:.2f} slot-hours")
        print(f"  of which run without a job (JOB_CREATION_OPTIONAL, job_creation_reason.code IS NULL): {r.jobless}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

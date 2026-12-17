"""Chapter 4, under the hood: the steps run.sh calls one by one (python under_the_hood.py <step>)."""
import os
import sys

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, gib, job_line, run, size

T = f"{config.PROJECT}.{config.CORE}.trips_history"
PUBLIC = "bigquery-public-data.london_bicycles.cycle_hire"


def dry(c, sql) -> int:
    return c.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)).total_bytes_processed


def storage():
    c = clients.bq()
    for name in (T, f"{config.PROJECT}.{config.CORE}.stations"):
        t = c.get_table(name)
        p = t._properties
        phys = int(p.get("numTotalPhysicalBytes") or 0)
        print(f"{t.table_id}: logical {t.num_bytes:,} bytes ({gib(t.num_bytes)}),"
              f" physical {phys:,} bytes ({gib(phys)})"
              + (f", {t.num_bytes / phys:.1f} to 1" if phys else ", not yet reported")
              + f"; active logical {int(p.get('numActiveLogicalBytes') or 0):,},"
              f" long-term logical {int(p.get('numLongTermLogicalBytes') or 0):,},"
              f" time travel physical {int(p.get('numTimeTravelPhysicalBytes') or 0):,}")
    sql = """SELECT table_name, total_logical_bytes, total_physical_bytes, active_physical_bytes,
               time_travel_physical_bytes, fail_safe_physical_bytes
             FROM `region-eu`.INFORMATION_SCHEMA.TABLE_STORAGE
             WHERE table_schema = 'northlight' ORDER BY table_name"""
    try:
        job, rows = run(c, sql, "region-eu.INFORMATION_SCHEMA.TABLE_STORAGE")
        for r in rows:
            print("  ", dict(r))
    except exceptions.GoogleAPICallError as e:
        print("region-eu.INFORMATION_SCHEMA.TABLE_STORAGE: REFUSED", err(e))


def columns():
    c = clients.bq()
    t = c.get_table(T)
    total = dry(c, f"SELECT * FROM `{T}`")
    print(f"{'column':34} {'type':10} {'bytes a full scan reads':>24}  share")
    for f in t.schema:
        b = dry(c, f"SELECT `{f.name}` FROM `{T}`")
        print(f"{f.name:34} {f.field_type:10} {b:>24,}  {b / total * 100:5.1f}%")
    print(f"{'SELECT * (all 14)':34} {'':10} {total:>24,}  100.0%")


def select_star():
    c = clients.bq()
    cases = [
        ("SELECT *", f"SELECT * FROM `{T}`"),
        ("SELECT * ... LIMIT 10", f"SELECT * FROM `{T}` LIMIT 10"),
        ("SELECT * EXCEPT (the three name columns)",
         f"SELECT * EXCEPT (start_station_name, end_station_name, bike_model) FROM `{T}`"),
        ("SELECT bike_id, duration", f"SELECT bike_id, duration FROM `{T}`"),
        ("SELECT bike_id, duration, one day (partition filter)",
         f"SELECT bike_id, duration FROM `{T}` WHERE DATE(start_date) = '2022-06-15'"),
        ("SELECT bike_id, duration, one day, one station (partition + cluster)",
         f"SELECT bike_id, duration FROM `{T}` WHERE DATE(start_date) = '2022-06-15' AND start_station_id = 191"),
    ]
    for label, sql in cases:
        print(f"dry run, {label}: {dry(c, sql):,} bytes")
    job, rows = run(c, f"SELECT * FROM `{PUBLIC}` LIMIT 10",
                    "real run, SELECT * ... LIMIT 10 on the public table (not clustered)", use_query_cache=False)
    for i in (1, 2):
        job, rows = run(c, f"SELECT * FROM `{T}` LIMIT 10",
                        f"real run {i}, SELECT * ... LIMIT 10 on our copy (clustered)", use_query_cache=False)
    job, rows = run(c, f"SELECT bike_id, duration FROM `{T}` WHERE DATE(start_date) = '2022-06-15'"
                       " AND start_station_id = 191", "real run, two columns, one day, one station",
                    use_query_cache=False)
    print(f"  rows returned: {len(rows)}")


def plan():
    c = clients.bq()
    sql = f"""
SELECT s.name AS station, COUNT(*) AS trips, APPROX_QUANTILES(t.duration, 2)[OFFSET(1)] AS median_s
FROM `{T}` AS t
JOIN `{config.PROJECT}.{config.CORE}.stations` AS s ON s.id = t.start_station_id
WHERE t.start_date >= TIMESTAMP '2022-01-01' AND t.start_date < TIMESTAMP '2023-01-01'
GROUP BY station
ORDER BY trips DESC
LIMIT 5"""
    print(sql.strip())
    job, rows = run(c, sql, "\nrun", use_query_cache=False)
    for r in rows:
        print(f"  {r.station}: {r.trips:,} trips, median {r.median_s} s")
    el_ms = (job.ended - job.started).total_seconds() * 1000
    print(f"average slots in use: slot_ms / elapsed_ms = {job.slot_millis:,} / {el_ms:,.0f} = {job.slot_millis / el_ms:.0f}")
    print("\nthe execution graph (stages in order):")
    print(f"{'stage':28} {'parallel':>8} {'records read':>14} {'records written':>15} {'shuffle out':>12}"
          f" {'slot ms':>9}  wait/read/compute/write (avg)")
    for s in job.query_plan:
        print(f"{s.name[:28]:28} {s.parallel_inputs or 0:>8,} {s.records_read or 0:>14,} {s.records_written or 0:>15,}"
              f" {size(s.shuffle_output_bytes):>12} {s.slot_ms or 0:>9,}  "
              f"{s.wait_ratio_avg or 0:.2f}/{s.read_ratio_avg or 0:.2f}/{s.compute_ratio_avg or 0:.2f}/{s.write_ratio_avg or 0:.2f}")
    print("\nsteps inside the first two stages:")
    for s in job.query_plan[:2]:
        print(f"  {s.name}:")
        for st in s.steps:
            print(f"    {st.kind}: {'; '.join(st.substeps)[:150]}")


def cache():
    c = clients.bq()
    # a comment that changes with every run: cached results of an earlier run (kept about 24 hours) do not count
    sql = (f"-- run {os.environ.get('BQP_LAB_START', '0')}\n"
           f"SELECT end_station_id, COUNT(*) AS trips FROM `{T}` WHERE start_date >= TIMESTAMP '2021-01-01'"
           " GROUP BY 1 ORDER BY 2 DESC LIMIT 3")
    run(c, sql, "first run           ")
    run(c, sql, "same query again    ")
    run(c, sql.replace("SELECT end_station_id", "SELECT  end_station_id"), "one extra space     ")
    run(c, sql, "cache switched off  ", use_query_cache=False)
    run(c, sql.replace("TIMESTAMP '2021-01-01'", "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2200 DAY)"),
        "CURRENT_TIMESTAMP() ")
    run(c, sql.replace("TIMESTAMP '2021-01-01'", "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2200 DAY)"),
        "  ... and again     ")


def public_vs_ours():
    c = clients.bq()
    q = ("SELECT start_station_id, COUNT(*) AS rides FROM `{t}` WHERE start_date >= TIMESTAMP '2022-06-01'"
         " AND start_date < TIMESTAMP '2022-07-01' GROUP BY 1 ORDER BY 2 DESC LIMIT 1")
    for label, t in (("public table (not partitioned) ", PUBLIC), ("our copy (partitioned, clustered)", T)):
        job, rows = run(c, q.format(t=t), label, use_query_cache=False)
        print(f"   answer: station {rows[0].start_station_id}, {rows[0].rides:,} rides")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    job, rows = run(c, f"""SELECT COUNT(*) AS jobs, COUNTIF(cache_hit) AS cache_hits,
          SUM(total_bytes_billed) AS billed, SUM(total_slot_ms) AS slot_ms
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({since}) AND job_type = 'QUERY'
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch04')""")
    r = rows[0]
    print(f"lab ch04: {r.jobs} query jobs ({r.cache_hits} from the cache), billed {r.billed or 0:,} bytes"
          f" ({gib(r.billed or 0)}), {(r.slot_ms or 0) / 3600000:.2f} slot-hours. Dry runs are free and not listed.")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

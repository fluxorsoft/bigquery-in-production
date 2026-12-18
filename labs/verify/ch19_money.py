"""Live checks for chapter 19: the month without script parents, and the Cloud Monitoring bytes-billed metrics.

Steps (python labs/verify/ch19_money.py <step>):
  month     step 1 of the lab again, up to the recorded run's start, with and without statement_type = 'SCRIPT'
  metric    query/scanned_bytes_billed by the hour since the labs began, next to JOBS_BY_PROJECT by the hour
  statement a known query, then query/statement_scanned_bytes_billed read every 30 s until it shows
Free: INFORMATION_SCHEMA queries bill the 10 MiB minimum inside the free tier; reading metrics is free.
"""
import datetime
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import rest, run, size

P = config.PROJECT
MON = f"https://monitoring.googleapis.com/v3/projects/{P}"
CUT = "TIMESTAMP '2026-12-18 03:26:12'"          # the recorded chapter 19 run started here
FROM = "TIMESTAMP_TRUNC(TIMESTAMP '2026-12-18 03:26:12', MONTH)"


def month():
    c = clients.bq()
    for title, extra in (("every row (as the lab's step 1)", ""),
                         ("without script parents", "AND statement_type IS DISTINCT FROM 'SCRIPT'"),
                         ("script parents only", "AND statement_type = 'SCRIPT'")):
        _, rows = run(c, f"""SELECT COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed, SUM(total_slot_ms) / 3600000 AS sh
            FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
            WHERE creation_time >= {FROM} AND creation_time < {CUT} {extra}""")
        r = rows[0]
        print(f"  {title:34s} {r.jobs:6,} jobs, billed {size(r.billed or 0):>10s}, {r.sh or 0:6.2f} slot-hours")


def _series(metric, start, align="3600s", end=None):
    now = end or datetime.datetime.now(datetime.timezone.utc)
    st, d = rest("GET", f"{MON}/timeSeries", params={
        "filter": f'metric.type = "{metric}"',
        "interval.startTime": start.isoformat().replace("+00:00", "Z"),
        "interval.endTime": now.isoformat().replace("+00:00", "Z"),
        "aggregation.alignmentPeriod": align, "aggregation.perSeriesAligner": "ALIGN_SUM",
        "aggregation.crossSeriesReducer": "REDUCE_SUM"})
    if st != 200:
        print(f"  timeSeries.list: HTTP {st} {str(d)[:200]}")
        return {}
    return {p["interval"]["endTime"][:16]: int(p["value"].get("int64Value", 0))
            for s in d.get("timeSeries", []) for p in s.get("points", [])}


def metric():
    start = datetime.datetime(2026, 12, 17, 18, 0, tzinfo=datetime.timezone.utc)
    now = datetime.datetime.now(datetime.timezone.utc)
    print(f"read at {now:%Y-%m-%d %H:%M} UTC; hours from {start:%Y-%m-%d %H:%M} UTC")
    # end the window on the hour, so each summed point covers the same clock hour as the JOBS rows
    pts = _series("bigquery.googleapis.com/query/scanned_bytes_billed", start, end=now.replace(minute=0, second=0, microsecond=0))
    c = clients.bq()
    _, rows = run(c, f"""SELECT TIMESTAMP_ADD(TIMESTAMP_TRUNC(end_time, HOUR), INTERVAL 1 HOUR) AS hour_end,
          SUM(total_bytes_billed) AS billed, COUNT(*) AS jobs
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE end_time >= TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}' AND job_type = 'QUERY'
          AND statement_type IS DISTINCT FROM 'SCRIPT'
        GROUP BY 1 ORDER BY 1""")
    jobs = {f"{r.hour_end:%Y-%m-%dT%H:%M}": r for r in rows}
    print(f"metric query/scanned_bytes_billed, summed by the hour: {len(pts)} points")
    print(f"  {'hour ending (UTC)':18s} {'metric':>11s} {'JOBS (EU)':>11s} {'jobs':>6s}")
    for h in sorted(set(pts) | set(jobs)):
        j = jobs.get(h)
        m = pts.get(h)
        print(f"  {h.replace('T', ' '):18s} {size(m) if m is not None else 'no point':>11s}"
              f" {size(j.billed or 0) if j else '-':>11s} {j.jobs if j else 0:6,}")


def statement():
    c = clients.bq()
    t0 = datetime.datetime.now(datetime.timezone.utc).replace(second=0, microsecond=0)
    job, _ = run(c, f"SELECT COUNT(DISTINCT bike_id) FROM `{P}.{config.CORE}.trips`",
                 label="a known query on northlight.trips", use_query_cache=False)
    done = time.time()
    end_min = f"{job.ended + datetime.timedelta(minutes=1):%Y-%m-%dT%H:%M}"    # the minute that holds the job's end
    print(f"  job ended {job.ended:%H:%M:%S} UTC; waiting for a point for the minute ending {end_min[11:]}")
    for i in range(30):
        pts = _series("bigquery.googleapis.com/query/statement_scanned_bytes_billed",
                      t0 - datetime.timedelta(minutes=2), align="60s")
        if any(k >= end_min for k in pts):
            print(f"  +{time.time() - done:.0f} s after the job ended: query/statement_scanned_bytes_billed points"
                  f" {[(k[11:], size(v)) for k, v in sorted(pts.items())]}")
            break
        time.sleep(30)
    else:
        print(f"  no point for query/statement_scanned_bytes_billed {time.time() - done:.0f} s after the job ended")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

"""Chapter 33, Northlight end to end: the steps run.sh calls one by one (python endtoend.py <step>).

One generated trip followed through everything the earlier labs built and kept (the base datasets and the raw
bucket): the trip, its dock and zone, the payment file and its row, the dock status stream, the empty-dock rule,
the vans' job, the council's zone-level view and the morning numbers. Then a bad day (a runaway query, a broken
nightly run, a dropped table) and the day-two runbook checks with the monthly bill. Scratch work lives in
nl_scratch_ch33 and is deleted at the end (run.sh calls `cleanup`, also after a failure).
"""
import datetime
import json
import os
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run, size

P = config.PROJECT
DS = "nl_scratch_ch33"
CORE, LANDING = config.CORE, config.LANDING
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch33-{os.environ.get('BQP_LAB_START', '0')}.json")
ZONES = f"""(SELECT s.id AS dock_id, z.zone_id, z.name AS zone_name FROM `{P}.{CORE}.stations` s
    JOIN `{P}.{CORE}.zones` z ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude)))"""


def _save(key, value):
    data = json.load(open(STATE)) if os.path.exists(STATE) else {}
    data[key] = value
    json.dump(data, open(STATE, "w"), default=str)


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def pick_trip():
    """A morning e-bike trip on the last generated day whose start dock also appears in the dock status stream and
    in the vans' jobs that day."""
    c = clients.bq()
    _, rows = run(c, f"""
        WITH docks_streamed AS (SELECT DISTINCT dock_id FROM `{P}.{LANDING}.dock_status`),
             docks_vans AS (SELECT DISTINCT to_dock AS dock_id FROM `{P}.{LANDING}.rebalancing_jobs` WHERE dt = '2026-12-14')
        SELECT t.rental_id, t.bike_id, t.vehicle_type, t.rider_id, t.is_member, t.start_date, t.end_date, t.duration,
               t.start_station_id, t.start_station_name, t.end_station_id, t.end_station_name, t.price_pence,
               a.zone_id AS start_zone, a.zone_name AS start_zone_name, b.zone_id AS end_zone
        FROM `{P}.{CORE}.trips` t
        JOIN {ZONES} a ON a.dock_id = t.start_station_id
        JOIN {ZONES} b ON b.dock_id = t.end_station_id
        WHERE DATE(t.start_date) = '2026-12-14' AND EXTRACT(HOUR FROM t.start_date) = 8 AND t.vehicle_type = 'ebike'
          AND NOT t.is_member
          AND t.start_station_id IN (SELECT dock_id FROM docks_streamed)
          AND t.start_station_id IN (SELECT dock_id FROM docks_vans)
        ORDER BY t.rental_id LIMIT 1""", label="pick one trip")
    t = dict(rows[0])
    _save("trip", t)
    print(f"rental {t['rental_id']}: {t['vehicle_type']} {t['bike_id']}, rider {t['rider_id']} (pseudonymous, pay as you go)")
    print(f"  unlocked {t['start_date']:%Y-%m-%d %H:%M:%S} UTC at dock {t['start_station_id']} ({t['start_station_name']}),"
          f" zone {t['start_zone']} {t['start_zone_name']}")
    print(f"  returned {t['end_date']:%H:%M:%S} at dock {t['end_station_id']} ({t['end_station_name']}), zone {t['end_zone']};"
          f" {t['duration']} s, {t['price_pence']} pence")


def payment():
    """The payment partner's nightly file in the raw bucket, and the row it became."""
    t = _load()["trip"]
    day = t["start_date"][:10]
    blobs = [b for b in clients.gcs().list_blobs(config.BUCKET, prefix=f"northlight/payments/dt={day}/")]
    for b in blobs:
        print(f"raw file gs://<bucket>/{b.name}: {b.size:,} bytes, uploaded {b.time_created:%Y-%m-%d %H:%M} UTC")
    c = clients.bq()
    _, rows = run(c, f"""SELECT payment_id, amount_pence, currency, method, status, paid_at, dt
        FROM `{P}.{LANDING}.payments_raw` WHERE dt = '{day}' AND rental_id = {t['rental_id']}""",
                  label="its row in payments_raw (one partition read)")
    for r in rows:
        print(f"  {r.payment_id}: {r.amount_pence} {r.currency} by {r.method}, {r.status} at {r.paid_at:%H:%M:%S}, file day {r.dt}")
    if rows and rows[0].amount_pence == t["price_pence"]:
        print("  matches the trip's price: reconciled")


def dock_and_alert():
    """The start dock in the dock status stream (chapter 6), and the empty-dock rule of chapter 24 run as a batch query."""
    t = _load()["trip"]
    c = clients.bq()
    _, rows = run(c, f"""SELECT COUNT(*) AS readings, MIN(ts) AS first, MAX(ts) AS last, MIN(bikes_available) AS min_bikes,
          COUNTIF(bikes_available + ebikes_available <= 1 AND status = 'in_service') AS alerts
        FROM `{P}.{LANDING}.dock_status` WHERE dock_id = {t['start_station_id']}""",
                  label="the start dock in the dock status stream")
    r = rows[0]
    print(f"  dock {t['start_station_id']}: {r.readings} readings from {r.first:%Y-%m-%d %H:%M:%S} to {r.last:%H:%M:%S} UTC,"
          f" fewest bikes {r.min_bikes}; readings that would raise the empty-dock alert: {r.alerts}")
    _, rows = run(c, f"""SELECT z.zone_id, COUNT(DISTINCT d.dock_id) AS docks,
          COUNTIF(d.bikes_available + ebikes_available <= 1 AND d.status = 'in_service') AS alerts
        FROM `{P}.{LANDING}.dock_status` d JOIN {ZONES} z ON z.dock_id = d.dock_id
        WHERE z.zone_id = '{t['start_zone']}' GROUP BY 1""", label="the same rule for the whole zone")
    for r in rows:
        print(f"  zone {r.zone_id}: {r.docks} docks streamed, {r.alerts} readings at one bike or none")
    print("  live, this rule ran as a continuous query sending each reading to Pub/Sub (labs/ch24/run.out.txt:"
          " median 3.5 s from row to alert in steady state)")


def van():
    t = _load()["trip"]
    c = clients.bq()
    _, rows = run(c, f"""SELECT j.job_id, j.van_id, v.depot_zone, j.from_dock, j.to_dock, j.bikes_moved, j.started_at, j.finished_at
        FROM `{P}.{LANDING}.rebalancing_jobs` j JOIN `{P}.{CORE}.vans` v USING (van_id)
        WHERE j.dt = '{t['start_date'][:10]}' AND j.to_dock = {t['start_station_id']} ORDER BY j.started_at""",
                  label="the vans' jobs to the start dock that day")
    for r in rows:
        print(f"  {r.job_id}: van {r.van_id} (depot {r.depot_zone}) brought {r.bikes_moved} bikes from dock {r.from_dock},"
              f" {r.started_at:%H:%M} to {r.finished_at:%H:%M} UTC")


def council():
    """What the council may see of that morning: zones and hours, only groups of at least 50 distinct bikes."""
    t = _load()["trip"]
    c = clients.bq()
    _, rows = run(c, f"""
        WITH z AS {ZONES}
        SELECT a.zone_id AS start_zone, b.zone_id AS end_zone, COUNT(*) AS trips, COUNT(DISTINCT t.bike_id) AS bikes
        FROM `{P}.{CORE}.trips` t JOIN z a ON a.dock_id = t.start_station_id JOIN z b ON b.dock_id = t.end_station_id
        WHERE DATE(t.start_date) = '{t['start_date'][:10]}' AND a.zone_id = '{t['start_zone']}'
        GROUP BY 1, 2 ORDER BY trips DESC""", label="flows out of the trip's zone that day (owner's view)")
    kept = [r for r in rows if r.bikes >= 50]
    print(f"  {len(rows)} destination zones in the owner's view; {len(kept)} would pass the clean room's threshold of"
          f" 50 distinct bikes (labs/ch28)" + (": " + ", ".join(f"{r.end_zone} {r.trips}" for r in kept[:5]) if kept else ""))
    print(f"  busiest flows in the owner's view: " + ", ".join(f"{r.end_zone} {r.trips} trips {r.bikes} bikes" for r in rows[:3]))
    mine = [r for r in rows if r.end_zone == t["end_zone"]]
    if mine:
        print(f"  the trip's own flow {t['start_zone']} to {t['end_zone']}: {mine[0].bikes} bikes:"
              f" {'visible to the council' if mine[0].bikes >= 50 else 'held back by the threshold'}")


def morning():
    """The morning numbers for the trip's zone: trips per hour (the chapter 20 mart, computed here) and the forecast
    method of chapter 30."""
    t = _load()["trip"]
    c = clients.bq()
    _, rows = run(c, f"""WITH z AS {ZONES}
        SELECT EXTRACT(HOUR FROM t.start_date) AS hour, COUNT(*) AS trips, SUM(t.price_pence) AS pence
        FROM `{P}.{CORE}.trips` t JOIN z ON z.dock_id = t.start_station_id
        WHERE DATE(t.start_date) = '{t['start_date'][:10]}' AND z.zone_id = '{t['start_zone']}'
          AND EXTRACT(HOUR FROM t.start_date) BETWEEN 6 AND 10
        GROUP BY 1 ORDER BY 1""", label="the zone's morning, trips per hour")
    print("  " + "  ".join(f"{r.hour:02d}:00 {r.trips}" for r in rows))


def bad_day():
    c = clients.bq()
    print("a. a runaway query: SELECT * over the whole history, with the lab's guard of 1 GiB")
    sql = f"SELECT * FROM `{P}.{CORE}.trips_history` ORDER BY duration DESC LIMIT 100"
    job = c.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True))
    print(f"  dry run: would bill {size(job.total_bytes_processed)}")
    try:
        run(c, sql, maximum_bytes_billed=2**30, use_query_cache=False)
    except Exception as e:      # noqa: BLE001
        print(f"  REFUSED {err(e)[:200]}")
    print("b. a broken nightly run: the payments feed renamed a column")
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    c.create_dataset(ds, exists_ok=True)
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{DS}.payments_new` AS
        SELECT * EXCEPT (amount_pence), amount_pence AS amount_minor_units FROM `{P}.{LANDING}.payments_raw` WHERE dt = '2026-12-14'""")
    run(c, f"CREATE OR REPLACE TABLE `{P}.{DS}.daily_revenue` (day DATE, pence INT64)")
    nightly = f"""MERGE `{P}.{DS}.daily_revenue` d
        USING (SELECT dt AS day, SUM(amount_pence) AS pence FROM `{P}.{DS}.payments_new` WHERE status = 'captured' GROUP BY 1) s
        ON d.day = s.day WHEN MATCHED THEN UPDATE SET pence = s.pence WHEN NOT MATCHED THEN INSERT VALUES (s.day, s.pence)"""
    try:
        run(c, nightly)
    except Exception as e:      # noqa: BLE001
        print(f"  the nightly MERGE FAILED: {err(e)[:200]}")
    time.sleep(3)
    _, rows = run(c, f"""SELECT job_id, error_result.reason AS reason, error_result.message AS message
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE) AND statement_type = 'MERGE'
          AND error_result IS NOT NULL ORDER BY creation_time DESC LIMIT 1""", label="  the runbook's failed-jobs check")
    for r in rows:
        print(f"  found in JOBS: reason {r.reason}: {r.message[:120]}")
    job, _ = run(c, nightly.replace("SUM(amount_pence)", "SUM(amount_minor_units)"), label="  fixed and rerun")
    print(f"  {job.num_dml_affected_rows} row merged")
    print("c. a dropped table: the day's revenue table is dropped by mistake")
    # The moment to go back to comes from BigQuery's clock (the MERGE's end time), not the laptop's: a laptop clock a
    # few seconds behind gives a snapshot from before the MERGE, which is an empty table.
    before = int(job.ended.timestamp() * 1000) + 1000
    time.sleep(3)
    t0 = time.time()
    run(c, f"DROP TABLE `{P}.{DS}.daily_revenue`")
    c.copy_table(f"{P}.{DS}.daily_revenue@{before}", f"{P}.{DS}.daily_revenue",
                 job_config=bigquery.CopyJobConfig(labels={"lab": "ch33"})).result()
    _, rows = run(c, f"SELECT day, pence FROM `{P}.{DS}.daily_revenue`")
    print(f"  back with a time travel copy in {time.time() - t0:.1f} s: {[(str(r.day), r.pence) for r in rows]}")


def runbook():
    """The day-two checks, each one query, and the monthly bill so far."""
    c = clients.bq()
    _, rows = run(c, f"""SELECT 'payments_raw' AS t, CAST(MAX(dt) AS STRING) AS newest FROM `{P}.{LANDING}.payments_raw`
        UNION ALL SELECT 'dock_status', FORMAT_TIMESTAMP('%Y-%m-%d %H:%M', MAX(ts)) FROM `{P}.{LANDING}.dock_status`
        UNION ALL SELECT 'trips', FORMAT_TIMESTAMP('%Y-%m-%d %H:%M', MAX(start_date)) FROM `{P}.{CORE}.trips`
        ORDER BY 1""", label="1. freshness: the newest data in each feed")
    for r in rows:
        print(f"   {r.t:14s} newest {r.newest}")
    _, rows = run(c, """SELECT COUNTIF(error_result IS NOT NULL) AS failed, COUNT(*) AS jobs,
          SUM(total_bytes_billed) AS billed, MAX(total_bytes_billed) AS biggest
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)""",
                  label="2. the last 24 hours in the whole project: failed jobs, bytes billed, the biggest query")
    r = rows[0]
    print(f"   {r.jobs:,} jobs, {r.failed} failed, {size(r.billed or 0)} billed, biggest single query {size(r.biggest or 0)}")
    _, rows = run(c, """SELECT SUM(total_bytes_billed) AS billed FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MONTH)""", label="3. the month's query bill so far (the whole project)")
    b = rows[0].billed or 0
    print(f"   {size(b)} = {b / 2**40:.3f} TiB of the free 1 TiB; USD {b / 2**40 * 6.25:.2f} at list price")
    phys = 0
    for ds in (CORE, LANDING):
        for t in c.list_tables(f"{P}.{ds}"):
            st, tb = rest("GET", f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}/datasets/{ds}/tables/{t.table_id}")
            phys += int(tb.get("numTotalPhysicalBytes") or 0)
    bucket = sum(x.size for x in clients.gcs().list_blobs(config.BUCKET))
    print(f"4. storage: {size(phys)} physical in BigQuery (free up to 10 GiB), {size(bucket)} in the raw bucket"
          f" (USD {bucket / 2**30 * 0.02:.3f} a month)")
    st, d = rest("GET", f"https://bigqueryreservation.googleapis.com/v1/projects/{P}/locations/EU/reservations")
    print(f"5. nothing paid left running: reservations in EU {[x['name'].split('/')[-1] for x in d.get('reservations', [])]}")
    st, d = rest("GET", f"https://bigqueryreservation.googleapis.com/v1/projects/{P}/locations/EU/reservations/-/assignments")
    print(f"   assignments in EU {[x['name'].split('/')[-1] for x in d.get('assignments', [])]}")
    st, d = rest("GET", f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}/jobs",
                 params={"stateFilter": "running", "allUsers": "true", "maxResults": 50})
    print(f"   running BigQuery jobs in the project: {len(d.get('jobs', []))}")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT COUNT(*) AS jobs, COUNTIF(error_result IS NOT NULL) AS failed, SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch33')""")
    r = rows[0]
    print(f"  {r.jobs} jobs ({r.failed} failed on purpose), billed {size(r.billed or 0)}: USD"
          f" {(r.billed or 0) / 2**40 * 6.25:.4f} at list price, 0 inside the free 1 TiB")


def cleanup():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted")
    print(f"datasets named {DS}: {[d.dataset_id for d in c.list_datasets() if d.dataset_id == DS]}")
    if os.path.exists(STATE):
        os.remove(STATE)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

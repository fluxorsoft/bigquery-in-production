"""Chapter 17, editions, slots and reservations: the steps run.sh calls one by one (python reservations.py <step>).

The same three heavy queries on the real history run twice: on demand (billed by bytes), then in an Enterprise
reservation with baseline 0 and autoscaling to 50 slots, assigned to the project for QUERY jobs (billed by slots).
The reservation and its assignment are deleted at the end, also after a failure (run.sh calls `teardown`).
"""
import glob
import json
import os
import sys
import threading
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, sql_file

P = config.PROJECT
LOC = config.BQ_LOCATION                   # reservations live in the same location as the data: EU
RES_ID = "nl-ch17-enterprise"
API = f"https://bigqueryreservation.googleapis.com/v1/projects/{P}/locations/{LOC}"
RUN = os.environ.get("BQP_LAB_START", "0")
HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch17-{RUN}.json")
ON_DEMAND_PER_TIB = 6.25                   # EU, USD, after the free 1 TiB a month
ENTERPRISE_SLOT_HOUR = 0.066               # EU Enterprise pay as you go, USD (Cloud Billing Catalog, 2026-12-17)


def _queries():
    for path in sorted(glob.glob(os.path.join(HERE, "workload", "*.sql"))):
        yield os.path.basename(path).split("_")[0], os.path.basename(path), sql_file(path)


def _save(key, value):
    data = json.load(open(STATE)) if os.path.exists(STATE) else {}
    data[key] = value
    json.dump(data, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _run(model, name, q, sql):
    """Run one workload query with the cache off and a per-run comment, labelled with the pricing model."""
    c = clients.bq()
    cfg = bigquery.QueryJobConfig(use_query_cache=False, maximum_bytes_billed=50 * 2**30,
                                  labels={"lab": "ch17", "model": model, "q": q})
    t0 = time.time()
    job = c.query(f"-- run {RUN} {model}\n{sql}", job_config=cfg)
    rows = list(job.result())
    wall = time.time() - t0
    st = job._properties["statistics"]
    el = (job.ended - job.started).total_seconds()
    res = st.get("reservation_id") or (st.get("query", {}).get("reservationUsage") or [{}])[0].get("name")
    print(f"  {name}: bytes_billed={job.total_bytes_billed:,} ({clients.size(job.total_bytes_billed)})"
          f" slot_ms={job.slot_millis:,} elapsed_s={el:.1f} average_slots={job.slot_millis / 1000 / max(el, 0.001):.0f}"
          f" reservation={res or 'none (on demand)'}", flush=True)
    return job, rows, wall


def prices():
    print(f"on demand (EU): USD {ON_DEMAND_PER_TIB} per TiB billed, first 1 TiB a month free; up to about 2,000"
          " slots a project, shared, no slot bill")
    print(f"Enterprise edition (EU), pay as you go: USD {ENTERPRISE_SLOT_HOUR} per slot-hour, billed per second for"
          " the slots the autoscaler holds (baseline + autoscaled), 1 minute minimum")
    print(f"so 50 slots for one hour = USD {50 * ENTERPRISE_SLOT_HOUR:.2f}; 50 slots for 30 minutes ="
          f" USD {25 * ENTERPRISE_SLOT_HOUR:.2f}")


def on_demand():
    """The workload on demand: no reservation exists, so BigQuery bills the bytes."""
    st, body = rest("GET", f"{API}/reservations")
    mine = [r["name"].split("/")[-1] for r in body.get("reservations", [])] if st == 200 else body
    print(f"reservations in {LOC} before the lab: {mine or 'none'}")
    st, body = rest("GET", f"{API}/reservations/-/assignments")
    print(f"assignments in {LOC} before the lab: {[a['name'].split('/')[-1] for a in body.get('assignments', [])] or 'none'}")
    for q, name, sql in _queries():
        job, rows, _ = _run("ondemand", name, q, sql)
        if q == "q1":
            print("    idle gaps (median minutes) by year: "
                  + ", ".join(f"{r.year} {r.median_idle_min}" for r in rows))
        elif q == "q2":
            top = rows[-3] if len(rows) >= 3 else rows[0]
            print(f"    {len(rows)} rows; busiest pair in {top.year}: {top.start_station_id} to {top.end_station_id},"
                  f" {top.trips:,} trips, {top.bikes:,} bikes, median {top.median_s} s")
        else:
            r = rows[0]
            print(f"    {r.station_days:,} station-days with a 28-day average of 5 or more; {r.spikes:,} days above"
                  f" three times the average; biggest ratio {r.biggest_ratio}")


def reserve():
    """An Enterprise reservation, baseline 0, autoscaling to 50 slots; then an assignment of the project for QUERY."""
    t0 = time.time()
    body = {"slotCapacity": 0, "edition": "ENTERPRISE", "autoscale": {"maxSlots": 50}, "ignoreIdleSlots": False}
    st, r = rest("POST", f"{API}/reservations", body, params={"reservationId": RES_ID})
    if st != 200:
        print(f"create reservation: HTTP {st} {json.dumps(r)[:400]}")
        sys.exit(1)
    print(f"reservation {RES_ID}: edition {r.get('edition')}, baseline {r.get('slotCapacity', 0)},"
          f" autoscale max {r.get('autoscale', {}).get('maxSlots')}, current autoscale"
          f" {r.get('autoscale', {}).get('currentSlots', 0)}, ignore idle slots {r.get('ignoreIdleSlots', False)}"
          f" ({time.strftime('%H:%M:%S', time.gmtime())} UTC)")
    _save("reservation_created", time.time())
    st, a = rest("POST", f"{API}/reservations/{RES_ID}/assignments",
                 {"assignee": f"projects/{P}", "jobType": "QUERY"})
    if st != 200:
        print(f"create assignment: HTTP {st} {json.dumps(a)[:400]}")
        sys.exit(1)
    print(f"assignment {a['name'].split('/')[-1]}: assignee {a['assignee']}, job type {a['jobType']}, state {a['state']}"
          f" ({time.time() - t0:.1f} s after the reservation request)")
    # When does a new query start using it? A small probe query every 15 s until the job names the reservation,
    # then until three probes in a row do (a recorded run saw one probe in the reservation and the next query not).
    c = clients.bq()
    first, row = None, 0
    for i in range(60):
        job = c.query(f"-- probe {RUN} {i}\nSELECT COUNT(*) FROM `{P}.{config.CORE}.stations`",
                      job_config=bigquery.QueryJobConfig(use_query_cache=False, labels={"lab": "ch17", "model": "probe"}))
        job.result()
        res = job._properties["statistics"].get("reservation_id")
        if res and first is None:
            first = time.time() - t0
            print(f"a probe query ran in the reservation {first:.0f} s after the assignment was made"
                  f" (reservation_id {res}; {i} earlier probes ran on demand)")
        elif first is not None and not res:
            print(f"  +{time.time() - t0:.0f} s: the next probe ran ON DEMAND again: the assignment is not yet in"
                  " force everywhere")
        row = row + 1 if res else 0
        if row == 3:
            print(f"three probes in a row ran in the reservation by {time.time() - t0:.0f} s after the assignment")
            return
        time.sleep(15 if first is None else 5)
    print(f"no probe query used the reservation within {time.time() - t0:.0f} s")


def _watch(stop, samples):
    """Read the reservation every 2 s: how many slots does the autoscaler hold right now?"""
    while not stop.is_set():
        st, r = rest("GET", f"{API}/reservations/{RES_ID}")
        if st == 200:
            if not samples:
                print(f"  first read of the reservation: autoscale {r.get('autoscale')}", flush=True)
            cur = r.get("autoscale", {}).get("currentSlots")
            samples.append((time.time(), None if cur is None else int(cur)))
        stop.wait(2)


def reserved():
    """The same workload in the reservation, while a thread records the autoscaler's slots."""
    samples, stop = [], threading.Event()
    th = threading.Thread(target=_watch, args=(stop, samples), daemon=True)
    th.start()
    time.sleep(4)
    t0 = time.time()
    for q, name, sql in _queries():
        for attempt in range(3):
            job, _, _ = _run("enterprise", name, q, sql)
            if job._properties["statistics"].get("reservation_id"):
                break
            print(f"    {name} ran on demand, not in the reservation: run it again (left out of step 5)", flush=True)
    print(f"  workload took {time.time() - t0:.0f} s of wall time in the reservation")
    time.sleep(70)          # keep watching: how long does the autoscaler hold the slots after the last query?
    stop.set()
    th.join()
    if all(n is None for _, n in samples):
        print(f"  the reservations API never reported autoscale.currentSlots ({len(samples)} reads, every 2 s, during"
              " and 70 s after the workload): what the autoscaler held comes from RESERVATIONS_TIMELINE (step 7)")
        return
    samples = [(ts, n or 0) for ts, n in samples]
    changes = []
    for ts, n in samples:
        if not changes or changes[-1][1] != n:
            changes.append((ts, n))
    print("  autoscaler (currentSlots, read every 2 s): "
          + "; ".join(f"+{ts - samples[0][0]:.0f} s: {n}" for ts, n in changes))
    held = sum((samples[i + 1][0] - samples[i][0]) * samples[i][1] for i in range(len(samples) - 1))
    print(f"  slots held by the autoscaler over the run: {held:,.0f} slot-seconds = {held / 3600:.3f} slot-hours"
          f" = USD {held / 3600 * ENTERPRISE_SLOT_HOUR:.4f} at USD {ENTERPRISE_SLOT_HOUR} per slot-hour"
          f" (peak {max(n for _, n in samples) if samples else 0} slots)")
    _save("held_slot_s", held)


def compare():
    """INFORMATION_SCHEMA.JOBS: the same queries side by side, and what each model would bill."""
    c = clients.bq()
    since = int(RUN)
    _, rows = clients.run(c, f"""
        SELECT (SELECT value FROM UNNEST(labels) WHERE key = 'q') AS q,
               (SELECT value FROM UNNEST(labels) WHERE key = 'model') AS model,
               ANY_VALUE(reservation_id) AS reservation_id, SUM(total_bytes_billed) AS billed,
               SUM(total_slot_ms) AS slot_ms, SUM(TIMESTAMP_DIFF(end_time, start_time, MILLISECOND)) AS elapsed_ms
        FROM `region-{LOC.lower()}`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({since}) AND job_type = 'QUERY'
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch17')
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'model' AND value IN ('ondemand', 'enterprise'))
          AND NOT (reservation_id IS NULL
                   AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'model' AND value = 'enterprise'))
        GROUP BY q, model ORDER BY q, model DESC""")
    tot = {"ondemand": [0, 0, 0], "enterprise": [0, 0, 0]}
    print("  query  model       reservation                 bytes billed   slot-ms     elapsed  average slots")
    for r in rows:
        print(f"  {r.q:<6} {r.model:<11} {(r.reservation_id or '(on demand)').split('.')[-1]:<27}"
              f" {clients.size(r.billed):>10} {r.slot_ms:>11,} {r.elapsed_ms / 1000:>7.1f} s {r.slot_ms / r.elapsed_ms:>8.0f}")
        t = tot[r.model]
        t[0] += r.billed or 0
        t[1] += r.slot_ms
        t[2] += r.elapsed_ms
    od, en = tot["ondemand"], tot["enterprise"]
    print(f"  on demand: {clients.size(od[0])} billed = USD {od[0] / 2**40 * ON_DEMAND_PER_TIB:.4f} at USD 6.25/TiB"
          f" (USD 0 inside the free 1 TiB); {od[1]:,} slot-ms in {od[2] / 1000:.0f} s")
    print(f"  reservation: {clients.size(en[0])} 'billed' bytes (not charged in a reservation); {en[1]:,} slot-ms"
          f" in {en[2] / 1000:.0f} s; slot-ms as slot-hours: {en[1] / 3.6e6:.3f} = USD"
          f" {en[1] / 3.6e6 * ENTERPRISE_SLOT_HOUR:.4f} if only the used slots were billed")
    _save("used_slot_ms", en[1])
    held = _load().get("held_slot_s")
    if held:
        print(f"  but the autoscaler bills what it holds, not what the queries use: {held / 3600:.3f} slot-hours ="
              f" USD {held / 3600 * ENTERPRISE_SLOT_HOUR:.4f} ({held / 1000 / max(en[1] / 1e6, 1e-9):.1f} times the"
              " slot time the queries used)")
    # peak slots per second from JOBS_TIMELINE
    _, rows = clients.run(c, f"""
        SELECT (SELECT value FROM UNNEST(j.labels) WHERE key = 'model') AS model,
               MAX(t.period_slot_ms) / 1000 AS peak_slots
        FROM `region-{LOC.lower()}`.INFORMATION_SCHEMA.JOBS_TIMELINE_BY_USER t
        JOIN `region-{LOC.lower()}`.INFORMATION_SCHEMA.JOBS_BY_USER j USING (job_id)
        WHERE t.job_creation_time >= TIMESTAMP_SECONDS({since}) AND j.creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(j.labels) WHERE key = 'lab' AND value = 'ch17')
          AND EXISTS (SELECT 1 FROM UNNEST(j.labels) WHERE key = 'model' AND value IN ('ondemand', 'enterprise'))
          AND NOT (j.reservation_id IS NULL
                   AND EXISTS (SELECT 1 FROM UNNEST(j.labels) WHERE key = 'model' AND value = 'enterprise'))
        GROUP BY model ORDER BY model DESC""")
    for r in rows:
        print(f"  JOBS_TIMELINE: peak slots in one second, {r.model}: {r.peak_slots:,.0f}")


def timeline():
    """RESERVATIONS_TIMELINE: BigQuery's own record of the reservation, second by second (it lags some minutes)."""
    c = clients.bq()
    for attempt in range(12):
        try:
            _, rows = clients.run(c, f"""
                SELECT period_start, MAX(d.autoscale_current_slots) AS peak, SUM(d.autoscale_current_slots) AS slot_s,
                       MAX(d.slots_assigned) AS baseline, ANY_VALUE(autoscale.max_slots) AS max_slots
                FROM `region-{LOC.lower()}`.INFORMATION_SCHEMA.RESERVATIONS_TIMELINE, UNNEST(per_second_details) d
                WHERE reservation_id LIKE '%.{RES_ID}' AND period_start >= TIMESTAMP_SECONDS({int(RUN)})
                GROUP BY period_start ORDER BY period_start""")
        except exceptions.GoogleAPICallError as e:
            print(f"  RESERVATIONS_TIMELINE: {err(e)[:300]}")
            return
        made, gone = _load().get("reservation_created"), _load().get("reservation_deleted")
        minutes = int(((gone or time.time()) - (made or time.time())) // 60) + 1
        if len(rows) >= minutes or attempt == 11:
            break
        time.sleep(30)
    print(f"  {len(rows)} minute rows (the reservation lived about {minutes} minutes):")
    total = 0
    for r in rows:
        total += r.slot_s or 0
        print(f"    {r.period_start:%H:%M} baseline {r.baseline}, autoscaled slots peak {r.peak} of {r.max_slots},"
              f" {r.slot_s or 0:,} slot-seconds")
    print(f"  autoscaled slot-seconds in the timeline: {total:,} = {total / 3600:.3f} slot-hours ="
          f" USD {total / 3600 * ENTERPRISE_SLOT_HOUR:.4f}")
    used = _load().get("used_slot_ms")
    if used and total:
        print(f"  the workload's queries used {used / 1000:,.0f} slot-seconds: the autoscaler held"
              f" {total / (used / 1000):.1f} times what they used (it scales in steps of 50 and holds slots for at"
              " least a minute)")


def teardown():
    """Remove the assignment, then the reservation; then list, to prove nothing is left."""
    st, body = rest("GET", f"{API}/reservations/{RES_ID}/assignments")
    for a in body.get("assignments", []) if st == 200 else []:
        st2, _ = rest("DELETE", f"https://bigqueryreservation.googleapis.com/v1/{a['name']}")
        print(f"assignment {a['name'].split('/')[-1]} deleted: HTTP {st2}")
    st, _ = rest("DELETE", f"{API}/reservations/{RES_ID}")
    if st == 200:
        made = _load().get("reservation_created")
        _save("reservation_deleted", time.time())
        print(f"reservation {RES_ID} deleted ({time.strftime('%H:%M:%S', time.gmtime())} UTC"
              + (f", {(time.time() - made) / 60:.1f} minutes after it was made)" if made else ")"))
    elif st != 404:
        print(f"delete reservation: HTTP {st}")
    st, body = rest("GET", f"{API}/reservations")
    print(f"reservations in {LOC} now: {[r['name'].split('/')[-1] for r in body.get('reservations', [])] or 'none'}")
    st, body = rest("GET", f"{API}/reservations/-/assignments")
    print(f"assignments in {LOC} now: {[a['name'].split('/')[-1] for a in body.get('assignments', [])] or 'none'}")


def after():
    """Queries straight after the reservation is gone: when do they run on demand again?"""
    c = clients.bq()
    t0, seen = time.time(), set()
    for i in range(60):
        try:
            job = c.query(f"-- after {RUN} {i}\nSELECT COUNT(*) FROM `{P}.{config.CORE}.stations`",
                          job_config=bigquery.QueryJobConfig(use_query_cache=False,
                                                             labels={"lab": "ch17", "model": "probe"}))
            job.result()
            res = job._properties["statistics"].get("reservation_id")
            if not res:
                print(f"  +{time.time() - t0:.0f} s: a probe query ran on demand again")
                return
            if "res" not in seen:
                print(f"  +{time.time() - t0:.0f} s: a probe query still ran in {res.split('.')[-1]}")
                seen.add("res")
        except exceptions.GoogleAPICallError as e:
            if "err" not in seen:
                print(f"  +{time.time() - t0:.0f} s: a probe query was REFUSED {err(e)[:300]}")
                seen.add("err")
        time.sleep(10)
    print(f"  probe queries still not on demand after {time.time() - t0:.0f} s")


def jobs():
    c = clients.bq()
    _, rows = clients.run(c, f"""SELECT COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed, SUM(total_slot_ms) AS slot_ms
        FROM `region-{LOC.lower()}`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)}) AND job_type = 'QUERY'
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch17')""")
    r = rows[0]
    print(f"lab ch17: {r.jobs} query jobs, {clients.size(r.billed)} billed on demand or counted in the reservation,"
          f" {r.slot_ms / 3.6e6:.2f} slot-hours")
    if os.path.exists(STATE):
        os.remove(STATE)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

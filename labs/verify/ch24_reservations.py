"""Live checks for chapter 24, section 24.6: what a reservation of fewer than 50 slots gets when you create it, and
two continuous queries sharing one Enterprise reservation (baseline 0, autoscale max 50).

Steps (python labs/verify/ch24_reservations.py <step>):
  small    create reservations with autoscale max 20 and with a baseline of 20 (no commitment); print the answers
  shared   reservation nl-ch24-shared (Enterprise, baseline 0, max 50) with a CONTINUOUS assignment for the project,
           two continuous queries (as you) copying new rows of one small table into two tables, rows added every
           20 s for about 6 minutes; then both cancelled, the assignment and reservation deleted (also on failure)
  after    the two jobs and the reservation's minutes from INFORMATION_SCHEMA
  cleanup  cancel, delete the assignment, the reservation and nl_scratch_ch24; list what is left
Cost: the shared step holds 50 autoscaled Enterprise slots for about 8 minutes, about USD 0.45 (USD 0.066 a
slot-hour in EU); everything else is free.
"""
import datetime as dt
import json
import os
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, run

P = config.PROJECT
RES_API = f"https://bigqueryreservation.googleapis.com/v1/projects/{P}/locations/EU"
RES_ID = "nl-ch24-shared"
DS = "nl_scratch_ch24"
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), "nl-verify-ch24.json")


def _now():
    return dt.datetime.now(dt.timezone.utc)


def _save(**kw):
    d = json.load(open(STATE)) if os.path.exists(STATE) else {}
    d.update(kw)
    json.dump(d, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def small():
    for rid, body in (("nl-ch24-max20", {"edition": "ENTERPRISE", "slotCapacity": 0, "autoscale": {"maxSlots": 20}}),
                      ("nl-ch24-base20", {"edition": "ENTERPRISE", "slotCapacity": 20})):
        st, r = clients.rest("POST", f"{RES_API}/reservations", body, params={"reservationId": rid})
        shown = json.dumps(body)
        if st == 200:
            print(f"{shown}: ACCEPTED (baseline {r.get('slotCapacity', 0)}, max {r.get('autoscale', {}).get('maxSlots')})")
            clients.rest("DELETE", f"{RES_API}/reservations/{rid}")
            print(f"  deleted {_now():%H:%M:%S} UTC")
        else:
            print(f"{shown}: REFUSED HTTP {st}: {r.get('error', {}).get('message', r)}")


def _feed(c, n):
    run(c, f"""INSERT INTO `{P}.{DS}.readings` (dock_id, ts, bikes)
        SELECT id, CURRENT_TIMESTAMP(), CAST(FLOOR(RAND() * 3) AS INT64) FROM UNNEST(GENERATE_ARRAY(1, {n})) id""")


def shared():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    c.create_dataset(ds, exists_ok=True)
    for t in ("readings", "alerts_a", "alerts_b"):
        run(c, f"CREATE OR REPLACE TABLE `{P}.{DS}.{t}` (dock_id INT64, ts TIMESTAMP, bikes INT64)")
    print(f"dataset {DS}: readings, alerts_a, alerts_b")
    try:
        st, r = clients.rest("POST", f"{RES_API}/reservations",
                             {"edition": "ENTERPRISE", "slotCapacity": 0, "autoscale": {"maxSlots": 50}},
                             params={"reservationId": RES_ID})
        if st != 200:
            raise SystemExit(f"create reservation: HTTP {st} {json.dumps(r)[:300]}")
        made = _now()
        _save(reservation_created=made.isoformat())
        print(f"reservation {RES_ID}: Enterprise, baseline 0, autoscale max 50, created {made:%H:%M:%S} UTC")
        st, a = clients.rest("POST", f"{RES_API}/reservations/{RES_ID}/assignments",
                             {"assignee": f"projects/{P}", "jobType": "CONTINUOUS"})
        if st != 200:
            raise SystemExit(f"create assignment: HTTP {st} {json.dumps(a)[:300]}")
        print(f"assignment: the project, job type CONTINUOUS, {_now():%H:%M:%S} UTC")
        _feed(c, 5)
        jobs = {}
        for name in ("a", "b"):
            cfg = bigquery.QueryJobConfig(labels={"lab": "verify-ch24"})
            cfg._properties["query"]["continuous"] = True
            sql = f"""INSERT INTO `{P}.{DS}.alerts_{name}` (dock_id, ts, bikes)
                SELECT dock_id, ts, bikes FROM APPENDS(TABLE `{P}.{DS}.readings`, CURRENT_TIMESTAMP() - INTERVAL 1 MINUTE)
                WHERE bikes <= 1"""
            for attempt in range(10):
                job = c.query(sql, job_config=cfg, job_id_prefix=f"nl-ch24-shared-{name}-")
                time.sleep(10)
                job.reload()
                if job.state != "DONE":
                    break
                print(f"  query {name}: refused for now: {(job.error_result or {}).get('message', '')[:160]}")
                time.sleep(20)
            else:
                raise SystemExit(f"continuous query {name} refused 10 times")
            jobs[name] = job
            print(f"continuous query {name} submitted {_now():%H:%M:%S} UTC: state {job.state} 10 s later")
        _save(jobs=[j.job_id for j in jobs.values()])
        t0 = time.time()
        sent = 5
        while time.time() - t0 < 360:
            _feed(c, 5)
            sent += 5
            time.sleep(20)
        for j in jobs.values():
            j.reload()
        print(f"after {time.time() - t0:.0f} s: {sent} rows written; query states {[j.state for j in jobs.values()]}")
        time.sleep(30)
        _, rows = run(c, f"""SELECT (SELECT COUNT(*) FROM `{P}.{DS}.readings` WHERE bikes <= 1) AS expected,
            (SELECT COUNT(*) FROM `{P}.{DS}.alerts_a`) AS a, (SELECT COUNT(*) FROM `{P}.{DS}.alerts_b`) AS b""")
        r = rows[0]
        print(f"rows with bikes <= 1 written: {r.expected}; copied by query a: {r.a}; by query b: {r.b}")
    finally:
        cleanup(drop_dataset=False)


def after():
    s = _load()
    c = clients.bq()
    ids = ", ".join(f"'{j}'" for j in s.get("jobs", []))
    _, rows = run(c, f"""SELECT job_id, state, creation_time, end_time, total_slot_ms, reservation_id,
        error_result.message AS msg FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE job_id IN ({ids or "''"}) ORDER BY job_id""")
    for x in rows:
        mins = (x.end_time - x.creation_time).total_seconds() / 60 if x.end_time else 0
        print(f"  {x.job_id[:16]}...: state {x.state}, ran {mins:.1f} min, slot time {(x.total_slot_ms or 0) / 3_600_000:.3f}"
              f" slot-hours (average {(x.total_slot_ms or 0) / 60000 / max(mins, 1):.1f} slots),"
              f" reservation {str(x.reservation_id).split('.')[-1]}, {(x.msg or '')[:70]}")
    _, rows = run(c, f"""SELECT period_start, autoscale.current_slots AS slots
        FROM `region-eu`.INFORMATION_SCHEMA.RESERVATIONS_TIMELINE
        WHERE reservation_name = '{RES_ID}' AND period_start >= TIMESTAMP('{s.get('reservation_created')}')
        ORDER BY period_start""")
    busy = [x for x in rows if (x.slots or 0) > 0]
    sm = sum(x.slots or 0 for x in rows)
    print(f"reservation timeline: {len(rows)} minutes; autoscaled slot values seen {sorted({x.slots or 0 for x in rows})};"
          f" above 0 in {len(busy)} minutes" + (f" ({busy[0].period_start:%H:%M} to {busy[-1].period_start:%H:%M} UTC)" if busy else ""))
    print(f"  slot-minutes {sm:,} = {sm / 60:.2f} slot-hours = USD {sm / 60 * 0.066:.3f} at USD 0.066 a slot-hour")


def cleanup(drop_dataset=True):
    c = clients.bq()
    for j in c.list_jobs(state_filter="running", min_creation_time=_now() - dt.timedelta(hours=3)):
        if j.job_id.startswith("nl-ch24-shared-"):
            c.cancel_job(j.job_id)
            print(f"cancelled {j.job_id[:18]}... {_now():%H:%M:%S} UTC")
    st, b = clients.rest("GET", f"{RES_API}/reservations/{RES_ID}/assignments")
    for a in b.get("assignments", []) if st == 200 else []:
        s2, _ = clients.rest("DELETE", f"https://bigqueryreservation.googleapis.com/v1/{a['name']}")
        print(f"assignment deleted (HTTP {s2}) {_now():%H:%M:%S} UTC")
    for attempt in range(12):
        st, b = clients.rest("DELETE", f"{RES_API}/reservations/{RES_ID}")
        if st < 300 or st == 404:
            break
        time.sleep(15)
    print(f"reservation {RES_ID}: {'deleted' if st < 300 else 'not there' if st == 404 else f'HTTP {st}'} {_now():%H:%M:%S} UTC")
    if drop_dataset:
        c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
        print(f"dataset {DS} deleted")
    st, b = clients.rest("GET", f"{RES_API}/reservations")
    print(f"listing: reservations in EU {[x['name'].split('/')[-1] for x in b.get('reservations', [])]}")
    st, b = clients.rest("GET", f"{RES_API}/reservations/-/assignments")
    print(f"listing: assignments in EU {[x['name'].split('/')[-1] for x in b.get('assignments', [])]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

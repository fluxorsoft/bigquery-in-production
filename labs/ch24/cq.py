"""Chapter 24, real-time analytics: the steps run.sh calls one by one (python cq.py <step>).

An Enterprise reservation in EU with baseline 0 and autoscaling to 50 slots, assigned to the project for CONTINUOUS
jobs; a continuous query over dock status that sends an alert to Pub/Sub for every dock about to run empty; the
chapter 6 generator writing dock status through the Storage Write API; a subscriber that measures how long a row
takes to become an alert. A continuous query that exports to Pub/Sub must run as a service account.
"""
import datetime as dt
import json
import os
import statistics
import subprocess
import sys
import threading
import time

from google.cloud import bigquery
from google.cloud.bigquery_storage_v1 import BigQueryWriteClient

from northlight import clients, config, gen
from northlight.clients import err, run, sql_file

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "ch06"))
import streaming as ch06  # noqa: E402  the dock status proto message and Write API helpers from chapter 6

P = config.PROJECT
SCRATCH = "nl_scratch_ch24"
# A new table name on every run: the Write API cannot open a stream for a while on a table that was dropped and
# made again under the same name (chapter 6; it happened here too: "There was a problem opening the stream")
TNAME = f"ch24_dock_status_{os.environ.get('BQP_LAB_START', '0')}"
TABLE = f"{P}.{SCRATCH}.{TNAME}"
TOPIC, SUB = "nl-ch24-empty-dock-alerts", "nl-ch24-empty-dock-alerts-pull"
SA_NAME = "nl-ch24-cq"
SA = f"{SA_NAME}@{P}.iam.gserviceaccount.com"
RES_ID = "nl-ch24-cq"
RES_API = f"https://bigqueryreservation.googleapis.com/v1/projects/{P}/locations/EU"
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch24-{os.environ.get('BQP_LAB_START', '0')}.json")
UTC = dt.timezone.utc
EVERY = 5                     # seconds between dock status readings
AFTER_FIRST_ALERT = 12 * 60   # keep writing this long after the first alert arrives
MAX_RUN = 35 * 60             # and never longer than this in all


def _now():
    return dt.datetime.now(UTC)


def _save(**kw):
    s = json.load(open(STATE)) if os.path.exists(STATE) else {}
    s.update(kw)
    json.dump(s, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _gcloud(*args):
    return subprocess.run([clients.GCLOUD, *args, f"--project={P}", "--quiet"], capture_output=True, text=True)


def _pubsub():
    from google.cloud import pubsub_v1
    return pubsub_v1.PublisherClient(credentials=clients.creds()), pubsub_v1.SubscriberClient(credentials=clients.creds())


# ---- set up ------------------------------------------------------------------------------------------------------

def setup():
    c = clients.bq()
    c.delete_dataset(f"{P}.{SCRATCH}", delete_contents=True, not_found_ok=True)
    ds = bigquery.Dataset(f"{P}.{SCRATCH}")
    ds.location, ds.labels = config.BQ_LOCATION, dict(config.LABELS)
    ds.default_table_expiration_ms = 24 * 3600 * 1000
    c.create_dataset(ds)
    run(c, ch06.DOCK_DDL.format(t=TABLE).replace("partition_expiration_days = 90, ", ""))
    print(f"table {SCRATCH}.{TNAME} (same shape as northlight_landing.dock_status)")
    pub, sub = _pubsub()
    topic, subscription = pub.topic_path(P, TOPIC), sub.subscription_path(P, SUB)
    pub.create_topic(request={"name": topic, "labels": {"lab": "ch24"}})
    sub.create_subscription(request={"name": subscription, "topic": topic, "ack_deadline_seconds": 30,
                                     "message_retention_duration": {"seconds": 3600}, "labels": {"lab": "ch24"}})
    print(f"Pub/Sub topic {TOPIC} and pull subscription {SUB} (the vans' side)")
    r = _gcloud("iam", "service-accounts", "create", SA_NAME, "--display-name=Northlight ch24 continuous query",
                "--format=none")
    if r.returncode != 0:
        raise SystemExit(f"create service account {SA_NAME}: BLOCKED {r.stderr.strip()[-300:]}")
    print(f"service account {SA_NAME} (a continuous query that exports to Pub/Sub must run as one)")
    for attempt in range(12):
        try:
            tb = c.get_table(TABLE)
            pol = c.get_iam_policy(tb)
            pol.bindings.append({"role": "roles/bigquery.dataViewer", "members": {f"serviceAccount:{SA}"}})
            c.set_iam_policy(tb, pol)
            break
        except Exception as e:  # noqa: BLE001 a new account takes a moment to be grantable
            if attempt == 11 or "does not exist" not in str(e):
                raise
            time.sleep(10)
    print("  BigQuery Data Viewer on the dock status table only (read it and export from it)")
    for attempt in range(12):
        try:
            tp = pub.get_iam_policy(request={"resource": topic})
            tp.bindings.add(role="roles/pubsub.publisher", members=[f"serviceAccount:{SA}"])
            # Publisher is not enough: BigQuery reads the topic first (the first recording failed with "does not
            # have permission to access the topic; failed to get topic schema"), which needs pubsub.topics.get
            tp.bindings.add(role="roles/pubsub.viewer", members=[f"serviceAccount:{SA}"])
            pub.set_iam_policy(request={"resource": topic, "policy": tp})
            break
        except Exception as e:  # noqa: BLE001 a new account takes a moment to be known everywhere
            if attempt == 11 or "does not exist" not in str(e):
                raise
            if attempt == 0:
                print(f"  topic grant refused for now: {err(e)[:140]} (waiting)")
            time.sleep(10)
    print("  Pub/Sub Publisher and Pub/Sub Viewer on the alert topic only")
    print("waiting 60 s for the grants to take effect")
    time.sleep(60)


def reservation():
    t0 = time.time()
    st, r = clients.rest("POST", f"{RES_API}/reservations",
                         {"edition": "ENTERPRISE", "slotCapacity": 0, "autoscale": {"maxSlots": 50}},
                         params={"reservationId": RES_ID})
    if st >= 300:
        raise SystemExit(f"create reservation: HTTP {st} {json.dumps(r)[:400]}")
    made = _now()
    print(f"reservation {RES_ID}: edition {r.get('edition')}, baseline {r.get('slotCapacity', 0)} slots,"
          f" autoscale max {r.get('autoscale', {}).get('maxSlots')} slots, created {made:%H:%M:%S} UTC")
    st, a = clients.rest("POST", f"{RES_API}/reservations/{RES_ID}/assignments",
                         {"assignee": f"projects/{P}", "jobType": "CONTINUOUS"})
    if st >= 300:
        raise SystemExit(f"create assignment: HTTP {st} {json.dumps(a)[:400]}")
    print(f"assignment: assignee {a['assignee'].replace(P, 'your-project-id')}, job type {a['jobType']},"
          f" state {a.get('state')} ({time.time() - t0:.0f} s)")
    _save(reservation_created=made.isoformat(), assignment=a["name"])


# ---- the live run ------------------------------------------------------------------------------------------------

class Receiver:
    def __init__(self):
        self.msgs, self.lock = [], threading.Lock()

    def __call__(self, m):
        got = _now()
        try:
            body = json.loads(m.data)
            ts = dt.datetime.fromisoformat(body["ts"].replace("Z", "+00:00"))
        except (ValueError, KeyError):
            body, ts = {}, None
        with self.lock:
            self.msgs.append({"dock_id": body.get("dock_id"), "ts": ts, "published": m.publish_time,
                              "received": got, "attr": dict(m.attributes)})
        m.ack()


def live():
    c = clients.bq()
    sts = ch06._stations()
    pub, sub = _pubsub()
    rec = Receiver()
    future = sub.subscribe(sub.subscription_path(P, SUB), callback=rec)

    wc = BigQueryWriteClient(credentials=clients.creds())
    parent = f"{wc.table_path(P, SCRATCH, TNAME)}/streams/_default"
    # One reading of every dock first: the first append to a table made minutes ago can take a while (the first
    # recording waited about 90 s), and the clock for the alerts should not start until the writer is ready
    t0 = time.time()
    while True:
        warm = list(gen.dock_status(sts, _now().replace(microsecond=0), 1, EVERY))
        try:
            conn = ch06._stream(wc, parent)
            ch06._append(conn, warm).result()
            break
        except Exception as e:  # noqa: BLE001
            if time.time() - t0 > 600:
                raise
            print(f"  first append refused for now: {err(e)[:120]} (waiting)", flush=True)
            time.sleep(20)
    sent = len(warm)
    expected = sum(1 for e in warm if e["status"] == "in_service" and e["bikes_available"] + e["ebikes_available"] <= 1)
    print(f"first append ({sent} rows) took {time.time() - t0:.1f} s", flush=True)

    cfg = bigquery.QueryJobConfig(labels={"lab": "ch24"},
                                  connection_properties=[bigquery.ConnectionProperty("service_account", SA)])
    cfg._properties["query"]["continuous"] = True
    # A new CONTINUOUS assignment can take a little while to be seen by the job service: one recording was
    # refused 6 s after the assignment was ACTIVE ("Continuous queries require the project to have a CONTINUOUS
    # assignment to a reservation. No such reservation was found in region EU."). Submit, look, try again.
    sql = sql_file(os.path.join(HERE, "empty_dock_alerts.sql"), scratch=SCRATCH, topic=TOPIC, table=TNAME)
    t_first_submit = _now()
    for attempt in range(10):
        t_submit = _now()
        job = c.query(sql, job_config=cfg, job_id_prefix="nl-ch24-cq-")
        time.sleep(10)
        job.reload()
        if job.state != "DONE":
            break
        print(f"  {t_submit:%H:%M:%S} submitted, refused: {(job.error_result or {}).get('message', '')[:170]}",
              flush=True)
        extra = list(gen.dock_status(sts, _now().replace(microsecond=0), 1, EVERY))   # keep the writer busy
        ch06._append(conn, extra).result()
        sent += len(extra)
        expected += sum(1 for e in extra if e["status"] == "in_service"
                        and e["bikes_available"] + e["ebikes_available"] <= 1)
        time.sleep(20)
    else:
        raise SystemExit("the continuous query was refused 10 times")
    _save(job_id=job.job_id, submitted=t_submit.isoformat(), first_submit=t_first_submit.isoformat())
    print(f"continuous query submitted {t_submit:%H:%M:%S} UTC as {SA_NAME}: job {job.job_id[:16]}..., state {job.state}"
          f" 10 s later", flush=True)

    start = _now().replace(microsecond=0) + dt.timedelta(seconds=2)
    ticks = MAX_RUN // EVERY
    events = gen.dock_status(sts, start, ticks, EVERY)
    per_tick, first_alert, last_state = len(sts), None, None
    t_first = start.timestamp()
    for k in range(ticks):
        batch = [next(events) for _ in range(per_tick)]
        time.sleep(max(0, t_first + k * EVERY - time.time()))
        ch06._append(conn, batch).result()
        sent += len(batch)
        expected += sum(1 for e in batch if e["status"] == "in_service"
                        and e["bikes_available"] + e["ebikes_available"] <= 1)
        with rec.lock:
            n = len(rec.msgs)
        if first_alert is None and n:
            first_alert = _now()
            print(f"first alert received {first_alert:%H:%M:%S} UTC: {(first_alert - t_submit).total_seconds():.0f} s"
                  f" after the query was submitted, {(first_alert - start).total_seconds():.0f} s after the first row",
                  flush=True)
        if k % 12 == 0:   # once a minute
            job.reload()
            if job.state != last_state or k % 60 == 0:
                print(f"  {_now():%H:%M:%S} job {job.state}; rows written {sent:,}; alerts expected {expected:,},"
                      f" received {n:,}", flush=True)
                last_state = job.state
            if job.state == "DONE":
                print(f"  the continuous query ended: {job.error_result}", flush=True)
                break
        if first_alert and (_now() - first_alert).total_seconds() >= AFTER_FIRST_ALERT:
            break
    conn.close()
    stop = _now()
    print(f"generator stopped {stop:%H:%M:%S} UTC: {sent:,} rows in {(stop - start).total_seconds() / 60:.1f}"
          f" minutes, one reading of every dock every {EVERY} s; {expected:,} of them should alert", flush=True)
    time.sleep(45)   # let the last alerts arrive
    future.cancel()
    with rec.lock:
        msgs = list(rec.msgs)
    _save(generator_start=start.isoformat(), generator_stop=stop.isoformat(), rows=sent, expected=expected)
    _report(msgs, expected)

    t0 = time.time()
    c.cancel_job(job.job_id)
    while True:
        job.reload()
        if job.state == "DONE" or time.time() - t0 > 300:
            break
        time.sleep(5)
    _save(cancelled=_now().isoformat())
    print(f"continuous query cancelled {_now():%H:%M:%S} UTC: state {job.state} after {time.time() - t0:.0f} s;"
          f" error result {json.dumps(job.error_result)[:200] if job.error_result else None}")


def _pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))]


def _report(msgs, expected):
    ok = [m for m in msgs if m["ts"]]
    print(f"alerts received: {len(msgs):,} (expected {expected:,});"
          f" distinct (dock, reading): {len({(m['dock_id'], m['ts']) for m in ok}):,}")
    if not ok:
        return
    e2e = [(m["received"] - m["ts"]).total_seconds() for m in ok]
    pubd = [(m["published"] - m["ts"]).total_seconds() for m in ok]
    for name, xs in (("row written -> alert received (laptop clock both ends)", e2e),
                     ("row written -> published by BigQuery (Pub/Sub publish time)", pubd)):
        print(f"  {name}: median {statistics.median(xs):.1f} s, p90 {_pct(xs, 90):.1f} s, max {max(xs):.1f} s,"
              f" min {min(xs):.1f} s")
    # steady state: leave out the first two minutes after the first alert (start-up)
    t0 = min(m["received"] for m in ok)
    steady = [(m["received"] - m["ts"]).total_seconds() for m in ok
              if (m["received"] - t0).total_seconds() > 120]
    if steady:
        print(f"  steady state (from 2 minutes after the first alert): median {statistics.median(steady):.1f} s,"
              f" p90 {_pct(steady, 90):.1f} s over {len(steady):,} alerts")
    m = ok[len(ok) // 2]
    print(f"  one message: attributes {m['attr']}")


def after():
    """What the continuous query used, from INFORMATION_SCHEMA (job) and the reservation timeline."""
    s = _load()
    c = clients.bq()
    _, rows = run(c, f"""SELECT COUNT(*) n, COUNTIF(status = 'in_service' AND bikes_available + ebikes_available <= 1) alerting
        FROM `{TABLE}` WHERE ts >= TIMESTAMP_SUB(TIMESTAMP('{s.get('submitted')}'), INTERVAL 1 MINUTE)""")
    print(f"rows in the table inside the query's window (from 1 minute before it started): {rows[0].n:,};"
          f" of them should alert: {rows[0].alerting:,}")
    _, rows = run(c, f"""SELECT job_id, state, creation_time, end_time, total_slot_ms, total_bytes_processed,
        error_result.reason AS reason, error_result.message AS msg, reservation_id
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT WHERE job_id = '{s.get("job_id", "")}'""")
    for x in rows:
        mins = (x.end_time - x.creation_time).total_seconds() / 60 if x.end_time else None
        print(f"continuous query job: state {x.state}, ran {mins:.1f} minutes, total slot time"
              f" {(x.total_slot_ms or 0) / 3_600_000:.3f} slot-hours (average {(x.total_slot_ms or 0) / 60000 / max(mins or 1, 1):.1f} slots),"
              f" bytes processed {x.total_bytes_processed}, reservation {str(x.reservation_id).split('.')[-1]},"
              f" ended with {x.reason}: {(x.msg or '')[:120]}")
    try:
        _, rows = run(c, f"""SELECT period_start, autoscale.current_slots AS autoscale_slots, slots_assigned
            FROM `region-eu`.INFORMATION_SCHEMA.RESERVATIONS_TIMELINE
            WHERE reservation_name = '{RES_ID}' AND period_start >= TIMESTAMP('{s.get('reservation_created')}')
            ORDER BY period_start""")
        if rows:
            slot_min = sum(x.autoscale_slots or 0 for x in rows)
            busy = [x for x in rows if (x.autoscale_slots or 0) > 0]
            print(f"reservation timeline: {len(rows)} minutes recorded; autoscaled slots above 0 in {len(busy)} of"
                  f" them; slot-minutes {slot_min:,} = {slot_min / 60:.2f} slot-hours"
                  f" = USD {slot_min / 60 * 0.066:.3f} at the EU Enterprise rate of USD 0.066 a slot-hour")
            vals = sorted({x.autoscale_slots or 0 for x in rows})
            print(f"  autoscaled slot values seen: {vals}; first minute above 0:"
                  f" {busy[0].period_start:%H:%M} UTC" if busy else "  never above 0")
        else:
            print("reservation timeline: no rows yet for the reservation (the view can lag)")
    except Exception as e:  # noqa: BLE001
        print(f"RESERVATIONS_TIMELINE: REFUSED {err(e)[:240]}")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch24')
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs by this user, billed {(r.billed or 0) / 2**20:.0f} MiB on demand")
    print("  the continuous query is billed by the reservation's slots, not by bytes; the Storage Write API is free"
          " up to 2 TiB a month")


def cleanup():
    c = clients.bq()
    s = _load()

    def step(what, fn):
        try:
            fn()
            print(f"{what}: done")
        except BaseException as e:  # noqa: BLE001 go on, then list what is left
            print(f"{what}: {err(e)[:200]}")

    def cancel():
        for j in c.list_jobs(state_filter="running", min_creation_time=_now() - dt.timedelta(hours=3)):
            if j.job_id.startswith("nl-ch24-cq-"):
                c.cancel_job(j.job_id)
                print(f"  cancelled {j.job_id[:16]}...")

    def res():
        st, b = clients.rest("GET", f"{RES_API}/reservations/{RES_ID}/assignments")
        for a in b.get("assignments", []):
            clients.rest("DELETE", f"https://bigqueryreservation.googleapis.com/v1/{a['name']}")
        for attempt in range(10):
            st, b = clients.rest("DELETE", f"{RES_API}/reservations/{RES_ID}")
            if st < 300 or st == 404:
                break
            time.sleep(15)   # a reservation with a job still on it is refused for a little while
        if st >= 300 and st != 404:
            raise RuntimeError(f"HTTP {st} {json.dumps(b)[:200]}")
        print(f"  reservation deleted {_now():%H:%M:%S} UTC")
        _save(reservation_deleted=_now().isoformat())

    def pubsub():
        pub, sub = _pubsub()
        for fn, path in ((sub.delete_subscription, sub.subscription_path(P, SUB)),
                         (pub.delete_topic, pub.topic_path(P, TOPIC))):
            try:
                fn(request={"subscription" if "subscriptions" in path else "topic": path})
            except Exception as e:  # noqa: BLE001
                if "NotFound" not in type(e).__name__:
                    raise

    def sa():
        r = _gcloud("iam", "service-accounts", "delete", SA, "--format=none")
        if r.returncode and "NOT_FOUND" not in r.stderr and "not exist" not in r.stderr:
            raise RuntimeError(r.stderr.strip()[-200:])

    step("running continuous queries cancelled", cancel)
    step(f"CONTINUOUS assignment and reservation {RES_ID}", res)
    step(f"Pub/Sub subscription {SUB} and topic {TOPIC}", pubsub)
    step(f"dataset {SCRATCH} (and the table grant with it)",
         lambda: c.delete_dataset(f"{P}.{SCRATCH}", delete_contents=True, not_found_ok=True))
    step(f"service account {SA_NAME} (its topic grant went with the topic)", sa)
    # the listing that proves it
    st, b = clients.rest("GET", f"{RES_API}/reservations")
    print(f"reservations in EU: {[x['name'].split('/')[-1] for x in b.get('reservations', [])]}")
    st, b = clients.rest("GET", f"{RES_API}/reservations/-/assignments")
    print(f"assignments in EU of type CONTINUOUS: {[x['name'].split('/')[-1] for x in b.get('assignments', []) if x.get('jobType') == 'CONTINUOUS']}")
    running = [j.job_id[:16] for j in c.list_jobs(state_filter="running", min_creation_time=_now() - dt.timedelta(hours=3))
               if j.job_id.startswith("nl-ch24")]
    print(f"running jobs named nl-ch24: {running}")
    pub, sub = _pubsub()
    print(f"topics named nl-ch24: {[t.name.split('/')[-1] for t in pub.list_topics(request={'project': f'projects/{P}'}) if 'nl-ch24' in t.name]}")
    print(f"subscriptions named nl-ch24: {[x.name.split('/')[-1] for x in sub.list_subscriptions(request={'project': f'projects/{P}'}) if 'nl-ch24' in x.name]}")
    print(f"datasets named {SCRATCH}: {[d.dataset_id for d in c.list_datasets() if d.dataset_id == SCRATCH]}")
    r = _gcloud("iam", "service-accounts", "list", "--format=value(email)")
    print(f"service accounts named nl-ch24: {[x.split('@')[0] for x in r.stdout.split() if x.startswith('nl-ch24')]}")
    if s:
        print("times (UTC): " + ", ".join(f"{k} {v[11:19]}" for k, v in sorted(_load().items(), key=lambda kv: str(kv[1]))
                                          if isinstance(v, str) and v[:2] == "20"))


if __name__ == "__main__":
    globals()[sys.argv[1]]()

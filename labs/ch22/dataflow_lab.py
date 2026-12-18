"""Chapter 22, Apache Beam and Dataflow: the steps run.sh calls one by one (python dataflow_lab.py <step>).

Every step runs in the labs' Python environment except `launch`, which runs in the Beam environment (.venv-beam,
requirements-beam.txt) and needs Java 11 or later (JAVA_HOME): the Storage Write API sink in Beam Python is a
cross-language transform from the Java SDK.
Everything the lab makes is deleted at the end, also after a failure (run.sh calls `teardown`).
"""
import datetime as dt
import json
import os
import sys
import time

from northlight import clients, config
from northlight.clients import rest

P = config.PROJECT
REGION = config.REGION
RUN = os.environ.get("BQP_LAB_START", "0")
DS = "nl_ch22_stream"
TOPIC, SUB = "nl-ch22-dock-status", "nl-ch22-dock-status-df"
BUCKET = f"{P}-nl-ch22-dataflow"
NET, SUBNET, FW = "nl-ch22-net", "nl-ch22-subnet", "nl-ch22-allow-internal"
SA_NAME = "nl-ch22-dataflow"
SA = f"{SA_NAME}@{P}.iam.gserviceaccount.com"
JOB = f"nl-ch22-dock-zones-{RUN}"
DF = f"https://dataflow.googleapis.com/v1b3/projects/{P}/locations/{REGION}/jobs"
COMPUTE = f"https://compute.googleapis.com/compute/v1/projects/{P}"
CRM = f"https://cloudresourcemanager.googleapis.com/v1/projects/{P}"
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch22-{RUN}.json")
ZONES = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch22-{RUN}-zones.json")
MINUTES = int(os.environ.get("BQP_CH22_MINUTES", "20"))     # how long the publisher sends dock status
# Dataflow streaming list prices, europe-west4, USD (Cloud Billing Catalog, read 2026-12-17)
VCPU_H, RAM_GB_H, SECU, PD_GB_H = 0.0759, 0.004268, 0.093, 0.054 / 730
UTC = dt.timezone.utc


def _save(**kv):
    d = _load()
    d.update(kv)
    json.dump(d, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _now():
    return time.strftime("%H:%M:%S", time.gmtime())


def _op_wait(url, what, timeout=600):
    t0 = time.time()
    while time.time() - t0 < timeout:
        st, op = rest("GET", url)
        if st == 200 and op.get("status") == "DONE":
            if op.get("error"):
                print(f"  {what}: FAILED {json.dumps(op['error'])[:300]}")
            return op
        time.sleep(3)


def _services():
    names, token = set(), None
    while True:
        params = {"filter": "state:ENABLED", "pageSize": 200}
        if token:
            params["pageToken"] = token
        st, body = rest("GET", f"https://serviceusage.googleapis.com/v1/projects/{P}/services", params=params)
        names |= {s["config"]["name"] for s in body.get("services", [])}
        token = body.get("nextPageToken")
        if not token:
            return names


def apis_on():
    want = ["dataflow.googleapis.com"]
    enabled = [a for a in want if a not in _services()]
    for a in enabled:
        st, _ = rest("POST", f"https://serviceusage.googleapis.com/v1/projects/{P}/services/{a}:enable")
        print(f"enable {a}: HTTP {st}")
    _save(enabled_apis=enabled)
    for _ in range(60):
        if all(a in _services() for a in want):
            break
        time.sleep(5)
    print(f"APIs on: {', '.join(want)} (enabled by this lab: {', '.join(enabled) or 'none'}; disabled at the end)")


def setup():
    """The dataset and its two tables, the topic and subscription, a scratch bucket, the zone lookup."""
    from google.cloud import bigquery, pubsub_v1
    from northlight import gen
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.default_table_expiration_ms = 24 * 3600 * 1000
    c.create_dataset(ds, exists_ok=True)
    clients.run(c, f"""CREATE TABLE `{P}.{DS}.dock_status_zoned` (
        dock_id INT64, zone_id STRING, zone_name STRING, ts TIMESTAMP, bikes_available INT64, ebikes_available INT64,
        empty_docks INT64, status STRING, published_at TIMESTAMP, processed_at TIMESTAMP)
      PARTITION BY DATE(ts) CLUSTER BY zone_id""")
    clients.run(c, f"""CREATE TABLE `{P}.{DS}.zone_minute` (
        window_start TIMESTAMP, window_end TIMESTAMP, zone_id STRING, zone_name STRING, readings INT64,
        avg_bikes FLOAT64, empty_readings INT64, emitted_at TIMESTAMP)
      PARTITION BY DATE(window_start) CLUSTER BY zone_id""")
    print(f"dataset {DS} (EU): tables dock_status_zoned and zone_minute")
    rows = c.query(f"SELECT id, name, latitude, longitude, docks_count, removal_date FROM `{P}.{config.CORE}.stations`",
                   job_config=bigquery.QueryJobConfig(labels={"lab": "ch22"})).result()
    sts = gen.active_stations(dict(r) for r in rows)
    zs = gen.zones(sts)
    names = {z.zone_id: z.name for z in zs}
    lookup = {str(s.station_id): [gen.zone_of(s, zs), names[gen.zone_of(s, zs)]] for s in sts}
    json.dump(lookup, open(ZONES, "w"))
    print(f"zone lookup for the pipeline: {len(lookup)} docks in {len(zs)} zones")
    pub = pubsub_v1.PublisherClient(credentials=clients.creds())
    sub = pubsub_v1.SubscriberClient(credentials=clients.creds())
    pub.create_topic(request={"name": pub.topic_path(P, TOPIC), "labels": dict(config.LABELS)})
    sub.create_subscription(request={"name": sub.subscription_path(P, SUB), "topic": pub.topic_path(P, TOPIC),
                                     "ack_deadline_seconds": 60, "labels": dict(config.LABELS),
                                     "message_retention_duration": {"seconds": 3600}})
    print(f"topic {TOPIC} and pull subscription {SUB} (retention 1 hour) at {_now()} UTC")
    g = clients.gcs()
    b = g.bucket(BUCKET)
    b.iam_configuration.uniform_bucket_level_access_enabled = True
    b.iam_configuration.public_access_prevention = "enforced"
    b.soft_delete_policy.retention_duration_seconds = 0
    b.labels = dict(config.LABELS)
    g.create_bucket(b, location=REGION)
    print(f"bucket gs://<project>-nl-ch22-dataflow in {REGION} for staging and temp files (soft delete off)")


def network():
    st, op = rest("POST", f"{COMPUTE}/global/networks", {"name": NET, "autoCreateSubnetworks": False})
    if st == 200:
        _op_wait(op["selfLink"], "network")
    st, op = rest("POST", f"{COMPUTE}/regions/{REGION}/subnetworks",
                  {"name": SUBNET, "network": f"projects/{P}/global/networks/{NET}", "ipCidrRange": "10.22.0.0/24",
                   "privateIpGoogleAccess": True})
    if st == 200:
        _op_wait(op["selfLink"], "subnet")
    st, op = rest("POST", f"{COMPUTE}/global/firewalls",
                  {"name": FW, "network": f"projects/{P}/global/networks/{NET}", "direction": "INGRESS",
                   "sourceRanges": ["10.22.0.0/24"], "allowed": [{"IPProtocol": "tcp", "ports": ["12345-12346"]}]})
    if st == 200:
        _op_wait(op["selfLink"], "firewall")
    print(f"network {NET}, subnet {SUBNET} 10.22.0.0/24 with Private Google Access, firewall {FW} (tcp 12345-12346"
          f" between workers only); workers get no public IP")


def _project_policy():
    st, pol = rest("POST", f"{CRM}:getIamPolicy", {"options": {"requestedPolicyVersion": 3}})
    return pol


def service_account():
    from google.cloud import bigquery, pubsub_v1
    st, body = rest("POST", f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts",
                    {"accountId": SA_NAME, "serviceAccount": {"displayName": "Northlight chapter 22 Dataflow worker"}})
    if st not in (200, 409):
        print(f"create service account {SA_NAME}: BLOCKED/FAILED HTTP {st} {json.dumps(body)[:300]}")
        sys.exit(1)
    print(f"service account {SA_NAME} created")
    time.sleep(5)
    for attempt in range(6):
        pol = _project_policy()
        pol.setdefault("bindings", []).append({"role": "roles/dataflow.worker", "members": [f"serviceAccount:{SA}"]})
        st, body = rest("POST", f"{CRM}:setIamPolicy", {"policy": pol})
        if st == 200:
            break
        print(f"  project grant, try {attempt + 1}: HTTP {st} {json.dumps(body)[:200]}")
        time.sleep(10)
    if st != 200:
        sys.exit(1)
    print("  project: roles/dataflow.worker (the only project-level role)")
    c = clients.bq()
    ds = c.get_dataset(f"{P}.{DS}")
    ds.access_entries = list(ds.access_entries) + [bigquery.AccessEntry("WRITER", "userByEmail", SA)]
    c.update_dataset(ds, ["access_entries"])
    print(f"  dataset {DS}: WRITER (BigQuery Data Editor) on this dataset only")
    sub = pubsub_v1.SubscriberClient(credentials=clients.creds())
    path = sub.subscription_path(P, SUB)
    pol = sub.get_iam_policy(request={"resource": path})
    pol.bindings.add(role="roles/pubsub.subscriber", members=[f"serviceAccount:{SA}"])
    pol.bindings.add(role="roles/pubsub.viewer", members=[f"serviceAccount:{SA}"])
    sub.set_iam_policy(request={"resource": path, "policy": pol})
    print(f"  subscription {SUB}: pubsub.subscriber and pubsub.viewer")
    b = clients.gcs().bucket(BUCKET)
    pol = b.get_iam_policy(requested_policy_version=3)
    pol.bindings.append({"role": "roles/storage.objectAdmin", "members": {f"serviceAccount:{SA}"}})
    b.set_iam_policy(pol)
    print("  scratch bucket: storage.objectAdmin")


def launch():
    """Runs in .venv-beam: build the pipeline and submit it to Dataflow, without waiting for it to finish."""
    import google.auth
    import apache_beam as beam
    from apache_beam.options.pipeline_options import PipelineOptions
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import dock_zones
    from apache_beam.internal.cloudpickle import cloudpickle
    cloudpickle.register_pickle_by_value(dock_zones)     # the workers do not have dock_zones.py: send its code along
    creds = clients.creds()
    google.auth.default = lambda *a, **k: (creds, P)     # gcloud's token, never Application Default Credentials
    opts = PipelineOptions(
        runner="DataflowRunner", project=P, region=REGION, job_name=JOB, streaming=True,
        enable_streaming_engine=True, num_workers=1, max_num_workers=1, autoscaling_algorithm="NONE",
        machine_type="e2-standard-2", disk_size_gb=30, use_public_ips=False,
        subnetwork=f"regions/{REGION}/subnetworks/{SUBNET}", service_account_email=SA,
        temp_location=f"gs://{BUCKET}/temp", staging_location=f"gs://{BUCKET}/staging",
        labels=["book=bigquery-in-production", "app=northlight", "lab=ch22"], save_main_session=False)
    zones = json.load(open(ZONES))
    p = beam.Pipeline(options=opts)
    dock_zones.build(p, f"projects/{P}/subscriptions/{SUB}", f"{P}:{DS}.dock_status_zoned",
                     f"{P}:{DS}.zone_minute", zones)
    t0 = time.time()
    result = p.run()
    job_id = result.job_id()
    _save(job_id=job_id, submitted=time.time())
    print(f"Beam {beam.__version__}: job {JOB} submitted in {time.time() - t0:.0f} s at {_now()} UTC;"
          f" e2-standard-2, 1 worker, autoscaling off, Streaming Engine, no public IP")


def _job():
    jid = _load().get("job_id")
    if not jid:
        return None
    st, j = rest("GET", f"{DF}/{jid}")
    return j if st == 200 else None


def publish():
    """Wait until the job runs, then publish dock status for every dock every 5 s; sample freshness meanwhile."""
    from google.cloud import pubsub_v1
    from google.cloud import bigquery
    from northlight import gen
    t0 = time.time()
    state = None
    while time.time() - t0 < 900:
        j = _job()
        if j and j.get("currentState") != state:
            state = j.get("currentState")
            print(f"  +{time.time() - t0:.0f} s: job {state}")
        if state in ("JOB_STATE_RUNNING", "JOB_STATE_FAILED", "JOB_STATE_CANCELLED"):
            break
        time.sleep(10)
    if state != "JOB_STATE_RUNNING":
        sys.exit(1)
    _save(running=time.time())
    c = clients.bq()
    rows = c.query(f"SELECT id, name, latitude, longitude, docks_count, removal_date FROM `{P}.{config.CORE}.stations`",
                   job_config=bigquery.QueryJobConfig(labels={"lab": "ch22"})).result()
    sts = gen.active_stations(dict(r) for r in rows)
    pub = pubsub_v1.PublisherClient(credentials=clients.creds(),
                                    batch_settings=pubsub_v1.types.BatchSettings(max_messages=500, max_latency=0.05))
    topic = pub.topic_path(P, TOPIC)
    every = 5
    ticks = MINUTES * 60 // every
    start = dt.datetime.now(UTC).replace(microsecond=0)
    sent, futures, samples = 0, [], []
    tstart = time.time()
    _save(publish_start=tstart)
    events = gen.dock_status(sts, start, ticks, every)
    batch = []
    for e in events:
        batch.append(e)
        if len(batch) < len(sts):
            continue
        due = tstart + (sent // len(sts)) * every
        time.sleep(max(0, due - time.time()))
        for x in batch:
            ts = x["ts"].strftime("%Y-%m-%dT%H:%M:%SZ")
            body = {**x, "ts": ts}
            futures.append(pub.publish(topic, json.dumps(body).encode(), ts=ts))
        sent += len(batch)
        batch = []
        if (sent // len(sts)) % 12 == 0:            # once a minute: what can BigQuery see?
            for f in futures:
                f.result()
            futures = []
            r = list(c.query(f"""SELECT COUNT(*) AS n, MAX(ts) AS last_ts,
                    (SELECT COUNT(*) FROM `{P}.{DS}.zone_minute`) AS windows FROM `{P}.{DS}.dock_status_zoned`""",
                             job_config=bigquery.QueryJobConfig(use_query_cache=False)).result())[0]
            lag = (dt.datetime.now(UTC) - r.last_ts).total_seconds() if r.last_ts else None
            samples.append((time.time() - tstart, sent, r.n, lag, r.windows))
            print(f"  +{time.time() - tstart:4.0f} s: published {sent:,}; in BigQuery {r.n:,} rows,"
                  f" newest reading {lag:.0f} s old, {r.windows} zone-minute rows" if lag is not None else
                  f"  +{time.time() - tstart:4.0f} s: published {sent:,}; in BigQuery {r.n:,} rows")
    for f in futures:
        f.result()
    _save(publish_end=time.time(), published=sent)
    print(f"published {sent:,} messages ({len(sts)} docks every {every} s for {MINUTES} minutes)"
          f" = {sent / (time.time() - tstart):.0f} messages a second")
    lags = sorted(s[3] for s in samples if s[3] is not None)
    if lags:
        print(f"  freshness (now minus the newest reading in BigQuery), sampled once a minute: median"
              f" {lags[len(lags) // 2]:.0f} s, worst {lags[-1]:.0f} s")


def measure():
    c = clients.bq()
    time.sleep(90)       # let the last windows close and the last rows arrive
    _, rows = clients.run(c, f"""SELECT COUNT(*) AS n, COUNT(DISTINCT FORMAT('%d-%t', dock_id, ts)) AS distinct_rows,
          APPROX_QUANTILES(TIMESTAMP_DIFF(processed_at, published_at, MILLISECOND), 100) AS pub_to_proc,
          APPROX_QUANTILES(TIMESTAMP_DIFF(published_at, ts, MILLISECOND), 100) AS ts_to_pub,
          COUNT(DISTINCT zone_id) AS zones, COUNTIF(zone_id = 'z-??') AS no_zone
        FROM `{P}.{DS}.dock_status_zoned`""", "rows written by the pipeline")
    r = rows[0]
    pub = _load().get("published", 0)
    print(f"  {r.n:,} rows for {pub:,} messages published ({r.distinct_rows:,} distinct dock readings; at-least-once"
          f" may repeat a row), {r.zones} zones, {r.no_zone} without a zone")
    if r.pub_to_proc:
        q = r.pub_to_proc
        print(f"  Pub/Sub publish to the pipeline's ParDo: median {q[50]:,} ms, p90 {q[90]:,} ms, p99 {q[99]:,} ms")
    _, rows = clients.run(c, f"""SELECT TIMESTAMP_TRUNC(processed_at, MINUTE) AS minute, COUNT(*) AS n
        FROM `{P}.{DS}.dock_status_zoned` GROUP BY 1 ORDER BY 1""")
    per_min = [x.n for x in rows]
    if per_min:
        full = per_min[1:-1] or per_min
        print(f"  throughput: {len(per_min)} minutes with rows; a full minute carried {min(full):,} to {max(full):,} rows"
              f" ({sum(full) / len(full) / 60:.0f} rows a second)")
    _, rows = clients.run(c, f"""SELECT COUNT(*) AS n, COUNT(DISTINCT window_start) AS windows,
          APPROX_QUANTILES(TIMESTAMP_DIFF(emitted_at, window_end, MILLISECOND), 100) AS close_lag,
          SUM(readings) AS readings
        FROM `{P}.{DS}.zone_minute`""", "1-minute zone windows")
    r = rows[0]
    if r.n:
        print(f"  {r.n:,} zone-minute rows over {r.windows} windows, {r.readings:,} readings counted; a window was"
              f" emitted {r.close_lag[50] / 1000:.1f} s (median) to {r.close_lag[99] / 1000:.1f} s (p99) after it ended"
              " (the watermark)")
    _, rows = clients.run(c, f"""SELECT zone_name, ROUND(AVG(avg_bikes), 1) AS bikes, SUM(empty_readings) AS empty
        FROM `{P}.{DS}.zone_minute` GROUP BY zone_name ORDER BY empty DESC LIMIT 3""")
    print("  zones with the most empty-dock readings: " + "; ".join(f"{x.zone_name} {x.empty:,} (avg {x.bikes} bikes)"
                                                                     for x in rows))
    j = _job()
    st, m = rest("GET", f"{DF}/{j['id']}/metrics")
    sums = {}
    for x in m.get("metrics", []):
        name = x["name"]["name"]
        if name.startswith("Total") or name in ("CurrentVcpuCount",):
            sums[name] = x.get("scalar")
    print("  job metrics: " + ", ".join(f"{k} {v}" for k, v in sorted(sums.items())))
    _save(metrics=sums)


def drain():
    j = _job()
    if not j:
        return
    t0 = time.time()
    if j.get("currentState") == "JOB_STATE_RUNNING":
        st, _ = rest("PUT", f"{DF}/{j['id']}", {"requestedState": "JOB_STATE_DRAINED"})
        print(f"drain requested at {_now()} UTC: HTTP {st}")
    state = None
    while time.time() - t0 < 600:
        j = _job()
        if j.get("currentState") != state:
            state = j.get("currentState")
            print(f"  +{time.time() - t0:.0f} s: {state}")
        if state in ("JOB_STATE_DRAINED", "JOB_STATE_CANCELLED", "JOB_STATE_FAILED", "JOB_STATE_DONE"):
            break
        time.sleep(10)
    else:
        rest("PUT", f"{DF}/{j['id']}", {"requestedState": "JOB_STATE_CANCELLED"})
        print("  not drained in 10 minutes: cancel requested")
    _save(stopped=time.time())
    st, m = rest("GET", f"{DF}/{j['id']}/metrics")
    sums = {x["name"]["name"]: x.get("scalar") for x in m.get("metrics", [])
            if x["name"]["name"].startswith("Total")}
    if sums:
        _save(metrics=sums)


def cost():
    d = _load()
    m = d.get("metrics", {})
    vcpu_h = float(m.get("TotalVcpuTime", 0)) / 3600
    ram_gb_h = float(m.get("TotalMemoryUsage", 0)) / 1024 / 3600
    pd_gb_h = float(m.get("TotalPdUsage", 0)) / 3600
    data_gb = float(m.get("TotalStreamingDataProcessed", 0))
    secu = float(m.get("TotalSeCuUsage", 0))
    est = vcpu_h * VCPU_H + ram_gb_h * RAM_GB_H + pd_gb_h * PD_GB_H
    life = ((d.get("stopped") or time.time()) - d.get("submitted", time.time())) / 60
    print(f"job lived {life:.0f} minutes (submitted to stopped); metrics: {vcpu_h:.3f} vCPU-hours, {ram_gb_h:.2f}"
          f" GB-hours of memory, {pd_gb_h:.1f} GB-hours of disk, {secu:.3f} Streaming Engine compute units,"
          f" {data_gb:.3f} GB of streaming data processed")
    print(f"  at list prices: workers USD {est:.4f} (vCPU USD {VCPU_H}/h, memory USD {RAM_GB_H}/GB-h, disk) +"
          f" Streaming Engine USD {secu * SECU:.4f} (USD {SECU} a compute unit) = USD {est + secu * SECU:.4f}")


def teardown():
    from google.cloud import pubsub_v1
    d = _load()
    j = _job()
    if j and j.get("currentState") not in ("JOB_STATE_DRAINED", "JOB_STATE_CANCELLED", "JOB_STATE_FAILED",
                                           "JOB_STATE_DONE", "JOB_STATE_UPDATED"):
        rest("PUT", f"{DF}/{j['id']}", {"requestedState": "JOB_STATE_CANCELLED"})
        print(f"job {JOB}: cancel requested (was {j.get('currentState')})")
        for _ in range(60):
            j = _job()
            if j.get("currentState") in ("JOB_STATE_CANCELLED", "JOB_STATE_FAILED"):
                break
            time.sleep(10)
        print(f"  job now {j.get('currentState')}")
    sub = pubsub_v1.SubscriberClient(credentials=clients.creds())
    pub = pubsub_v1.PublisherClient(credentials=clients.creds())
    for what, fn in (("subscription", lambda: sub.delete_subscription(subscription=sub.subscription_path(P, SUB))),
                     ("topic", lambda: pub.delete_topic(topic=pub.topic_path(P, TOPIC)))):
        try:
            fn()
            print(f"{what} deleted")
        except Exception:      # noqa: BLE001 not there
            pass
    g = clients.gcs()
    if g.lookup_bucket(BUCKET):
        blobs = list(g.list_blobs(BUCKET))
        for i in range(0, len(blobs), 100):
            with g.batch():
                for bl in blobs[i:i + 100]:
                    bl.delete()
        g.bucket(BUCKET).delete(force=True)
        print(f"bucket gs://<project>-nl-ch22-dataflow deleted ({len(blobs)} objects)")
    pol = _project_policy()
    changed = False
    for bnd in pol.get("bindings", []):
        if f"serviceAccount:{SA}" in bnd.get("members", []):
            bnd["members"].remove(f"serviceAccount:{SA}")
            changed = True
    if changed:
        pol["bindings"] = [b for b in pol["bindings"] if b["members"]]
        st, _ = rest("POST", f"{CRM}:setIamPolicy", {"policy": pol})
        print(f"project grant for {SA_NAME} removed: HTTP {st}")
    st, _ = rest("DELETE", f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts/{SA}")
    if st == 200:
        print(f"service account {SA_NAME} deleted")
    for what, url in (("firewall", f"{COMPUTE}/global/firewalls/{FW}"),
                      ("subnet", f"{COMPUTE}/regions/{REGION}/subnetworks/{SUBNET}"),
                      ("network", f"{COMPUTE}/global/networks/{NET}")):
        for attempt in range(40):
            st, op = rest("DELETE", url)
            if st == 200:
                _op_wait(op["selfLink"], what)
                print(f"{what} deleted")
                break
            if st == 404:
                break
            time.sleep(15)      # the worker VM may still be shutting down
        else:
            print(f"{what}: could not delete, HTTP {st} {json.dumps(op)[:200]}")
    clients.bq().delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted")
    for a in d.get("enabled_apis", []):
        st, _ = rest("POST", f"https://serviceusage.googleapis.com/v1/projects/{P}/services/{a}:disable",
                     {"disableDependentServices": False})
        print(f"disable {a}: HTTP {st}")


def listing():
    from google.cloud import pubsub_v1
    on = _services()
    if "dataflow.googleapis.com" in on:
        st, body = rest("GET", DF, params={"filter": "ACTIVE"})
        print(f"active Dataflow jobs in {REGION}: {[x['name'] for x in body.get('jobs', [])]}")
    print(f"dataflow API: {'ENABLED' if 'dataflow.googleapis.com' in on else 'DISABLED'}")
    pub = pubsub_v1.PublisherClient(credentials=clients.creds())
    sub = pubsub_v1.SubscriberClient(credentials=clients.creds())
    print(f"topics named nl-ch22*: {[t.name.split('/')[-1] for t in pub.list_topics(project=f'projects/{P}') if 'nl-ch22' in t.name]}")
    print(f"subscriptions named nl-ch22*: {[s.name.split('/')[-1] for s in sub.list_subscriptions(project=f'projects/{P}') if 'nl-ch22' in s.name]}")
    print(f"bucket nl-ch22-dataflow: {'EXISTS' if clients.gcs().lookup_bucket(BUCKET) else 'none'}")
    for what, url in (("networks", f"{COMPUTE}/global/networks"), ("firewalls", f"{COMPUTE}/global/firewalls"),
                      ("subnets", f"{COMPUTE}/regions/{REGION}/subnetworks"),
                      ("VM instances", f"{COMPUTE}/aggregated/instances")):
        st, body = rest("GET", url)
        if what == "VM instances":
            names = [i["name"] for v in body.get("items", {}).values() for i in v.get("instances", [])
                     if "nl-ch22" in i["name"]]
        else:
            names = [x["name"] for x in body.get("items", []) if x["name"].startswith("nl-ch22")]
        print(f"{what} named nl-ch22*: {names}")
    st, body = rest("GET", f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts", params={"pageSize": 100})
    print(f"service accounts named nl-ch22*: {[x['email'].split('@')[0] for x in body.get('accounts', []) if x['email'].startswith('nl-ch22')]}")
    pol = _project_policy()
    print(f"project IAM members containing nl-ch22: {[m for b in pol.get('bindings', []) for m in b['members'] if 'nl-ch22' in m]}")
    print(f"datasets named nl_ch22*: {[x.dataset_id for x in clients.bq().list_datasets() if x.dataset_id.startswith('nl_ch22')]}")
    for f in (STATE, ZONES):
        if os.path.exists(f):
            os.remove(f)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

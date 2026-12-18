"""Chapter 23, Spark and BigQuery: the steps run.sh calls one by one (python spark.py <step>).

Managed Service for Apache Spark (formerly Dataproc) serverless in europe-west4 needs a VPC subnet with Private
Google Access, a bucket for the job file and staging, and a service account to run as. The lab makes all three
(`nl-ch23-*`) and deletes them at the end. The Spark stored procedure needs a Spark connection in EU.
"""
import json
import os
import subprocess
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, run, sql_file

HERE = os.path.dirname(os.path.abspath(__file__))
P = config.PROJECT
REGION = config.REGION
SCRATCH = "nl_scratch_ch23"
NET, SUBNET, FW = "nl-ch23-net", "nl-ch23-ew4", "nl-ch23-internal"
CIDR = "10.23.0.0/24"
BUCKET = f"{P}-nl-ch23"
SA_NAME = "nl-ch23-spark"
SA = f"{SA_NAME}@{P}.iam.gserviceaccount.com"
SA_PROJECT_ROLES = ["roles/dataproc.worker", "roles/bigquery.jobUser", "roles/bigquery.readSessionUser"]
CONN_ID = "nl-ch23-spark"
CONN = f"{P}.eu.{CONN_ID}"
CONN_API = f"https://bigqueryconnection.googleapis.com/v1/projects/{P}/locations/eu/connections"
RUNTIME = "2.3"
BATCH = f"nl-ch23-wear-{os.environ.get('BQP_LAB_START', '0')}"
DATAPROC = f"https://dataproc.googleapis.com/v1/projects/{P}/locations/{REGION}/batches"


def gcloud(*args, check=True, quiet=False):
    r = subprocess.run([clients.GCLOUD, *args, f"--project={P}", "--quiet"], capture_output=True, text=True)
    if r.returncode != 0 and check:
        raise SystemExit(f"gcloud {' '.join(args[:3])}: {r.stderr.strip()[-400:]}")
    if not quiet and r.returncode != 0:
        print(f"  gcloud {' '.join(args[:3])}: {r.stderr.strip().splitlines()[-1][:200] if r.stderr.strip() else ''}")
    return r


def _project_grant(member, role, add=True):
    verb = "add-iam-policy-binding" if add else "remove-iam-policy-binding"
    for attempt in range(12):
        r = gcloud("projects", verb, P, f"--member={member}", f"--role={role}", "--condition=None", "--format=none",
                   check=False, quiet=True)
        if r.returncode == 0 or (not add and "not found" in r.stderr.lower()):
            return True
        if attempt == 0:
            print(f"  {role}: {r.stderr.strip().splitlines()[-1][:160]} (waiting)")
        time.sleep(10)
    raise SystemExit(f"{verb} {role}: {r.stderr.strip()[-300:]}")


def _table_grant(table, member, role, add=True):
    c = clients.bq()
    tb = c.get_table(table)
    pol = c.get_iam_policy(tb)
    if add:
        pol.bindings.append({"role": role, "members": {member}})
    else:
        pol.bindings = [b for b in pol.bindings if member not in b["members"]]
    c.set_iam_policy(tb, pol)


def _dataset_role(member_email, role, add=True):
    c = clients.bq()
    ds = c.get_dataset(f"{P}.{SCRATCH}")
    entries = [e for e in ds.access_entries if e.entity_id != member_email]
    if add:
        entries.append(bigquery.AccessEntry(role, "userByEmail", member_email))
    ds.access_entries = entries
    c.update_dataset(ds, ["access_entries"])


# ---- set up ------------------------------------------------------------------------------------------------------

def network():
    t0 = time.time()
    gcloud("compute", "networks", "create", NET, "--subnet-mode=custom", "--format=none")
    gcloud("compute", "networks", "subnets", "create", SUBNET, f"--network={NET}", f"--region={REGION}",
           f"--range={CIDR}", "--enable-private-ip-google-access", "--format=none")
    gcloud("compute", "firewall-rules", "create", FW, f"--network={NET}", "--direction=INGRESS", "--allow=all",
           f"--source-ranges={CIDR}", "--format=none")
    print(f"network {NET}, subnet {SUBNET} ({REGION}, {CIDR}, Private Google Access on), firewall {FW}"
          f" (all traffic inside the subnet, which Spark needs between driver and executors): {time.time() - t0:.0f} s")


def setup():
    c = clients.bq()
    c.delete_dataset(f"{P}.{SCRATCH}", delete_contents=True, not_found_ok=True)
    ds = bigquery.Dataset(f"{P}.{SCRATCH}")
    ds.location, ds.labels = config.BQ_LOCATION, dict(config.LABELS)
    ds.default_table_expiration_ms = 24 * 3600 * 1000
    c.create_dataset(ds)
    print(f"dataset {SCRATCH} (EU)")
    gcs = clients.gcs()
    b = gcs.bucket(BUCKET)
    b.iam_configuration.uniform_bucket_level_access_enabled = True
    b.iam_configuration.public_access_prevention = "enforced"
    b.soft_delete_policy.retention_duration_seconds = 0
    b.labels = dict(config.LABELS)
    gcs.create_bucket(b, location=REGION)
    b.blob("jobs/bike_wear.py").upload_from_filename(os.path.join(HERE, "bike_wear.py"))
    print(f"bucket gs://{BUCKET.replace(P, 'your-project-id')} ({REGION}) with jobs/bike_wear.py")
    r = gcloud("iam", "service-accounts", "create", SA_NAME, "--display-name=Northlight ch23 Spark batch",
               "--format=none", check=False)
    if r.returncode != 0:
        raise SystemExit(f"create service account {SA_NAME}: BLOCKED {r.stderr.strip()[-300:]}")
    print(f"service account {SA_NAME}")
    for role in SA_PROJECT_ROLES:
        _project_grant(f"serviceAccount:{SA}", role)
    print(f"  project roles: {', '.join(SA_PROJECT_ROLES)}")
    _table_grant(f"{P}.{config.CORE}.trips_history", f"serviceAccount:{SA}", "roles/bigquery.dataViewer")
    print("  BigQuery Data Viewer on northlight.trips_history only (the table it reads)")
    _dataset_role(SA, "WRITER")
    print(f"  WRITER on {SCRATCH} only (where it writes)")
    pol = b.get_iam_policy(requested_policy_version=3)
    pol.bindings.append({"role": "roles/storage.objectAdmin", "members": {f"serviceAccount:{SA}"}})
    b.set_iam_policy(pol)
    print("  Storage Object Admin on the lab bucket only (job file, staging)")
    print("waiting 60 s for the grants to take effect")
    time.sleep(60)


# ---- the serverless batch ----------------------------------------------------------------------------------------

def batch():
    """Submit the batch; if it is refused for a permission (a new account's grants can take minutes to reach
    BigQuery: two runs of this lab failed with "Permission bigquery.tables.get denied" 60 s after the grant), wait
    and submit it once more under a new batch id."""
    batch_id = _submit(BATCH)
    if batch_id is None:
        print("waiting 180 s for the grants to reach BigQuery, then submitting again", flush=True)
        time.sleep(180)
        batch_id = _submit(BATCH + "-2")
    if batch_id:
        _report(batch_id)


def _submit(batch_id):
    t0 = time.time()
    print(f"submitted batch {batch_id} at {time.strftime('%H:%M:%S', time.gmtime())} UTC (runtime {RUNTIME})", flush=True)
    r = subprocess.run([clients.GCLOUD, "dataproc", "batches", "submit", "pyspark", f"gs://{BUCKET}/jobs/bike_wear.py",
                        f"--project={P}", f"--region={REGION}", f"--batch={batch_id}", f"--version={RUNTIME}",
                        f"--subnet={SUBNET}", f"--service-account={SA}", f"--deps-bucket=gs://{BUCKET}",
                        f"--staging-bucket={BUCKET}", "--labels=lab=ch23,book=bigquery-in-production",
                        "--properties=spark.dynamicAllocation.maxExecutors=2",
                        "--", P, f"{SCRATCH}.ch23_bike_wear"],
                       capture_output=True, text=True)
    out = (r.stdout + "\n" + r.stderr).splitlines()
    keep = [ln for ln in out if any(k in ln for k in ("Spark ", "read ", "aggregated", "  bike ", "wrote ", "ERROR",
                                                       "finished", "Batch [", '"message"', "denied", "Denied",
                                                       "Caused by", "Py4JJavaError"))]
    seen = set()
    for ln in keep:
        if ln.strip() in seen:
            continue
        seen.add(ln.strip())
        print("  " + ln.strip()[:400])
        if len(seen) > 30:
            break
    print(f"gcloud returned {r.returncode} after {time.time() - t0:.0f} s (submit to finish, wall clock)")
    if r.returncode != 0 and any("denied" in ln for ln in out):
        _report(batch_id, usage_only=True)
        return None
    return batch_id


def _report(batch_id, usage_only=False):
    st, b = clients.rest("GET", f"{DATAPROC}/{batch_id}")
    if st != 200:
        print(f"batch: HTTP {st} {str(b)[:300]}")
        return
    ru = b.get("runtimeInfo", {})
    usage = ru.get("approximateUsage", {})
    print(f"batch state {b.get('state')}; runtime version {b.get('runtimeConfig', {}).get('version')};"
          f" created {b.get('createTime', '')[11:19]}, ended {b.get('stateTime', '')[11:19]} UTC")
    if b.get("stateMessage"):
        print(f"  message: {b['stateMessage'][:300]}")
    for h in b.get("stateHistory", []):
        print(f"  {h.get('state')} at {h.get('stateStartTime', '')[11:19]}")
    dcu_h = int(usage.get("milliDcuSeconds", 0)) / 1000 / 3600
    sh_gb_h = int(usage.get("shuffleStorageGbSeconds", 0)) / 3600
    print(f"  approximate usage: {dcu_h:.3f} DCU-hours, {sh_gb_h:.3f} GB-hours of shuffle storage"
          f" (milliDcuSeconds={usage.get('milliDcuSeconds')}, shuffleStorageGbSeconds={usage.get('shuffleStorageGbSeconds')})")
    if usage_only:
        return
    c = clients.bq()
    _, rows = run(c, f"""SELECT COUNT(*) bikes, SUM(trips) trips, ROUND(SUM(ride_hours)) hours,
        APPROX_QUANTILES(ride_hours, 4)[OFFSET(2)] median_hours FROM `{P}.{SCRATCH}.ch23_bike_wear`""")
    x = rows[0]
    print(f"ch23_bike_wear in BigQuery: {x.bikes:,} bikes, {x.trips:,} trips, {x.hours:,.0f} ride hours,"
          f" median {x.median_hours} hours a bike")
    _, rows = run(c, f"""SELECT bike_id, trips, ride_hours, hours_per_active_day FROM `{P}.{SCRATCH}.ch23_bike_wear`
        ORDER BY ride_hours DESC LIMIT 3""")
    for x in rows:
        print(f"  bike {x.bike_id}: {x.trips:,} trips, {x.ride_hours:,} hours, {x.hours_per_active_day} h a day")


def same_in_sql():
    """The same answer in one SQL statement, for the 'when Spark, when SQL' comparison."""
    c = clients.bq()
    job, rows = run(c, f"""SELECT COUNT(*) bikes, MAX(ride_hours) top_hours FROM (
        SELECT bike_id, ROUND(SUM(duration) / 3600, 1) AS ride_hours
        FROM `{P}.{config.CORE}.trips_history` WHERE bike_id IS NOT NULL GROUP BY bike_id)""",
                    label="the same aggregation in SQL", use_query_cache=False)
    print(f"  {rows[0].bikes:,} bikes, top {rows[0].top_hours:,} hours")


# ---- the Spark stored procedure ----------------------------------------------------------------------------------

def procedure():
    clients.rest("DELETE", f"{CONN_API}/{CONN_ID}")
    st, body = clients.rest("POST", CONN_API, {"friendlyName": "Northlight chapter 23: Spark procedures",
                                               "spark": {}}, params={"connectionId": CONN_ID})
    if st >= 300:
        print(f"create Spark connection in eu: REFUSED HTTP {st} {json.dumps(body)[:300]}")
        return
    csa = body["spark"]["serviceAccountId"]
    print(f"Spark connection eu.{CONN_ID}; its service account {csa}")
    for role in ("roles/bigquery.jobUser", "roles/bigquery.readSessionUser"):
        _project_grant(f"serviceAccount:{csa}", role)
    _table_grant(f"{P}.{config.LANDING}.vehicle_positions", f"serviceAccount:{csa}", "roles/bigquery.dataViewer")
    _dataset_role(csa, "WRITER")
    print("  grants: BigQuery Job User and Read Session User (project), Data Viewer on vehicle_positions,"
          f" WRITER on {SCRATCH}")
    print("waiting 60 s for the grants to take effect")
    time.sleep(60)
    c = clients.bq()
    run(c, sql_file(os.path.join(HERE, "battery_procedure.sql"), scratch=SCRATCH, connection=CONN, runtime=RUNTIME),
        label="CREATE PROCEDURE (engine SPARK)")
    t0 = time.time()
    try:
        job, _ = run(c, f"CALL `{P}.{SCRATCH}.battery_health`()", label="CALL battery_health()")
    except Exception as e:  # noqa: BLE001
        print(f"CALL battery_health(): FAILED after {time.time() - t0:.0f} s: {err(e)[:400]}")
        return
    print(f"  wall clock {time.time() - t0:.0f} s")
    st = job._properties.get("statistics", {})
    sp = st.get("query", {}).get("sparkStatistics", {})
    print(f"  job statistics: total_slot_ms={st.get('totalSlotMs')} spark endpoints="
          f"{'yes' if sp.get('endpoints') else 'no'} logging={'yes' if sp.get('loggingInfo') else 'no'}")
    _, rows = run(c, f"""SELECT vehicle_type, COUNT(*) vehicles, ROUND(AVG(pct_per_hour), 1) avg_pct_per_hour,
        COUNTIF(needs_check) needs_check FROM `{P}.{SCRATCH}.ch23_battery_health` GROUP BY 1 ORDER BY 1""")
    for x in rows:
        print(f"  {x.vehicle_type}: {x.vehicles} vehicles, battery falls {x.avg_pct_per_hour}% an hour on average,"
              f" {x.needs_check} flagged (over 10% an hour)")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT job_type, statement_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch23')
        GROUP BY 1, 2 ORDER BY 1, 2""")
    for r in rows:
        print(f"  {r.job_type} {r.statement_type}: {r.jobs} jobs, billed {(r.billed or 0) / 2**20:.0f} MiB,"
              f" slot time {(r.slot_ms or 0) / 1000:,.0f} s")
    print("  the batch's reads (Storage Read API) and writes (Storage Write API) are not query jobs")


def cleanup():
    def step(what, fn):
        try:
            fn()
            print(f"{what}: done")
        except BaseException as e:  # noqa: BLE001 keep going, then list what is left
            print(f"{what}: {str(e)[:200]}")

    def batch_del():
        st, b = clients.rest("GET", DATAPROC, params={"filter": "labels.lab = ch23"})
        for x in b.get("batches", []):
            if x.get("state") in ("PENDING", "RUNNING"):
                clients.rest("POST", f"https://dataproc.googleapis.com/v1/{x['name']}:cancel")
                time.sleep(30)
            clients.rest("DELETE", f"https://dataproc.googleapis.com/v1/{x['name']}")

    def conn_del():
        st, body = clients.rest("GET", f"{CONN_API}/{CONN_ID}")
        if st == 200:
            csa = body["spark"]["serviceAccountId"]
            for role in ("roles/bigquery.jobUser", "roles/bigquery.readSessionUser"):
                _project_grant(f"serviceAccount:{csa}", role, add=False)
            _table_grant(f"{P}.{config.LANDING}.vehicle_positions", f"serviceAccount:{csa}", "", add=False)
            clients.rest("DELETE", f"{CONN_API}/{CONN_ID}")

    def sa_del():
        for role in SA_PROJECT_ROLES:
            _project_grant(f"serviceAccount:{SA}", role, add=False)
        _table_grant(f"{P}.{config.CORE}.trips_history", f"serviceAccount:{SA}", "", add=False)
        gcloud("iam", "service-accounts", "delete", SA, "--format=none", check=False, quiet=True)

    def bucket_del():
        b = clients.gcs().bucket(BUCKET)
        if b.exists():
            b.delete(force=True) if sum(1 for _ in b.list_blobs()) <= 256 else _big_delete(b)

    def _big_delete(b):
        for blob in b.list_blobs():
            blob.delete()
        b.delete()

    def net_del():
        gcloud("compute", "firewall-rules", "delete", FW, "--format=none", check=False, quiet=True)
        # The subnet stays "in use" for a few minutes after a batch ends, while the service releases its
        # addresses: try again until it goes
        t0 = time.time()
        while time.time() - t0 < 900:
            r = gcloud("compute", "networks", "subnets", "delete", SUBNET, f"--region={REGION}", "--format=none",
                       check=False, quiet=True)
            if r.returncode == 0 or "not found" in r.stderr.lower():
                break
            time.sleep(30)
        print(f"  subnet gone after {time.time() - t0:.0f} s")
        gcloud("compute", "networks", "delete", NET, "--format=none", check=False, quiet=True)

    step("Spark batches labelled ch23 deleted", batch_del)
    step(f"Spark connection eu.{CONN_ID}, its grants", conn_del)
    step(f"dataset {SCRATCH} deleted", lambda: clients.bq().delete_dataset(f"{P}.{SCRATCH}", delete_contents=True,
                                                                           not_found_ok=True))
    step(f"service account {SA_NAME} and its grants", sa_del)
    step("lab bucket deleted", bucket_del)
    step(f"network {NET} (firewall, subnet) deleted", net_del)
    # the listing that proves it
    c = clients.bq()
    st, b = clients.rest("GET", DATAPROC, params={"filter": "labels.lab = ch23"})
    print(f"Spark batches labelled ch23 in {REGION}: {[x['name'].split('/')[-1] for x in b.get('batches', [])]}")
    st, b = clients.rest("GET", CONN_API)
    print(f"connections in eu named nl-ch23: {[x['name'].split('/')[-1] for x in b.get('connections', []) if 'nl-ch23' in x['name']]}")
    print(f"datasets named {SCRATCH}: {[d.dataset_id for d in c.list_datasets() if d.dataset_id == SCRATCH]}")
    r = gcloud("iam", "service-accounts", "list", "--format=value(email)", check=False, quiet=True)
    print(f"service accounts named nl-ch23: {[x.split('@')[0] for x in r.stdout.split() if x.startswith('nl-ch23')]}")
    r = gcloud("projects", "get-iam-policy", P, "--format=json", check=False, quiet=True)
    print(f"project IAM members containing nl-ch23: {r.stdout.count('nl-ch23')}")
    print(f"buckets named *-nl-ch23: {[x.name for x in clients.gcs().list_buckets() if x.name == BUCKET]}")
    r = gcloud("compute", "networks", "list", "--format=value(name)", check=False, quiet=True)
    print(f"networks named nl-ch23: {[x for x in r.stdout.split() if x.startswith('nl-ch23')]}")
    r = gcloud("compute", "firewall-rules", "list", "--format=value(name)", check=False, quiet=True)
    print(f"firewall rules named nl-ch23: {[x for x in r.stdout.split() if x.startswith('nl-ch23')]}")
    stray = [x.name for x in clients.gcs().list_buckets() if x.name.startswith("dataproc-")]
    print(f"buckets named dataproc-* (made by the service if no staging bucket is given): {len(stray)}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

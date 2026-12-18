"""Chapter 9, external tables and querying in place: the steps run.sh calls one by one (python query_in_place.py <step>).

The same 83 million real rides (the Parquet copy of the London history in the europe-west4 raw zone) read three
ways: native (`northlight.trips_history`), as an external table, and as a BigLake table through a Cloud resource
connection in `EU`; with and without metadata caching; and as 3,124 small per-day files. Then governance (who needs
the bucket, row access policies), an object table over the damage photos, a Delta Lake table, and a federated query
to a small Cloud SQL for PostgreSQL. Everything the lab makes is deleted at the end, also after a failure.
"""
import json
import os
import secrets
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

import requests
from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run, size, sql_file

P = config.PROJECT
REGION = config.REGION
HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.environ.get("BQP_LAB_START", "0")
DS = "nl_scratch_ch09"
CONN = "nl-ch09-lake"                 # Cloud resource connection in EU (BigLake, object and Delta Lake tables)
CONN_EW4 = "nl-ch09-ew4"              # the same in europe-west4, only to show it is "Not found" from EU
CONN_SQL = "nl-ch09-pg"               # Cloud SQL connection in EU (federated queries)
CONN_API = f"https://bigqueryconnection.googleapis.com/v1/projects/{P}/locations"
RAW = f"gs://{config.BUCKET}/london_bicycles/cycle_hire/*.parquet"
SMALL = "scratch/nl-ch09/per_day/"    # the history again, as one file per day or so
DELTA = "scratch/nl-ch09/delta/trips_delta"
SA_NAME = "nl-ch09-analyst"
SA = f"{SA_NAME}@{P}.iam.gserviceaccount.com"
CRM = f"https://cloudresourcemanager.googleapis.com/v1/projects/{P}"
IAM = f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts"
SQL_API = f"https://sqladmin.googleapis.com/v1/projects/{P}"
INSTANCE = f"nl-ch09-pg-{RUN}"
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch09-{RUN}.json")
CORE = config.CORE


def _save(**kv):
    d = _load()
    d.update(kv)
    json.dump(d, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _now():
    return time.strftime("%H:%M:%S", time.gmtime())


def _t(name):
    return f"{P}.{DS}.{name}"


def _policy():
    return rest("POST", f"{CRM}:getIamPolicy", {"options": {"requestedPolicyVersion": 3}})[1]


def _project_grant(member, role, add=True):
    for attempt in range(8):
        pol = _policy()
        binds = pol.setdefault("bindings", [])
        b = next((x for x in binds if x["role"] == role and "condition" not in x), None)
        if add:
            if b and member in b["members"]:
                return "already there"
            if b:
                b["members"].append(member)
            else:
                binds.append({"role": role, "members": [member]})
        else:
            if not b or member not in b["members"]:
                return "not there"
            b["members"].remove(member)
            pol["bindings"] = [x for x in binds if x["members"]]
        st, body = rest("POST", f"{CRM}:setIamPolicy", {"policy": pol})
        if st == 200:
            return "done"
        print(f"  project IAM change, try {attempt + 1}: HTTP {st} {json.dumps(body)[:160]}")
        time.sleep(5 + 5 * attempt)
    return "FAILED"


def _bucket_grant(member, role, add=True):
    b = clients.gcs().bucket(config.BUCKET)
    for attempt in range(10):
        try:
            pol = b.get_iam_policy(requested_policy_version=3)
            if add:
                pol.bindings.append({"role": role, "members": {member}})
            else:
                for x in pol.bindings:
                    x["members"] = {m for m in x["members"] if m != member}
                pol.bindings = [x for x in pol.bindings if x["members"]]
            b.set_iam_policy(pol)
            return "done"
        except exceptions.GoogleAPICallError as e:
            print(f"  bucket IAM change, try {attempt + 1}: {err(e)[:160]}")
            time.sleep(10)
    return "FAILED"


def _line(job):
    """Like clients.job_line, but says plainly when BigQuery hides a statistic (it does under row-level security)."""
    el = (job.ended - job.started).total_seconds() if job.ended and job.started else 0
    f = lambda v: "hidden" if v is None else f"{v:,}"
    return (f"bytes_processed={f(job.total_bytes_processed)} bytes_billed={f(job.total_bytes_billed)}"
            f" slot_ms={f(job.slot_millis)} elapsed_s={el:.1f}")


def _try(c, sql, label, **cfg):
    """Run a statement; print its job line, or REFUSED with the exact error. Returns (job, rows) or (None, None)."""
    try:
        cfg.setdefault("labels", {"lab": "ch09"})
        cfg.setdefault("maximum_bytes_billed", 50 * 2**30)
        job = c.query(sql, job_config=bigquery.QueryJobConfig(**cfg))
        rows = list(job.result())
        print(f"{label}: {_line(job)}", flush=True)
        return job, rows
    except exceptions.GoogleAPICallError as e:
        print(f"{label}: REFUSED {err(e)[:400]}")
        return None, None


# ---- 1. dataset, and a Cloud SQL instance started early (it takes minutes) ------------------------------------

def dataset():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    c.create_dataset(ds, exists_ok=True)
    print(f"scratch dataset {DS} in {config.BQ_LOCATION}")


def sql_start():
    """The smallest Cloud SQL for PostgreSQL in europe-west4 for the federated query (step 10). Not waited for."""
    me = requests.get("https://api.ipify.org", timeout=30).text.strip()
    pw = secrets.token_urlsafe(24)
    _save(pg_password=pw)
    body = {"name": INSTANCE, "databaseVersion": "POSTGRES_16", "region": REGION, "rootPassword": pw,
            "settings": {"tier": "db-f1-micro", "edition": "ENTERPRISE", "availabilityType": "ZONAL",
                         "dataDiskType": "PD_HDD", "dataDiskSizeGb": "10", "storageAutoResize": False,
                         "backupConfiguration": {"enabled": False}, "deletionProtectionEnabled": False,
                         "ipConfiguration": {"ipv4Enabled": True, "authorizedNetworks":
                                             [{"name": "lab-machine", "value": f"{me}/32"}]},
                         "userLabels": dict(config.LABELS)}}
    st, op = rest("POST", f"{SQL_API}/instances", body)
    if st != 200:
        print(f"create Cloud SQL instance: HTTP {st} {json.dumps(op)[:400]}")
        return
    _save(sql_requested=time.time(), instance=INSTANCE)
    print(f"Cloud SQL instance {INSTANCE} requested at {_now()} UTC: POSTGRES_16, db-f1-micro, ZONAL, 10 GB HDD,"
          f" public IP with only this machine allowed in; it starts while the lab goes on")


# ---- 2. connections --------------------------------------------------------------------------------------------

def connections():
    st, conn = rest("POST", f"{CONN_API}/eu/connections", {"cloudResource": {}, "friendlyName": "chapter 9 lake"},
                    params={"connectionId": CONN})
    if st == 409:
        st, conn = rest("GET", f"{CONN_API}/eu/connections/{CONN}")
    if st != 200:
        print(f"create connection: HTTP {st} {json.dumps(conn)[:300]}")
        sys.exit(1)
    sa = conn["cloudResource"]["serviceAccountId"]
    _save(conn_sa=sa)
    print(f"connection eu.{CONN} (Cloud resource); its own service account: {sa}")
    print(f"  grant it Object Viewer on gs://{config.BUCKET}: {_bucket_grant(f'serviceAccount:{sa}', 'roles/storage.objectViewer')}")
    st, c2 = rest("POST", f"{CONN_API}/{REGION}/connections", {"cloudResource": {}}, params={"connectionId": CONN_EW4})
    print(f"connection {REGION}.{CONN_EW4}: HTTP {st} (created, to show the location trap)")


# ---- 3. external and BigLake tables ------------------------------------------------------------------------------

def tables():
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE EXTERNAL TABLE `{_t('ext_trips')}`
      OPTIONS (format = 'PARQUET', uris = ['{RAW}'])""", "external table ext_trips (no connection)")
    _try(c, f"""CREATE OR REPLACE EXTERNAL TABLE `{_t('ext_trips_cached')}`
      OPTIONS (format = 'PARQUET', uris = ['{RAW}'], max_staleness = INTERVAL 1 DAY, metadata_cache_mode = 'MANUAL')""",
         "external table with metadata caching, no connection")
    _try(c, f"""CREATE OR REPLACE EXTERNAL TABLE `{_t('bl_trips_ew4')}` WITH CONNECTION `{P}.{REGION}.{CONN_EW4}`
      OPTIONS (format = 'PARQUET', uris = ['{RAW}'])""", f"BigLake table through the {REGION} connection")
    for attempt in range(8):    # the bucket grant takes a little while to reach the connection's account
        j, _ = _try(c, f"""CREATE OR REPLACE EXTERNAL TABLE `{_t('bl_trips')}` WITH CONNECTION `{P}.eu.{CONN}`
          OPTIONS (format = 'PARQUET', uris = ['{RAW}'])""", "BigLake table bl_trips (connection in EU)")
        if j:
            break
        time.sleep(15)
    run(c, f"""CREATE OR REPLACE EXTERNAL TABLE `{_t('bl_trips_cached')}` WITH CONNECTION `{P}.eu.{CONN}`
      OPTIONS (format = 'PARQUET', uris = ['{RAW}'], max_staleness = INTERVAL 1 DAY, metadata_cache_mode = 'MANUAL')""",
        "BigLake table bl_trips_cached (metadata cache, MANUAL refresh)")
    t0 = time.time()
    run(c, f"CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE('{_t('bl_trips_cached')}')", "metadata cache refresh, 106 files")
    print(f"  refresh took {time.time() - t0:.1f} s from the laptop")
    t = c.get_table(_t("bl_trips"))
    print(f"bl_trips: {len(t.schema)} columns read from the Parquet files; num_rows in its metadata: {t.num_rows}"
          f" (BigQuery does not store the rows)")


# ---- 4. the same history as small per-day files -----------------------------------------------------------------

def small_files():
    c = clients.bq()
    cfg = bigquery.ExtractJobConfig(destination_format="PARQUET", compression="ZSTD", labels={"lab": "ch09"})
    t0 = time.time()
    job = c.extract_table(f"{P}.{CORE}.trips_history", f"gs://{config.BUCKET}/{SMALL}*.parquet", job_config=cfg,
                          location=config.BQ_LOCATION)
    job.result()
    blobs = list(clients.gcs().list_blobs(config.BUCKET, prefix=SMALL))
    total = sum(b.size for b in blobs)
    print(f"extract of northlight.trips_history (partitioned by day, clustered): {len(blobs):,} files,"
          f" {total:,} bytes ({size(total)}), about {total / len(blobs) / 1024:.0f} KB a file,"
          f" {time.time() - t0:.0f} s, billed 0 (EU to europe-west4 is free)")
    run(c, f"""CREATE OR REPLACE EXTERNAL TABLE `{_t('ext_small')}`
      OPTIONS (format = 'PARQUET', uris = ['gs://{config.BUCKET}/{SMALL}*.parquet'])""", "external table ext_small")
    run(c, f"""CREATE OR REPLACE EXTERNAL TABLE `{_t('bl_small_cached')}` WITH CONNECTION `{P}.eu.{CONN}`
      OPTIONS (format = 'PARQUET', uris = ['gs://{config.BUCKET}/{SMALL}*.parquet'],
               max_staleness = INTERVAL 1 DAY, metadata_cache_mode = 'MANUAL')""", "BigLake table bl_small_cached")
    t0 = time.time()
    run(c, f"CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE('{_t('bl_small_cached')}')",
        f"metadata cache refresh, {len(blobs):,} files")
    print(f"  refresh took {time.time() - t0:.1f} s from the laptop")


# ---- 5. the same questions, every table, three runs each ---------------------------------------------------------

def _measure(c, label, sql, n=3):
    rs = []
    answer = None
    for i in range(n):
        job = c.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False, labels={"lab": "ch09"},
                                                             maximum_bytes_billed=50 * 2**30))
        rows = list(job.result())
        el = (job.ended - job.started).total_seconds()
        rs.append((job.total_bytes_billed, job.slot_millis or 0, el))
        answer = [tuple(r.values()) for r in rows]
    med = lambda k: statistics.median(x[k] for x in rs)
    print(f"  {label:34} billed {size(rs[0][0]):>9} ({rs[0][0]:,} B)  slot_ms "
          f"{' / '.join(f'{x[1]:,}' for x in rs)} (median {med(1):,.0f})  elapsed_s "
          f"{' / '.join(f'{x[2]:.1f}' for x in rs)} (median {med(2):.1f})")
    return answer


def measure():
    c = clients.bq()
    print("Query A, rides per start station in June 2022 (q_june_2022.sql), cache off, 3 runs each:")
    answers = {}
    for label, t in (("native northlight.trips_history", f"{P}.{CORE}.trips_history"),
                     ("external, 106 files", _t("ext_trips")), ("BigLake, 106 files", _t("bl_trips")),
                     ("BigLake + metadata cache, 106", _t("bl_trips_cached")),
                     ("external, per-day files", _t("ext_small")),
                     ("BigLake + cache, per-day files", _t("bl_small_cached"))):
        answers[label] = _measure(c, label, sql_file(os.path.join(HERE, "q_june_2022.sql"), table=t))
    first = next(iter(answers.values()))
    print(f"  same answer from every table: {all(a == first for a in answers.values())}; top station"
          f" {first[0][0]} with {first[0][1]:,} rides")
    print("Query B, all 83 million rides by year (q_years.sql), cache off, 3 runs each:")
    answers = {}
    for label, t in (("native northlight.trips_history", f"{P}.{CORE}.trips_history"),
                     ("external, 106 files", _t("ext_trips")),
                     ("BigLake + metadata cache, 106", _t("bl_trips_cached")),
                     ("BigLake + cache, per-day files", _t("bl_small_cached"))):
        answers[label] = _measure(c, label, sql_file(os.path.join(HERE, "q_years.sql"), table=t))
    first = next(iter(answers.values()))
    print(f"  same answer from every table: {all(a == first for a in answers.values())};"
          f" {sum(r[1] for r in first):,} rides in {len(first)} years")


# ---- 6. freshness: a new file, with and without the metadata cache ----------------------------------------------

def freshness():
    c = clients.bq()
    q = "SELECT COUNT(*) AS n FROM `{}`"
    before = {t: run(c, q.format(_t(t)))[1][0].n for t in ("ext_small", "bl_small_cached")}
    print(f"rows now: ext_small {before['ext_small']:,}, bl_small_cached {before['bl_small_cached']:,}")
    bk = clients.gcs().bucket(config.BUCKET)
    src = sorted(clients.gcs().list_blobs(config.BUCKET, prefix=SMALL), key=lambda b: b.size)[-1]
    new = bk.copy_blob(src, bk, f"{SMALL}late-arrival.parquet")
    print(f"a late file lands in the folder: {new.name.split('/')[-1]} ({size(new.size)}, a copy of the largest file)")
    after = {t: run(c, q.format(_t(t)))[1][0].n for t in ("ext_small", "bl_small_cached")}
    print(f"  external table (lists the files at query time): {after['ext_small']:,}"
          f" ({after['ext_small'] - before['ext_small']:+,})")
    print(f"  BigLake with the MANUAL cache, before a refresh: {after['bl_small_cached']:,}"
          f" ({after['bl_small_cached'] - before['bl_small_cached']:+,})")
    run(c, f"CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE('{_t('bl_small_cached')}')")
    n = run(c, q.format(_t("bl_small_cached")))[1][0].n
    print(f"  BigLake after CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE: {n:,} ({n - before['bl_small_cached']:+,})")
    new.delete()
    run(c, f"CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE('{_t('bl_small_cached')}')")
    print("  the late file deleted and the cache refreshed again")


# ---- 7. governance: who needs the bucket, row access policies ---------------------------------------------------

def _me():
    acct = subprocess.check_output([clients.GCLOUD, "config", "get-value", "account"], text=True,
                                   stderr=subprocess.DEVNULL).strip()
    return f"user:{acct}"


def _sa_client():
    from google.oauth2.credentials import Credentials
    for attempt in range(10):
        st, body = rest("POST", f"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{SA}"
                        ":generateAccessToken", {"scope": ["https://www.googleapis.com/auth/cloud-platform"]})
        if st == 200:
            return bigquery.Client(project=P, credentials=Credentials(body["accessToken"]),
                                   location=config.BQ_LOCATION)
        print(f"  token for {SA_NAME}, try {attempt + 1}: HTTP {st} {body.get('error', {}).get('message', '')[:70]}")
        time.sleep(15)
    print("  no token for the analyst account: the governance step stops here")
    return None


def governance():
    st, body = rest("POST", IAM, {"accountId": SA_NAME, "serviceAccount": {"displayName": "Northlight ch9 analyst"}})
    if st not in (200, 409):
        print(f"create service account {SA_NAME}: REFUSED HTTP {st} {json.dumps(body)[:300]}")
        return
    print(f"service account {SA_NAME} (an analyst): created")
    time.sleep(5)
    print(f"  BigQuery Job User on the project: {_project_grant(f'serviceAccount:{SA}', 'roles/bigquery.jobUser')}")
    c = clients.bq()
    d = c.get_dataset(f"{P}.{DS}")
    d.access_entries = list(d.access_entries) + [bigquery.AccessEntry("READER", "userByEmail", SA)]
    c.update_dataset(d, ["access_entries"])
    print(f"  READER on dataset {DS}; nothing on the bucket")
    st, pol = rest("POST", f"{IAM}/{SA}:getIamPolicy")
    pol.setdefault("bindings", []).append({"role": "roles/iam.serviceAccountTokenCreator", "members": [_me()]})
    st, body = rest("POST", f"{IAM}/{SA}:setIamPolicy", {"policy": pol})
    print(f"  you may act as it for this test (Token Creator on that one account): HTTP {st}")
    if st != 200:
        print(f"  REFUSED {json.dumps(body)[:300]}")
        return
    _try(c, f"DROP ALL ROW ACCESS POLICIES ON `{_t('bl_trips')}`", "start clean: no row access policies")
    sa = _sa_client()
    if not sa:
        return
    q = sql_file(os.path.join(HERE, "q_june_2022.sql"), table=_t("bl_trips"))
    for attempt in range(8):       # a new account's grants take a minute or two to be seen
        j, rows = _try(sa, q, f"as {SA_NAME}: BigLake table bl_trips")
        if j:
            print(f"  answer: station {rows[0].start_station_id}, {rows[0].rides:,} rides")
            break
        time.sleep(20)
    q = sql_file(os.path.join(HERE, "q_june_2022.sql"), table=_t("ext_trips"))
    _try(sa, q, f"as {SA_NAME}: external table ext_trips (no connection, no bucket access)")

    # row access policy: the analyst sees only stations 1 to 100
    _try(c, f"""CREATE OR REPLACE ROW ACCESS POLICY first_100_docks ON `{_t('bl_trips')}`
      GRANT TO ('serviceAccount:{SA}') FILTER USING (start_station_id BETWEEN 1 AND 100)""",
        "row access policy on the BigLake table")
    q = f"""SELECT COUNT(*) AS n, COUNT(DISTINCT start_station_id) AS docks FROM `{_t('bl_trips')}`
      WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'"""
    time.sleep(5)
    j, rows = _try(sa, q, f"as {SA_NAME}, June 2022 rides")
    if rows:
        print(f"  {SA_NAME} sees {rows[0].n:,} rides from {rows[0].docks} docks")
    j, rows = _try(c, q, "as you (project owner, not in the policy's grantees), June 2022 rides")
    if rows:
        print(f"  you see {rows[0].n:,} rides from {rows[0].docks} docks")
    _try(c, f"""CREATE OR REPLACE ROW ACCESS POLICY first_100_docks ON `{_t('ext_trips')}`
      GRANT TO ('serviceAccount:{SA}') FILTER USING (start_station_id BETWEEN 1 AND 100)""",
         "row access policy on the plain external table")
    _try(c, f"DROP ALL ROW ACCESS POLICIES ON `{_t('bl_trips')}`", "row access policies dropped")


# ---- 8. an object table over the damage photos -------------------------------------------------------------------

def object_table():
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE EXTERNAL TABLE `{_t('damage_photos')}` WITH CONNECTION `{P}.eu.{CONN}`
      OPTIONS (object_metadata = 'SIMPLE', uris = ['gs://{config.BUCKET}/northlight/photos/*'])""",
        "object table damage_photos")
    t = c.get_table(_t("damage_photos"))
    print(f"  its columns: {', '.join(f.name for f in t.schema)}")
    _, rows = run(c, f"""SELECT REGEXP_EXTRACT(uri, r'[^/]+$') AS file, content_type, size, updated
      FROM `{_t('damage_photos')}` ORDER BY file""", "SELECT from the object table")
    for r in rows:
        print(f"  {r.file:38} {r.content_type:10} {r.size:>6,} B  {r.updated:%Y-%m-%d %H:%M}")


# ---- 9. a Delta Lake table ----------------------------------------------------------------------------------------

def delta():
    from deltalake import DeltaTable, write_deltalake
    c = clients.bq()
    local = tempfile.mkdtemp(prefix="nl-ch09-delta-")
    path = os.path.join(local, "trips_delta")
    for day in ("2022-06-01", "2022-06-02"):
        job, _ = run(c, f"""SELECT rental_id, bike_id, start_date, end_date, start_station_id, end_station_id,
            duration FROM `{P}.{CORE}.trips_history` WHERE DATE(start_date) = '{day}'""")
        arrow = job.to_arrow()
        write_deltalake(path, arrow, mode="append")
        print(f"Delta Lake commit: append {arrow.num_rows:,} rides of {day}")
    DeltaTable(path).delete("start_station_id > 400")
    dtab = DeltaTable(path)
    print(f"Delta Lake commit: delete rides from docks above 400; table version now {dtab.version()},"
          f" {len(dtab.file_uris())} live data files")
    bk = clients.gcs().bucket(config.BUCKET)
    n = 0
    for root, _, fs in os.walk(path):
        for f in fs:
            rel = os.path.relpath(os.path.join(root, f), path).replace("\\", "/")
            bk.blob(f"{DELTA}/{rel}").upload_from_filename(os.path.join(root, f))
            n += 1
    print(f"uploaded {n} files (Parquet data files plus the _delta_log JSON commits) to gs://{config.BUCKET}/{DELTA}/")
    shutil.rmtree(local, ignore_errors=True)
    j, _ = _try(c, f"""CREATE OR REPLACE EXTERNAL TABLE `{_t('trips_delta')}` WITH CONNECTION `{P}.eu.{CONN}`
      OPTIONS (format = 'DELTA_LAKE', uris = ['gs://{config.BUCKET}/{DELTA}'])""", "BigLake Delta Lake table")
    if j:
        _, rows = run(c, f"""SELECT DATE(start_date) AS day, COUNT(*) AS rides, MAX(start_station_id) AS top_dock
          FROM `{_t('trips_delta')}` GROUP BY day ORDER BY day""", "SELECT from the Delta Lake table")
        for r in rows:
            print(f"  {r.day}: {r.rides:,} rides, highest dock id {r.top_dock} (the delete is honoured)")


# ---- 10. a federated query to Cloud SQL ---------------------------------------------------------------------------

def _sql_wait(timeout=1200):
    t0 = time.time()
    while time.time() - t0 < timeout:
        st, inst = rest("GET", f"{SQL_API}/instances/{INSTANCE}")
        if st == 200 and inst.get("state") == "RUNNABLE":
            return inst
        time.sleep(10)
    return None


def federated():
    import io
    import csv
    import pg8000.native
    d = _load()
    if not d.get("instance"):
        print("no Cloud SQL instance was requested: skipped")
        return
    inst = _sql_wait()
    if not inst:
        print("Cloud SQL instance not RUNNABLE after 20 minutes: skipped")
        return
    print(f"Cloud SQL {INSTANCE} RUNNABLE {(time.time() - d['sql_requested']) / 60:.1f} minutes after the request")
    st, op = rest("POST", f"{SQL_API}/instances/{INSTANCE}/databases", {"name": "northlight"})
    for _ in range(60):
        st, o = rest("GET", op["selfLink"])
        if o.get("status") == "DONE":
            break
        time.sleep(3)
    ip = next(a["ipAddress"] for a in inst["ipAddresses"] if a["type"] == "PRIMARY")
    c = clients.bq()
    _, rows = run(c, f"""SELECT rider_id, plan, status FROM `{P}.{config.LANDING}.memberships_snapshot`
      WHERE dt = '2026-12-14'""", "the last memberships snapshot read from BigQuery")
    con = pg8000.native.Connection("postgres", host=ip, database="northlight", password=d["pg_password"], timeout=60)
    con.run("CREATE TABLE memberships (rider_id text PRIMARY KEY, plan text, status text)")
    buf = io.StringIO()
    csv.writer(buf).writerows((r.rider_id, r.plan, r.status) for r in rows)
    buf.seek(0)
    con.run("COPY memberships (rider_id, plan, status) FROM STDIN WITH (FORMAT csv)", stream=buf)
    print(f"PostgreSQL table memberships: {con.run('SELECT COUNT(*) FROM memberships')[0][0]:,} rows"
          " (Northlight's operational copy)")
    con.close()
    body = {"friendlyName": "chapter 9 PostgreSQL",
            "cloudSql": {"instanceId": f"{P}:{REGION}:{INSTANCE}", "database": "northlight", "type": "POSTGRES",
                         "credential": {"username": "postgres", "password": d["pg_password"]}}}
    st, conn = rest("POST", f"{CONN_API}/eu/connections", body, params={"connectionId": CONN_SQL})
    if st != 200:
        print(f"Cloud SQL connection in eu: HTTP {st} {json.dumps(conn)[:300]}")
        return
    agent = conn["cloudSql"]["serviceAccountId"]
    print(f"connection eu.{CONN_SQL} to {REGION}:{INSTANCE}; it connects as {agent}")
    pre = _project_grant(f"serviceAccount:{agent}", "roles/cloudsql.client")
    _save(sql_agent=agent, sql_agent_grant=pre)
    print(f"  Cloud SQL Client on the project for that service agent: {pre}")
    q = sql_file(os.path.join(HERE, "federated_members.sql"), conn=CONN_SQL)
    for attempt in range(8):
        j, rows = _try(c, q, f"federated query, try {attempt + 1}")
        if j:
            for r in rows:
                print(f"  {r.plan:10} {r.trips:>7,} trips  {r.avg_minutes} min on average")
            break
        time.sleep(20)
    j, rows = _try(c, f"""SELECT * FROM EXTERNAL_QUERY('{P}.eu.{CONN_SQL}',
      'SELECT plan, COUNT(*) AS members FROM memberships GROUP BY plan ORDER BY plan')""",
                   "EXTERNAL_QUERY alone (the whole query runs in PostgreSQL)")
    for r in rows or []:
        print(f"  {r.plan:10} {r.members:>5,} members")


# ---- 11. what the lab ran and billed; teardown --------------------------------------------------------------------

def jobs():
    c = clients.bq()
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch09')
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs, billed {r.billed or 0:,} bytes ({size(r.billed or 0)}),"
              f" slot time {(r.slot_ms or 0) / 3600000:.2f} slot-hours")
    d = _load()
    if d.get("sql_requested"):
        hours = (time.time() - d["sql_requested"]) / 3600
        print(f"  Cloud SQL db-f1-micro alive about {hours * 60:.0f} minutes so far: about USD"
              f" {hours * (0.0116 + 10 * 0.187 / 730):.4f} (instance USD 0.0116 an hour, 10 GB HDD)")


def teardown():
    d = _load()
    c = clients.bq()
    # the bucket grant first: once the connection is gone its account is "deleted:" and its grant would linger
    if d.get("conn_sa"):
        print(f"bucket grant for the connection's account removed: "
              f"{_bucket_grant(f'serviceAccount:{d['conn_sa']}', 'roles/storage.objectViewer', add=False)}")
    for loc, cid in (("eu", CONN_SQL), ("eu", CONN), (REGION, CONN_EW4)):
        st, _ = rest("DELETE", f"{CONN_API}/{loc}/connections/{cid}")
        if st == 200:
            print(f"connection {loc}.{cid} deleted")
    if d.get("sql_agent") and d.get("sql_agent_grant") == "done":
        print(f"Cloud SQL Client grant for the connection's service agent removed:"
              f" {_project_grant(f'serviceAccount:{d['sql_agent']}', 'roles/cloudsql.client', add=False)}")
    st, _ = rest("DELETE", f"{SQL_API}/instances/{INSTANCE}")
    if st == 200:
        print(f"Cloud SQL instance {INSTANCE} delete requested at {_now()} UTC")
    print(f"project grant for {SA_NAME} removed: {_project_grant(f'serviceAccount:{SA}', 'roles/bigquery.jobUser', add=False)}")
    st, _ = rest("DELETE", f"{IAM}/{SA}")
    if st == 200:
        print(f"service account {SA_NAME} deleted")
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted")
    n = 0
    for b in clients.gcs().list_blobs(config.BUCKET, prefix="scratch/nl-ch09/"):
        b.delete()
        n += 1
    print(f"deleted {n:,} scratch files under gs://{config.BUCKET}/scratch/nl-ch09/")


def listing():
    c = clients.bq()
    print(f"datasets named nl_scratch_ch09*: {[x.dataset_id for x in c.list_datasets() if x.dataset_id.startswith('nl_scratch_ch09')]}")
    for loc in ("eu", REGION):
        st, body = rest("GET", f"{CONN_API}/{loc}/connections")
        print(f"connections in {loc} named nl-ch09*: "
              f"{[x['name'].split('/')[-1] for x in body.get('connections', []) if 'nl-ch09' in x['name']]}")
    st, body = rest("GET", f"{SQL_API}/instances")
    print(f"Cloud SQL instances named nl-ch09* (a deleted one may show for a minute):"
          f" {[(x['name'], x['state']) for x in body.get('items', []) if x['name'].startswith('nl-ch09')]}")
    st, body = rest("GET", IAM)
    print(f"service accounts named nl-ch09*: {[x['email'].split('@')[0] for x in body.get('accounts', []) if x['email'].startswith('nl-ch09')]}")
    pol = _policy()
    d = _load()
    names = ["nl-ch09"] + ([d["sql_agent"]] if d.get("sql_agent") and d.get("sql_agent_grant") == "done" else [])
    print(f"project IAM members for this lab: {[m for x in pol.get('bindings', []) for m in x['members'] if any(n in m for n in names)]}")
    bp = clients.gcs().bucket(config.BUCKET).get_iam_policy(requested_policy_version=3)
    conn_sa = d.get("conn_sa", "nl-ch09")
    print(f"raw bucket IAM members for this lab: {[m for x in bp.bindings for m in x['members'] if conn_sa in m or 'nl-ch09' in m]}")
    print(f"scratch files under scratch/nl-ch09/: {len(list(clients.gcs().list_blobs(config.BUCKET, prefix='scratch/nl-ch09/')))}")
    if os.path.exists(STATE):
        os.remove(STATE)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

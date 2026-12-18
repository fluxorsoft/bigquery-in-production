"""Chapter 10, open tables: the steps run.sh calls one by one (python open_tables.py <step>).

(a) A BigQuery managed Iceberg table: BigQuery writes Iceberg (Parquet files plus metadata) into the europe-west4
    raw-zone bucket from an `EU` dataset, through a Cloud resource connection in `EU`.
(b) A Lakehouse runtime catalog (Iceberg REST) with primary location `EU` over a europe-west4 scratch bucket: a
    serverless Spark batch writes the fleet's telemetry into it; BigQuery reads the same table as
    project.catalog.namespace.table, next to Northlight's `EU` tables.
Everything the lab makes is deleted at the end, also after a failure (run.sh calls `teardown`).
"""
import io
import json
import os
import sys
import time
import zipfile

import requests
from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run

P = config.PROJECT
REGION = config.REGION
RUN = os.environ.get("BQP_LAB_START", "0")
REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DS = "nl_ch10_open"                                   # scratch dataset (EU)
CONN = "nl_ch10_conn"                                 # Cloud resource connection (EU)
ICEBERG_URI = f"gs://{config.BUCKET}/iceberg/nl_ch10/trips_iceberg"
LAKE_BUCKET = f"{P}-nl-ch10-lake"                     # scratch bucket for the Lakehouse catalog (europe-west4)
CATALOG = "nl_ch10_lake"
NET, SUBNET, FW = "nl-ch10-net", "nl-ch10-subnet", "nl-ch10-allow-internal"
SA_NAME = "nl-ch10-spark"
SA = f"{SA_NAME}@{P}.iam.gserviceaccount.com"
SA_PROJECT_ROLES = ["roles/dataproc.worker", "roles/biglake.editor", "roles/serviceusage.serviceUsageConsumer"]
BATCH = f"nl-ch10-telemetry-{RUN}"
ICEBERG_VERSION = "1.10.0"
JARS = [f"iceberg-spark-runtime-3.5_2.13-{ICEBERG_VERSION}.jar", f"iceberg-gcp-bundle-{ICEBERG_VERSION}.jar"]
BL = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
CONN_API = f"https://bigqueryconnection.googleapis.com/v1/projects/{P}/locations/eu/connections"
DP = f"https://dataproc.googleapis.com/v1/projects/{P}/locations/{REGION}"
COMPUTE = f"https://compute.googleapis.com/compute/v1/projects/{P}"
CRM = f"https://cloudresourcemanager.googleapis.com/v1/projects/{P}"
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch10-{RUN}.json")
DCU_HOUR = 0.066           # serverless Spark batch (standard tier), europe-west4, USD per DCU-hour (Billing Catalog)
SHUFFLE_GB_MONTH = 0.044   # serverless Spark shuffle storage, europe-west4, USD per GB-month


def _save(**kv):
    d = json.load(open(STATE)) if os.path.exists(STATE) else {}
    d.update(kv)
    json.dump(d, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _now():
    return time.strftime("%H:%M:%S", time.gmtime())


def _op_wait(url, what, timeout=600):
    """Wait for a Compute Engine operation."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        st, op = rest("GET", url)
        if st == 200 and op.get("status") == "DONE":
            if op.get("error"):
                print(f"  {what}: FAILED {json.dumps(op['error'])[:300]}")
            return op
        time.sleep(3)
    print(f"  {what}: still running after {timeout} s")


# ---- (a) the BigQuery managed Iceberg table --------------------------------------------------------------------

def connection():
    """A Cloud resource connection in EU (a europe-west4 connection is 'Not found' from an EU dataset: spike check 3);
    its service account may write Iceberg files under one prefix of the raw-zone bucket."""
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    c.create_dataset(ds, exists_ok=True)
    st, conn = rest("POST", CONN_API, {"cloudResource": {}, "friendlyName": "chapter 10 Iceberg"},
                    params={"connectionId": CONN})
    if st == 409:
        st, conn = rest("GET", f"{CONN_API}/{CONN}")
    if st != 200:
        print(f"create connection: HTTP {st} {json.dumps(conn)[:300]}")
        sys.exit(1)
    sa = conn["cloudResource"]["serviceAccountId"]
    print(f"dataset {DS} (EU) and connection eu.{CONN}; its service account: {sa}")
    b = clients.gcs().bucket(config.BUCKET)
    for attempt in range(10):
        try:
            pol = b.get_iam_policy(requested_policy_version=3)
            pol.bindings.append({"role": "roles/storage.objectAdmin", "members": {f"serviceAccount:{sa}"}})
            b.set_iam_policy(pol)
            break
        except exceptions.GoogleAPICallError as e:
            print(f"  grant on the bucket, try {attempt + 1}: {err(e)[:160]}")
            time.sleep(10)
    print(f"granted the connection's service account storage.objectAdmin on gs://{config.BUCKET} (removed at the end)")


def iceberg_table():
    c = clients.bq()
    t = f"{P}.{DS}.trips_iceberg"
    ddl = f"""CREATE TABLE `{t}` (
      rental_id INT64, bike_id INT64, duration INT64, start_date TIMESTAMP, end_date TIMESTAMP,
      start_station_id INT64, end_station_id INT64)
    CLUSTER BY start_station_id
    WITH CONNECTION `{P}.eu.{CONN}`
    OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG', storage_uri = '{ICEBERG_URI}')"""
    for attempt in range(8):        # the bucket grant takes a little while to reach the connection's account
        try:
            run(c, ddl, "CREATE TABLE ... table_format = 'ICEBERG'")
            break
        except exceptions.GoogleAPICallError as e:
            print(f"  try {attempt + 1}: {err(e)[:220]}")
            time.sleep(15)
    print(f"storage_uri {ICEBERG_URI.replace(config.BUCKET, '<raw-bucket>')} (europe-west4), dataset EU")
    for attempt in range(8):        # a fresh bucket grant can take a minute or two to apply to writes
        try:
            job, _ = run(c, f"""INSERT INTO `{t}`
                SELECT rental_id, bike_id, duration, start_date, end_date, start_station_id, end_station_id
                FROM `{P}.{config.CORE}.trips_history`""", "INSERT the whole real history (83 million rows)")
            break
        except exceptions.Forbidden as e:
            print(f"  INSERT, try {attempt + 1}: REFUSED {err(e)[:200]}")
            time.sleep(30)
    else:
        sys.exit(1)
    print(f"  rows inserted: {job.num_dml_affected_rows:,}")
    tb = c.get_table(t)
    print(f"tables.get: type {tb.table_type}, rows {tb.num_rows}, logical bytes {tb.num_bytes},"
          f" biglakeConfiguration {json.dumps(tb._properties.get('biglakeConfiguration'))}"
          .replace(config.BUCKET, "<raw-bucket>"))
    _files("after the INSERT")
    time.sleep(2)
    _, rows = run(c, "SELECT UNIX_SECONDS(CURRENT_TIMESTAMP()) AS now")     # BigQuery's clock, not this machine's
    _save(before_update=rows[0].now)
    time.sleep(2)
    job, _ = run(c, f"UPDATE `{t}` SET end_station_id = NULL WHERE start_date >= '2023-01-15' AND duration < 60",
                 "UPDATE (DML) on the Iceberg table")
    print(f"  rows updated: {job.num_dml_affected_rows:,}")
    _, rows = run(c, f"""SELECT COUNT(*) AS n, COUNTIF(end_station_id IS NULL) AS no_end FROM `{t}`
        WHERE start_date >= '2023-01-15'""", "SELECT, now")
    print(f"  15 January 2023: {rows[0].n:,} trips, {rows[0].no_end:,} without an end station")
    before = int(_load()["before_update"])
    try:
        _, rows = run(c, f"""SELECT COUNT(*) AS n, COUNTIF(end_station_id IS NULL) AS no_end
            FROM `{t}` FOR SYSTEM_TIME AS OF TIMESTAMP_SECONDS({before})
            WHERE start_date >= '2023-01-15'""", "time travel: FOR SYSTEM_TIME AS OF before the UPDATE")
        print(f"  15 January 2023 before the UPDATE: {rows[0].n:,} trips, {rows[0].no_end:,} without an end station")
    except exceptions.GoogleAPICallError as e:
        print(f"  time travel: REFUSED {err(e)[:300]}")
    try:
        run(c, f"CREATE TABLE `{P}.{DS}.trips_iceberg_clone` CLONE `{t}`")
        print("CLONE: accepted")
    except exceptions.GoogleAPICallError as e:
        print(f"CLONE: REFUSED {err(e)[:240]}")
    try:
        run(c, f"CREATE SNAPSHOT TABLE `{P}.{DS}.trips_iceberg_snap` CLONE `{t}`")
        print("CREATE SNAPSHOT TABLE: accepted")
    except exceptions.GoogleAPICallError as e:
        print(f"CREATE SNAPSHOT TABLE: REFUSED {err(e)[:240]}")
    t0 = time.time()
    run(c, f"EXPORT TABLE METADATA FROM `{t}`")
    print(f"EXPORT TABLE METADATA (for other engines): done in {time.time() - t0:.1f} s")
    _files("after EXPORT TABLE METADATA", metadata=True)
    _, rows = run(c, f"""SELECT start_station_id, COUNT(*) AS rides FROM `{t}`
        WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'
        GROUP BY start_station_id ORDER BY rides DESC LIMIT 1""", "June 2022, busiest station, Iceberg table")
    print(f"  station {rows[0].start_station_id}, {rows[0].rides:,} rides (the native table: 191, 11,527)")
    _, rows = run(c, f"""SELECT start_station_id, COUNT(*) AS rides FROM `{P}.{config.CORE}.trips_history`
        WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'
        GROUP BY start_station_id ORDER BY rides DESC LIMIT 1""", "the same query, native trips_history")


def _files(when, metadata=False):
    blobs = list(clients.gcs().list_blobs(config.BUCKET, prefix="iceberg/nl_ch10/"))
    data = [b for b in blobs if "/data/" in b.name]
    meta = [b for b in blobs if "/metadata/" in b.name]
    print(f"  files {when}: {len(data)} data files, {clients.size(sum(b.size for b in data))};"
          f" {len(meta)} metadata files")
    if metadata:
        for b in sorted(meta, key=lambda b: b.name)[-3:]:
            print(f"    {b.name.split('trips_iceberg/')[-1]} ({b.size:,} bytes)")


# ---- (b) the Lakehouse runtime catalog, written by Spark, read by BigQuery ---------------------------------------

def _apis():
    st, body = rest("GET", f"https://serviceusage.googleapis.com/v1/projects/{P}/services",
                    params={"filter": "state:ENABLED", "pageSize": 200})
    names = {s["config"]["name"] for s in body.get("services", [])}
    while body.get("nextPageToken"):
        st, body = rest("GET", f"https://serviceusage.googleapis.com/v1/projects/{P}/services",
                        params={"filter": "state:ENABLED", "pageSize": 200, "pageToken": body["nextPageToken"]})
        names |= {s["config"]["name"] for s in body.get("services", [])}
    return names


def apis_on():
    want = ["biglake.googleapis.com", "dataproc.googleapis.com"]
    on = _apis()
    enabled = [a for a in want if a not in on]
    for a in enabled:
        st, op = rest("POST", f"https://serviceusage.googleapis.com/v1/projects/{P}/services/{a}:enable")
        print(f"enable {a}: HTTP {st}")
    _save(enabled_apis=enabled)
    for _ in range(60):
        if all(a in _apis() for a in want):
            break
        time.sleep(5)
    print(f"APIs on: {', '.join(want)} (enabled by this lab: {', '.join(enabled) or 'none'}; disabled again at the end)")


def bucket_and_catalog():
    g = clients.gcs()
    b = g.bucket(LAKE_BUCKET)
    b.iam_configuration.uniform_bucket_level_access_enabled = True
    b.iam_configuration.public_access_prevention = "enforced"
    b.soft_delete_policy.retention_duration_seconds = 0
    b.labels = dict(config.LABELS)
    if not g.lookup_bucket(LAKE_BUCKET):
        g.create_bucket(b, location=REGION)
    print(f"bucket gs://<project>-nl-ch10-lake in {REGION} (soft delete off) at {_now()} UTC")
    body = {"catalog-type": "CATALOG_TYPE_BIGLAKE", "credential-mode": "CREDENTIAL_MODE_END_USER",
            "default-location": f"gs://{LAKE_BUCKET}/warehouse", "description": "Northlight chapter 10"}
    st, cat = rest("POST", f"{BL}/extensions/projects/{P}/catalogs", body,
                   params={"iceberg-catalog-id": CATALOG, "primary_location": "EU"})
    if st != 200:
        print(f"create catalog (type BIGLAKE, primary_location EU): HTTP {st} {json.dumps(cat)[:400]}")
        sys.exit(1)
    _save(catalog_created=time.time())
    print(f"catalog {CATALOG}: created at {_now()} UTC")
    st, cat = rest("GET", f"{BL}/extensions/projects/{P}/catalogs/{CATALOG}")
    show = {k: v for k, v in cat.items() if k not in ("create-time", "update-time", "name")}
    print("  read back: " + json.dumps(show).replace(LAKE_BUCKET, "<project>-nl-ch10-lake"))
    st, cfg = rest("GET", f"{BL}/v1/config", params={"warehouse": f"bl://projects/{P}/catalogs/{CATALOG}"})
    print(f"  Iceberg REST GET /v1/config: HTTP {st}, defaults {cfg.get('defaults')}, overrides"
          f" {cfg.get('overrides')}")
    for host in (f"biglake.{REGION}.rep.googleapis.com", "biglake.eu.rep.googleapis.com"):
        try:
            st, body = rest("GET", f"https://{host}/iceberg/v1/restcatalog/extensions/projects/{P}/catalogs")
            print(f"  list catalogs on {host}: HTTP {st}, "
                  f"{[c['name'].split('/')[-1] for c in body.get('iceberg-catalogs', body.get('catalogs', []))]}")
        except requests.exceptions.RequestException as e:
            print(f"  list catalogs on {host}: {type(e).__name__} (no such endpoint)")


def network():
    """Serverless Spark runs in a subnet with Private Google Access; workers get no public IP."""
    st, op = rest("POST", f"{COMPUTE}/global/networks", {"name": NET, "autoCreateSubnetworks": False})
    if st == 200:
        _op_wait(op["selfLink"], "network")
    st, op = rest("POST", f"{COMPUTE}/regions/{REGION}/subnetworks",
                  {"name": SUBNET, "network": f"projects/{P}/global/networks/{NET}", "ipCidrRange": "10.10.0.0/24",
                   "privateIpGoogleAccess": True})
    if st == 200:
        _op_wait(op["selfLink"], "subnet")
    st, op = rest("POST", f"{COMPUTE}/global/firewalls",
                  {"name": FW, "network": f"projects/{P}/global/networks/{NET}", "direction": "INGRESS",
                   "sourceRanges": ["10.10.0.0/24"], "allowed": [{"IPProtocol": "all"}]})
    if st == 200:
        _op_wait(op["selfLink"], "firewall")
    print(f"network {NET}, subnet {SUBNET} 10.10.0.0/24 in {REGION} with Private Google Access, firewall {FW}"
          f" (internal traffic only), at {_now()} UTC")


def _project_policy():
    st, pol = rest("POST", f"{CRM}:getIamPolicy", {"options": {"requestedPolicyVersion": 3}})
    return pol


def service_account():
    st, body = rest("POST", f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts",
                    {"accountId": SA_NAME, "serviceAccount": {"displayName": "Northlight chapter 10 Spark batch"}})
    if st not in (200, 409):
        print(f"create service account {SA_NAME}: BLOCKED/FAILED HTTP {st} {json.dumps(body)[:300]}")
        sys.exit(1)
    print(f"service account {SA_NAME} created")
    time.sleep(5)
    for attempt in range(6):
        pol = _project_policy()
        for role in SA_PROJECT_ROLES:
            pol.setdefault("bindings", []).append({"role": role, "members": [f"serviceAccount:{SA}"]})
        st, body = rest("POST", f"{CRM}:setIamPolicy", {"policy": pol})
        if st == 200:
            break
        print(f"  project grants, try {attempt + 1}: HTTP {st} {json.dumps(body)[:200]}")
        time.sleep(10)
    if st != 200:
        sys.exit(1)
    print(f"  project roles for it: {', '.join(SA_PROJECT_ROLES)}")
    b = clients.gcs().bucket(LAKE_BUCKET)
    for attempt in range(10):           # a new service account takes a few seconds to be known everywhere
        try:
            pol = b.get_iam_policy(requested_policy_version=3)
            pol.bindings.append({"role": "roles/storage.objectAdmin", "members": {f"serviceAccount:{SA}"}})
            b.set_iam_policy(pol)
            break
        except exceptions.BadRequest as e:
            print(f"  bucket grant, try {attempt + 1}: {err(e)[:160]}")
            time.sleep(10)
    print("  storage.objectAdmin on the scratch lake bucket only")


def spark():
    """Upload the job, the northlight package and the Iceberg jars; submit one serverless batch; wait."""
    g = clients.gcs()
    bk = g.bucket(LAKE_BUCKET)
    bk.blob("jobs/fleet_telemetry.py").upload_from_filename(os.path.join(REPO, "labs", "ch10", "spark",
                                                                         "fleet_telemetry.py"))
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for f in ("__init__.py", "gen.py"):
            z.write(os.path.join(REPO, "northlight", f), f"northlight/{f}")
    bk.blob("jobs/northlight.zip").upload_from_string(buf.getvalue())
    for j in JARS:      # the workers have no internet access: the jars come from Maven Central through our bucket
        art = j.rsplit("-", 1)[0]
        r = requests.get(f"https://repo1.maven.org/maven2/org/apache/iceberg/{art}/{ICEBERG_VERSION}/{j}", timeout=300)
        r.raise_for_status()
        bk.blob(f"jars/{j}").upload_from_string(r.content)
        print(f"  {j}: {len(r.content) / 2**20:.1f} MiB from Maven Central to the bucket")
    lake = "spark.sql.catalog.lake"
    props = {
        lake: "org.apache.iceberg.spark.SparkCatalog",
        f"{lake}.type": "rest",
        f"{lake}.uri": BL,
        f"{lake}.warehouse": f"bl://projects/{P}/catalogs/{CATALOG}",
        f"{lake}.header.x-goog-user-project": P,
        f"{lake}.rest.auth.type": "org.apache.iceberg.gcp.auth.GoogleAuthManager",
        f"{lake}.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
        f"{lake}.rest-metrics-reporting-enabled": "false",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        # the smallest batch serverless Spark allows: a 4-core driver and two 4-core executors, no more
        "spark.driver.cores": "4", "spark.executor.cores": "4", "spark.executor.instances": "2",
        "spark.dynamicAllocation.maxExecutors": "2",
    }
    body = {
        "pysparkBatch": {"mainPythonFileUri": f"gs://{LAKE_BUCKET}/jobs/fleet_telemetry.py",
                         "args": ["2026-12-17T08:00:00+00:00"],
                         "pythonFileUris": [f"gs://{LAKE_BUCKET}/jobs/northlight.zip"],
                         "jarFileUris": [f"gs://{LAKE_BUCKET}/jars/{j}" for j in JARS]},
        "runtimeConfig": {"version": "2.3", "properties": props},
        "environmentConfig": {"executionConfig": {
            "serviceAccount": SA, "subnetworkUri": f"projects/{P}/regions/{REGION}/subnetworks/{SUBNET}",
            "stagingBucket": LAKE_BUCKET, "ttl": "1800s"}},
        "labels": dict(config.LABELS),
    }
    print("batch properties (the catalog named `lake` in Spark):")
    for k, v in props.items():
        print(f"  {k} = {v}")
    t0 = time.time()
    st, op = rest("POST", f"{DP}/batches", body, params={"batchId": BATCH})
    if st != 200:
        print(f"submit batch: HTTP {st} {json.dumps(op)[:500]}")
        sys.exit(1)
    _save(batch_submitted=time.time())
    print(f"batch {BATCH} submitted at {_now()} UTC")
    state = None
    while time.time() - t0 < 1500:
        st, b = rest("GET", f"{DP}/batches/{BATCH}")
        if st == 200 and b.get("state") != state:
            state = b.get("state")
            print(f"  +{time.time() - t0:.0f} s: {state}")
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(10)
    if state != "SUCCEEDED":
        print(f"  state message: {b.get('stateMessage', '')[:600]}")
    hist = b.get("stateHistory", [])
    for h in hist:
        print(f"  history: {h.get('state')} from {h.get('stateStartTime', '')[11:19]}")
    for _ in range(30):         # the usage figures appear a little after the batch ends
        use = b.get("runtimeInfo", {}).get("approximateUsage", {})
        if use.get("milliDcuSeconds"):
            break
        time.sleep(10)
        st, b = rest("GET", f"{DP}/batches/{BATCH}")
    print(f"  usage known {time.time() - t0:.0f} s after the submit")
    dcu_h = int(use.get("milliDcuSeconds", 0)) / 1000 / 3600
    sh_gb_h = int(use.get("shuffleStorageGbSeconds", 0)) / 3600
    print(f"  approximate usage: {dcu_h:.3f} DCU-hours, {sh_gb_h:.3f} GB-hours of shuffle storage ="
          f" about USD {dcu_h * DCU_HOUR + sh_gb_h * SHUFFLE_GB_MONTH / 730:.4f}")
    _save(dcu_hours=dcu_h)
    out = b.get("runtimeInfo", {}).get("outputUri")
    if out:
        path = out.replace(f"gs://{LAKE_BUCKET}/", "")
        lines = []
        for bl in sorted(g.list_blobs(LAKE_BUCKET, prefix=path), key=lambda x: x.name):
            lines += bl.download_as_text().splitlines()
        keep = [ln for ln in lines if ln.startswith(("spark ", "namespaces", "append", "rows in", "snapshot",
                                                     "data file", "spark reads", "Trace" + "back", "pyspark", "py4j"))
                or "Error" in ln or "Exception" in ln]
        print("  driver output (selected lines):")
        for ln in keep[:40]:
            print(f"    {ln[:220]}")
    if state != "SUCCEEDED":
        sys.exit(1)
    blobs = list(g.list_blobs(LAKE_BUCKET, prefix="warehouse/"))
    data = [x for x in blobs if x.name.endswith(".parquet")]
    meta = [x for x in blobs if "/metadata/" in x.name]
    print(f"  in the bucket under warehouse/: {len(data)} Parquet data files ({sum(x.size for x in data):,} bytes),"
          f" {len(meta)} metadata files; for example:")
    for x in sorted(blobs, key=lambda x: x.name)[:6]:
        print(f"    {x.name}")


def bigquery_reads():
    """BigQuery reads the Spark-written table as project.catalog.namespace.table, from an EU job, and joins it to
    an EU table."""
    c = clients.bq()
    t = f"`{P}.{CATALOG}.fleet.telemetry`"
    try:
        _, rows = run(c, f"""SELECT vehicle_type, COUNT(*) AS n, ROUND(AVG(speed_kmh), 1) AS kmh,
            MIN(battery_pct) AS low, MIN(ts) AS first_ts, MAX(ts) AS last_ts FROM {t}
            GROUP BY vehicle_type ORDER BY vehicle_type""", f"SELECT FROM {CATALOG}.fleet.telemetry (job location EU)")
        for r in rows:
            print(f"  {r.vehicle_type}: {r.n:,} readings, {r.kmh} km/h, lowest battery {r.low}%,"
                  f" {r.first_ts:%H:%M} to {r.last_ts:%H:%M} UTC")
    except exceptions.GoogleAPICallError as e:
        print(f"  REFUSED {err(e)[:400]}")
        return
    try:
        _, rows = run(c, f"""SELECT v.vehicle_type, v.bike_model AS model, COUNT(*) AS readings,
                COUNTIF(t.battery_pct < 30) AS low_battery_readings
            FROM {t} t JOIN `{P}.{config.CORE}.vehicles` v ON v.bike_id = t.vehicle_id
            GROUP BY 1, 2 ORDER BY 1, 2""", "JOIN with northlight.vehicles (an EU native table)")
        for r in rows:
            print(f"  {r.vehicle_type} {r.model}: {r.readings:,} readings, {r.low_battery_readings:,} under 30%")
    except exceptions.GoogleAPICallError as e:
        print(f"  JOIN with an EU table: REFUSED {err(e)[:400]}")
    tb = None
    try:
        tb = c.get_table(f"{P}.{CATALOG}.fleet.telemetry")
        print(f"  tables.get on the catalog table: type {tb.table_type}, {len(tb.schema)} columns")
    except exceptions.GoogleAPICallError as e:
        print(f"  tables.get on the catalog table: {err(e)[:200]}")
    try:
        job, _ = run(c, f"""INSERT INTO {t} (vehicle_id, vehicle_type, ts, lat, lon, speed_kmh, battery_pct)
            VALUES (305999, 'scooter', TIMESTAMP '2026-12-17 09:00:00+00', 51.5, -0.12, 0.0, 15)""",
                     "BigQuery writes back (INSERT, Preview)")
        _, rows = run(c, f"SELECT COUNT(*) AS n FROM {t}")
        print(f"  rows now: {rows[0].n:,}")
    except exceptions.GoogleAPICallError as e:
        print(f"  BigQuery INSERT into the catalog table: REFUSED {err(e)[:300]}")
    # the same read from a europe-west4 job: the catalog's primary location is EU
    try:
        cw = bigquery.Client(project=P, credentials=clients.creds(), location=REGION)
        job = cw.query(f"SELECT COUNT(*) AS n FROM {t}",
                       job_config=bigquery.QueryJobConfig(labels={"lab": "ch10"}))
        print(f"  the same table from a {REGION} job: {list(job.result())[0].n:,} rows")
    except exceptions.GoogleAPICallError as e:
        print(f"  the same table from a {REGION} job: REFUSED {err(e)[:300]}")


# ---- tear down ---------------------------------------------------------------------------------------------------

def _iceberg_prefix():
    st, cfg = rest("GET", f"{BL}/v1/config", params={"warehouse": f"bl://projects/{P}/catalogs/{CATALOG}"})
    return (cfg.get("overrides") or {}).get("prefix") or (cfg.get("defaults") or {}).get("prefix") if st == 200 else None


def teardown():
    d = _load()
    c = clients.bq()
    g = clients.gcs()
    # the Spark batch record
    st, _ = rest("DELETE", f"{DP}/batches/{BATCH}")
    if st == 200:
        print(f"batch {BATCH} record deleted")
    # the catalog: table, namespace, catalog
    prefix = _iceberg_prefix()
    if prefix:
        h = {"x-goog-user-project": P}
        st, _ = rest("DELETE", f"{BL}/v1/{prefix}/namespaces/fleet/tables/telemetry", params={"purgeRequested": "true"})
        print(f"catalog table fleet.telemetry dropped: HTTP {st}")
        st, _ = rest("DELETE", f"{BL}/v1/{prefix}/namespaces/fleet")
        print(f"catalog namespace fleet dropped: HTTP {st}")
    st, body = rest("DELETE", f"{BL}/extensions/projects/{P}/catalogs/{CATALOG}")
    if st in (200, 204):
        made = d.get("catalog_created")
        print(f"catalog {CATALOG} deleted at {_now()} UTC" + (f" ({(time.time() - made) / 60:.0f} minutes old)"
                                                               if made else ""))
    elif st != 404:
        print(f"delete catalog: HTTP {st} {json.dumps(body)[:300]}")
    # the scratch lake bucket
    if g.lookup_bucket(LAKE_BUCKET):
        blobs = list(g.list_blobs(LAKE_BUCKET))
        for i in range(0, len(blobs), 100):
            with g.batch():
                for bl in blobs[i:i + 100]:
                    bl.delete()
        g.bucket(LAKE_BUCKET).delete(force=True)
        print(f"bucket gs://<project>-nl-ch10-lake deleted ({len(blobs)} objects) at {_now()} UTC")
    # the service account's grants, then the account
    pol = _project_policy()
    changed = False
    for bnd in pol.get("bindings", []):
        if f"serviceAccount:{SA}" in bnd.get("members", []):
            bnd["members"].remove(f"serviceAccount:{SA}")
            changed = True
    if changed:
        pol["bindings"] = [b for b in pol["bindings"] if b["members"]]
        st, _ = rest("POST", f"{CRM}:setIamPolicy", {"policy": pol})
        print(f"project grants for {SA_NAME} removed: HTTP {st}")
    st, _ = rest("DELETE", f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts/{SA}")
    if st == 200:
        print(f"service account {SA_NAME} deleted")
    # network: firewall, subnet, network
    for what, url in (("firewall", f"{COMPUTE}/global/firewalls/{FW}"),
                      ("subnet", f"{COMPUTE}/regions/{REGION}/subnetworks/{SUBNET}"),
                      ("network", f"{COMPUTE}/global/networks/{NET}")):
        for attempt in range(20):
            st, op = rest("DELETE", url)
            if st == 200:
                _op_wait(op["selfLink"], what)
                print(f"{what} deleted")
                break
            if st == 404:
                break
            time.sleep(15)      # a subnet stays in use for a few minutes after a serverless batch
        else:
            print(f"{what}: could not delete, HTTP {st} {json.dumps(op)[:200]}")
    # (a): the dataset with the Iceberg table, its files, the bucket grant, the connection
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted")
    blobs = list(g.list_blobs(config.BUCKET, prefix="iceberg/nl_ch10/"))
    for i in range(0, len(blobs), 100):
        with g.batch():
            for bl in blobs[i:i + 100]:
                bl.delete()
    if blobs:
        print(f"Iceberg files under iceberg/nl_ch10/ in the raw bucket deleted: {len(blobs)} objects")
    st, conn = rest("GET", f"{CONN_API}/{CONN}")
    if st == 200:
        sa = conn["cloudResource"]["serviceAccountId"]
        b = g.bucket(config.BUCKET)
        pol = b.get_iam_policy(requested_policy_version=3)
        for bnd in pol.bindings:
            bnd["members"] = {m for m in bnd["members"] if m != f"serviceAccount:{sa}"}
        pol.bindings = [bnd for bnd in pol.bindings if bnd["members"]]
        b.set_iam_policy(pol)
        print("bucket grant for the connection's service account removed")
        rest("DELETE", f"{CONN_API}/{CONN}")
        print(f"connection eu.{CONN} deleted")
    for a in d.get("enabled_apis", []):
        st, _ = rest("POST", f"https://serviceusage.googleapis.com/v1/projects/{P}/services/{a}:disable",
                     {"disableDependentServices": False})
        print(f"disable {a}: HTTP {st}")


def listing():
    """Prove that nothing is left."""
    g = clients.gcs()
    print(f"bucket nl-ch10-lake: {'EXISTS' if g.lookup_bucket(LAKE_BUCKET) else 'none'}")
    print(f"raw bucket objects under iceberg/nl_ch10/: {len(list(g.list_blobs(config.BUCKET, prefix='iceberg/nl_ch10/')))}")
    print(f"datasets named nl_ch10*: {[d.dataset_id for d in clients.bq().list_datasets() if d.dataset_id.startswith('nl_ch10')]}")
    st, body = rest("GET", CONN_API)
    print(f"connections in eu named nl_ch10*: {[x['name'].split('/')[-1] for x in body.get('connections', []) if 'nl_ch10' in x['name']]}")
    st, body = rest("GET", f"{BL}/extensions/projects/{P}/catalogs")
    print(f"Lakehouse catalogs: HTTP {st} {[x['name'].split('/')[-1] for x in body.get('iceberg-catalogs', [])] if st == 200 else '(API off)'}")
    st, body = rest("GET", f"{DP}/batches", params={"filter": f'batch_id = "{BATCH}"'})
    print(f"serverless Spark batches named nl-ch10*: HTTP {st} {[x['name'].split('/')[-1] for x in body.get('batches', []) if 'nl-ch10' in x['name']] if st == 200 else '(API off)'}")
    for what, url in (("networks", f"{COMPUTE}/global/networks"), ("firewalls", f"{COMPUTE}/global/firewalls"),
                      ("subnets", f"{COMPUTE}/regions/{REGION}/subnetworks")):
        st, body = rest("GET", url)
        print(f"{what} named nl-ch10*: {[x['name'] for x in body.get('items', []) if x['name'].startswith('nl-ch10')]}")
    st, body = rest("GET", f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts", params={"pageSize": 100})
    print(f"service accounts named nl-ch10*: {[x['email'].split('@')[0] for x in body.get('accounts', []) if x['email'].startswith('nl-ch10')]}")
    pol = _project_policy()
    print(f"project IAM members containing nl-ch10: {[m for b in pol.get('bindings', []) for m in b['members'] if 'nl-ch10' in m]}")
    on = _apis()
    print(f"biglake API: {'ENABLED' if 'biglake.googleapis.com' in on else 'DISABLED'};"
          f" dataproc API: {'ENABLED' if 'dataproc.googleapis.com' in on else 'DISABLED'}")
    if os.path.exists(STATE):
        os.remove(STATE)


def jobs():
    c = clients.bq()
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch10')
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs, billed {clients.size(r.billed)}")
    d = _load()
    if d.get("dcu_hours") is not None:
        print(f"  serverless Spark: {d['dcu_hours']:.3f} DCU-hours = about USD {d['dcu_hours'] * DCU_HOUR:.3f}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

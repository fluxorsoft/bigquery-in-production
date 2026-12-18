"""Chapter 18, storage cost and the data lifecycle: the steps run.sh calls one by one (python storage.py <step>).

Logical against physical billing on the real history, long-term storage, what the storage views allow, time travel,
table and partition expiry, snapshots and clones. Everything new lives in the scratch datasets nl_scratch_ch18 and
nl_scratch_ch18_logical and is deleted at the end (run.sh calls `cleanup`, also after a failure).
"""
import datetime
import json
import os
import subprocess
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run, size

P = config.PROJECT
SCRATCH = "nl_scratch_ch18"
SCRATCH_LOGICAL = "nl_scratch_ch18_logical"
SA_ID = "nl-ch18-meta"
SA = f"{SA_ID}@{P}.iam.gserviceaccount.com"
BQ = f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}"
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch18-{os.environ.get('BQP_LAB_START', '0')}.json")
GIB = 2**30
# EU list prices, USD per GiB-month (Cloud Billing Catalog, 2026-12-17)
PRICE = {"logical_active": 0.02, "logical_long": 0.01, "physical_active": 0.044, "physical_long": 0.022}
FREE_GIB = 10


def _gcloud(*args):
    return subprocess.run([clients.GCLOUD, *args], capture_output=True, text=True)


def _save(key, value):
    data = json.load(open(STATE)) if os.path.exists(STATE) else {}
    data[key] = value
    json.dump(data, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _table(ds, t):
    st, body = rest("GET", f"{BQ}/datasets/{ds}/tables/{t}")
    return body if st == 200 else {}


def _n(t, k):
    return int(t.get(k) or 0)


def _fail_safe(c):
    """Fail-safe bytes per table from the region-level TABLE_STORAGE view ({} if it refuses or has no rows yet):
    the table resource that tables.get returns has no fail-safe field."""
    try:
        _, rows = run(c, """SELECT table_schema, table_name, fail_safe_physical_bytes AS fs
            FROM `region-eu`.INFORMATION_SCHEMA.TABLE_STORAGE
            WHERE table_schema IN ('northlight', 'northlight_landing') AND NOT deleted""")
        return {(r.table_schema, r.table_name): r.fs or 0 for r in rows}
    except Exception:      # noqa: BLE001 refused (no project-level metadata permission) or not turned on
        return {}


def _dataset(ds_id, billing="PHYSICAL", **opts):
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{ds_id}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = billing
    for k, v in opts.items():
        setattr(ds, k, v)
    return c.create_dataset(ds, exists_ok=True)


def prices():
    print("EU multi-region, USD per GiB-month (list prices, Cloud Billing Catalog, read 2026-12-17):")
    print(f"  logical billing:  active {PRICE['logical_active']}, long-term {PRICE['logical_long']}"
          " (time travel and fail-safe not billed)")
    print(f"  physical billing: active {PRICE['physical_active']}, long-term {PRICE['physical_long']}"
          " (compressed bytes; time travel and fail-safe bytes billed at the active rate)")
    print(f"  the first {FREE_GIB} GiB a month are free (either model); a table or partition not modified for 90 days"
          " moves to the long-term rate by itself")


def billing_models():
    """What the real history and Northlight's other tables cost a month under each model, from tables.get."""
    c = clients.bq()
    for ds in (config.CORE, config.LANDING):
        d = c.get_dataset(f"{P}.{ds}")
        print(f"dataset {ds}: storage_billing_model {d.storage_billing_model}, default time travel"
              f" {d.max_time_travel_hours or 168} hours")
    tot = {"la": 0, "ll": 0, "pa": 0, "pl": 0, "tt": 0, "fs": 0}
    fail_safe = _fail_safe(c)
    print("table (tables.get; fail-safe from TABLE_STORAGE) logical  physical  ratio  time travel  fail-safe")
    for ds in (config.CORE, config.LANDING):
        for t in c.list_tables(f"{P}.{ds}"):
            b = _table(ds, t.table_id)
            la, ll = _n(b, "numActiveLogicalBytes"), _n(b, "numLongTermLogicalBytes")
            pa, pl = _n(b, "numActivePhysicalBytes"), _n(b, "numLongTermPhysicalBytes")
            # tables.get has no fail-safe field (verified 2026-12-18): it comes from the region-level view
            tt, fs = _n(b, "numTimeTravelPhysicalBytes"), fail_safe.get((ds, t.table_id))
            for k, v in zip(tot, (la, ll, pa, pl, tt, fs or 0)):
                tot[k] += v
            ratio = f"{(la + ll) / (pa + pl):.1f}" if pa + pl else "n/a"
            print(f"  {ds + '.' + t.table_id:42s} {size(la + ll):>10s} {size(pa + pl):>11s} {ratio:>6s}"
                  f" {size(tt):>11s} {size(fs) if fs is not None else 'n/a':>10s}")
    if not fail_safe:
        print("  fail-safe n/a: TABLE_STORAGE has no row for these tables yet, or refused you (section 18.4)")
    logical = (tot["la"] + tot["ll"]) / GIB
    physical = (tot["pa"] + tot["pl"]) / GIB
    print(f"total logical {logical:.2f} GiB (long-term {tot['ll'] / GIB:.2f}); total physical {physical:.2f} GiB"
          f" (long-term {tot['pl'] / GIB:.2f}); compression {logical / physical:.1f} to 1")
    lc = max(0, tot["la"] / GIB - FREE_GIB) * PRICE["logical_active"] + tot["ll"] / GIB * PRICE["logical_long"]
    lc_nofree = tot["la"] / GIB * PRICE["logical_active"] + tot["ll"] / GIB * PRICE["logical_long"]
    pa = (tot["pa"] + tot["tt"] + tot["fs"]) / GIB
    pc_nofree = pa * PRICE["physical_active"] + tot["pl"] / GIB * PRICE["physical_long"]
    pc = max(0, pa - FREE_GIB) * PRICE["physical_active"] + tot["pl"] / GIB * PRICE["physical_long"]
    print(f"a month under LOGICAL billing:  USD {lc_nofree:.3f} before the free 10 GiB, USD {lc:.3f} after it"
          f" ({logical / FREE_GIB:.0%} of the free 10 GiB used)")
    print(f"a month under PHYSICAL billing: USD {pc_nofree:.3f} before the free 10 GiB, USD {pc:.3f} after it"
          f" ({physical / FREE_GIB:.0%} of the free 10 GiB used)")
    b = _table(config.CORE, "trips_history")
    created = datetime.datetime.fromtimestamp(int(b["creationTime"]) / 1000, datetime.timezone.utc)
    modified = datetime.datetime.fromtimestamp(int(b["lastModifiedTime"]) / 1000, datetime.timezone.utc)
    print(f"trips_history: created {created:%Y-%m-%d %H:%M} UTC, last modified {modified:%Y-%m-%d %H:%M} UTC; its"
          f" partitions turn long-term 90 days after each was last changed, so not before {modified + datetime.timedelta(days=90):%Y-%m-%d}")
    print(f"  at that point its physical price drops from USD {_n(b, 'numActivePhysicalBytes') / GIB * PRICE['physical_active']:.4f}"
          f" to USD {_n(b, 'numActivePhysicalBytes') / GIB * PRICE['physical_long']:.4f} a month (before the free tier)")


def switch_model():
    """Switch a dataset's billing model, then try to switch it back."""
    c = clients.bq()
    _dataset(SCRATCH_LOGICAL, billing="LOGICAL")
    d = c.get_dataset(f"{P}.{SCRATCH_LOGICAL}")
    print(f"dataset {SCRATCH_LOGICAL} created with storage_billing_model {d.storage_billing_model}")
    for target in ("PHYSICAL", "LOGICAL"):
        try:
            run(c, f"ALTER SCHEMA `{P}.{SCRATCH_LOGICAL}` SET OPTIONS (storage_billing_model = '{target}')",
                label=f"ALTER SCHEMA ... storage_billing_model = '{target}'")
            print(f"  now {c.get_dataset(f'{P}.{SCRATCH_LOGICAL}').storage_billing_model}")
        except Exception as e:      # noqa: BLE001 the refusal is the lesson
            print(f"  REFUSED {err(e)}")


def views():
    """Where the storage numbers can be read: the region-level view, the dataset-level views, tables.get."""
    c = clients.bq()
    for q in ("SELECT COUNT(*) AS n FROM `region-eu`.INFORMATION_SCHEMA.TABLE_STORAGE",
              "SELECT COUNT(*) AS n FROM `region-eu`.INFORMATION_SCHEMA.TABLE_STORAGE_BY_PROJECT"):
        try:
            _, rows = run(c, q)
            print(f"{q}: {rows[0].n} rows")
        except Exception as e:      # noqa: BLE001
            print(f"{q}\n  REFUSED {err(e)}")
    _, rows = run(c, f"""SELECT storage_tier, COUNT(*) AS partitions, SUM(total_logical_bytes) AS logical,
          SUM(total_billable_bytes) AS billable, MIN(last_modified_time) AS first_mod, MAX(last_modified_time) AS last_mod
        FROM `{P}.{config.CORE}`.INFORMATION_SCHEMA.PARTITIONS WHERE table_name = 'trips_history' GROUP BY 1""",
                  label="dataset-level INFORMATION_SCHEMA.PARTITIONS")
    for r in rows:
        print(f"  trips_history partitions in tier {r.storage_tier}: {r.partitions:,}, logical {size(r.logical)},"
              f" billable {size(r.billable)}, last modified {r.first_mod:%Y-%m-%d %H:%M} to {r.last_mod:%Y-%m-%d %H:%M} UTC")


def views_as_sa():
    """The same region-level view as a service account holding BigQuery Metadata Viewer and Job User on the project:
    is the refusal about the owner role, or about the project?"""
    r = _gcloud("iam", "service-accounts", "create", SA_ID, f"--project={P}",
                "--display-name=Chapter 18 storage view test (deleted by the lab)")
    print("service account created" if r.returncode == 0 else f"create: {r.stderr.strip()[-200:]}")
    for role in ("roles/bigquery.metadataViewer", "roles/bigquery.jobUser"):
        for attempt in range(6):
            r = _gcloud("projects", "add-iam-policy-binding", P, f"--member=serviceAccount:{SA}", f"--role={role}",
                        "--condition=None", "--format=none")
            if r.returncode == 0:
                print(f"granted {role} on the project")
                break
            time.sleep(10)
        else:
            print(f"grant {role}: {r.stderr.strip()[-200:]}")
    # The user may impersonate the account only with Token Creator on it
    me = _gcloud("config", "get-value", "account").stdout.strip()
    r = _gcloud("iam", "service-accounts", "add-iam-policy-binding", SA, f"--project={P}", f"--member=user:{me}",
                "--role=roles/iam.serviceAccountTokenCreator", "--format=none")
    print("Token Creator on the account granted to the user" if r.returncode == 0 else f"token creator: {r.stderr.strip()[-200:]}")
    time.sleep(60)          # IAM propagation
    for attempt in range(6):
        r = _gcloud("auth", "print-access-token", f"--impersonate-service-account={SA}")
        if r.returncode == 0:
            break
        time.sleep(20)
    if r.returncode != 0:
        print(f"impersonation REFUSED: {r.stderr.strip().splitlines()[-1][:300]}")
        return
    token = r.stdout.strip().splitlines()[-1]
    import requests
    h = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    for q in ("SELECT COUNT(*) AS n, SUM(total_physical_bytes) AS physical FROM `region-eu`.INFORMATION_SCHEMA.TABLE_STORAGE"
              f" WHERE table_schema LIKE 'northlight%'",
              f"SELECT COUNT(*) AS n FROM `{P}.{config.CORE}`.INFORMATION_SCHEMA.TABLES"):
        for attempt in range(4):
            resp = requests.post(f"{BQ}/queries", headers=h, timeout=120,
                                 json={"query": q, "useLegacySql": False, "location": config.BQ_LOCATION})
            body = resp.json()
            if resp.status_code == 200 or "does not have" not in json.dumps(body) or attempt == 3:
                break
            time.sleep(30)
        if resp.status_code == 200:
            print(f"as the service account: {q.split(' FROM ')[1][:70]}: rows {body.get('rows')}")
        else:
            print(f"as the service account: {q.split(' FROM ')[1][:70]}\n  REFUSED HTTP {resp.status_code}:"
                  f" {body.get('error', {}).get('message', '')[:300]}")


def enable_view():
    """The service account's error names the cause: the view must be turned on for the project and region."""
    c = clients.bq()
    _, rows = run(c, f"""SELECT option_name, option_value FROM `region-eu`.INFORMATION_SCHEMA.PROJECT_OPTIONS
        WHERE option_name LIKE '%storage%'""")
    print(f"project options about storage before: {[(r.option_name, r.option_value) for r in rows] or 'none set'}")
    t0 = time.time()
    run(c, f"ALTER PROJECT `{P}` SET OPTIONS (`region-eu.enable_info_schema_storage` = TRUE)",
        label="ALTER PROJECT ... `region-eu.enable_info_schema_storage` = TRUE")
    _save("enabled_at", t0)
    for i in range(30):
        try:
            _, rows = run(c, """SELECT COUNT(*) AS n, SUM(total_logical_bytes) AS logical, SUM(total_physical_bytes) AS physical
                FROM `region-eu`.INFORMATION_SCHEMA.TABLE_STORAGE WHERE table_schema LIKE 'northlight%'""")
            r = rows[0]
            print(f"  +{time.time() - t0:.0f} s: TABLE_STORAGE answered: {r.n} Northlight tables, logical {size(r.logical)},"
                  f" physical {size(r.physical)}")
            if r.n:
                break
        except Exception as e:      # noqa: BLE001
            if i == 0 or i % 6 == 5:
                print(f"  +{time.time() - t0:.0f} s: {err(e)[:200]}")
        time.sleep(20)
    else:
        print(f"  no Northlight rows in TABLE_STORAGE {time.time() - t0:.0f} s after it was turned on")


def time_travel():
    """Change a table, read it as it was, and see how far back BigQuery lets you go."""
    c = clients.bq()
    _dataset(SCRATCH)
    print(f"dataset {SCRATCH}: physical billing, time travel window {c.get_dataset(f'{P}.{SCRATCH}').max_time_travel_hours or 168} hours (the default)")
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{SCRATCH}.trips_2022_06`
        PARTITION BY DATE(start_date) CLUSTER BY start_station_id AS
        SELECT * FROM `{P}.{config.CORE}.trips_history`
        WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'""",
        label="CTAS trips_2022_06 (June 2022)")
    time.sleep(2)
    t_before = datetime.datetime.now(datetime.timezone.utc)
    _save("t_before", t_before.isoformat())
    time.sleep(2)
    _, rows = run(c, f"SELECT COUNT(*) AS n FROM `{P}.{SCRATCH}.trips_2022_06`")
    print(f"rows now: {rows[0].n:,} (time noted: {t_before:%H:%M:%S} UTC)")
    job, _ = run(c, f"DELETE FROM `{P}.{SCRATCH}.trips_2022_06` WHERE start_station_id = 191",
                 label="DELETE the busiest station's trips")
    print(f"  rows deleted: {job.num_dml_affected_rows:,}")
    job, _ = run(c, f"UPDATE `{P}.{SCRATCH}.trips_2022_06` SET duration = duration + 60 WHERE DATE(start_date) = '2022-06-15'",
                 label="UPDATE one day's durations")
    print(f"  rows updated: {job.num_dml_affected_rows:,}")
    _, rows = run(c, f"SELECT COUNT(*) AS n FROM `{P}.{SCRATCH}.trips_2022_06`")
    print(f"rows now: {rows[0].n:,}")
    _, rows = run(c, f"""SELECT COUNT(*) AS n FROM `{P}.{SCRATCH}.trips_2022_06`
        FOR SYSTEM_TIME AS OF TIMESTAMP '{t_before:%Y-%m-%d %H:%M:%S}+00'""", label="FOR SYSTEM_TIME AS OF the noted time")
    print(f"  rows as they were: {rows[0].n:,}")
    t0 = time.time()
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{SCRATCH}.trips_2022_06_restored` AS SELECT * FROM `{P}.{SCRATCH}.trips_2022_06`
        FOR SYSTEM_TIME AS OF TIMESTAMP '{t_before:%Y-%m-%d %H:%M:%S}+00'""", label="restore with CTAS ... FOR SYSTEM_TIME AS OF")
    print(f"  restored in {time.time() - t0:.1f} s of wall time")
    for label, when in (("before the table existed", "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)"),
                        ("8 days ago (outside the 7-day window)", "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 8 DAY)")):
        try:
            # the public stations table is years old, so 8 days ago it existed: only the window can refuse
            run(c, f"SELECT COUNT(*) FROM `{config.PUBLIC_HISTORY}.cycle_stations` FOR SYSTEM_TIME AS OF {when}"
                if "8 days" in label
                else f"SELECT COUNT(*) FROM `{P}.{SCRATCH}.trips_2022_06` FOR SYSTEM_TIME AS OF {when}")
            print(f"AS OF {label}: ran")
        except Exception as e:      # noqa: BLE001
            print(f"AS OF {label}: REFUSED {err(e)}")
    run(c, f"ALTER SCHEMA `{P}.{SCRATCH}` SET OPTIONS (max_time_travel_hours = 48)",
        label="ALTER SCHEMA ... max_time_travel_hours = 48")
    print(f"  window now {c.get_dataset(f'{P}.{SCRATCH}').max_time_travel_hours} hours")
    try:
        run(c, f"ALTER SCHEMA `{P}.{SCRATCH}` SET OPTIONS (max_time_travel_hours = 36)")
        print("max_time_travel_hours = 36: accepted")
    except Exception as e:      # noqa: BLE001
        print(f"max_time_travel_hours = 36: REFUSED {err(e)}")


def expiry():
    """Partition expiry (raw positions kept 90 days), table expiry and a dataset default."""
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{SCRATCH}.positions_demo` (vehicle_id INT64, ts TIMESTAMP, lat FLOAT64, lon FLOAT64)
        PARTITION BY DATE(ts) CLUSTER BY vehicle_id AS
        SELECT 300001 + MOD(n, 50) AS vehicle_id,
               TIMESTAMP_ADD(TIMESTAMP(d), INTERVAL MOD(n * 37, 86400) SECOND) AS ts, 51.5 AS lat, -0.12 AS lon
        FROM UNNEST(GENERATE_DATE_ARRAY(DATE_SUB(CURRENT_DATE(), INTERVAL 119 DAY), CURRENT_DATE())) AS d,
             UNNEST(GENERATE_ARRAY(1, 100)) AS n""", label="positions_demo: 100 rows a day for 120 days")

    def count():
        _, rows = run(c, f"""SELECT COUNT(DISTINCT DATE(ts)) AS days, COUNT(*) AS n, MIN(DATE(ts)) AS first
            FROM `{P}.{SCRATCH}.positions_demo`""")
        _, parts = run(c, f"""SELECT COUNT(*) AS p FROM `{P}.{SCRATCH}`.INFORMATION_SCHEMA.PARTITIONS
            WHERE table_name = 'positions_demo' AND partition_id NOT IN ('__NULL__', '__UNPARTITIONED__')""")
        return rows[0], parts[0].p
    r, p = count()
    print(f"  before: {r.days} days, {r.n:,} rows, first day {r.first}; {p} partitions in INFORMATION_SCHEMA.PARTITIONS")
    t0 = time.time()
    run(c, f"ALTER TABLE `{P}.{SCRATCH}.positions_demo` SET OPTIONS (partition_expiration_days = 90)",
        label="ALTER TABLE ... partition_expiration_days = 90")
    r, p = count()
    print(f"  {time.time() - t0:.0f} s later: {r.days} days, {r.n:,} rows, first day {r.first}; {p} partitions listed")
    time.sleep(60)
    r, p = count()
    print(f"  {time.time() - t0:.0f} s later: {r.days} days, {r.n:,} rows, first day {r.first}; {p} partitions listed")
    # Table expiry and a dataset default
    exp = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
    run(c, f"""ALTER TABLE `{P}.{SCRATCH}.trips_2022_06_restored`
        SET OPTIONS (expiration_timestamp = TIMESTAMP '{exp:%Y-%m-%d %H:%M:%S}+00')""", label="table expiration in 1 hour")
    t = c.get_table(f"{P}.{SCRATCH}.trips_2022_06_restored")
    print(f"  trips_2022_06_restored expires {t.expires:%Y-%m-%d %H:%M} UTC")
    run(c, f"ALTER SCHEMA `{P}.{SCRATCH}` SET OPTIONS (default_table_expiration_days = 1)",
        label="dataset default_table_expiration_days = 1")
    run(c, f"CREATE TABLE `{P}.{SCRATCH}.new_after_default` AS SELECT 1 AS x")
    t = c.get_table(f"{P}.{SCRATCH}.new_after_default")
    print(f"  a table made after the default: expires {t.expires:%Y-%m-%d %H:%M} UTC"
          f" ({(t.expires - t.created).total_seconds() / 3600:.0f} hours after it was created)")
    t = c.get_table(f"{P}.{SCRATCH}.trips_2022_06")
    print(f"  a table made before the default: expires {t.expires}")
    for ds, tb in ((config.LANDING, "dock_status"), (config.LANDING, "vehicle_positions")):
        t = c.get_table(f"{P}.{ds}.{tb}")
        print(f"  Northlight's {tb}: partition expiration {t.time_partitioning.expiration_ms / 86400000:.0f} days")


def snapshots():
    """A snapshot of the whole real history and a clone of the June table: what each costs."""
    c = clients.bq()
    exp = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=1)
    t0 = time.time()
    run(c, f"""CREATE SNAPSHOT TABLE `{P}.{SCRATCH}.trips_history_snap` CLONE `{P}.{config.CORE}.trips_history`
        OPTIONS (expiration_timestamp = TIMESTAMP '{exp:%Y-%m-%d %H:%M:%S}+00')""",
        label="CREATE SNAPSHOT TABLE of trips_history (83 million rows)")
    print(f"  {time.time() - t0:.1f} s of wall time")
    t0 = time.time()
    run(c, f"CREATE TABLE `{P}.{SCRATCH}.trips_2022_06_clone` CLONE `{P}.{SCRATCH}.trips_2022_06_restored`",
        label="CREATE TABLE ... CLONE the restored June table")
    print(f"  {time.time() - t0:.1f} s of wall time")
    job, _ = run(c, f"DELETE FROM `{P}.{SCRATCH}.trips_2022_06_clone` WHERE DATE(start_date) BETWEEN '2022-06-01' AND '2022-06-07'",
                 label="DELETE the first week from the clone")
    print(f"  rows deleted from the clone: {job.num_dml_affected_rows:,}")
    try:
        run(c, f"DELETE FROM `{P}.{SCRATCH}.trips_history_snap` WHERE TRUE")
        print("DELETE on the snapshot: ran")
    except Exception as e:      # noqa: BLE001
        print(f"DELETE on the snapshot: REFUSED {err(e)}")
    _save("snap_time", time.time())
    sizes()


def sizes():
    """tables.get on the snapshot, the clone and their bases (the physical numbers can lag by minutes)."""
    for ds, t in ((config.CORE, "trips_history"), (SCRATCH, "trips_history_snap"), (SCRATCH, "trips_2022_06"),
                  (SCRATCH, "trips_2022_06_restored"), (SCRATCH, "trips_2022_06_clone")):
        b = _table(ds, t)
        if not b:
            continue
        print(f"  {t:24s} type {b.get('type'):8s} rows {_n(b, 'numRows'):>11,} logical {size(_n(b, 'numTotalLogicalBytes')):>10s}"
              f" physical {size(_n(b, 'numTotalPhysicalBytes')) if 'numTotalPhysicalBytes' in b else 'not yet':>10s}"
              f" time travel {size(_n(b, 'numTimeTravelPhysicalBytes')):>9s}")


def wait_sizes():
    """Read the sizes again after a few minutes: physical bytes and time travel bytes appear late."""
    snap = _load().get("snap_time", time.time())
    while time.time() < snap + 30 * 60:
        time.sleep(60)
        if all("numTotalPhysicalBytes" in _table(SCRATCH, t) for t in ("trips_history_snap", "trips_2022_06_clone")):
            break
    print(f"read {(time.time() - snap) / 60:.0f} minutes after the snapshot (polled every minute, at most 30)")
    sizes()


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT statement_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch18')
        GROUP BY 1 ORDER BY 1""")
    tb = 0
    for r in rows:
        tb += r.billed or 0
        print(f"  {r.statement_type}: {r.jobs} jobs, billed {size(r.billed or 0)}, slot time {(r.slot_ms or 0) / 1000:,.0f} s")
    print(f"  total billed {size(tb)}: USD {tb / 2**40 * 6.25:.4f} at USD 6.25 per TiB, 0 inside the free 1 TiB")


def cleanup():
    c = clients.bq()
    for ds in (SCRATCH, SCRATCH_LOGICAL):
        c.delete_dataset(f"{P}.{ds}", delete_contents=True, not_found_ok=True)
    print(f"datasets {SCRATCH}, {SCRATCH_LOGICAL} deleted (tables, snapshot, clone)")
    for role in ("roles/bigquery.metadataViewer", "roles/bigquery.jobUser"):
        _gcloud("projects", "remove-iam-policy-binding", P, f"--member=serviceAccount:{SA}", f"--role={role}",
                "--condition=None", "--format=none")
    r = _gcloud("iam", "service-accounts", "delete", SA, f"--project={P}", "--quiet")
    print("service account deleted" if r.returncode == 0 else "service account: none to delete")
    names = [d.dataset_id for d in c.list_datasets() if d.dataset_id.startswith("nl_scratch_ch18")]
    print(f"datasets named nl_scratch_ch18*: {names}")
    r = _gcloud("iam", "service-accounts", "list", f"--project={P}", "--format=value(email)")
    print(f"service accounts named {SA_ID}: {[x for x in r.stdout.split() if x.startswith(SA_ID)]}")
    r = _gcloud("projects", "get-iam-policy", P, "--format=json")
    print(f"project IAM bindings naming {SA_ID}: {r.stdout.count(SA_ID)}")
    if os.path.exists(STATE):
        os.remove(STATE)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

"""Chapter 7, change data capture: the steps run.sh calls one by one (python cdc.py <step>).

Part 1 (free): upserts and deletes through the Storage Write API into a table with a primary key and max_staleness,
using the _CHANGE_TYPE pseudo-column; what CDC tables refuse; APPENDS and CHANGES.
Part 2 (paid, short): Northlight's memberships and rentals in a small Cloud SQL for PostgreSQL instance, replicated to
BigQuery by Datastream; inserts, updates and deletes timed from PostgreSQL to BigQuery.
Everything the lab makes is deleted at the end, also after a failure (run.sh calls `teardown`).
"""
import csv
import datetime as dt
import io
import json
import os
import secrets
import sys
import time

import requests
from google.api_core import exceptions
from google.cloud import bigquery
from google.cloud.bigquery_storage_v1 import BigQueryWriteClient, types, writer
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

from northlight import clients, config, gen
from northlight.clients import err, rest, run

P = config.PROJECT
REGION = config.REGION
RUN = os.environ.get("BQP_LAB_START", "0")
DS = "nl_ch07_cdc"                                     # scratch dataset (EU): both parts write here
WAPI_T = "memberships_wapi"                            # part 1: Write API CDC
HIST_T = "memberships_history"                         # part 1: change history for CHANGES
INSTANCE = f"nl-ch07-pg-{RUN}"                         # a deleted instance name cannot be reused for a week
DB = "northlight"
SRC, DST, STREAM = "nl-ch07-pg-src", "nl-ch07-bq-dst", "nl-ch07-stream"
SQL_API = f"https://sqladmin.googleapis.com/v1/projects/{P}"
DSA = f"https://datastream.googleapis.com/v1/projects/{P}/locations/{REGION}"
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch07-{RUN}.json")
UTC = dt.timezone.utc
DAY0 = dt.date(2026, 12, 1)
FORGOTTEN = ["m-00007", "m-00042", "m-01234"]          # riders who asked to be forgotten (deleted)
# list prices, europe-west4, USD (Cloud Billing Catalog, read 2026-12-17)
SQL_MICRO_HOUR = 0.0116 + 10 * 0.187 / 730            # PostgreSQL zonal micro instance + 10 GiB storage, per hour
DS_BACKFILL_GB, DS_CDC_GB = 0.44, 2.202                # Datastream per GiB processed (backfill: first 500 GiB free)


def _save(**kv):
    d = _load()
    d.update(kv)
    json.dump(d, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _now():
    return time.strftime("%H:%M:%S", time.gmtime())


# ==== Part 1: the Storage Write API as a CDC writer ===============================================================

WAPI_DDL = f"""CREATE TABLE `{P}.{DS}.{WAPI_T}` (
  membership_id STRING NOT NULL, rider_id STRING, plan STRING, status STRING, started_on DATE, renews_on DATE,
  fee_pence INT64, home_zone STRING, updated_at TIMESTAMP,
  PRIMARY KEY (membership_id) NOT ENFORCED)
CLUSTER BY membership_id
OPTIONS (max_staleness = INTERVAL 15 MINUTE)"""

FIELDS = [("membership_id", "S"), ("rider_id", "S"), ("plan", "S"), ("status", "S"), ("started_on", "I"),
          ("renews_on", "I"), ("fee_pence", "I"), ("home_zone", "S"), ("updated_at", "I"),
          ("_CHANGE_TYPE", "S"), ("_CHANGE_SEQUENCE_NUMBER", "S")]


def _message_class():
    fdp = descriptor_pb2.FileDescriptorProto(name="northlight_membership_cdc.proto", package="northlight",
                                             syntax="proto2")
    m = fdp.message_type.add(name="MembershipChange")
    F = descriptor_pb2.FieldDescriptorProto
    for i, (name, typ) in enumerate(FIELDS, start=1):
        m.field.add(name=name, number=i, type=F.TYPE_STRING if typ == "S" else F.TYPE_INT64, label=F.LABEL_OPTIONAL)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(fdp)
    desc = pool.FindMessageTypeByName("northlight.MembershipChange")
    return desc, message_factory.GetMessageClass(desc)


DESC, MembershipChange = _message_class()


def _days(iso):     # DATE as days since the epoch
    return None if iso is None else (dt.date.fromisoformat(iso) - dt.date(1970, 1, 1)).days


def _row(m, change_type, seq):
    ts = dt.datetime.fromisoformat(m["updated_at"].replace("Z", "+00:00"))
    kw = dict(membership_id=m["membership_id"], rider_id=m["rider_id"], plan=m["plan"], status=m["status"],
              started_on=_days(m["started_on"]), fee_pence=m["fee_pence"], home_zone=m["home_zone"],
              updated_at=int(ts.timestamp() * 1_000_000), _CHANGE_TYPE=change_type, _CHANGE_SEQUENCE_NUMBER=seq)
    if m.get("renews_on"):
        kw["renews_on"] = _days(m["renews_on"])
    return MembershipChange(**kw).SerializeToString()


def _conn(wc, stream):
    tmpl = types.AppendRowsRequest(write_stream=stream)
    schema = types.ProtoSchema()
    pd = descriptor_pb2.DescriptorProto()
    DESC.CopyToProto(pd)
    schema.proto_descriptor = pd
    tmpl.proto_rows = types.AppendRowsRequest.ProtoData(writer_schema=schema)
    return writer.AppendRowsStream(wc, tmpl)


def _close(conn):
    try:
        conn.close()
    except Exception:      # noqa: BLE001 a refused stream is already closed
        pass


def _send(conn, rows):
    for i in range(0, len(rows), 2000):
        pr = types.ProtoRows()
        pr.serialized_rows.extend(rows[i:i + 2000])
        req = types.AppendRowsRequest()
        req.proto_rows = types.AppendRowsRequest.ProtoData(rows=pr)
        conn.send(req).result()


def write_api_cdc():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    c.create_dataset(ds, exists_ok=True)
    run(c, WAPI_DDL)
    # for step 2: the same table without a primary key (made now: a brand-new table is not writable for some seconds)
    run(c, f"CREATE TABLE `{P}.{DS}.no_key` AS SELECT * FROM `{P}.{DS}.{WAPI_T}` WHERE FALSE")
    print(f"dataset {DS} (EU); table {WAPI_T}: PRIMARY KEY (membership_id) NOT ENFORCED, max_staleness 15 minutes")
    time.sleep(20)
    wc = BigQueryWriteClient(credentials=clients.creds())
    default = f"{wc.table_path(P, DS, WAPI_T)}/streams/_default"
    snap = gen.memberships(DAY0)
    seq = lambda day, i: f"{int(day.strftime('%Y%m%d')):X}/{i:X}"   # noqa: E731 hex sections, compared in order
    t0 = time.time()
    conn = _conn(wc, default)
    _send(conn, [_row(m, "UPSERT", seq(DAY0, i)) for i, m in enumerate(snap)])
    print(f"1 December snapshot: {len(snap):,} rows sent as UPSERT through the default stream in {time.time() - t0:.1f} s")
    counts = {"I": 0, "U": 0}
    for day in (DAY0 + dt.timedelta(days=k) for k in range(1, 14)):
        changes = gen.membership_changes(day)
        rows = [_row(ch, "UPSERT", seq(day, i)) for i, ch in enumerate(changes)]
        for ch in changes:
            counts[ch["op"]] = counts.get(ch["op"], 0) + 1
        if rows:
            _send(conn, rows)
    last = gen.memberships(DAY0 + dt.timedelta(days=13))
    gone = {m["membership_id"]: m for m in last if m["membership_id"] in FORGOTTEN}
    _send(conn, [_row(gone[k], "DELETE", seq(dt.date(2026, 12, 15), i)) for i, k in enumerate(FORGOTTEN)])
    conn.close()
    print(f"2 to 14 December: {counts['I']:,} inserts and {counts['U']:,} updates sent as UPSERT; then"
          f" {len(FORGOTTEN)} DELETEs (riders who asked to be forgotten). Rows sent in all:"
          f" {len(snap) + counts['I'] + counts['U'] + len(FORGOTTEN):,}")
    want = sum(1 for m in last if m["membership_id"] not in FORGOTTEN)
    want_active = sum(1 for m in last if m["membership_id"] not in FORGOTTEN and m["status"] == "active")
    print(f"  the generator's 14 December snapshot minus the deleted: {want:,} memberships ({want_active:,} active)")
    count = f"""SELECT COUNT(*) AS n, COUNTIF(status = 'active') AS active,
        COUNTIF(membership_id IN UNNEST({FORGOTTEN})) AS forgotten FROM `{P}.{DS}.{WAPI_T}`"""
    _, rows = run(c, count, "query straight after the writes, max_staleness 15 minutes")
    r = rows[0]
    print(f"  {r.n:,} memberships ({r.active:,} active), {r.forgotten} of the forgotten: the answer may be up to"
          " 15 minutes old, and the table is only seconds old")
    run(c, f"ALTER TABLE `{P}.{DS}.{WAPI_T}` SET OPTIONS (max_staleness = INTERVAL 0 MINUTE)")
    _, rows = run(c, count, "the same query with max_staleness 0 (BigQuery merges the pending changes at read time)")
    r = rows[0]
    print(f"  {r.n:,} memberships ({r.active:,} active), {r.forgotten} of the forgotten")
    run(c, f"ALTER TABLE `{P}.{DS}.{WAPI_T}` SET OPTIONS (max_staleness = INTERVAL 15 MINUTE)")
    print("  max_staleness set back to 15 minutes (cheaper reads; step 10 reads the table again)")
    _, rows = run(c, f"""SELECT COUNT(*) AS n FROM `{P}.{config.LANDING}.memberships_snapshot`
        WHERE dt = '2026-12-14' AND membership_id NOT IN UNNEST({FORGOTTEN})""")
    print(f"  chapter 5's loaded snapshot for 14 December, minus the deleted: {rows[0].n:,}")
    try:
        _, rows = run(c, f"""SELECT upsert_stream_apply_watermark FROM `{P}.{DS}`.INFORMATION_SCHEMA.TABLES
            WHERE table_name = '{WAPI_T}'""")
        print(f"  upsert_stream_apply_watermark: {rows[0].upsert_stream_apply_watermark} (the time up to which the"
              " background apply has merged the changes)")
    except exceptions.GoogleAPICallError as e:
        print(f"  upsert_stream_apply_watermark: {err(e)[:200]}")
    _opts(c, WAPI_T)


def _opts(c, table):
    _, rows = run(c, f"""SELECT option_name, option_value FROM `{P}.{DS}`.INFORMATION_SCHEMA.TABLE_OPTIONS
        WHERE table_name = '{table}' AND option_name IN ('max_staleness', 'description')""")
    tb = c.get_table(f"{P}.{DS}.{table}")
    print(f"  {table}: " + ", ".join(f"{r.option_name} {r.option_value}" for r in rows)
          + f"; primary key {tb._properties.get('tableConstraints', {}).get('primaryKey', {}).get('columns')},"
          f" clustered by {tb.clustering_fields}")


def refusals():
    """What CDC tables and CDC writes refuse."""
    c = clients.bq()
    wc = BigQueryWriteClient(credentials=clients.creds())
    m = gen.memberships(DAY0)[0]
    # 1. _CHANGE_TYPE into a table without a primary key (made in step 1)
    conn = _conn(wc, f"{wc.table_path(P, DS, 'no_key')}/streams/_default")
    try:
        _send(conn, [_row(m, "UPSERT", "1")])
        print("UPSERT into a table without a primary key: accepted")
    except Exception as e:      # noqa: BLE001 the class depends on the client version
        print(f"UPSERT into a table without a primary key: REFUSED {err(e)[:260]}")
    _close(conn)
    # 2. _CHANGE_TYPE through a COMMITTED (not default) stream
    ws = wc.create_write_stream(parent=wc.table_path(P, DS, WAPI_T),
                                write_stream=types.WriteStream(type_=types.WriteStream.Type.COMMITTED))
    conn = _conn(wc, ws.name)
    try:
        _send(conn, [_row(m, "UPSERT", "1")])
        print("UPSERT through a COMMITTED stream: accepted")
    except Exception as e:      # noqa: BLE001
        print(f"UPSERT through a COMMITTED stream: REFUSED {err(e)[:260]}")
    _close(conn)
    # 3. an unknown change type
    conn = _conn(wc, f"{wc.table_path(P, DS, WAPI_T)}/streams/_default")
    try:
        _send(conn, [_row(m, "MERGE", "1")])
        print("_CHANGE_TYPE = 'MERGE': accepted")
    except Exception as e:      # noqa: BLE001
        print(f"_CHANGE_TYPE = 'MERGE': REFUSED {err(e)[:260]}")
    _close(conn)
    # 4. DML on the CDC table while upserts may still be waiting to be applied
    try:
        job, _ = run(c, f"UPDATE `{P}.{DS}.{WAPI_T}` SET plan = plan WHERE membership_id = 'm-00001'")
        print(f"UPDATE (DML) on the CDC table: accepted, {job.num_dml_affected_rows} rows")
    except exceptions.GoogleAPICallError as e:
        print(f"UPDATE (DML) on the CDC table: REFUSED {err(e)[:300]}")
    # 5. APPENDS on the CDC table
    try:
        _, rows = run(c, f"SELECT COUNT(*) AS n FROM APPENDS(TABLE `{P}.{DS}.{WAPI_T}`, NULL, NULL)")
        print(f"APPENDS on the CDC table: {rows[0].n:,} rows")
    except exceptions.GoogleAPICallError as e:
        print(f"APPENDS on the CDC table: REFUSED {err(e)[:300]}")
    run(c, f"DROP TABLE `{P}.{DS}.no_key`")


def history_table():
    """A plain table with change history on, changed with DML: APPENDS now, CHANGES at the end of the lab
    (with a window that ends 10 minutes ago; a live check on 2026-12-18 found a NULL end works at once too)."""
    c = clients.bq()
    t = f"{P}.{DS}.{HIST_T}"
    run(c, f"""CREATE TABLE `{t}` CLUSTER BY membership_id
        OPTIONS (enable_change_history = TRUE) AS
        SELECT membership_id, plan, status, fee_pence, updated_at
        FROM `{P}.{config.LANDING}.memberships_snapshot` WHERE dt = '2026-12-01'""")
    _save(history_t0=time.time())
    job, _ = run(c, f"""MERGE `{t}` T USING (
          SELECT membership_id, plan, status, fee_pence, updated_at
          FROM `{P}.{config.LANDING}.memberships_snapshot` WHERE dt = '2026-12-02') S
        ON T.membership_id = S.membership_id
        WHEN MATCHED AND T.updated_at <> S.updated_at THEN
          UPDATE SET plan = S.plan, status = S.status, fee_pence = S.fee_pence, updated_at = S.updated_at
        WHEN NOT MATCHED THEN INSERT ROW""")
    print(f"{HIST_T}: 1 December snapshot, then a MERGE of 2 December: {job.num_dml_affected_rows} rows changed")
    job, _ = run(c, f"DELETE FROM `{t}` WHERE membership_id IN UNNEST({FORGOTTEN})")
    print(f"  DELETE of the forgotten: {job.num_dml_affected_rows} rows")
    _, rows = run(c, f"""SELECT COUNT(*) AS n, MIN(_CHANGE_TIMESTAMP) AS first FROM APPENDS(TABLE `{t}`, NULL, NULL)""")
    print(f"  APPENDS(TABLE {HIST_T}, NULL, NULL): {rows[0].n:,} appended rows (the CTAS and the MERGE's inserts;"
          " updates and deletes do not show)")
    try:
        run(c, f"SELECT COUNT(*) FROM CHANGES(TABLE `{t}`, NULL, NULL)")
    except exceptions.GoogleAPICallError as e:
        print(f"  CHANGES(TABLE ..., NULL, NULL) now: REFUSED {err(e)[:260]}")


def changes():
    c = clients.bq()
    t = f"{P}.{DS}.{HIST_T}"
    t0 = _load().get("history_t0", 0)
    wait = t0 + 660 - time.time()
    if wait > 0:
        print(f"  waiting {wait:.0f} s so the window ends at least 10 minutes ago")
        time.sleep(wait)
    _, rows = run(c, f"""SELECT _CHANGE_TYPE AS change_type, COUNT(*) AS n
        FROM CHANGES(TABLE `{t}`, NULL, TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 601 SECOND))
        GROUP BY 1 ORDER BY 1""", "CHANGES(TABLE memberships_history, NULL, now - 601 s)")
    for r in rows:
        print(f"  {r.change_type}: {r.n:,}")
    _, rows = run(c, f"""SELECT membership_id, _CHANGE_TYPE AS ct, status, plan
        FROM CHANGES(TABLE `{t}`, NULL, TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 601 SECOND))
        WHERE membership_id IN UNNEST({FORGOTTEN}) ORDER BY membership_id, _CHANGE_TIMESTAMP""")
    print("  the forgotten riders' rows: " + "; ".join(f"{r.membership_id} {r.ct}" for r in rows))
    _, rows = run(c, f"""SELECT COUNT(*) AS n, COUNTIF(status = 'active') AS active FROM `{P}.{DS}.{WAPI_T}`""",
                  f"{WAPI_T} again, max_staleness 15 minutes, written about"
                  f" {(time.time() - t0) / 60:.0f} minutes ago")
    print(f"  {rows[0].n:,} memberships ({rows[0].active:,} active)")
    _, rows = run(c, f"""SELECT upsert_stream_apply_watermark AS wm FROM `{P}.{DS}`.INFORMATION_SCHEMA.TABLES
        WHERE table_name = '{WAPI_T}'""")
    print(f"  upsert_stream_apply_watermark: {rows[0].wm}")


# ==== Part 2: Cloud SQL for PostgreSQL and Datastream ================================================================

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
    want = ["sqladmin.googleapis.com", "datastream.googleapis.com"]
    on = _services()
    enabled = [a for a in want if a not in on]
    for a in enabled:
        st, _ = rest("POST", f"https://serviceusage.googleapis.com/v1/projects/{P}/services/{a}:enable")
        print(f"enable {a}: HTTP {st}")
    _save(enabled_apis=enabled)
    for _ in range(60):
        if all(a in _services() for a in want):
            break
        time.sleep(5)
    print(f"APIs on: {', '.join(want)} (enabled by this lab: {', '.join(enabled) or 'none'}; disabled at the end)")


def _sql_op(op, what, timeout=1200):
    t0 = time.time()
    while time.time() - t0 < timeout:
        st, o = rest("GET", f"{SQL_API}/operations/{op['name']}")
        if st == 200 and o.get("status") == "DONE":
            if o.get("error"):
                print(f"  {what}: FAILED {json.dumps(o['error'])[:400]}")
                sys.exit(1)
            return time.time() - t0
        time.sleep(10)
    print(f"  {what}: not done after {timeout} s")
    sys.exit(1)


def _ds_op(op, what, timeout=900):
    t0 = time.time()
    while time.time() - t0 < timeout:
        st, o = rest("GET", f"https://datastream.googleapis.com/v1/{op['name']}")
        if st == 200 and o.get("done"):
            if o.get("error"):
                print(f"  {what}: FAILED {json.dumps(o['error'])[:700]}")
                sys.exit(1)
            return time.time() - t0
        time.sleep(5)
    print(f"  {what}: not done after {timeout} s")
    sys.exit(1)


def cloud_sql():
    """The smallest Cloud SQL for PostgreSQL: shared core, no HA, HDD, no backups, logical decoding on. Only this
    machine's address and Datastream's static addresses for the region may connect."""
    st, ips = rest("GET", f"{DSA}:fetchStaticIps")
    ds_ips = ips.get("staticIps", [])
    print(f"Datastream's static IP addresses in {REGION}: {len(ds_ips)} (allowed in, nothing else)")
    me = requests.get("https://api.ipify.org", timeout=30).text.strip()
    password = secrets.token_urlsafe(24)
    _save(pg_password=password, ds_password=secrets.token_urlsafe(24))
    body = {
        "name": INSTANCE, "databaseVersion": "POSTGRES_16", "region": REGION, "rootPassword": password,
        "settings": {
            "tier": "db-f1-micro", "edition": "ENTERPRISE", "availabilityType": "ZONAL",
            "dataDiskType": "PD_HDD", "dataDiskSizeGb": "10", "storageAutoResize": False,
            "backupConfiguration": {"enabled": False}, "deletionProtectionEnabled": False,
            "ipConfiguration": {"ipv4Enabled": True, "authorizedNetworks":
                                [{"name": "lab-machine", "value": f"{me}/32"}]
                                + [{"name": f"datastream-{i}", "value": f"{ip}/32"} for i, ip in enumerate(ds_ips)]},
            "databaseFlags": [{"name": "cloudsql.logical_decoding", "value": "on"}],
            "userLabels": dict(config.LABELS)},
    }
    t0 = time.time()
    st, op = rest("POST", f"{SQL_API}/instances", body)
    if st != 200:
        print(f"create instance: HTTP {st} {json.dumps(op)[:500]}")
        sys.exit(1)
    _save(sql_created=time.time())
    print(f"instance {INSTANCE}: POSTGRES_16, db-f1-micro (shared core), ENTERPRISE edition, ZONAL (no HA),"
          f" 10 GB HDD, no backups, deletion protection off, cloudsql.logical_decoding=on; requested at {_now()} UTC")
    took = _sql_op(op, "create instance")
    st, inst = rest("GET", f"{SQL_API}/instances/{INSTANCE}")
    ip = next(a["ipAddress"] for a in inst["ipAddresses"] if a["type"] == "PRIMARY")
    _save(pg_host=ip)
    print(f"  RUNNABLE after {took / 60:.1f} minutes; state {inst['state']}")
    st, op = rest("POST", f"{SQL_API}/instances/{INSTANCE}/databases", {"name": DB})
    _sql_op(op, "create database")
    print(f"  database {DB} created")


def _pg(user="postgres"):
    import pg8000.native
    d = _load()
    pw = d["pg_password"] if user == "postgres" else d["ds_password"]
    return pg8000.native.Connection(user, host=d["pg_host"], database=DB, password=pw, timeout=60)


def _copy(con, table, cols, rows):
    buf = io.StringIO()
    w = csv.writer(buf)
    for r in rows:
        w.writerow(["" if v is None else v for v in r])
    buf.seek(0)
    con.run(f"COPY {table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv)", stream=buf)


def _stations():
    c = clients.bq()
    rows = c.query(f"SELECT id, name, latitude, longitude, docks_count, removal_date FROM `{P}.{config.CORE}.stations`",
                   job_config=bigquery.QueryJobConfig(labels={"lab": "ch07"})).result()
    return gen.active_stations(dict(r) for r in rows)


MCOLS = ["membership_id", "rider_id", "plan", "status", "started_on", "renews_on", "fee_pence", "home_zone",
         "preferences", "updated_at"]
RCOLS = ["rental_id", "bike_id", "vehicle_type", "rider_id", "start_date", "end_date", "start_station_id",
         "end_station_id", "duration", "price_pence"]


def _mrow(m):
    return [m["membership_id"], m["rider_id"], m["plan"], m["status"], m["started_on"], m["renews_on"],
            m["fee_pence"], m["home_zone"], json.dumps(m["preferences"]), m["updated_at"]]


def _rrow(t):
    return [t.rental_id, t.bike_id, t.vehicle_type, t.rider_id, t.start_date.isoformat(), t.end_date.isoformat(),
            t.start_station_id, t.end_station_id, t.duration, t.price_pence]


def seed():
    """Northlight's operational tables, as the app holds them on 1 December; a replication user, a publication and
    a logical replication slot for Datastream."""
    con = _pg()
    print(f"connected: {con.run('SELECT version()')[0][0].split(',')[0]}")
    con.run("""CREATE TABLE memberships (
        membership_id text PRIMARY KEY, rider_id text NOT NULL, plan text, status text, started_on date,
        renews_on date, fee_pence integer, home_zone text, preferences jsonb, updated_at timestamptz)""")
    con.run("""CREATE TABLE rentals (
        rental_id bigint PRIMARY KEY, bike_id bigint, vehicle_type text, rider_id text, start_date timestamptz,
        end_date timestamptz, start_station_id integer, end_station_id integer, duration integer,
        price_pence integer)""")
    t0 = time.time()
    ms = gen.memberships(DAY0)
    _copy(con, "memberships", MCOLS, [_mrow(m) for m in ms])
    trips = gen.trips(DAY0, _stations())
    _copy(con, "rentals", RCOLS, [_rrow(t) for t in trips])
    print(f"memberships: {len(ms):,} rows; rentals (1 December): {len(trips):,} rows; COPY in {time.time() - t0:.1f} s")
    pw = _load()["ds_password"]
    con.run("ALTER USER postgres WITH REPLICATION")
    con.run(f"CREATE USER datastream WITH REPLICATION LOGIN PASSWORD '{pw}'")
    con.run("GRANT USAGE ON SCHEMA public TO datastream")
    con.run("GRANT SELECT ON ALL TABLES IN SCHEMA public TO datastream")
    con.run("CREATE PUBLICATION nl_pub FOR TABLE memberships, rentals")
    slot = con.run("SELECT * FROM pg_create_logical_replication_slot('nl_slot', 'pgoutput')")
    print(f"user datastream (REPLICATION, SELECT on public), publication nl_pub (memberships, rentals),"
          f" logical replication slot {slot[0][0]} (pgoutput)")
    print(f"  wal_level: {con.run('SHOW wal_level')[0][0]}")
    con.close()


def datastream():
    """Two connection profiles and a stream: PostgreSQL in europe-west4 to the EU dataset, merge mode."""
    d = _load()
    t0 = time.time()
    st, op = rest("POST", f"{DSA}/connectionProfiles", {
        "displayName": "Northlight PostgreSQL (chapter 7)",
        "postgresqlProfile": {"hostname": d["pg_host"], "port": 5432, "username": "datastream",
                              "password": d["ds_password"], "database": DB},
        "staticServiceIpConnectivity": {}}, params={"connectionProfileId": SRC})
    if st != 200:
        print(f"create source profile: HTTP {st} {json.dumps(op)[:400]}")
        sys.exit(1)
    took = _ds_op(op, "source profile")
    print(f"source profile {SRC} (PostgreSQL, static IP connectivity): {took:.0f} s")
    st, op = rest("POST", f"{DSA}/connectionProfiles", {"displayName": "Northlight BigQuery (chapter 7)",
                                                        "bigqueryProfile": {}}, params={"connectionProfileId": DST})
    took = _ds_op(op, "destination profile")
    print(f"destination profile {DST} (BigQuery): {took:.0f} s")
    body = {
        "displayName": "Northlight memberships and rentals to BigQuery",
        "sourceConfig": {"sourceConnectionProfile": f"projects/{P}/locations/{REGION}/connectionProfiles/{SRC}",
                         "postgresqlSourceConfig": {
                             "includeObjects": {"postgresqlSchemas": [{"schema": "public", "postgresqlTables": [
                                 {"table": "memberships"}, {"table": "rentals"}]}]},
                             "replicationSlot": "nl_slot", "publication": "nl_pub"}},
        "destinationConfig": {"destinationConnectionProfile":
                              f"projects/{P}/locations/{REGION}/connectionProfiles/{DST}",
                              "bigqueryDestinationConfig": {
                                  "singleTargetDataset": {"datasetId": f"{P}:{DS}"},
                                  "dataFreshness": "60s", "merge": {}}},
        "backfillAll": {},
    }
    st, op = rest("POST", f"{DSA}/streams", body, params={"streamId": STREAM})
    if st != 200:
        print(f"create stream: HTTP {st} {json.dumps(op)[:600]}")
        sys.exit(1)
    took = _ds_op(op, "create stream")
    print(f"stream {STREAM}: created in {took:.0f} s (single target dataset {DS} in EU, dataFreshness 60s, merge"
          " mode, backfill all)")
    st, op = rest("PATCH", f"{DSA}/streams/{STREAM}", {"state": "RUNNING"}, params={"updateMask": "state"})
    took = _ds_op(op, "start stream")
    _save(stream_started=time.time())
    print(f"  started: RUNNING after {took:.0f} s, at {_now()} UTC ({(time.time() - t0) / 60:.1f} minutes from the"
          " first profile request)")


def backfill():
    c = clients.bq()
    t0 = time.time()
    want = {"public_memberships": len(gen.memberships(DAY0)), "public_rentals": None}
    con = _pg()
    want["public_rentals"] = con.run("SELECT COUNT(*) FROM rentals")[0][0]
    con.close()
    got = {}
    while time.time() - t0 < 1800:
        got = {}
        for t in want:
            try:
                got[t] = list(c.query(f"SELECT COUNT(*) AS n FROM `{P}.{DS}.{t}`").result())[0].n
            except exceptions.NotFound:
                got[t] = None
        if got == want:
            break
        time.sleep(15)
    print(f"backfill: {got} after {(time.time() - t0) / 60:.1f} minutes (want {want})")
    for t in want:
        try:
            tb = c.get_table(f"{P}.{DS}.{t}")
        except exceptions.NotFound:
            continue
        _opts(c, t)
        print(f"    columns: {', '.join(f.name + ':' + f.field_type for f in tb.schema)}")
    _, rows = run(c, f"""SELECT membership_id, preferences, datastream_metadata FROM `{P}.{DS}.public_memberships`
        ORDER BY membership_id LIMIT 2""")
    for r in rows:
        print(f"  {r.membership_id}: preferences {r.preferences}, datastream_metadata {dict(r.datastream_metadata)}")


def _wait_for(c, sql, ok, t0, timeout=900):
    while time.time() - t0 < timeout:
        rows = list(c.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False)).result())
        if ok(rows):
            return time.time() - t0
        time.sleep(3)
    return None


def changes_live():
    """Inserts, updates and deletes in PostgreSQL; the seconds until a BigQuery query sees each."""
    c = clients.bq()
    con = _pg()
    day = DAY0 + dt.timedelta(days=1)
    ch = gen.membership_changes(day)
    ins = [x for x in ch if x["op"] == "I"]
    upd = [x for x in ch if x["op"] == "U"]
    print(f"2 December from the generator: {len(ins)} new memberships, {len(upd)} changed")
    results = []
    # inserts
    t0 = time.time()
    _copy(con, "memberships", MCOLS, [_mrow(m) for m in ins])
    trips = gen.trips(day, _stations())[:500]
    _copy(con, "rentals", RCOLS, [_rrow(t) for t in trips])
    n_m = con.run("SELECT COUNT(*) FROM memberships")[0][0]
    n_r = con.run("SELECT COUNT(*) FROM rentals")[0][0]
    took = _wait_for(c, f"""SELECT (SELECT COUNT(*) FROM `{P}.{DS}.public_memberships`) AS m,
        (SELECT COUNT(*) FROM `{P}.{DS}.public_rentals`) AS r""",
                     lambda rs: rs[0].m == n_m and rs[0].r == n_r, t0)
    results.append(("INSERT", f"{len(ins)} memberships and {len(trips)} rentals", took))
    # updates
    t0 = time.time()
    for m in upd:
        con.run("UPDATE memberships SET status = :s, renews_on = :r, updated_at = :u, plan = :p WHERE membership_id = :id",
                s=m["status"], r=m["renews_on"], u=m["updated_at"], p=m["plan"], id=m["membership_id"])
    con.run("UPDATE rentals SET price_pence = 0 WHERE rental_id = :id", id=trips[0].rental_id)
    con.run("""UPDATE memberships SET preferences = jsonb_set(preferences, '{language}', '"cy"'),
               updated_at = now() WHERE membership_id = 'm-00001'""")
    took = _wait_for(c, f"""SELECT JSON_VALUE(preferences, '$.language') AS lang,
        (SELECT price_pence FROM `{P}.{DS}.public_rentals` WHERE rental_id = {trips[0].rental_id}) AS price
        FROM `{P}.{DS}.public_memberships` WHERE membership_id = 'm-00001'""",
                     lambda rs: rs and rs[0].lang == "cy" and rs[0].price == 0, t0)
    results.append(("UPDATE", f"{len(upd) + 1} memberships (one JSON field) and 1 rental", took))
    # deletes
    t0 = time.time()
    con.run("DELETE FROM memberships WHERE membership_id = ANY(:ids)", ids=FORGOTTEN)
    con.run("DELETE FROM rentals WHERE rental_id = :id", id=trips[1].rental_id)
    took = _wait_for(c, f"""SELECT COUNT(*) AS n FROM `{P}.{DS}.public_memberships`
        WHERE membership_id IN UNNEST({FORGOTTEN})""", lambda rs: rs[0].n == 0, t0)
    results.append(("DELETE", f"{len(FORGOTTEN)} memberships and 1 rental", took))
    con.close()
    for op, what, took in results:
        print(f"  {op} of {what}: visible to a BigQuery query after "
              + (f"{took:.0f} s" if took is not None else "MORE than 900 s (not seen)"))
    _save(latency={op: took for op, _, took in results})
    _, rows = run(c, f"""SELECT COUNT(*) AS n, COUNTIF(status = 'active') AS active FROM `{P}.{DS}.public_memberships`""")
    print(f"  public_memberships now: {rows[0].n:,} rows ({rows[0].active:,} active); PostgreSQL: {n_m - len(FORGOTTEN):,}")
    _, rows = run(c, f"""SELECT membership_id, status, datastream_metadata.source_timestamp AS src_ms,
            datastream_metadata.uuid AS uuid
        FROM `{P}.{DS}.public_memberships` WHERE membership_id = 'm-00001'""")
    r = rows[0]
    print(f"  m-00001 after the update: datastream_metadata.source_timestamp {r.src_ms}"
          f" ({dt.datetime.fromtimestamp(r.src_ms / 1000, UTC):%H:%M:%S} UTC), uuid {r.uuid[:8]}...")
    _, rows = run(c, f"""SELECT upsert_stream_apply_watermark AS wm, table_name FROM `{P}.{DS}`.INFORMATION_SCHEMA.TABLES
        WHERE table_name LIKE 'public_%' ORDER BY table_name""")
    for r in rows:
        print(f"  {r.table_name}: upsert_stream_apply_watermark {r.wm:%H:%M:%S} UTC" if r.wm else
              f"  {r.table_name}: upsert_stream_apply_watermark NULL")
    st, s = rest("GET", f"{DSA}/streams/{STREAM}")
    print(f"  stream state {s.get('state')}, errors {s.get('errors', [])}")
    st, objs = rest("GET", f"{DSA}/streams/{STREAM}/objects")
    for o in objs.get("streamObjects", []):
        bf = o.get("backfillJob", {})
        print(f"  object {o['displayName']}: backfill {bf.get('state')}, errors {o.get('errors', [])}")


def teardown():
    d = _load()
    # Datastream: the stream, then both profiles
    st, _ = rest("GET", f"{DSA}/streams/{STREAM}")
    if st == 200:
        st, op = rest("DELETE", f"{DSA}/streams/{STREAM}")
        if st == 200:
            _ds_op(op, "delete stream")
        print(f"stream {STREAM} deleted at {_now()} UTC"
              + (f" (ran {(time.time() - d['stream_started']) / 60:.0f} minutes)" if d.get("stream_started") else ""))
        _save(stream_deleted=time.time())
    for prof in (SRC, DST):
        st, _ = rest("GET", f"{DSA}/connectionProfiles/{prof}")
        if st == 200:
            st, op = rest("DELETE", f"{DSA}/connectionProfiles/{prof}")
            if st == 200:
                _ds_op(op, f"delete {prof}")
            print(f"connection profile {prof} deleted")
    # Cloud SQL
    st, _ = rest("GET", f"{SQL_API}/instances/{INSTANCE}")
    if st == 200:
        st, op = rest("DELETE", f"{SQL_API}/instances/{INSTANCE}")
        if st == 200:
            _sql_op(op, "delete instance")
        print(f"Cloud SQL instance {INSTANCE} deleted at {_now()} UTC"
              + (f" (lived {(time.time() - d['sql_created']) / 60:.0f} minutes)" if d.get("sql_created") else ""))
        _save(sql_deleted=time.time())
    # the scratch dataset (both parts)
    clients.bq().delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted")
    for a in d.get("enabled_apis", []):
        st, _ = rest("POST", f"https://serviceusage.googleapis.com/v1/projects/{P}/services/{a}:disable",
                     {"disableDependentServices": False})
        print(f"disable {a}: HTTP {st}")
        if st == 200:
            d.setdefault("disabled", []).append(a)
    _save(**{k: v for k, v in d.items() if k not in ("pg_password", "ds_password")})


def listing():
    on = _services()
    print(f"sqladmin API: {'ENABLED' if 'sqladmin.googleapis.com' in on else 'DISABLED'};"
          f" datastream API: {'ENABLED' if 'datastream.googleapis.com' in on else 'DISABLED'}")
    if "sqladmin.googleapis.com" in on:
        st, body = rest("GET", f"{SQL_API}/instances")
        print(f"Cloud SQL instances: {[i['name'] for i in body.get('items', [])]}")
    if "datastream.googleapis.com" in on:
        st, body = rest("GET", f"{DSA}/streams")
        print(f"Datastream streams: {[s['name'].split('/')[-1] for s in body.get('streams', [])]}")
        st, body = rest("GET", f"{DSA}/connectionProfiles")
        print(f"Datastream profiles: {[s['name'].split('/')[-1] for s in body.get('connectionProfiles', [])]}")
    print(f"datasets named nl_ch07*: "
          f"{[x.dataset_id for x in clients.bq().list_datasets() if x.dataset_id.startswith('nl_ch07')]}")


def cost():
    d = _load()
    sql_min = ((d.get("sql_deleted") or time.time()) - d["sql_created"]) / 60 if d.get("sql_created") else 0
    ds_min = ((d.get("stream_deleted") or time.time()) - d["stream_started"]) / 60 if d.get("stream_started") else 0
    print(f"Cloud SQL db-f1-micro + 10 GB HDD: {sql_min:.0f} minutes = about USD {sql_min / 60 * SQL_MICRO_HOUR:.4f}")
    print(f"Datastream: stream ran {ds_min:.0f} minutes; billed per GiB processed (CDC USD {DS_CDC_GB}/GiB;"
          f" backfill USD {DS_BACKFILL_GB}/GiB after the first 500 GiB a month); this lab moved under 5 MiB: under USD 0.02")


def jobs():
    c = clients.bq()
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch07')
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} labelled jobs, billed {clients.size(r.billed)}")


def done():
    if os.path.exists(STATE):
        os.remove(STATE)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

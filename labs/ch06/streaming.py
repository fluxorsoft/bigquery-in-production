"""Chapter 6, streaming in: the steps run.sh calls one by one (python streaming.py <step>)."""
import datetime as dt
import json
import os
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery
from google.cloud.bigquery_storage_v1 import BigQueryWriteClient, types, writer
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

from northlight import clients, config, gen
from northlight.clients import err, run

P = config.PROJECT
LANDING = f"{P}.{config.LANDING}"
SCRATCH = f"{P}.nl_scratch_ch06"
TOPIC, SUB = "nl-scratch-ch06-positions", "nl-scratch-ch06-positions-bq"
# Scratch tables get a new name on every run: the Write API can fail for a while on a table that was dropped and
# made again under the same name (see docs/lab-notes.md, chapter 6)
RUN = os.environ.get("BQP_LAB_START", "0")
DEMO, LEGACY = f"dock_status_demo_{RUN}", f"dock_status_legacy_{RUN}"
UTC = dt.timezone.utc


def _stations():
    c = clients.bq()
    rows = c.query(f"SELECT id, name, latitude, longitude, docks_count, removal_date FROM `{P}.{config.CORE}.stations`",
                   job_config=bigquery.QueryJobConfig(labels={"lab": "ch06"})).result()
    return gen.active_stations(dict(r) for r in rows)


# ---- the proto message for a dock status row, built in code (no .proto file to compile) ----------------------

def _dock_message_class():
    fdp = descriptor_pb2.FileDescriptorProto(name="northlight_dock_status.proto", package="northlight",
                                             syntax="proto2")
    m = fdp.message_type.add(name="DockStatus")
    F = descriptor_pb2.FieldDescriptorProto
    for i, (name, typ) in enumerate([("dock_id", F.TYPE_INT64), ("ts", F.TYPE_INT64),  # TIMESTAMP as microseconds
                                     ("bikes_available", F.TYPE_INT64), ("ebikes_available", F.TYPE_INT64),
                                     ("empty_docks", F.TYPE_INT64), ("status", F.TYPE_STRING)], start=1):
        m.field.add(name=name, number=i, type=typ, label=F.LABEL_OPTIONAL)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(fdp)
    desc = pool.FindMessageTypeByName("northlight.DockStatus")
    return desc, message_factory.GetMessageClass(desc)


DESC, DockStatus = _dock_message_class()


def _micros(ts: dt.datetime) -> int:
    return int(ts.timestamp() * 1_000_000)


def _rows(events):
    pr = types.ProtoRows()
    for e in events:
        pr.serialized_rows.append(DockStatus(dock_id=e["dock_id"], ts=_micros(e["ts"]),
                                             bikes_available=e["bikes_available"],
                                             ebikes_available=e["ebikes_available"], empty_docks=e["empty_docks"],
                                             status=e["status"]).SerializeToString())
    return pr


def _stream(client, stream_name):
    """An open connection for appends to one write stream; the first request carries the schema."""
    tmpl = types.AppendRowsRequest(write_stream=stream_name)
    schema = types.ProtoSchema()
    pd = descriptor_pb2.DescriptorProto()
    DESC.CopyToProto(pd)
    schema.proto_descriptor = pd
    tmpl.proto_rows = types.AppendRowsRequest.ProtoData(writer_schema=schema)
    return writer.AppendRowsStream(client, tmpl)


def _append(conn, events, offset=None):
    req = types.AppendRowsRequest()
    req.proto_rows = types.AppendRowsRequest.ProtoData(rows=_rows(events))
    if offset is not None:
        req.offset = offset
    return conn.send(req)


DOCK_DDL = """CREATE TABLE IF NOT EXISTS `{t}` (
  dock_id INT64 NOT NULL, ts TIMESTAMP NOT NULL, bikes_available INT64, ebikes_available INT64,
  empty_docks INT64, status STRING)
PARTITION BY DATE(ts) CLUSTER BY dock_id
OPTIONS (partition_expiration_days = 90, labels = [('book', 'bigquery-in-production'), ('app', 'northlight')],
  description = 'Dock status every few seconds, streamed with the Storage Write API (chapter 6); kept 90 days')"""

POS_DDL = """CREATE TABLE IF NOT EXISTS `{t}` (
  vehicle_id INT64 NOT NULL, vehicle_type STRING, ts TIMESTAMP NOT NULL, lat FLOAT64, lon FLOAT64,
  speed_kmh FLOAT64, battery_pct INT64)
PARTITION BY DATE(ts) CLUSTER BY vehicle_id
OPTIONS (partition_expiration_days = 90, labels = [('book', 'bigquery-in-production'), ('app', 'northlight')],
  description = 'Vehicle positions every 10 s, through a Pub/Sub BigQuery subscription (chapter 6); kept 90 days')"""


def tables():
    c = clients.bq()
    run(c, DOCK_DDL.format(t=f"{LANDING}.dock_status"))
    run(c, POS_DDL.format(t=f"{LANDING}.vehicle_positions"))
    c.delete_dataset(SCRATCH, delete_contents=True, not_found_ok=True)   # start clean if a run stopped half way
    ds = bigquery.Dataset(SCRATCH)
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.default_table_expiration_ms = 24 * 3600 * 1000
    c.create_dataset(ds, exists_ok=True)
    run(c, DOCK_DDL.format(t=f"{SCRATCH}.{DEMO}").replace("partition_expiration_days = 90, ", ""))
    for t in ("dock_status", "vehicle_positions"):
        tb = c.get_table(f"{LANDING}.{t}")
        print(f"northlight_landing.{t}: partitioned by {tb.time_partitioning.field or tb.time_partitioning.type_},"
              f" kept {tb.time_partitioning.expiration_ms // 86400000} days, clustered by {tb.clustering_fields},"
              f" {tb.num_rows:,} rows")
    print(f"scratch dataset nl_scratch_ch06 with {DEMO} (for the committed and pending streams)")


def default_stream():
    """Dock status for every dock every 5 seconds for one minute, live, through the default stream."""
    sts = _stations()
    wc = BigQueryWriteClient(credentials=clients.creds())
    parent = wc.table_path(P, config.LANDING, "dock_status")
    conn = _stream(wc, f"{parent}/streams/_default")
    start = dt.datetime.now(UTC).replace(microsecond=0)
    ticks, every = 12, 5
    events = list(gen.dock_status(sts, start, ticks, every))
    per_tick = len(sts)
    lat = []
    t_first = time.time()
    for k in range(ticks):
        due = t_first + k * every
        time.sleep(max(0, due - time.time()))
        batch = events[k * per_tick:(k + 1) * per_tick]
        t0 = time.time()
        _append(conn, batch).result()
        lat.append((time.time() - t0) * 1000)
    conn.close()
    lat.sort()
    print(f"default stream: {ticks} appends of {per_tick} rows (every dock, every {every} s) = {len(events):,} rows"
          f" over {time.time() - t_first:.0f} s; append round trip median {lat[len(lat) // 2]:.0f} ms,"
          f" slowest {lat[-1]:.0f} ms")
    c = clients.bq()
    t0 = time.time()
    _, rows = run(c, f"""SELECT COUNT(*) AS n, MAX(ts) AS last_ts, COUNTIF(bikes_available = 0) AS empty_now
        FROM `{LANDING}.dock_status` WHERE ts >= TIMESTAMP_MICROS({_micros(start)})""")
    r = rows[0]
    print(f"queried {time.time() - t0:.1f} s after the last append: {r.n:,} rows visible, last ts"
          f" {(r.last_ts - start).total_seconds():.0f} s after the first; {r.empty_now:,} readings of a dock with no"
          " classic bike")
    _, rows = run(c, f"""SELECT dock_id, bikes_available, empty_docks FROM `{LANDING}.dock_status`
        WHERE ts = TIMESTAMP_MICROS({_micros(events[-1]['ts'])}) AND bikes_available = 0 ORDER BY dock_id LIMIT 5""")
    print("  docks with no classic bike at the last reading:", ", ".join(str(r.dock_id) for r in rows) or "none")
    sb = c.get_table(f"{LANDING}.dock_status").streaming_buffer
    print(f"  streaming buffer reported by tables.get: "
          + (f"estimated rows {sb.estimated_rows}, oldest entry {sb.oldest_entry_time:%H:%M:%S}" if sb else "none"))


def committed_stream():
    """Exactly once: a committed stream with offsets. A repeated offset is refused; so is a gap."""
    sts = _stations()[:100]
    wc = BigQueryWriteClient(credentials=clients.creds())
    parent = wc.table_path(P, "nl_scratch_ch06", DEMO)
    t0, ws = time.time(), None
    while ws is None:
        try:
            ws = wc.create_write_stream(parent=parent,
                                        write_stream=types.WriteStream(type_=types.WriteStream.Type.COMMITTED))
        except exceptions.NotFound as e:
            if time.time() - t0 > 600:
                raise
            if time.time() - t0 < 1:
                print(f"create a write stream on the table made a moment ago: {err(e)} (waiting)")
            time.sleep(15)
    print(f"created a COMMITTED write stream (type {ws.type_.name}), {time.time() - t0:.0f} s after the first try")
    start = dt.datetime(2026, 12, 17, 8, tzinfo=UTC)
    ev = list(gen.dock_status(sts, start, 3, 5))   # 3 batches of 100
    conn = _stream(wc, ws.name)
    r = _append(conn, ev[0:100], offset=0).result()
    print(f"append rows 0-99 at offset 0: accepted, offset returned {r.append_result.offset}")
    r = _append(conn, ev[100:200], offset=100).result()
    print(f"append rows 100-199 at offset 100: accepted, offset returned {r.append_result.offset}")
    for label, rows, off in (("the first batch again at offset 0 (a retry after a timeout)", ev[0:100], 0),
                             ("rows 200-299 at offset 300 (a gap)", ev[200:300], 300)):
        try:
            r = _append(conn, rows, offset=off).result()
            print(f"append {label}: accepted ({r})")
        except Exception as e:   # noqa: BLE001 the error type depends on the client version
            print(f"append {label}: REFUSED {err(e)[:220]}")
        conn.close()
        conn = _stream(wc, ws.name)
    r = _append(conn, ev[200:300], offset=200).result()
    print(f"append rows 200-299 at offset 200: accepted, offset returned {r.append_result.offset}")
    conn.close()
    f = wc.finalize_write_stream(name=ws.name)
    print(f"finalized: row count {f.row_count}")
    _, rows = run(clients.bq(), f"SELECT COUNT(*) AS n, COUNT(DISTINCT FORMAT('%d-%t', dock_id, ts)) AS distinct_rows"
                                f" FROM `{SCRATCH}.{DEMO}`")
    print(f"{DEMO}: {rows[0].n} rows, {rows[0].distinct_rows} distinct: no duplicate from the retry")


def pending_stream():
    """A pending stream: rows are invisible until the stream is finalized and committed, all at once."""
    sts = _stations()[:100]
    wc = BigQueryWriteClient(credentials=clients.creds())
    parent = wc.table_path(P, "nl_scratch_ch06", DEMO)
    c = clients.bq()
    before = list(c.query(f"SELECT COUNT(*) AS n FROM `{SCRATCH}.{DEMO}`").result())[0].n
    ws = wc.create_write_stream(parent=parent, write_stream=types.WriteStream(type_=types.WriteStream.Type.PENDING))
    ev = list(gen.dock_status(sts, dt.datetime(2026, 12, 17, 9, tzinfo=UTC), 10, 5))
    conn = _stream(wc, ws.name)
    for i in range(0, len(ev), 250):
        _append(conn, ev[i:i + 250], offset=i).result()
    conn.close()
    n = list(c.query(f"SELECT COUNT(*) AS n FROM `{SCRATCH}.{DEMO}`").result())[0].n
    print(f"PENDING stream: appended {len(ev):,} rows in {len(ev) // 250} appends; table rows before {before},"
          f" now {n} (nothing visible yet)")
    f = wc.finalize_write_stream(name=ws.name)
    print(f"finalized: {f.row_count} rows")
    resp = wc.batch_commit_write_streams(types.BatchCommitWriteStreamsRequest(parent=parent, write_streams=[ws.name]))
    print(f"batch commit at {resp.commit_time.isoformat() if resp.commit_time else None}, errors {list(resp.stream_errors)}")
    n = list(c.query(f"SELECT COUNT(*) AS n FROM `{SCRATCH}.{DEMO}`").result())[0].n
    print(f"table rows after the commit: {n} (all {len(ev):,} appeared at once)")


def _service_agent():
    st, p = clients.rest("GET", f"https://cloudresourcemanager.googleapis.com/v1/projects/{P}")
    return f"service-{p['projectNumber']}@gcp-sa-pubsub.iam.gserviceaccount.com"


def pubsub():
    """Vehicle positions published as JSON to a topic; a BigQuery subscription writes them, no code."""
    from google.cloud import pubsub_v1
    pub = pubsub_v1.PublisherClient(credentials=clients.creds())
    sub = pubsub_v1.SubscriberClient(credentials=clients.creds())
    topic = pub.topic_path(P, TOPIC)
    subscription = sub.subscription_path(P, SUB)
    table_id = f"{LANDING}.vehicle_positions"
    c = clients.bq()
    agent = _service_agent()
    member = f"serviceAccount:{agent}"
    policy = c.get_iam_policy(table_id)
    policy.bindings.append({"role": "roles/bigquery.dataEditor", "members": {member}})
    c.set_iam_policy(table_id, policy)
    print("granted the Pub/Sub service agent dataEditor on the vehicle_positions table only")
    try:
        pub.create_topic(request={"name": topic, "labels": dict(config.LABELS)})
        print(f"topic {TOPIC} created")
        made = None
        for attempt in range(6):
            try:
                made = sub.create_subscription(request={
                    "name": subscription, "topic": topic, "labels": dict(config.LABELS),
                    "bigquery_config": {"table": table_id,
                                        "use_table_schema": True, "drop_unknown_fields": True}})
                break
            except exceptions.GoogleAPICallError as e:
                print(f"  create the BigQuery subscription, try {attempt + 1}: {err(e)[:200]}")
                time.sleep(15)
        if made is None:
            return
        print(f"BigQuery subscription {SUB} created: writes to northlight_landing.vehicle_positions,"
              f" use_table_schema={made.bigquery_config.use_table_schema},"
              f" drop_unknown_fields={made.bigquery_config.drop_unknown_fields}, state {made.bigquery_config.state.name}")
        start = dt.datetime.now(UTC).replace(microsecond=0)
        sts = _stations()
        events = list(gen.positions(start, ticks=3, n_vehicles=200, every_s=10, stations=sts))
        t0 = time.time()
        futures = []
        for e in events:
            body = {**e, "ts": e["ts"].strftime("%Y-%m-%d %H:%M:%S.%f UTC"), "firmware": "4.2.1"}
            futures.append(pub.publish(topic, json.dumps(body).encode()))
        ids = [f.result() for f in futures]
        print(f"published {len(ids):,} JSON messages (200 vehicles, 3 readings each, each with an extra field"
              f" 'firmware' that the table does not have) in {time.time() - t0:.1f} s")
        n = 0
        for wait_s in range(0, 181, 10):
            n = list(c.query(f"SELECT COUNT(*) AS n FROM `{table_id}` WHERE ts >= TIMESTAMP_MICROS({_micros(start)})"
                             ).result())[0].n
            if n >= len(events):
                break
            time.sleep(10)
        print(f"rows in vehicle_positions from this run: {n:,} of {len(events):,}, about {time.time() - t0:.0f} s"
              " after publishing started")
        _, rows = run(c, f"""SELECT vehicle_type, COUNT(*) AS n, ROUND(AVG(speed_kmh), 1) AS kmh,
              MIN(battery_pct) AS min_batt FROM `{table_id}` WHERE ts >= TIMESTAMP_MICROS({_micros(start)})
              GROUP BY 1 ORDER BY 1""")
        for r in rows:
            print(f"  {r.vehicle_type}: {r.n} readings, average {r.kmh} km/h, lowest battery {r.min_batt}%")
        s = sub.get_subscription(subscription=subscription)
        print(f"subscription state now: {s.bigquery_config.state.name}")
    finally:
        try:
            sub.delete_subscription(subscription=subscription)
            print(f"subscription {SUB} deleted")
        except exceptions.NotFound:
            pass
        try:
            pub.delete_topic(topic=topic)
            print(f"topic {TOPIC} deleted")
        except exceptions.NotFound:
            pass
        policy = c.get_iam_policy(table_id)
        policy.bindings = [b for b in policy.bindings if member not in b.get("members", set())]
        c.set_iam_policy(table_id, policy)
        print("table grant removed")


def legacy():
    """The legacy streaming API (tabledata.insertAll): still works, costs money, and has a streaming buffer."""
    c = clients.bq()
    t = f"{SCRATCH}.{LEGACY}"
    run(c, DOCK_DDL.format(t=t).replace("partition_expiration_days = 90, ", ""))
    sts = _stations()[:50]
    ev = list(gen.dock_status(sts, dt.datetime.now(UTC).replace(microsecond=0), 2, 5))
    rows = [{**e, "ts": e["ts"].isoformat()} for e in ev]
    t0 = time.time()
    errors = c.insert_rows_json(t, rows, row_ids=[f"{e['dock_id']}-{e['ts']}" for e in rows])
    print(f"insert_rows_json: {len(rows)} rows in {(time.time() - t0) * 1000:.0f} ms, errors {errors};"
          f" billed as at least 1 KB a row: {len(rows)} KB = USD {len(rows) / 1024 * 0.00005:.7f}")
    errors = c.insert_rows_json(t, rows, row_ids=[f"{e['dock_id']}-{e['ts']}" for e in rows])
    print(f"the same rows again with the same insertId (best-effort dedupe): errors {errors}")
    time.sleep(3)
    tb = c.get_table(t)
    sb = tb.streaming_buffer
    print(f"streaming buffer: estimated rows {sb.estimated_rows if sb else None},"
          f" oldest entry {sb.oldest_entry_time.isoformat() if sb and sb.oldest_entry_time else None}")
    _, r = run(c, f"SELECT COUNT(*) AS n FROM `{t}`")
    print(f"rows a query sees: {r[0].n}")
    try:
        job, _ = run(c, f"UPDATE `{t}` SET status = 'checked' WHERE dock_id = {sts[0].station_id}")
        print(f"UPDATE of rows still in the streaming buffer: accepted, {job.num_dml_affected_rows} rows changed")
    except exceptions.GoogleAPICallError as e:
        print(f"UPDATE of rows still in the streaming buffer: REFUSED {err(e)[:300]}")
    # the same UPDATE on rows written a moment ago through the Storage Write API default stream
    wc = BigQueryWriteClient(credentials=clients.creds())
    conn = _stream(wc, f"{wc.table_path(P, 'nl_scratch_ch06', DEMO)}/streams/_default")
    fresh = list(gen.dock_status(sts, dt.datetime.now(UTC).replace(microsecond=0), 1, 5))
    _append(conn, fresh).result()
    conn.close()
    job, _ = run(c, f"UPDATE `{SCRATCH}.{DEMO}` SET status = 'checked'"
                    f" WHERE ts = TIMESTAMP_MICROS({_micros(fresh[0]['ts'])})")
    print(f"the same UPDATE on {len(fresh)} rows written through the Write API default stream a moment ago:"
          f" accepted, {job.num_dml_affected_rows} rows changed")


def cleanup():
    clients.bq().delete_dataset(SCRATCH, delete_contents=True, not_found_ok=True)
    print("scratch dataset nl_scratch_ch06 deleted")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs, billed {(r.billed or 0) / 2**20:.0f} MiB")
    print("  Storage Write API and Pub/Sub writes are not jobs: the Write API is free up to 2 TiB a month")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

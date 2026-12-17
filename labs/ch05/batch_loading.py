"""Chapter 5, batch loading: the steps run.sh calls one by one (python batch_loading.py <step>)."""
import datetime as dt
import json
import os
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config, files, gen
from northlight.clients import err, gib, run, size

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(os.path.dirname(os.path.dirname(HERE)), "out")
P = config.PROJECT
SCRATCH = f"{P}.nl_scratch_ch05"
GS = f"gs://{config.BUCKET}/northlight"
FIRST, DAYS = gen.GEN_START, 14
LAST = FIRST + dt.timedelta(days=DAYS - 1)


def stations():
    c = clients.bq()
    rows = c.query(f"SELECT id, name, latitude, longitude, docks_count, removal_date FROM `{P}.{config.CORE}.stations`",
                   job_config=bigquery.QueryJobConfig(labels={"lab": "ch05"})).result()
    return gen.active_stations(dict(r) for r in rows)


def load(c, uris, table, label, **cfg):
    """Run a load job, print what it did, return the job (or the exception if it failed)."""
    cfg.setdefault("labels", {"lab": "ch05"})
    try:
        job = c.load_table_from_uri(uris, table, job_config=bigquery.LoadJobConfig(**cfg), location=config.BQ_LOCATION)
    except exceptions.GoogleAPICallError as e:
        print(f"{label}: REFUSED {err(e)}")
        return None
    try:
        job.result()
    except exceptions.GoogleAPICallError as e:
        job.reload()
        print(f"{label}: FAILED {err(e)}")
        for x in (job.errors or [])[:4]:
            print(f"   error: {x.get('reason')}: {x.get('message')[:160]}")
        return job
    el = (job.ended - job.started).total_seconds()
    print(f"{label}: {job.output_rows:,} rows, {job.input_files} files, {size(job.input_file_bytes)} read,"
          f" {el:.1f} s, bytes billed {job._properties['statistics'].get('totalBytesBilled', 0)}"
          + (f", {len(job.errors)} rows skipped" if job.errors else ""))
    return job


def generate():
    sts = stations()
    print(f"stations read from northlight.stations: {len(sts)} active")
    t0 = time.time()
    m = files.build(OUT, sts, FIRST, DAYS)
    print(f"generated {DAYS} days ({FIRST} to {LAST}) in {time.time() - t0:.0f} s, seed {m['seed']}")
    kinds = {}
    for rel, n in m["rows"].items():
        k = rel.split("/")[0]
        kinds[k] = kinds.get(k, 0) + n
    for k, n in sorted(kinds.items()):
        print(f"  {k:12} {n:>9,} rows")
    by_day = {rel.split("dt=")[1][:10]: n for rel, n in m["rows"].items() if rel.startswith("trips/")}
    print("  trips per day:", ", ".join(f"{d[5:]} {n:,}" for d, n in sorted(by_day.items())))
    t0 = time.time()
    n, b = files.upload(OUT, config.BUCKET, clients.gcs())
    print(f"uploaded {n} files, {b:,} bytes ({size(b)}) to {GS.replace('/northlight', '')}/northlight/ in {time.time() - t0:.0f} s")


def scratch():
    c = clients.bq()
    ds = bigquery.Dataset(SCRATCH)
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.default_table_expiration_ms = 24 * 3600 * 1000   # a safety net if the lab stops half way
    c.create_dataset(ds, exists_ok=True)
    print(f"scratch dataset nl_scratch_ch05 (tables expire after 1 day if the lab stops half way)")


def formats():
    c = clients.bq()
    day = f"{FIRST:%Y%m%d}"
    base = f"{GS}/formats/payments_{day}"
    fmts = [("CSV, schema detected", "csv", dict(source_format="CSV", autodetect=True, skip_leading_rows=1)),
            ("JSON lines, schema detected", "jsonl", dict(source_format="NEWLINE_DELIMITED_JSON", autodetect=True)),
            ("Parquet", "parquet", dict(source_format="PARQUET")),
            ("ORC", "orc", dict(source_format="ORC")),
            ("Avro, logical types", "avro", dict(source_format="AVRO", use_avro_logical_types=True))]
    schemas = {}
    for label, ext, cfg in fmts:
        t = f"{SCRATCH}.payments_{ext}"
        load(c, f"{base}.{ext}", t, f"{label:28}", write_disposition="WRITE_TRUNCATE", **cfg)
        schemas[ext] = {f.name: f.field_type + ("" if f.mode != "REQUIRED" else " REQUIRED") for f in c.get_table(t).schema}
    cols = list(schemas["parquet"])
    print(f"\n{'column':14}" + "".join(f"{e:>20}" for _, e, _ in fmts))
    for col in cols:
        print(f"{col:14}" + "".join(f"{schemas[e].get(col, '(missing)'):>20}" for _, e, _ in fmts))
    gcs = clients.gcs()
    print("\nfile sizes for the same", day, "payments:",
          ", ".join(f"{e} {size(gcs.bucket(config.BUCKET).get_blob(f'northlight/formats/payments_{day}.{e}').size)}"
                    for _, e, _ in fmts))


PAYMENTS_SCHEMA = [bigquery.SchemaField(n, t, mode=m) for n, t, m in [
    ("payment_id", "STRING", "REQUIRED"), ("rental_id", "INT64", "NULLABLE"), ("rider_id", "STRING", "REQUIRED"),
    ("amount_pence", "INT64", "REQUIRED"), ("currency", "STRING", "REQUIRED"), ("method", "STRING", "NULLABLE"),
    ("status", "STRING", "REQUIRED"), ("paid_at", "TIMESTAMP", "REQUIRED"), ("partner_ref", "STRING", "NULLABLE")]]


def _hive(prefix):
    h = bigquery.HivePartitioningOptions()
    h.mode = "CUSTOM"
    h.source_uri_prefix = f"{GS}/{prefix}/{{dt:DATE}}"
    return h


def payments():
    c = clients.bq()
    t = f"{P}.{config.LANDING}.payments_raw"
    c.delete_table(t, not_found_ok=True)
    tb = bigquery.Table(t, schema=PAYMENTS_SCHEMA + [bigquery.SchemaField("dt", "DATE", mode="REQUIRED")])
    tb.time_partitioning = bigquery.TimePartitioning(field="dt")
    tb.clustering_fields = ["status", "rider_id"]
    tb.description = "The payment partner's nightly files as loaded; dt is the file's day, from its path (chapter 5)"
    tb.labels = dict(config.LABELS)
    c.create_table(tb)
    print("created payments_raw: the file's columns plus dt, partitioned by dt, clustered by status, rider_id")
    # the file's schema (without dt): hive partitioning wants one even when the table exists
    csv = dict(source_format="CSV", skip_leading_rows=1, schema=PAYMENTS_SCHEMA, hive_partitioning=_hive("payments"))
    days13 = [f"{GS}/payments/dt={d}/payments_{d:%Y%m%d}.csv" for d in gen.days(FIRST, DAYS - 1)]
    load(c, days13, t, "first 13 nightly files, WRITE_TRUNCATE", write_disposition="WRITE_TRUNCATE",
         **csv)
    last = f"{GS}/payments/dt={LAST}/payments_{LAST:%Y%m%d}.csv"
    load(c, last, t, f"night of {LAST}, WRITE_APPEND", write_disposition="WRITE_APPEND", **csv)
    load(c, last, t, "the same night again, WRITE_APPEND (a rerun)", write_disposition="WRITE_APPEND", **csv)
    q = f"""SELECT dt, COUNT(*) AS n, COUNT(DISTINCT payment_id) AS ids FROM `{t}`
            WHERE dt >= '{LAST - dt.timedelta(days=1)}' GROUP BY dt ORDER BY dt"""
    _, rows = run(c, q)
    print("  rows per file day now:", "; ".join(f"{r.dt}: {r.n:,} rows, {r.ids:,} distinct ids" for r in rows))
    print("  the rerun doubled the last night. Make the nightly load safe to repeat: replace that day's partition")
    job = load(c, last, f"{t}${LAST:%Y%m%d}", f"night of {LAST} into partition $" + f"{LAST:%Y%m%d}, WRITE_TRUNCATE",
               write_disposition="WRITE_TRUNCATE", **csv)
    if job is None or job.error_result:
        run(c, f"DELETE FROM `{t}` WHERE dt = '{LAST}'", "  instead: DELETE that day")
        load(c, last, t, "  and load it again, WRITE_APPEND", write_disposition="WRITE_APPEND", **csv)
    _, rows = run(c, q)
    print("  rows per file day now:", "; ".join(f"{r.dt}: {r.n:,} rows, {r.ids:,} distinct ids" for r in rows))
    _, rows = run(c, f"""SELECT COUNT(*) AS n, COUNT(DISTINCT payment_id) AS ids, SUM(amount_pence) AS pence,
        COUNTIF(DATE(paid_at) != dt) AS after_midnight FROM `{t}`""")
    r = rows[0]
    print(f"  payments_raw: {r.n:,} rows, {r.ids:,} distinct payment ids, GBP {r.pence / 100:,.2f};"
          f" {r.after_midnight:,} were paid after midnight, in the next day's time but the file's partition")


def bad_rows():
    c = clients.bq()
    t = f"{SCRATCH}.payments_bad"
    uri = f"{GS}/bad/payments_{FIRST:%Y%m%d}_bad.csv"
    csv = dict(source_format="CSV", skip_leading_rows=1, schema=PAYMENTS_SCHEMA, write_disposition="WRITE_TRUNCATE")
    load(c, uri, t, "max_bad_records = 0 (the default)", **csv)
    job = load(c, uri, t, "max_bad_records = 20", max_bad_records=20, **csv)
    for x in (job.errors or [])[:3]:
        print(f"   skipped: {x.get('message')[:170]}")


def memberships():
    c = clients.bq()
    t = f"{P}.{config.LANDING}.memberships_snapshot"
    c.delete_table(t, not_found_ok=True)
    schema = [bigquery.SchemaField("membership_id", "STRING", mode="REQUIRED"),
              bigquery.SchemaField("rider_id", "STRING", mode="REQUIRED"),
              bigquery.SchemaField("plan", "STRING"), bigquery.SchemaField("status", "STRING"),
              bigquery.SchemaField("started_on", "DATE"), bigquery.SchemaField("renews_on", "DATE"),
              bigquery.SchemaField("fee_pence", "INT64"), bigquery.SchemaField("home_zone", "STRING"),
              bigquery.SchemaField("preferences", "RECORD", fields=[
                  bigquery.SchemaField("marketing_opt_in", "BOOL"), bigquery.SchemaField("language", "STRING")]),
              bigquery.SchemaField("updated_at", "TIMESTAMP")]
    tb = bigquery.Table(t, schema=schema + [bigquery.SchemaField("dt", "DATE", mode="REQUIRED")])
    tb.time_partitioning = bigquery.TimePartitioning(field="dt")
    tb.clustering_fields = ["membership_id"]
    tb.labels = dict(config.LABELS)
    c.create_table(tb)
    load(c, f"{GS}/memberships/*", t, "14 daily snapshots, nested JSON, dt from the path (hive partitioning)",
         source_format="NEWLINE_DELIMITED_JSON", schema=schema, hive_partitioning=_hive("memberships"),
         write_disposition="WRITE_TRUNCATE")
    tb = c.get_table(t)
    print(f"  memberships_snapshot columns: {', '.join(f.name + ':' + f.field_type for f in tb.schema)}")
    _, rows = run(c, f"""SELECT dt, COUNTIF(status = 'active') AS active, COUNTIF(status = 'cancelled') AS cancelled,
        COUNTIF(preferences.marketing_opt_in) AS opted_in FROM `{t}` WHERE dt IN ('{FIRST}', '{LAST}') GROUP BY dt ORDER BY dt""")
    for r in rows:
        print(f"  snapshot {r.dt}: {r.active:,} active, {r.cancelled:,} cancelled, {r.opted_in:,} opted in to marketing")


def trips():
    c = clients.bq()
    t = f"{P}.{config.CORE}.trips"
    c.query(clients.sql_file(os.path.join(HERE, "trips.sql"))).result()
    print("created northlight.trips with DDL (trips.sql): the history's 14 columns plus Northlight's 4,"
          " partitioned and clustered like the history")
    load(c, f"{GS}/trips/*", t, "14 days of Parquet trips, WRITE_TRUNCATE", source_format="PARQUET",
         write_disposition="WRITE_TRUNCATE")
    job, rows = run(c, clients.sql_file(os.path.join(HERE, "history_and_generated.sql")),
                    "the real history and the generated trips, side by side")
    for r in rows:
        print(f"  {r.source:10} {r.first_day} to {r.last_day}: {r.trips:,} trips, {r.days} days,"
              f" {r.per_day:,.0f} a day, median {r.median_s} s, {r.stations} start stations")


def reference():
    c = clients.bq()
    core, landing = f"{P}.{config.CORE}", f"{P}.{config.LANDING}"
    csv = dict(source_format="CSV", skip_leading_rows=1, write_disposition="WRITE_TRUNCATE")
    load(c, f"{GS}/zones/zones.csv", f"{core}.zones", "zones (WKT text into GEOGRAPHY)",
         schema=[bigquery.SchemaField("zone_id", "STRING", mode="REQUIRED"), bigquery.SchemaField("name", "STRING"),
                 bigquery.SchemaField("boundary", "GEOGRAPHY")], **csv)
    load(c, f"{GS}/vehicles/vehicles.csv", f"{core}.vehicles", "vehicles (schema detected)", autodetect=True, **csv)
    load(c, f"{GS}/vans/vans.csv", f"{core}.vans", "vans (schema detected)", autodetect=True, **csv)
    for feed, fmt, label in (("weather", "CSV", "weather"), ("rebalancing", "CSV", "rebalancing_jobs"),
                             ("feedback", "NEWLINE_DELIMITED_JSON", "feedback")):
        hive = bigquery.HivePartitioningOptions()
        hive.mode = "AUTO"
        hive.source_uri_prefix = f"{GS}/{feed}/"
        cfg = dict(source_format=fmt, autodetect=True, hive_partitioning=hive, write_disposition="WRITE_TRUNCATE",
                   time_partitioning=bigquery.TimePartitioning(field="dt"))
        if fmt == "CSV":
            cfg["skip_leading_rows"] = 1
        load(c, f"{GS}/{feed}/*", f"{landing}.{label}", f"{label} (schema detected, dt from the path)", **cfg)
    job, rows = run(c, clients.sql_file(os.path.join(HERE, "zone_check.sql")), "every dock in exactly one zone?")
    r = rows[0]
    print(f"  {r.docks} active docks: {r.in_one} in exactly one zone, {r.in_none} in none, {r.in_two} in two or more;"
          f" zones hold {r.min_docks} to {r.max_docks} docks; total zone area {r.km2:,.1f} km2")


def checks():
    c = clients.bq()
    with open(os.path.join(OUT, "northlight", "manifest.json"), encoding="utf-8") as f:
        m = json.load(f)["rows"]

    def want(prefix):
        return sum(n for rel, n in m.items() if rel.startswith(prefix))
    core, landing = f"{P}.{config.CORE}", f"{P}.{config.LANDING}"
    pairs = [("trips", f"{core}.trips", want("trips/")), ("payments", f"{landing}.payments_raw", want("payments/")),
             ("memberships", f"{landing}.memberships_snapshot", want("memberships/")),
             ("weather", f"{landing}.weather", want("weather/")),
             ("rebalancing", f"{landing}.rebalancing_jobs", want("rebalancing/")),
             ("feedback", f"{landing}.feedback", want("feedback/")), ("zones", f"{core}.zones", want("zones/")),
             ("vehicles", f"{core}.vehicles", want("vehicles/")), ("vans", f"{core}.vans", want("vans/"))]
    ok = True
    for name, table, expected in pairs:
        got = c.get_table(table).num_rows
        ok &= got == expected
        print(f"  {name:12} files {expected:>9,}  table {got:>9,}  {'OK' if got == expected else 'DIFFERENT'}")
    print("every load matches the generator's manifest" if ok else "SOME LOADS DIFFER")


def transfer():
    """The Data Transfer Service: the same weather files as a transfer config with auto scheduling off.

    A transfer config made through the API needs a credential to run as: an OAuth authorization code that a person
    approves in a browser, or a service account (which needs its own grants on the project, dataset and bucket).
    This lab tries it with your user token alone and shows the refusal; see docs/lab-notes.md, chapter 5."""
    from google.cloud import bigquery_datatransfer_v1 as dts
    from google.protobuf import struct_pb2
    c = clients.bq()
    c.create_table(bigquery.Table(f"{SCRATCH}.weather_dts", schema=[
        bigquery.SchemaField("ts", "TIMESTAMP"), bigquery.SchemaField("temp_c", "FLOAT64"),
        bigquery.SchemaField("rain_mm", "FLOAT64"), bigquery.SchemaField("wind_kmh", "FLOAT64"),
        bigquery.SchemaField("condition", "STRING")]), exists_ok=True)
    tc = dts.DataTransferServiceClient(credentials=clients.creds())
    parent = f"projects/{P}/locations/eu"
    sources = [s.data_source_id for s in tc.list_data_sources(parent=parent)]
    print(f"data sources offered in eu: {len(sources)}, including google_cloud_storage:"
          f" {'google_cloud_storage' in sources}, amazon_s3: {'amazon_s3' in sources},"
          f" scheduled_query: {'scheduled_query' in sources}")
    gcs = tc.get_data_source(name=f"{parent}/dataSources/google_cloud_storage")
    print(f"google_cloud_storage: authorization {gcs.authorization_type.name}, minimum interval"
          f" {gcs.minimum_schedule_interval.total_seconds() // 60:.0f} min, parameters"
          f" {', '.join(p.param_id for p in gcs.parameters)[:300]}")
    params = struct_pb2.Struct()
    params.update({"data_path_template": f"{GS}/weather/*.csv", "destination_table_name_template": "weather_dts",
                   "file_format": "CSV", "skip_leading_rows": "1", "write_disposition": "APPEND",
                   "max_bad_records": "0"})
    cfg = dts.TransferConfig(destination_dataset_id="nl_scratch_ch05", display_name="nl-ch05-weather",
                             data_source_id="google_cloud_storage", params=params,
                             schedule_options=dts.ScheduleOptions(disable_auto_scheduling=True))
    try:
        made = tc.create_transfer_config(parent=parent, transfer_config=cfg)
        print("transfer config with your user token only: created")
        tc.delete_transfer_config(name=made.name)
        print("transfer config deleted")
    except exceptions.GoogleAPICallError as e:
        print(f"transfer config with your user token only: REFUSED {err(e)}")


def ctas_history():
    c = clients.bq()
    _, rows = run(c, """SELECT job_id, statement_type, total_bytes_billed, total_slot_ms,
          TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS ms, destination_table.table_id AS dest
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
          AND statement_type = 'CREATE_TABLE_AS_SELECT' AND destination_table.table_id = 'trips_history'
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch03')""")
    for r in rows:
        print(f"chapter 3's CTAS into {r.dest}: {r.total_bytes_billed:,} bytes billed ({gib(r.total_bytes_billed)}),"
              f" {r.total_slot_ms / 3600000:.1f} slot-hours, {r.ms / 1000:.1f} s: once")


def cleanup():
    c = clients.bq()
    c.delete_dataset(SCRATCH, delete_contents=True, not_found_ok=True)
    print("scratch dataset nl_scratch_ch05 deleted")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({since}) GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs, billed {r.billed or 0:,} bytes ({gib(r.billed or 0)}),"
              f" slot time {(r.slot_ms or 0) / 3600000:.2f} slot-hours")
    print("  load jobs bill nothing: they run on a free shared pool of slots")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

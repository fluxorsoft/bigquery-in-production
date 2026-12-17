"""Chapter 8, migrating a warehouse: the steps run.sh calls one by one (python migration.py <step>)."""
import glob
import os
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, run

HERE = os.path.dirname(os.path.abspath(__file__))
P = config.PROJECT
RUN = os.environ.get("BQP_LAB_START", "0")
PREFIX = f"migration/ch08/{RUN}"
SCRATCH = "nl_scratch_ch08"
LOCATION = "eu"


def _mig():
    from google.cloud import bigquery_migration_v2 as m
    return m, m.MigrationServiceClient(credentials=clients.creds())


def translate_batch():
    m, mc = _mig()
    bucket = clients.gcs().bucket(config.BUCKET)
    files = sorted(glob.glob(os.path.join(HERE, "old_reports", "*.sql")))
    for f in files:
        bucket.blob(f"{PREFIX}/input/{os.path.basename(f)}").upload_from_filename(f)
    print(f"uploaded {len(files)} Teradata files to gs://.../{PREFIX}/input/")
    details = m.TranslationConfigDetails(
        gcs_source_path=f"gs://{config.BUCKET}/{PREFIX}/input",
        gcs_target_path=f"gs://{config.BUCKET}/{PREFIX}/output",
        source_dialect=m.Dialect(teradata_dialect=m.TeradataDialect(mode=m.TeradataDialect.Mode.SQL)),
        target_dialect=m.Dialect(bigquery_dialect=m.BigQueryDialect()),
        source_env=m.SourceEnv(default_database=P))
    wf = m.MigrationWorkflow(display_name=f"nl-ch08-{RUN}", tasks={
        "translate": m.MigrationTask(type_="Translation_Teradata2BQ", translation_config_details=details)})
    t0 = time.time()
    wf = mc.create_migration_workflow(parent=f"projects/{P}/locations/{LOCATION}", migration_workflow=wf)
    print(f"batch translation workflow created in location {LOCATION}: state {wf.state.name}")
    try:
        while wf.state.name not in ("COMPLETED",) and time.time() - t0 < 600:
            time.sleep(5)
            wf = mc.get_migration_workflow(name=wf.name)
        task = wf.tasks["translate"]
        print(f"workflow {wf.state.name} after {time.time() - t0:.0f} s; task {task.state.name}")
        if task.processing_error and task.processing_error.reason:
            print(f"  processing error: {task.processing_error.reason}")
        out_dir = os.path.join(HERE, "translated")
        os.makedirs(out_dir, exist_ok=True)
        for b in clients.gcs().list_blobs(config.BUCKET, prefix=f"{PREFIX}/output/"):
            name = b.name.split("/output/")[1]
            data = b.download_as_text()
            if name.endswith(".sql"):
                with open(os.path.join(out_dir, os.path.basename(name)), "w", encoding="utf-8", newline="\n") as f:
                    f.write(data.replace(P, "your-project-id"))
                print(f"  output {name}: {len(data.splitlines())} lines (saved to labs/ch08/translated/)")
            elif name.endswith(".csv"):
                import csv
                import io
                rows = list(csv.DictReader(io.StringIO(data)))
                print(f"  output {name}: {len(rows)} findings; columns: {', '.join(rows[0].keys()) if rows else ''}")
                count = {}
                for r in rows:
                    key = (r.get("Severity"), r.get("Category"))
                    count[key] = count.get(key, 0) + 1
                for (sev, cat), n in sorted(count.items()):
                    print(f"    {sev:8} {cat:34} {n}")
                for r in rows:
                    if r.get("Severity") in ("ERROR", "WARNING"):
                        print(f"    {r.get('Severity')} in {r.get('FileName')} line {r.get('ScriptLine')}:"
                              f" {r.get('Category')}: {(r.get('Message') or '')[:150]}")
            else:
                print(f"  output {name}: {b.size} bytes")
    finally:
        mc.delete_migration_workflow(name=wf.name)
        blobs = list(clients.gcs().list_blobs(config.BUCKET, prefix=f"{PREFIX}/"))
        for b in blobs:
            b.delete()
        print(f"workflow deleted; {len(blobs)} scratch files removed from the bucket")


def show_translated():
    for f in sorted(glob.glob(os.path.join(HERE, "translated", "*.sql"))):
        print(f"--- {os.path.basename(f)}")
        with open(f, encoding="utf-8") as fh:
            print(fh.read().strip())


def translate_interactive():
    """The interactive translator's API (v2alpha translateQuery): one statement in, one out."""
    from google.cloud import bigquery_migration_v2alpha as a
    sc = a.SqlTranslationServiceClient(credentials=clients.creds())
    q = "SEL TOP 3 bike_id, COUNT(*) FROM northlight.trips_history GROUP BY 1 ORDER BY 2 DESC;"
    print(f"Teradata in: {q}")
    try:
        r = sc.translate_query(request={"parent": f"projects/{P}/locations/{LOCATION}",
                                        "source_dialect": a.TranslateQueryRequest.SqlTranslationSourceDialect.TERADATA,
                                        "query": q})
        print(f"BigQuery out: {r.translated_query.strip()}")
        for e in r.errors:
            print(f"  error: {e}")
        for w in r.warnings:
            print(f"  warning: {w}")
    except exceptions.GoogleAPICallError as e:
        print(f"translateQuery: REFUSED {err(e)[:300]}")


def run_translated():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{SCRATCH}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.default_table_expiration_ms = 24 * 3600 * 1000
    c.create_dataset(ds, exists_ok=True)
    tdir = os.path.join(HERE, "translated")

    def sql(name):
        with open(os.path.join(tdir, name), encoding="utf-8") as f:
            # the monthly table and the procedure go to the scratch dataset, not into Northlight's core
            return (f.read().replace("your-project-id", P)
                    .replace("northlight.trips_monthly", f"{SCRATCH}.trips_monthly")
                    .replace("northlight.refresh_month", f"{SCRATCH}.refresh_month"))
    for name in ("busiest_stations.sql", "last_trip_per_bike.sql"):
        if not os.path.exists(os.path.join(tdir, name)):
            print(f"{name}: no translation to run")
            continue
        try:
            job, rows = run(c, sql(name), f"{name} as translated")
            for r in rows[:3]:
                print("   ", {k: (str(v)[:40] if v is not None else None) for k, v in dict(r).items()})
            print(f"    ... {len(rows)} rows")
        except exceptions.GoogleAPICallError as e:
            print(f"{name} as translated: FAILED {err(e)[:300]}")
    for name in ("monthly_summary.sql", "refresh_procedure.sql"):
        if not os.path.exists(os.path.join(tdir, name)):
            continue
        try:
            job, _ = run(c, sql(name), f"{name} as translated (into {SCRATCH})")
        except exceptions.GoogleAPICallError as e:
            print(f"{name} as translated: FAILED {err(e)[:300]}")
    try:
        job, rows = run(c, f"SELECT COUNT(*) AS n, SUM(trips) AS trips FROM `{P}.{SCRATCH}.trips_monthly`",
                        "trips_monthly after the INSERT")
        print(f"    {rows[0].n:,} rows, {rows[0].trips:,} trips")
        job, _ = run(c, f"CALL `{P}.{SCRATCH}.refresh_month`(DATE '2022-06-01')", "CALL refresh_month('2022-06-01')")
        job, rows = run(c, f"SELECT COUNT(*) AS n, SUM(trips) AS trips FROM `{P}.{SCRATCH}.trips_monthly`"
                           " WHERE trip_month = '2022-06-01'", "June 2022 after the CALL")
        print(f"    {rows[0].n:,} rows, {rows[0].trips:,} trips")
        job, _ = run(c, f"CALL `{P}.{SCRATCH}.refresh_month`(DATE '2030-01-01')", "CALL refresh_month('2030-01-01')")
    except exceptions.GoogleAPICallError as e:
        print(f"    REFUSED or FAILED: {err(e)[:300]}")


def traps():
    c = clients.bq()
    for label, q in [
        ("a literal NULL = NULL", "SELECT NULL = NULL AS eq"),
        ("a NULL column compared with itself, IS NULL, and '' IS NULL",
         "WITH t AS (SELECT CAST(NULL AS INT64) AS x) SELECT x = x AS eq, x IS NULL AS is_null,"
         " '' IS NULL AS empty_is_null FROM t"),
        ("concatenating a NULL", "SELECT CONCAT('Hyde Park', NULL) AS concat_fn, 'Hyde Park' || NULL AS pipes"),
        ("NOT IN with a NULL in the list", "SELECT 3 NOT IN (1, 2, NULL) AS not_in"),
        ("case: 'Hyde Park' = 'hyde park'",
         "SELECT 'Hyde Park' = 'hyde park' AS plain, COLLATE('Hyde Park', 'und:ci') = 'hyde park' AS und_ci"),
        ("integer division 7 / 2", "SELECT 7 / 2 AS slash, DIV(7, 2) AS div_fn, CAST(7 / 2 AS INT64) AS cast_rounds"),
        ("rounding a half", "SELECT ROUND(2.5) AS r25, ROUND(-2.5) AS rm25, CAST(2.5 AS INT64) AS cast25"),
    ]:
        try:
            _, rows = run(c, q)
            print(f"{label}: {dict(rows[0])}")
        except exceptions.GoogleAPICallError as e:
            print(f"{label}: REFUSED {err(e)[:160]}")
    _, rows = run(c, clients.sql_file(os.path.join(HERE, "time_zones.sql")), "time zones on the real history")
    for r in rows:
        print(f"   {r.day}: {r.by_utc_date:,} trips by UTC date, {r.by_london_date:,} by London date"
              f" (difference {r.by_london_date - r.by_utc_date:+,})")


def validate():
    """Validate the move: the public table (the "old warehouse") against our copy, column aggregates and a
    fingerprint of every row's key columns."""
    c = clients.bq()
    job, rows = run(c, clients.sql_file(os.path.join(HERE, "validate.sql")), "validation query")
    for r in rows:
        print(f"   {r.side:8} rows {r.n:,}  sum(duration) {r.sum_duration:,}  first {r.first_start}  last"
              f" {r.last_start}  distinct bikes {r.bikes:,}  fingerprint {r.fingerprint}")
    a, b = rows
    same = all(getattr(a, k) == getattr(b, k) for k in ("n", "sum_duration", "first_start", "last_start", "bikes",
                                                        "fingerprint"))
    print("the copy matches the source on every check" if same else "THE COPY DIFFERS")


def cleanup():
    clients.bq().delete_dataset(f"{P}.{SCRATCH}", delete_contents=True, not_found_ok=True)
    for b in clients.gcs().list_blobs(config.BUCKET, prefix=f"{PREFIX}/"):
        b.delete()
    print(f"scratch dataset {SCRATCH} and gs://.../{PREFIX}/ removed")


def jobs():
    c = clients.bq()
    _, rows = run(c, f"""SELECT COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({RUN})""")
    print(f"  {rows[0].jobs} jobs, billed {(rows[0].billed or 0) / 2**30:.2f} GiB; the translation service is free")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

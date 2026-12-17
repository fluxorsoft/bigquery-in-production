"""Chapter 3, your first project: the steps run.sh calls one by one (python first_project.py <step>)."""
import os
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, gib, job_line, run, step

HERE = os.path.dirname(os.path.abspath(__file__))
PUBLIC = "bigquery-public-data.london_bicycles"


def location():
    c = clients.bq()
    ds = c.get_dataset(PUBLIC)
    print(f"public dataset {PUBLIC}: location={ds.location}")
    for t in ("cycle_hire", "cycle_stations"):
        tb = c.get_table(f"{PUBLIC}.{t}")
        print(f"  {t}: {tb.num_rows:,} rows, {gib(tb.num_bytes)} logical, modified {tb.modified:%Y-%m-%d},"
              f" partitioned={tb.time_partitioning is not None}, clustered={tb.clustering_fields}")
    sql = f"SELECT COUNT(*) FROM `{PUBLIC}.cycle_hire`"
    for loc in ("europe-west2", "EU"):
        try:
            job = c.query(sql, location=loc, job_config=bigquery.QueryJobConfig(dry_run=True))
            print(f"dry run with the job in {loc}: accepted, would process {job.total_bytes_processed:,} bytes")
        except exceptions.GoogleAPICallError as e:
            print(f"dry run with the job in {loc}: REFUSED {err(e)}")


def datasets():
    c = clients.bq()
    for name, desc in ((config.LANDING, "Northlight: files and streams as they arrive"),
                       (config.CORE, "Northlight: the modelled core, with the real London history")):
        ds = bigquery.Dataset(f"{config.PROJECT}.{name}")
        ds.location = config.BQ_LOCATION
        ds.description = desc
        ds.labels = dict(config.LABELS)
        ds.storage_billing_model = "PHYSICAL"
        ds = c.create_dataset(ds, exists_ok=True)
        if ds.storage_billing_model != "PHYSICAL":     # an older dataset of the same name: switch it
            ds.storage_billing_model = "PHYSICAL"
            ds = c.update_dataset(ds, ["storage_billing_model"])
        print(f"{ds.dataset_id}: location={ds.location} storage_billing_model={ds.storage_billing_model}"
              f" labels={ds.labels} default_table_expiration_ms={ds.default_table_expiration_ms}")


def bucket():
    g = clients.gcs()
    b = g.lookup_bucket(config.BUCKET)
    if b is None:
        b = g.bucket(config.BUCKET)
        b.storage_class = "STANDARD"
        b.iam_configuration.uniform_bucket_level_access_enabled = True
        b.iam_configuration.public_access_prevention = "enforced"
        b.labels = dict(config.LABELS)
        b.soft_delete_policy.retention_duration_seconds = 0   # deleted scratch files are not billed for 7 more days
        b = g.create_bucket(b, location=config.REGION)
        print(f"created gs://{b.name}")
    else:
        print(f"gs://{b.name} already there")
    b.reload()
    print(f"  location={b.location} location_type={b.location_type} storage_class={b.storage_class}"
          f" uniform_access={b.iam_configuration.uniform_bucket_level_access_enabled}"
          f" public_access_prevention={b.iam_configuration.public_access_prevention}"
          f" soft_delete_seconds={b.soft_delete_policy.retention_duration_seconds} labels={b.labels}")


def guards():
    c = clients.bq()
    sql = f"SELECT * FROM `{PUBLIC}.cycle_hire`"
    job = c.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    tib = job.total_bytes_processed / 2**40
    print(f"dry run of SELECT * on cycle_hire: {job.total_bytes_processed:,} bytes ({gib(job.total_bytes_processed)}),"
          f" {tib * 100:.2f}% of the free 1 TiB a month; at USD 6.25 per TiB after it: USD {tib * 6.25:.3f}")
    job = c.query(sql + " LIMIT 10", job_config=bigquery.QueryJobConfig(
        maximum_bytes_billed=2**30, labels={"lab": os.environ.get("BQP_LAB", "ch03")}))
    try:
        job.result()
        print("with maximum_bytes_billed = 1 GiB: ran (unexpected)", job_line(job))
    except exceptions.GoogleAPICallError as e:
        print(f"with maximum_bytes_billed = 1 GiB: REFUSED: {err(e)}")
    job.reload()
    print(f"  the refused job: state {job.state}, reason {job.error_result.get('reason')},"
          f" bytes billed {job.total_bytes_billed}")


def quotas():
    """The project's custom quota on query bytes per day: read it (setting one is a console or gcloud step)."""
    url = (f"https://serviceusage.googleapis.com/v1beta1/projects/{config.PROJECT}/services/"
           f"bigquery.googleapis.com/consumerQuotaMetrics")
    st, d = clients.rest("GET", url, params={"view": "BASIC"})
    if st != 200:
        print(f"quota metrics: HTTP {st} {str(d)[:300]}")
        return
    for m in d.get("metrics", []):
        if m.get("metric") != "bigquery.googleapis.com/quota/query/usage":
            continue
        print(f"{m['displayName']} ({m['metric']}):")
        for lim in m.get("consumerQuotaLimits", []):
            for b in lim.get("quotaBuckets", []):
                eff = int(b.get("effectiveLimit", "-1"))
                shown = "unlimited" if eff < 0 or eff >= 2**62 else f"{eff:,} MiB a day = {eff / 2**20:,.0f} TiB"
                print(f"  {lim.get('unit')}: effective limit {shown}; default {b.get('defaultLimit')};"
                      f" override {b.get('consumerOverride', {}).get('overrideValue', 'none')}")


def budget():
    if not config.BILLING_ACCOUNT:
        print("BQP_BILLING_ACCOUNT is empty: no budget made (set it in .env to try this step)")
        return
    from google.cloud.billing import budgets_v1
    from google.type import money_pb2
    st, acct = clients.rest("GET", f"https://cloudbilling.googleapis.com/v1/billingAccounts/{config.BILLING_ACCOUNT}")
    print(f"billing account: currency={acct.get('currencyCode')} open={acct.get('open')}")
    st, proj = clients.rest("GET", f"https://cloudbilling.googleapis.com/v1/projects/{config.PROJECT}/billingInfo")
    print(f"project billing enabled: {proj.get('billingEnabled')}")
    st, p = clients.rest("GET", f"https://cloudresourcemanager.googleapis.com/v1/projects/{config.PROJECT}")
    number = p["projectNumber"]
    bc = budgets_v1.BudgetServiceClient(credentials=clients.creds())
    parent = f"billingAccounts/{config.BILLING_ACCOUNT}"
    name = "northlight-labs"
    existing = [b for b in bc.list_budgets(parent=parent) if b.display_name == name]
    if existing:
        b = existing[0]
        print(f"budget {name!r} already there")
    else:
        b = budgets_v1.Budget(
            display_name=name,
            budget_filter=budgets_v1.Filter(projects=[f"projects/{number}"]),
            amount=budgets_v1.BudgetAmount(specified_amount=money_pb2.Money(units=5)),
            threshold_rules=[budgets_v1.ThresholdRule(threshold_percent=p) for p in (0.5, 0.9, 1.0)]
            + [budgets_v1.ThresholdRule(threshold_percent=1.0,
                                        spend_basis=budgets_v1.ThresholdRule.Basis.FORECASTED_SPEND)],
        )
        b = bc.create_budget(parent=parent, budget=b)
        print(f"created budget {name!r}")
    amt = b.amount.specified_amount
    print(f"  amount {amt.units} {amt.currency_code}, projects {list(b.budget_filter.projects)},"
          f" thresholds {[(round(r.threshold_percent * 100), r.spend_basis.name) for r in b.threshold_rules]}")
    print("  a budget alerts (emails the billing admins); it does not stop spending")


def history():
    c = clients.bq()
    core = f"{config.PROJECT}.{config.CORE}"
    for table, sqlfile in (("trips_history", "trips_history.sql"), ("stations", "stations.sql")):
        try:
            t = c.get_table(f"{core}.{table}")
            print(f"{table} already there ({t.num_rows:,} rows): not copied again (drop it to repeat the copy)")
        except exceptions.NotFound:
            job, _ = run(c, clients.sql_file(os.path.join(HERE, sqlfile)), f"CTAS {table}")
            print(f"  job location {job.location}, statement {job.statement_type}")
    t = c.get_table(f"{core}.trips_history")
    print(f"trips_history: {t.num_rows:,} rows, logical {t.num_bytes:,} bytes ({gib(t.num_bytes)}),"
          f" physical {t._properties.get('numTotalPhysicalBytes')} (filled in some minutes after the copy),"
          f" partitioning {t.time_partitioning.type_} on {t.time_partitioning.field}, clustering {t.clustering_fields}")
    job, rows = run(c, f"""SELECT COUNT(*) AS partitions, MIN(partition_id) AS first, MAX(partition_id) AS last,
        SUM(total_rows) AS total_rows FROM `{core}.INFORMATION_SCHEMA.PARTITIONS`
        WHERE table_name = 'trips_history'""", "partitions")
    print("  ", dict(rows[0]))
    job, rows = run(c, f"""SELECT COUNT(*) AS n, COUNTIF(removal_date IS NULL) AS active, SUM(docks_count) AS docks
        FROM `{core}.stations`""", "stations")
    print("  ", dict(rows[0]))


def export():
    c, g = clients.bq(), clients.gcs()
    prefix = "london_bicycles/"
    have = list(g.list_blobs(config.BUCKET, prefix=prefix))
    if have:
        print(f"gs://{config.BUCKET}/{prefix} already holds {len(have)} files: not exported again")
    else:
        for table, uri in (("cycle_hire", "cycle_hire/part-*.parquet"), ("cycle_stations", "cycle_stations/part-*.parquet")):
            cfg = bigquery.ExtractJobConfig(destination_format="PARQUET", compression="ZSTD",
                                            labels={"lab": os.environ.get("BQP_LAB", "ch03")})
            t0 = time.time()
            job = c.extract_table(f"{PUBLIC}.{table}", f"gs://{config.BUCKET}/{prefix}{uri}", job_config=cfg,
                                  location=config.BQ_LOCATION)
            job.result()
            print(f"export {table} from {job.location} to europe-west4: {time.time() - t0:.1f} s,"
                  f" files reported {job.destination_uri_file_counts}")
    for sub in ("cycle_hire/", "cycle_stations/"):
        blobs = list(g.list_blobs(config.BUCKET, prefix=prefix + sub))
        tot = sum(b.size for b in blobs)
        print(f"  {prefix}{sub}: {len(blobs)} files, {tot:,} bytes ({gib(tot)}),"
              f" largest {max(b.size for b in blobs) / 2**20:.1f} MiB; at USD 0.020 per GiB-month:"
              f" USD {tot / 2**30 * 0.020:.3f} a month")


def python_and_dataframes():
    c = clients.bq()
    core = f"{config.PROJECT}.{config.CORE}"
    job, rows = run(c, f"""SELECT EXTRACT(YEAR FROM start_date) AS year, COUNT(*) AS trips
        FROM `{core}.trips_history` GROUP BY year ORDER BY year""", "Python client: trips per year")
    print("  ", ", ".join(f"{r.year}: {r.trips:,}" for r in rows))
    import bigframes.pandas as bpd
    bpd.options.bigquery.project = config.PROJECT
    bpd.options.bigquery.location = config.BQ_LOCATION
    bpd.options.bigquery.credentials = clients.creds()
    bpd.options.display.progress_bar = None
    df = bpd.read_gbq_table(f"{core}.trips_history", columns=["start_station_id", "duration"])
    top = (df[df["duration"] > 0].groupby("start_station_id")["duration"].agg(["count", "median"])
           .sort_values("count", ascending=False).head(5).to_pandas())
    print("BigQuery DataFrames: busiest five start stations, trips and median duration (s):")
    for sid, r in top.iterrows():
        print(f"   station {sid}: {int(r['count']):,} trips, median {r['median']:.0f} s")
    bpd.close_session()


def jobs():
    c = clients.bq()
    lab = os.environ.get("BQP_LAB", "ch03")
    since = int(os.environ.get("BQP_LAB_START", "0"))
    job, rows = run(c, f"""SELECT job_type,
          IFNULL((SELECT l.value FROM UNNEST(labels) l WHERE l.key = 'lab'), 'no lab label') AS lab,
          COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed, SUM(total_slot_ms) AS slot_ms
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({since})
        GROUP BY job_type, lab ORDER BY job_type, lab""")
    print(f"every job this lab ran in EU (from INFORMATION_SCHEMA.JOBS_BY_USER; lab label {lab!r}):")
    for r in rows:
        print(f"  {r.job_type} [{r.lab}]: {r.jobs} jobs, billed {r.billed or 0:,} bytes ({gib(r.billed or 0)}),"
              f" slot time {(r.slot_ms or 0) / 3600000:.2f} slot-hours")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

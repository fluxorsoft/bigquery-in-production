"""Chapter 19, watching the money: the steps run.sh calls one by one (python money.py <step>).

What the project spent this month from INFORMATION_SCHEMA.JOBS (by lab label, by user, by statement, the top
queries), slot use from JOBS_TIMELINE, labels set on a job and in a script, the guard rails (dry run, maximum bytes
billed, the custom quota), storage from the region-level view, the budget, the billing export, a Cloud Monitoring
alert policy on bytes billed, and Northlight's monthly bill line by line. Nothing here costs money; the alert
policy is deleted at the end (run.sh calls `cleanup`, also after a failure).
"""
import datetime
import os
import subprocess
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run, size

P = config.PROJECT
NUMBER = os.environ.get("BQP_PROJECT_NUMBER", "")
ON_DEMAND_PER_TIB = 6.25           # EU, USD, after the free 1 TiB a month
FREE_TIB = 1
MON = f"https://monitoring.googleapis.com/v3/projects/{P}"
ALERT_NAME = "nl-ch19-bytes-billed"
MONTH_START = "TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MONTH)"


def _gcloud(*args):
    return subprocess.run([clients.GCLOUD, *args], capture_output=True, text=True)


def _usd(b):
    return b / 2**40 * ON_DEMAND_PER_TIB


def month():
    """The month so far: every job in the project in EU, from JOBS_BY_PROJECT."""
    c = clients.bq()
    _, rows = run(c, f"""SELECT IFNULL(job_type, '(none)') AS job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) / 3600000 AS slot_hours, COUNTIF(error_result IS NOT NULL) AS failed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= {MONTH_START} GROUP BY 1 ORDER BY billed DESC""",
                  label="JOBS_BY_PROJECT, this month by job type")
    tb = 0
    for r in rows:
        tb += r.billed or 0
        print(f"  {r.job_type:8s} {r.jobs:6,} jobs ({r.failed:,} failed), billed {size(r.billed or 0):>10s},"
              f" {r.slot_hours or 0:8.2f} slot-hours")
    print(f"  month to date: {size(tb)} billed = {tb / 2**40:.3f} TiB = {tb / 2**40 / FREE_TIB:.1%} of the free 1 TiB;"
          f" USD {_usd(tb):.2f} at list price, USD {max(0, _usd(tb) - FREE_TIB * ON_DEMAND_PER_TIB):.2f} after the free tier")
    # A script's parent row repeats its children's totals (the JOBS page): count it once
    _, rows = run(c, f"""SELECT COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed, SUM(total_slot_ms) / 3600000 AS sh
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= {MONTH_START} AND statement_type = 'SCRIPT'""")
    sp = rows[0]
    print(f"  of which script parents (their children are counted too): {sp.jobs:,} jobs, {size(sp.billed or 0)},"
          f" {sp.sh or 0:.2f} slot-hours; the month without them: {size(tb - (sp.billed or 0))}")


def by_label():
    """Cost attribution: every lab labels its jobs lab=chNN; what each label billed, and what has no label."""
    c = clients.bq()
    # The project is shared with other work: labels that are not this book's labs (chNN) are summed as "(other)".
    _, rows = run(c, f"""SELECT CASE WHEN REGEXP_CONTAINS(IFNULL((SELECT value FROM UNNEST(labels) WHERE key = 'lab'), ''), r'^ch[0-9]{{2}}$')
            THEN (SELECT value FROM UNNEST(labels) WHERE key = 'lab') ELSE '(other or none)' END AS lab,
          COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed, SUM(total_slot_ms) / 3600000 AS slot_hours
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= {MONTH_START} AND job_type = 'QUERY'
        GROUP BY 1 ORDER BY billed DESC""", label="JOBS_BY_PROJECT, query jobs by the label lab")
    for r in rows:
        print(f"  {r.lab:16s} {r.jobs:6,} jobs  billed {size(r.billed or 0):>10s}  USD {_usd(r.billed or 0):6.3f}"
              f"  {r.slot_hours or 0:7.2f} slot-hours")


def by_user():
    """Who spends it: by principal (people and service accounts)."""
    c = clients.bq()
    # Principals are shown by kind: people as "a person", this book's lab accounts (nl-...) by name, any other
    # service account summed (the project is shared with other work).
    _, rows = run(c, f"""SELECT CASE
            WHEN NOT ENDS_WITH(user_email, 'gserviceaccount.com') THEN 'a person'
            WHEN STARTS_WITH(user_email, 'nl-') THEN SPLIT(user_email, '@')[OFFSET(0)] || ' (service account)'
            ELSE 'other service accounts' END AS who,
          COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed, SUM(total_slot_ms) / 3600000 AS slot_hours
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= {MONTH_START} GROUP BY 1 ORDER BY billed DESC""", label="JOBS_BY_PROJECT by user")
    for r in rows:
        print(f"  {r.who:34s} {r.jobs:6,} jobs  billed {size(r.billed or 0):>10s}  {r.slot_hours or 0:7.2f} slot-hours")


def top_queries():
    """The five queries that billed most this month, and what kind of statement they were."""
    c = clients.bq()
    _, rows = run(c, f"""SELECT creation_time, statement_type, total_bytes_billed AS billed, total_slot_ms AS slot_ms,
          IFNULL((SELECT value FROM UNNEST(labels) WHERE key = 'lab'), '-') AS lab,
          REGEXP_REPLACE(SUBSTR(query, 1, 90), r'\\s+', ' ') AS q
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= {MONTH_START} AND job_type = 'QUERY' AND statement_type != 'SCRIPT'
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND REGEXP_CONTAINS(value, r'^ch[0-9]{{2}}$'))
          AND EXISTS (SELECT 1 FROM UNNEST(referenced_tables) rt
                      WHERE STARTS_WITH(rt.dataset_id, 'northlight') OR STARTS_WITH(rt.dataset_id, 'nl_'))
        ORDER BY total_bytes_billed DESC LIMIT 5""", label="the five biggest queries of this book's labs this month")
    for r in rows:
        print(f"  {r.creation_time:%m-%d %H:%M} {r.lab:5s} {r.statement_type or '-':24s} {size(r.billed or 0):>9s}"
              f"  {(r.slot_ms or 0) / 1000:8,.0f} slot-s  {r.q}")


def timeline():
    """Slots by the hour over the last day, from JOBS_TIMELINE_BY_PROJECT."""
    c = clients.bq()
    _, rows = run(c, """SELECT TIMESTAMP_TRUNC(period_start, HOUR) AS hour, SUM(period_slot_ms) / 3600000 AS slot_hours,
          MAX(period_slot_ms) / 1000 AS peak_job_slots
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_TIMELINE_BY_PROJECT
        WHERE job_creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
          AND period_start >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
        GROUP BY 1 ORDER BY 1""", label="JOBS_TIMELINE_BY_PROJECT, last 24 hours")
    for r in rows:
        print(f"  {r.hour:%m-%d %H:00}  {r.slot_hours or 0:7.2f} slot-hours  (busiest single job-second {r.peak_job_slots or 0:,.0f} slots)")
    _, rows = run(c, """SELECT period_start, SUM(period_slot_ms) / 1000 AS slots
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_TIMELINE_BY_PROJECT
        WHERE job_creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
          AND period_start >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
        GROUP BY 1 ORDER BY slots DESC LIMIT 1""")
    if rows:
        print(f"  peak: {rows[0].slots:,.0f} slots in the second {rows[0].period_start:%m-%d %H:%M:%S} UTC (all jobs together)")


def labels():
    """Labels on a job, and a label for every job of a script with @@query_label."""
    c = clients.bq()
    since = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=5)
    run(c, f"""SELECT status, SUM(amount_pence) AS pence FROM `{P}.{config.LANDING}.payments_raw`
        WHERE dt = '2026-12-14' GROUP BY 1""", label="a fares query with labels team=fares, purpose=reconciliation",
        labels={"lab": "ch19", "team": "fares", "purpose": "reconciliation"})
    run(c, f"""SET @@query_label = 'lab:ch19,team:operations,purpose:rebalancing';
        SELECT zone_id, COUNT(*) AS docks FROM `{P}.{config.CORE}.zones` z JOIN `{P}.{config.CORE}.stations` s
          ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude)) GROUP BY 1;
        SELECT COUNT(*) FROM `{P}.{config.LANDING}.dock_status`;""",
        label="a two-statement script that sets @@query_label (no job labels)", labels={})
    time.sleep(3)
    _, rows = run(c, f"""SELECT job_id, parent_job_id IS NOT NULL AS child, statement_type,
          (SELECT STRING_AGG(CONCAT(key, '=', value), ', ' ORDER BY key) FROM UNNEST(labels)) AS labels
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP '{since:%Y-%m-%d %H:%M:%S}+00' AND job_type = 'QUERY'
          AND (EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'team')
               OR (statement_type = 'SCRIPT' AND STRPOS(query, '@@query_label') > 0))
        ORDER BY creation_time""")
    for r in rows:
        print(f"  {'child of a script' if r.child else 'job':17s} {r.statement_type or '-':8s} labels: {r.labels}")
    _, rows = run(c, f"""SELECT (SELECT value FROM UNNEST(labels) WHERE key = 'team') AS team, COUNT(*) AS jobs,
          SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP '{since:%Y-%m-%d %H:%M:%S}+00'
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'team') GROUP BY 1 ORDER BY 1""",
                  label="what each team spent in this step")
    for r in rows:
        print(f"  team {r.team or '-':11s} {r.jobs} jobs, billed {size(r.billed or 0)}")


def guards():
    """Dry run, maximum bytes billed, and the custom quota: the three brakes on a runaway query."""
    c = clients.bq()
    sql = f"SELECT * FROM `{P}.{config.CORE}.trips_history` WHERE end_station_name LIKE '%Hyde Park%'"
    job = c.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    print(f"dry run of a SELECT * over the whole history: would process {job.total_bytes_processed:,} bytes"
          f" ({size(job.total_bytes_processed)}), USD {_usd(job.total_bytes_processed):.4f}; a dry run costs nothing")
    try:
        run(c, sql, maximum_bytes_billed=1 * 2**30, use_query_cache=False)
        print("with maximum_bytes_billed = 1 GiB: ran")
    except Exception as e:      # noqa: BLE001
        print(f"with maximum_bytes_billed = 1 GiB: REFUSED {err(e)}")
    since = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=2)
    time.sleep(2)
    _, rows = run(c, f"""SELECT error_result.reason AS reason, total_bytes_billed AS billed, total_bytes_processed AS processed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP '{since:%Y-%m-%d %H:%M:%S}+00' AND error_result IS NOT NULL
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch19')""")
    for r in rows:
        print(f"  the refused job in JOBS: reason {r.reason}, bytes billed {r.billed}, bytes processed {r.processed}")
    st, d = rest("GET", f"https://serviceusage.googleapis.com/v1beta1/projects/{P}/services/"
                        "bigquery.googleapis.com/consumerQuotaMetrics")
    if st != 200:
        print(f"custom quota: HTTP {st} {str(d)[:200]}")
        return
    for m in d.get("metrics", []):
        if m.get("metric") != "bigquery.googleapis.com/quota/query/usage":
            continue
        for lim in m.get("consumerQuotaLimits", []):
            for b in lim.get("quotaBuckets", []):
                eff = int(b.get("effectiveLimit", -1))
                ov = b.get("consumerOverride", {}).get("overrideValue")
                unl = eff < 0 or eff >= 2**62
                print(f"custom quota {lim.get('unit')}: effective {'unlimited' if unl else f'{eff:,} MiB = {eff / 2**20:.0f} TiB'}"
                      f"{', override ' + ov + ' MiB' if ov else ', no override set'}")


SA_ID = "nl-ch19-meta"
SA = f"{SA_ID}@{P}.iam.gserviceaccount.com"
STORAGE_SQL = """SELECT table_schema, COUNT(*) AS tables, SUM(total_logical_bytes) AS logical,
      SUM(total_physical_bytes) AS physical, SUM(time_travel_physical_bytes) AS tt, SUM(fail_safe_physical_bytes) AS fs
    FROM `region-eu`.INFORMATION_SCHEMA.TABLE_STORAGE
    WHERE table_schema LIKE 'northlight%' GROUP BY 1 ORDER BY 1"""


def _print_storage(rows):
    for r in rows:
        print(f"  {r['table_schema']:22s} {int(r['tables']):3} tables  logical {size(int(r['logical'] or 0)):>9s}"
              f"  physical {size(int(r['physical'] or 0)):>9s}  (time travel {size(int(r['tt'] or 0))},"
              f" fail-safe {size(int(r['fs'] or 0))})")
    if not rows:
        print("  the view answered with no Northlight rows")


def storage():
    """Storage from the region-level view (turned on in chapter 18): as you, then as a service account that holds
    BigQuery Metadata Viewer and Job User on the project."""
    c = clients.bq()
    _, rows = run(c, """SELECT option_name, option_value FROM `region-eu`.INFORMATION_SCHEMA.PROJECT_OPTIONS
        WHERE option_name LIKE '%storage%'""")
    print(f"project options: {[(r.option_name, r.option_value) for r in rows] or 'none set'}")
    try:
        _, rows = run(c, STORAGE_SQL, label="region-level TABLE_STORAGE as you (project owner)")
        _print_storage([dict(r) for r in rows])
        return
    except Exception as e:      # noqa: BLE001
        print(f"region-level TABLE_STORAGE as you (project owner): REFUSED {err(e)[:400]}")
    r = _gcloud("iam", "service-accounts", "create", SA_ID, f"--project={P}",
                "--display-name=Chapter 19 storage view test (deleted by the lab)")
    print(f"service account {SA_ID}: {'created' if r.returncode == 0 else r.stderr.strip()[-120:]}")
    time.sleep(10)
    for role in ("roles/bigquery.metadataViewer", "roles/bigquery.jobUser"):
        for attempt in range(6):
            r = _gcloud("projects", "add-iam-policy-binding", P, f"--member=serviceAccount:{SA}", f"--role={role}",
                        "--condition=None", "--format=none")
            if r.returncode == 0:
                break
            time.sleep(10)
        print(f"  {role} on the project: {'granted' if r.returncode == 0 else 'FAILED'}")
    me = _gcloud("config", "get-value", "account").stdout.strip()
    _gcloud("iam", "service-accounts", "add-iam-policy-binding", SA, f"--project={P}", f"--member=user:{me}",
            "--role=roles/iam.serviceAccountTokenCreator", "--format=none")
    time.sleep(60)
    import requests
    for attempt in range(8):
        tok = _gcloud("auth", "print-access-token", f"--impersonate-service-account={SA}")
        if tok.returncode == 0:
            break
        time.sleep(15)
    h = {"Authorization": f"Bearer {tok.stdout.strip().splitlines()[-1]}"}
    t0 = time.time()
    for attempt in range(10):
        resp = requests.post(f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}/queries", headers=h, timeout=120,
                             json={"query": STORAGE_SQL, "useLegacySql": False, "location": config.BQ_LOCATION,
                                   "labels": {"lab": "ch19"}})
        body = resp.json()
        if resp.status_code == 200:
            break
        time.sleep(20)
    if resp.status_code != 200:
        print(f"as {SA_ID}: REFUSED HTTP {resp.status_code} {body.get('error', {}).get('message', '')[:300]}")
        return
    names = [f["name"] for f in body["schema"]["fields"]]
    rows = [dict(zip(names, [v["v"] for v in row["f"]])) for row in body.get("rows", [])]
    print(f"as {SA_ID} (Metadata Viewer and Job User on the project): the view answers"
          f" ({time.time() - t0:.0f} s of retries)")
    _print_storage(rows)
    if not rows:     # empty for Northlight: is the view empty, or only filled for some datasets?
        resp = requests.post(f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}/queries", headers=h, timeout=120,
                             json={"query": "SELECT COUNT(*) AS n, COUNT(DISTINCT table_schema) AS datasets,"
                                            " MAX(storage_last_modified_time) AS newest"
                                            " FROM `region-eu`.INFORMATION_SCHEMA.TABLE_STORAGE",
                                   "useLegacySql": False, "location": config.BQ_LOCATION, "labels": {"lab": "ch19"}})
        b = resp.json()
        if resp.status_code == 200 and b.get("rows"):
            v = [x["v"] for x in b["rows"][0]["f"]]
            print(f"  the whole view as {SA_ID}: {v[0]} rows in {v[1]} datasets"
                  f"{', newest change ' + datetime.datetime.fromtimestamp(float(v[2]), datetime.timezone.utc).strftime('%Y-%m-%d %H:%M UTC') if v[2] else ''}")
        else:
            print(f"  the whole view as {SA_ID}: HTTP {resp.status_code} {str(b)[:200]}")


def budget():
    """The budget made in chapter 3: what it watches and when it alerts."""
    if not os.environ.get("BQP_BILLING_ACCOUNT"):
        print("BQP_BILLING_ACCOUNT is empty: no budget to read")
        return
    from google.cloud.billing import budgets_v1
    bc = budgets_v1.BudgetServiceClient(credentials=clients.creds())
    try:
        for b in bc.list_budgets(parent=f"billingAccounts/{os.environ['BQP_BILLING_ACCOUNT']}"):
            if b.display_name != "northlight-labs":
                continue
            amt = b.amount.specified_amount
            th = ", ".join(f"{t.threshold_percent:.0%}{' forecast' if t.spend_basis == 2 else ''}" for t in b.threshold_rules)
            print(f"budget {b.display_name!r}: {amt.units} {amt.currency_code}, projects {list(b.budget_filter.projects)},"
                  f" credits {budgets_v1.Filter.CreditTypesTreatment(b.budget_filter.credit_types_treatment).name},"
                  f" thresholds {th}")
            print(f"  Pub/Sub topic for programmatic alerts: {b.notifications_rule.pubsub_topic or 'none (emails only)'}")
    except Exception as e:      # noqa: BLE001
        print(f"budgets: {err(e)}")


def billing_export():
    """The real bill: the Cloud Billing export to BigQuery, only this book's lines."""
    c = clients.bq()
    tables = [t.table_id for t in c.list_tables(f"{P}.billing_export") if t.table_id.startswith("gcp_billing_export_v1")]
    if not tables:
        print("no standard billing export table in the project")
        return
    t = f"`{P}.billing_export.{tables[0]}`"
    print("billing export table: gcp_billing_export_v1_<billing account> (standard usage cost, hourly rows)")
    _, rows = run(c, f"SELECT MAX(export_time) AS last_export, MAX(usage_end_time) AS last_usage FROM {t}"
                     " WHERE invoice.month = FORMAT_DATE('%Y%m', CURRENT_DATE())")
    print(f"  newest row exported {rows[0].last_export:%Y-%m-%d %H:%M} UTC, for usage up to {rows[0].last_usage:%Y-%m-%d %H:%M} UTC")
    _, rows = run(c, f"""SELECT service.description AS service, sku.description AS sku, location.location AS loc,
          SUM(usage.amount_in_pricing_units) AS amount, ANY_VALUE(usage.pricing_unit) AS unit,
          SUM(cost) AS cost, SUM(IFNULL((SELECT SUM(amount) FROM UNNEST(credits)), 0)) AS credits
        FROM {t}
        WHERE project.id = '{P}' AND invoice.month = FORMAT_DATE('%Y%m', CURRENT_DATE())
          AND (EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'book' AND value = 'bigquery-in-production')
               OR (service.description = 'BigQuery' AND LOWER(location.location) IN ('eu', 'europe')))
        GROUP BY 1, 2, 3 ORDER BY cost DESC""", label="this book's lines in the billing export, this month")
    if not rows:
        print("  no rows yet for this book (the export lags by hours; the BigQuery lines in EU may not have arrived)")
    for r in rows:
        print(f"  {r.service:14s} {r.sku[:52]:52s} {r.loc or '-':6s} {r.amount or 0:12,.3f} {r.unit or '-':14s}"
              f" cost USD {r.cost:7.4f} credits {r.credits:8.4f}")


def alert():
    """A Cloud Monitoring alert policy on BigQuery bytes billed: made, read back and deleted."""
    now = datetime.datetime.now(datetime.timezone.utc)
    st, d = rest("GET", f"{MON}/timeSeries", params={
        "filter": 'metric.type = "bigquery.googleapis.com/query/scanned_bytes_billed"',
        "interval.startTime": (now - datetime.timedelta(hours=6)).isoformat().replace("+00:00", "Z"),
        "interval.endTime": now.isoformat().replace("+00:00", "Z"),
        "aggregation.alignmentPeriod": "3600s", "aggregation.perSeriesAligner": "ALIGN_SUM",
        "aggregation.crossSeriesReducer": "REDUCE_SUM"})
    if st == 200:
        pts = [p for s in d.get("timeSeries", []) for p in s.get("points", [])]
        print(f"metric bigquery.googleapis.com/query/scanned_bytes_billed, last 6 hours, summed by the hour"
              f" (all locations): {len(pts)} points")
        for p in sorted(pts, key=lambda p: p["interval"]["endTime"]):
            print(f"  hour ending {p['interval']['endTime'][5:16]}: {size(int(p['value'].get('int64Value', 0)))} billed")
    else:
        print(f"timeSeries.list: HTTP {st} {str(d)[:200]}")
    policy = {
        "displayName": ALERT_NAME,
        "documentation": {"content": "More than 50 GiB billed by BigQuery queries in one hour in the Northlight project.",
                          "mimeType": "text/markdown"},
        "combiner": "OR",
        "conditions": [{
            "displayName": "bytes billed over 50 GiB in an hour",
            "conditionThreshold": {
                "filter": 'resource.type = "global" AND metric.type = "bigquery.googleapis.com/query/scanned_bytes_billed"',
                "aggregations": [{"alignmentPeriod": "3600s", "perSeriesAligner": "ALIGN_SUM",
                                  "crossSeriesReducer": "REDUCE_SUM"}],
                "comparison": "COMPARISON_GT", "thresholdValue": 50 * 2**30, "duration": "0s",
                "trigger": {"count": 1}}}],
        "enabled": True,
    }
    st, d = rest("POST", f"{MON}/alertPolicies", policy)
    if st != 200:
        print(f"create alert policy: HTTP {st} {str(d)[:300]}")
        return
    print(f"alert policy {d['displayName']!r} created: condition {d['conditions'][0]['displayName']!r},"
          f" threshold {int(d['conditions'][0]['conditionThreshold']['thresholdValue']):,} bytes, notification channels"
          f" {d.get('notificationChannels', [])} (none: it would only open incidents in the console)")


def bill():
    """Northlight's monthly bill, line by line, from what was measured: queries this month, storage now, the bucket."""
    c = clients.bq()
    _, rows = run(c, f"""SELECT SUM(total_bytes_billed) AS billed, COUNT(*) AS jobs,
          DATE_DIFF(CURRENT_DATE(), DATE_TRUNC(CURRENT_DATE(), MONTH), DAY) + 1 AS days
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= {MONTH_START} AND job_type = 'QUERY'""")
    billed, days = rows[0].billed or 0, rows[0].days
    phys = logi = 0
    for ds in (config.CORE, config.LANDING):
        for t in c.list_tables(f"{P}.{ds}"):
            st, b = rest("GET", f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}/datasets/{ds}/tables/{t.table_id}")
            phys += int(b.get("numTotalPhysicalBytes") or 0) + int(b.get("numTimeTravelPhysicalBytes") or 0)
            logi += int(b.get("numTotalLogicalBytes") or 0)
    bucket = sum(bl.size for bl in clients.gcs().list_blobs(config.BUCKET))
    print(f"queries: {size(billed)} billed in {days} days of this month (labs and trial runs; most of it the lab"
          f" recordings). List price USD {_usd(billed):.2f}; inside the free 1 TiB: USD 0")
    print(f"storage, physical billing: {size(phys)} (with time travel) at USD 0.044 = USD {phys / 2**30 * 0.044:.3f}"
          f" a month before the free 10 GiB; USD 0 after it. Under logical billing: {size(logi)}, USD"
          f" {logi / 2**30 * 0.02:.3f} before the free tier")
    print(f"raw-zone bucket: {size(bucket)} in europe-west4 Standard at USD 0.020 = USD {bucket / 2**30 * 0.020:.3f} a month"
          " (Cloud Storage's free tier does not apply in Europe)")
    print("paid lab sessions this month (reservations, Spark, Dataflow, Datastream, Knowledge Catalog, Gemini): see"
          " docs/spend.md; they were one-off and are not part of the steady monthly bill")
    print(f"steady monthly bill at Northlight's lab size: about USD {bucket / 2**30 * 0.020:.2f} (the bucket) plus zero"
          " for BigQuery inside the free tier")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed, SUM(total_slot_ms) AS slot_ms
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch19')""")
    r = rows[0]
    print(f"  {r.jobs} jobs labelled ch19 by you since the lab started (INFORMATION_SCHEMA itself bills at least 10 MiB a"
          f" query), billed {size(r.billed or 0)}, slot time {(r.slot_ms or 0) / 1000:,.0f} s:"
          f" USD {_usd(r.billed or 0):.4f} at list price, 0 inside the free tier")


def cleanup():
    for role in ("roles/bigquery.metadataViewer", "roles/bigquery.jobUser"):
        _gcloud("projects", "remove-iam-policy-binding", P, f"--member=serviceAccount:{SA}", f"--role={role}",
                "--condition=None", "--format=none")
    r = _gcloud("iam", "service-accounts", "delete", SA, f"--project={P}", "--quiet")
    print(f"service account {SA_ID}: {'deleted' if r.returncode == 0 else 'none to delete'}")
    r = _gcloud("projects", "get-iam-policy", P, "--format=json")
    print(f"project IAM bindings naming {SA_ID}: {r.stdout.count(SA_ID)}")
    st, d = rest("GET", f"{MON}/alertPolicies", params={"filter": f'display_name = "{ALERT_NAME}"'})
    for p in d.get("alertPolicies", []) if st == 200 else []:
        s, _ = rest("DELETE", f"https://monitoring.googleapis.com/v3/{p['name']}")
        print(f"alert policy {p['displayName']!r} deleted (HTTP {s})")
    st, d = rest("GET", f"{MON}/alertPolicies", params={"filter": f'display_name = "{ALERT_NAME}"'})
    print(f"alert policies named {ALERT_NAME}: {[p['displayName'] for p in d.get('alertPolicies', [])]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

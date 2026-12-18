"""Chapter 16, live checks after proofreading (python labs/ch16/verify_live.py <step>). Reuses accelerated.py.

mv_check:  the incremental view again; q_hourly.sql dry-run and run on the base table, with what the job and
           INFORMATION_SCHEMA.JOBS say about materialized views (materialized_view_statistics,
           query_info.performance_insights); then the same view without PARTITION BY, to see whether partitioning
           is what keeps it out.
search_sa: SEARCH on app_logs as a service account that holds only BigQuery Job User on the project, then with
           BigQuery Data Viewer on the table.
cache_bi:  the result-cache step again straight after BI Engine was set to 0, printing biEngineStatistics for each
           query, and once more five minutes later.
teardown:  accelerated.py's teardown, and the service account deleted.
"""
import json
import os
import subprocess
import sys
import time

import requests
from google.cloud import bigquery

from labs.ch16 import accelerated as A
from northlight import clients, config
from northlight.clients import GCLOUD, err, run, size

P = config.PROJECT
DS = A.DS
SA_ID = "nl-ch16-search"
SA = f"{SA_ID}@{P}.iam.gserviceaccount.com"
BQ = f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}"


def _gcloud(*args):
    return subprocess.run([GCLOUD, *args, f"--project={P}"], capture_output=True, text=True)


def _mv_detail(job):
    q = job._properties.get("statistics", {}).get("query", {})
    return json.dumps(q.get("materializedViewStatistics") or "none")


def _jobs_view(c, ids):
    job = c.query("""SELECT job_id, TO_JSON_STRING(materialized_view_statistics) AS mvs,
          TO_JSON_STRING(query_info.performance_insights) AS pi, total_bytes_billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS
        WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR) AND job_id IN UNNEST(@ids)
        ORDER BY creation_time""", job_config=bigquery.QueryJobConfig(labels={"lab": "ch16"}, query_parameters=[
        bigquery.ArrayQueryParameter("ids", "STRING", ids)]))
    for i, r in enumerate(job.result(), 1):
        print(f"  JOBS run {i}: billed {size(r.total_bytes_billed)}; materialized_view_statistics {r.mvs};"
              f" performance_insights {r.pi}")


def _measure(c, label):
    sql = A._sql("q_hourly.sql")
    dry = c.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False, labels={"lab": "ch16"}))
    print(f"{label}: dry run of q_hourly.sql: would process {size(dry.total_bytes_processed)};"
          f" materializedViewStatistics {_mv_detail(dry)}")
    ids = []
    for i in range(3):
        job, rows = A._q(c, sql)
        ids.append(job.job_id)
        print(f"  run {i + 1}: {A._line(job)}; {A._mv_stats(job)}")
    time.sleep(15)
    _jobs_view(c, ids)


def _wait_refresh(c, name):
    t0 = time.time()
    while time.time() - t0 < 600:
        _, rows = run(c, f"""SELECT last_refresh_time FROM `{P}.{DS}.INFORMATION_SCHEMA.MATERIALIZED_VIEWS`
          WHERE table_name = '{name}'""")
        if rows and rows[0].last_refresh_time:
            break
        time.sleep(15)
    print(f"  {name}: first refresh seen after {time.time() - t0:.0f} s")


def mv_check():
    c = clients.bq()
    run(c, A._sql("dock_hourly_mv.sql"), "CREATE MATERIALIZED VIEW dock_hourly (as recorded: PARTITION BY DATE(hour))")
    _wait_refresh(c, "dock_hourly")
    _measure(c, "view partitioned by DATE(hour)")
    run(c, f"DROP MATERIALIZED VIEW `{A._t('dock_hourly')}`", "DROP MATERIALIZED VIEW dock_hourly")
    np = A._sql("dock_hourly_mv.sql").replace("PARTITION BY DATE(hour)\n", "")
    run(c, np, "CREATE MATERIALIZED VIEW dock_hourly without PARTITION BY (otherwise the same)")
    _wait_refresh(c, "dock_hourly")
    _measure(c, "view not partitioned")
    run(c, f"DROP MATERIALIZED VIEW `{A._t('dock_hourly')}`", "DROP MATERIALIZED VIEW dock_hourly")
    run(c, A._sql("dock_hourly_mv.sql"), "CREATE MATERIALIZED VIEW dock_hourly again, as recorded, for the BI Engine step")
    _wait_refresh(c, "dock_hourly")


def _sa_query(token, q):
    h = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    for attempt in range(6):
        resp = requests.post(f"{BQ}/queries", headers=h, timeout=120,
                             json={"query": q, "useLegacySql": False, "location": config.BQ_LOCATION})
        body = resp.json()
        # IAM grants take a minute or two to reach BigQuery: retry a refusal that names a missing permission
        if resp.status_code == 200 or attempt == 5:
            break
        time.sleep(30)
    if resp.status_code == 200:
        return f"answered: rows {body.get('rows')}"
    return f"REFUSED HTTP {resp.status_code}: {body.get('error', {}).get('message', '')[:300]}"


def search_sa():
    r = _gcloud("iam", "service-accounts", "create", SA_ID,
                "--display-name=Chapter 16 SEARCH access test (deleted by the lab)")
    print("service account created" if r.returncode == 0 else f"create: {r.stderr.strip()[-200:]}")
    time.sleep(10)
    for attempt in range(6):
        r = _gcloud("projects", "add-iam-policy-binding", P, f"--member=serviceAccount:{SA}",
                    "--role=roles/bigquery.jobUser", "--condition=None", "--format=none")
        if r.returncode == 0:
            print("granted roles/bigquery.jobUser on the project (and nothing else)")
            break
        time.sleep(10)
    me = _gcloud("config", "get-value", "account").stdout.strip()
    r = _gcloud("iam", "service-accounts", "add-iam-policy-binding", SA, f"--member=user:{me}",
                "--role=roles/iam.serviceAccountTokenCreator", "--format=none")
    print("Token Creator on the account granted to the user" if r.returncode == 0 else f"token creator: {r.stderr.strip()[-200:]}")
    time.sleep(60)
    for attempt in range(6):
        r = _gcloud("auth", "print-access-token", f"--impersonate-service-account={SA}")
        if r.returncode == 0:
            break
        time.sleep(20)
    if r.returncode != 0:
        print(f"impersonation REFUSED: {r.stderr.strip().splitlines()[-1][:300]}")
        return
    token = r.stdout.strip().splitlines()[-1]
    q = f"SELECT COUNT(*) AS n FROM `{A._t('app_logs')}` AS l WHERE SEARCH(l, '`r-004242`')"
    print(f"as the service account, Job User only: {q.split(' WHERE ')[1]}\n  {_sa_query(token, q)}")
    c = clients.bq()
    t = c.get_table(A._t("app_logs"))
    pol = c.get_iam_policy(t)
    pol.bindings.append({"role": "roles/bigquery.dataViewer", "members": {f"serviceAccount:{SA}"}})
    c.set_iam_policy(t, pol)
    print("granted roles/bigquery.dataViewer on the table app_logs only")
    time.sleep(60)
    print(f"as the service account, with Data Viewer on the table:\n  {_sa_query(token, q)}")


def cache_bi():
    c = clients.bq()
    q = f"SELECT dock_id, MIN(bikes_available) AS low FROM `{A._t('dock_status')}` WHERE dock_id = 191 GROUP BY dock_id"
    qt = q.replace("MIN(bikes_available) AS low", "MIN(bikes_available) AS low, CURRENT_TIMESTAMP() AS asked")
    for when in ("straight after BI Engine was set to 0", "five minutes later"):
        if when.startswith("five"):
            time.sleep(300)
        st, cur = clients.rest("GET", A.BI)
        print(f"{when} (BI Engine size now {cur.get('size', 0) if st == 200 else '?'}):")
        for label, sql, cache in (("first run", q, True), ("same text again", q, True),
                                  ("with CURRENT_TIMESTAMP()", qt, True), ("same, cache off", q, False)):
            job, _ = A._q(c, sql, use_query_cache=cache)
            bi = job._properties["statistics"]["query"].get("biEngineStatistics", {})
            print(f"  {label:26} {A._line(job)}; biEngineStatistics {json.dumps(bi) if bi else 'none'}")
        q = q.replace("GROUP BY dock_id", "GROUP BY dock_id ")      # new text, so the second pass misses the cache too
        qt = qt.replace("GROUP BY dock_id", "GROUP BY dock_id ")


def teardown():
    A.teardown()
    r = _gcloud("projects", "remove-iam-policy-binding", P, f"--member=serviceAccount:{SA}",
                "--role=roles/bigquery.jobUser", "--condition=None", "--format=none")
    print("project grant removed" if r.returncode == 0 else f"project grant: {r.stderr.strip()[-160:]}")
    r = _gcloud("iam", "service-accounts", "delete", SA, "--quiet")
    print("service account deleted" if r.returncode == 0 else f"service account: {r.stderr.strip()[-160:]}")
    r = _gcloud("iam", "service-accounts", "list", "--format=value(email)", f"--filter=email:{SA_ID}*")
    print(f"service accounts named {SA_ID}*: {r.stdout.split() or 'none'}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

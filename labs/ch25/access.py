"""Chapter 25, identity and access: the steps run.sh calls one by one (python access.py <step>).

Three service accounts stand in for three teams: fares, operations and the council's analyst. Each asks the same
questions before and after a grant: a dataset role, a table role, an authorised view, an authorised dataset, an
authorised routine. Then an IAM deny policy. The lab signs in as each account by impersonation (Token Creator on the
account, granted to you for the run). Everything lives in nl_scratch_ch25_core and nl_scratch_ch25_share and is
deleted at the end with the accounts and every grant (run.sh calls `cleanup`, also after a failure).
"""
import json
import os
import subprocess
import sys
import time
import urllib.parse

import google.oauth2.credentials
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run

P = config.PROJECT
CORE = "nl_scratch_ch25_core"
SHARE = "nl_scratch_ch25_share"
TEAMS = {"fares": "nl-ch25-fares", "ops": "nl-ch25-ops", "council": "nl-ch25-council"}
SA = {k: f"{v}@{P}.iam.gserviceaccount.com" for k, v in TEAMS.items()}
DENY_ID = "nl-ch25-deny-trips"
DENY_PARENT = urllib.parse.quote(f"cloudresourcemanager.googleapis.com/projects/{P}", safe="")
DENY_API = f"https://iam.googleapis.com/v2/policies/{DENY_PARENT}/denypolicies"
_TOKENS = {}


def _gcloud(*args):
    return subprocess.run([clients.GCLOUD, *args], capture_output=True, text=True)


def _me():
    return _gcloud("config", "get-value", "account").stdout.strip()


def _as(team):
    """A BigQuery client signed in as the team's service account (a fresh token each step)."""
    if team not in _TOKENS:
        for attempt in range(8):
            r = _gcloud("auth", "print-access-token", f"--impersonate-service-account={SA[team]}")
            if r.returncode == 0:
                break
            time.sleep(15)
        _TOKENS[team] = r.stdout.strip().splitlines()[-1]
    cred = google.oauth2.credentials.Credentials(_TOKENS[team])
    return bigquery.Client(project=P, credentials=cred, location=config.BQ_LOCATION)


def _try(team, sql, what, expect_ok=None, wait=0):
    """Run a query as a team; print OK with the first row, or REFUSED with the exact error.
    With expect_ok and wait, keep trying until the expected outcome (IAM takes time to apply) and say how long."""
    t0 = time.time()
    while True:
        try:
            rows = list(_as(team).query(sql, job_config=bigquery.QueryJobConfig(labels={"lab": "ch25"})).result())
            out, ok = f"OK {tuple(rows[0].values()) if rows else ()}", True
        except Exception as e:      # noqa: BLE001
            out, ok = f"REFUSED {err(e)[:260]}", False
        if expect_ok is None or ok == expect_ok or time.time() - t0 > wait:
            break
        time.sleep(10)
    late = f" (after {time.time() - t0:.0f} s of retries)" if time.time() - t0 > 5 else ""
    print(f"  {team:8s} {what}: {out}{late}")
    return ok


def _access(ds_id, add=None, remove_kind=None):
    """Read or change a dataset's access list (the dataset-level ACL)."""
    c = clients.bq()
    ds = c.get_dataset(f"{P}.{ds_id}")
    entries = list(ds.access_entries)
    if add:
        entries.append(add)
    if remove_kind:
        entries = [e for e in entries if e.entity_type != remove_kind]
    ds.access_entries = entries
    return c.update_dataset(ds, ["access_entries"])


def setup():
    c = clients.bq()
    for ds_id in (CORE, SHARE):
        ds = bigquery.Dataset(f"{P}.{ds_id}")
        ds.location = config.BQ_LOCATION
        ds.labels = dict(config.LABELS)
        ds.storage_billing_model = "PHYSICAL"
        c.create_dataset(ds, exists_ok=True)
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{CORE}.trips` AS
        SELECT t.rental_id, t.rider_id, t.start_date, t.start_station_id, t.end_station_id, t.duration, t.price_pence,
               z.zone_id AS start_zone
        FROM `{P}.{config.CORE}.trips` t
        JOIN `{P}.{config.CORE}.stations` s ON s.id = t.start_station_id
        JOIN `{P}.{config.CORE}.zones` z ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude))""",
        label="core.trips: Northlight's generated trips with a start zone")
    run(c, f"CREATE OR REPLACE TABLE `{P}.{CORE}.payments` AS SELECT * FROM `{P}.{config.LANDING}.payments_raw`",
        label="core.payments: the payment files")
    for team, sa_id in TEAMS.items():
        r = _gcloud("iam", "service-accounts", "create", sa_id, f"--project={P}",
                    f"--display-name=Chapter 25 {team} team (deleted by the lab)")
        print(f"service account for {team}: {'created' if r.returncode == 0 else r.stderr.strip()[-120:]}")
    time.sleep(10)
    me = _me()
    for team in TEAMS:
        for attempt in range(6):
            r = _gcloud("projects", "add-iam-policy-binding", P, f"--member=serviceAccount:{SA[team]}",
                        "--role=roles/bigquery.jobUser", "--condition=None", "--format=none")
            if r.returncode == 0:
                break
            time.sleep(10)
        r2 = _gcloud("iam", "service-accounts", "add-iam-policy-binding", SA[team], f"--project={P}",
                     f"--member=user:{me}", "--role=roles/iam.serviceAccountTokenCreator", "--format=none")
        print(f"  {team}: BigQuery Job User on the project {'granted' if r.returncode == 0 else 'FAILED'};"
              f" Token Creator on the account for you {'granted' if r2.returncode == 0 else 'FAILED'}")
    print("  waiting 60 s for IAM to apply")
    time.sleep(60)


def job_user_only():
    """Job User lets an account run jobs, not read data."""
    _try("ops", "SELECT 1 AS x", "SELECT 1 (no table)", expect_ok=True, wait=120)
    _try("ops", f"SELECT COUNT(*) FROM `{P}.{CORE}.trips`", "count core.trips")


def dataset_role():
    """BigQuery Data Viewer on one dataset (an IAM grant on the dataset)."""
    c = clients.bq()
    _access(CORE, add=bigquery.AccessEntry("READER", "userByEmail", SA["ops"]))
    print("granted: ops gets READER (BigQuery Data Viewer) on the dataset core")
    _try("ops", f"SELECT COUNT(*) FROM `{P}.{CORE}.trips`", "count core.trips", expect_ok=True, wait=180)
    _try("ops", f"SELECT SUM(amount_pence) FROM `{P}.{CORE}.payments`", "sum core.payments (same dataset)")
    _try("fares", f"SELECT COUNT(*) FROM `{P}.{CORE}.trips`", "count core.trips (no grant)")


def table_role():
    """BigQuery Data Viewer on one table only (table-level IAM)."""
    c = clients.bq()
    t = c.get_table(f"{P}.{CORE}.payments")
    pol = c.get_iam_policy(t)
    pol.bindings.append({"role": "roles/bigquery.dataViewer", "members": {f"serviceAccount:{SA['fares']}"}})
    c.set_iam_policy(t, pol)
    print("granted: fares gets BigQuery Data Viewer on the table core.payments only")
    _try("fares", f"SELECT status, SUM(amount_pence) FROM `{P}.{CORE}.payments` GROUP BY 1 ORDER BY 1 LIMIT 1",
         "sum core.payments", expect_ok=True, wait=180)
    _try("fares", f"SELECT COUNT(*) FROM `{P}.{CORE}.trips`", "count core.trips (same dataset, no grant)")
    _try("fares", f"SELECT table_name FROM `{P}.{CORE}`.INFORMATION_SCHEMA.TABLES", "list the dataset's tables")


def authorised_view():
    """A view in the share dataset over core: the council reads zones and hours, never riders or docks."""
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE VIEW `{P}.{SHARE}.trips_by_zone_hour` AS
        SELECT start_zone, TIMESTAMP_TRUNC(start_date, HOUR) AS hour, COUNT(*) AS trips
        FROM `{P}.{CORE}.trips` GROUP BY 1, 2""", label="view share.trips_by_zone_hour")
    _access(SHARE, add=bigquery.AccessEntry("READER", "userByEmail", SA["council"]))
    print("granted: council gets READER on the dataset share (not on core)")
    _try("council", f"SELECT COUNT(*) FROM `{P}.{SHARE}.trips_by_zone_hour`", "count share.trips_by_zone_hour",
         expect_ok=False, wait=0)
    _access(CORE, add=bigquery.AccessEntry(None, "view", {"projectId": P, "datasetId": SHARE,
                                                          "tableId": "trips_by_zone_hour"}))
    print("authorised: the view share.trips_by_zone_hour on the dataset core")
    _try("council", f"""SELECT start_zone, SUM(trips) FROM `{P}.{SHARE}.trips_by_zone_hour`
         GROUP BY 1 ORDER BY 2 DESC LIMIT 1""", "busiest zone through the view", expect_ok=True, wait=120)
    _try("council", f"SELECT COUNT(*) FROM `{P}.{CORE}.trips`", "count core.trips directly")
    run(c, f"""CREATE OR REPLACE VIEW `{P}.{SHARE}.trips_by_zone_hour` AS
        SELECT start_zone, TIMESTAMP_TRUNC(start_date, HOUR) AS hour, COUNT(*) AS trips, COUNT(DISTINCT rider_id) AS riders
        FROM `{P}.{CORE}.trips` GROUP BY 1, 2""", label="the same view replaced (CREATE OR REPLACE, one column more)")
    _try("council", f"SELECT SUM(riders) FROM `{P}.{SHARE}.trips_by_zone_hour`", "the replaced view")


def authorised_dataset():
    """Authorise the whole share dataset on core: every view in it, now and later, can read core."""
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE VIEW `{P}.{SHARE}.trips_by_zone_day` AS
        SELECT start_zone, DATE(start_date) AS day, COUNT(*) AS trips FROM `{P}.{CORE}.trips` GROUP BY 1, 2""",
        label="a second view, share.trips_by_zone_day")
    _try("council", f"SELECT COUNT(*) FROM `{P}.{SHARE}.trips_by_zone_day`", "the second view (not authorised)")
    _access(CORE, add=bigquery.AccessEntry(None, "dataset", {"dataset": {"projectId": P, "datasetId": SHARE},
                                                             "targetTypes": ["VIEWS"]}))
    print("authorised: the dataset share (target type VIEWS) on the dataset core")
    _try("council", f"SELECT COUNT(*) FROM `{P}.{SHARE}.trips_by_zone_day`", "the second view",
         expect_ok=True, wait=120)


def authorised_routine():
    """A table function in share, authorised on core: the council passes a day and gets zone counts back."""
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE TABLE FUNCTION `{P}.{SHARE}.zone_trips`(day DATE) AS
        SELECT start_zone, COUNT(*) AS trips FROM `{P}.{CORE}.trips` WHERE DATE(start_date) = day GROUP BY 1""",
        label="table function share.zone_trips(day)")
    _access(CORE, remove_kind="dataset")
    print("removed: the share dataset's authorisation on core (so the function needs its own)")
    _try("council", f"SELECT COUNT(*) FROM `{P}.{SHARE}.zone_trips`(DATE '2026-12-10')", "call zone_trips",
         expect_ok=False, wait=60)
    _access(CORE, add=bigquery.AccessEntry(None, "routine", {"projectId": P, "datasetId": SHARE, "routineId": "zone_trips"}))
    print("authorised: the routine share.zone_trips on the dataset core")
    _try("council", f"SELECT start_zone, trips FROM `{P}.{SHARE}.zone_trips`(DATE '2026-12-10') ORDER BY trips DESC LIMIT 1",
         "call zone_trips", expect_ok=True, wait=120)


def show_acl():
    c = clients.bq()
    for ds_id in (CORE, SHARE):
        ds = c.get_dataset(f"{P}.{ds_id}")
        print(f"dataset {ds_id}, access list:")
        for e in ds.access_entries:
            ent = e.entity_id
            if isinstance(ent, str) and ent.startswith("nl-ch25"):
                ent = ent.split("@")[0] + " (service account)"
            print(f"  {e.role or '-':8s} {e.entity_type:14s} {json.dumps(ent) if isinstance(ent, dict) else ent}")


def deny():
    """An IAM deny policy: ops may not read table data anywhere in the project, whatever it is granted."""
    body = {"displayName": "Chapter 25: ops may not read table data", "rules": [{"denyRule": {
        "deniedPrincipals": [f"principal://iam.googleapis.com/projects/-/serviceAccounts/{SA['ops']}"],
        "deniedPermissions": ["bigquery.googleapis.com/tables.getData"]}}]}
    st, r = rest("POST", DENY_API, body, params={"policyId": DENY_ID})
    if st != 200:
        print(f"create deny policy: REFUSED HTTP {st}: {json.dumps(r.get('error', r))[:400]}")
        return
    print(f"deny policy {DENY_ID}: requested (a long-running operation)")
    _try("ops", f"SELECT COUNT(*) FROM `{P}.{CORE}.trips`", "count core.trips under the deny policy",
         expect_ok=False, wait=300)


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT user_email, COUNT(*) AS jobs, COUNTIF(error_result IS NOT NULL) AS refused,
          SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch25')
        GROUP BY 1 ORDER BY 1""")
    for r in rows:
        who = r.user_email.split("@")[0] + " (service account)" if r.user_email.startswith("nl-ch25") else "you"
        print(f"  {who:32s} {r.jobs:3} jobs, {r.refused:2} refused, billed {(r.billed or 0) / 2**20:.0f} MiB")


def cleanup():
    c = clients.bq()
    st, _ = rest("DELETE", f"{DENY_API}/{DENY_ID}")
    print(f"deny policy delete: HTTP {st}")
    for ds_id in (SHARE, CORE):
        c.delete_dataset(f"{P}.{ds_id}", delete_contents=True, not_found_ok=True)
    print(f"datasets {CORE}, {SHARE} deleted (tables, views, function, table IAM, access lists)")
    for team in TEAMS:
        # a concurrent change to the project's IAM policy (another lab, another person) makes this fail with an etag
        # clash, which once left a deleted account's binding behind: try again a few times
        for attempt in range(5):
            r = _gcloud("projects", "remove-iam-policy-binding", P, f"--member=serviceAccount:{SA[team]}",
                        "--role=roles/bigquery.jobUser", "--condition=None", "--format=none")
            if r.returncode == 0 or "not found" in r.stderr.lower() or "does not exist" in r.stderr.lower():
                break
            time.sleep(5 * (attempt + 1))
        r = _gcloud("iam", "service-accounts", "delete", SA[team], f"--project={P}", "--quiet")
        print(f"service account for {team}: {'deleted' if r.returncode == 0 else 'none to delete'}")
    print(f"datasets named nl_scratch_ch25*: {[d.dataset_id for d in c.list_datasets() if d.dataset_id.startswith('nl_scratch_ch25')]}")
    r = _gcloud("iam", "service-accounts", "list", f"--project={P}", "--format=value(email)")
    print(f"service accounts named nl-ch25: {[x for x in r.stdout.split() if x.startswith('nl-ch25')]}")
    r = _gcloud("projects", "get-iam-policy", P, "--format=json")
    print(f"project IAM bindings naming nl-ch25: {r.stdout.count('nl-ch25')}")
    st, body = rest("GET", DENY_API)
    names = [p["name"].split("/")[-1] for p in body.get("policies", [])] if st == 200 else f"HTTP {st}"
    print(f"deny policies on the project: {names}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

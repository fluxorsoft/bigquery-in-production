"""Live checks for chapter 25: replacing an authorised view with WRITER on the sharing dataset only, and an IAM deny
policy end to end (can the project owner grant itself Deny Admin on the project, and how long until the denied
account is refused?).

It reuses the chapter 25 lab (labs/ch25/access.py) for the datasets, the three accounts and the authorised view. Run
every step in one call with VERIFY_CLEANUP=1:
  bash labs/verify/run.sh ch25_access setup dataset_role authorised_view writer_replace deny_admin deny
Steps:
  writer_replace  the fares account gets WRITER on share only, then tries CREATE OR REPLACE on the authorised view
  deny_admin      grant yourself roles/iam.denyAdmin on the project (removed by cleanup)
  deny            the lab's deny policy (ops may not read table data); ops queries core.trips every 10 s until refused
  cleanup         the lab's cleanup (deny policy, datasets, accounts, grants) and the Deny Admin grant
Free: queries inside the free tier; IAM and deny policies cost nothing.
"""
import os
import subprocess
import sys
import time

from google.cloud import bigquery

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ch25"))
import access as lab  # noqa: E402  the chapter 25 lab

from northlight import clients, config  # noqa: E402
from northlight.clients import err, rest  # noqa: E402

P = config.PROJECT
setup, dataset_role, authorised_view = lab.setup, lab.dataset_role, lab.authorised_view


def _gcloud(*args):
    return subprocess.run([clients.GCLOUD, *args], capture_output=True, text=True)


def writer_replace():
    lab._access(lab.SHARE, add=bigquery.AccessEntry("WRITER", "userByEmail", lab.SA["fares"]))
    print("granted: fares gets WRITER on the dataset share (nothing on core)")
    sql = f"""CREATE OR REPLACE VIEW `{P}.{lab.SHARE}.trips_by_zone_hour` AS
        SELECT start_zone, TIMESTAMP_TRUNC(start_date, HOUR) AS hour, COUNT(*) AS trips, ANY_VALUE(rider_id) AS a_rider
        FROM `{P}.{lab.CORE}.trips` GROUP BY 1, 2"""
    t0 = time.time()
    while True:
        try:
            lab._as("fares").query(sql, job_config=bigquery.QueryJobConfig(labels={"lab": "verify-ch25"})).result()
            out, ok = "OK (the view was replaced)", True
        except Exception as e:      # noqa: BLE001
            out, ok = f"REFUSED {err(e)[:330]}", False
        # the WRITER grant itself takes a little while: retry while the refusal is about share, not about core
        if ok or lab.SHARE not in out or time.time() - t0 > 180:
            break
        time.sleep(10)
    print(f"  fares   CREATE OR REPLACE the authorised view (one column more: a rider id): {out}"
          f"{f' (after {time.time() - t0:.0f} s of retries)' if time.time() - t0 > 5 else ''}")
    t = clients.bq().get_table(f"{P}.{lab.SHARE}.trips_by_zone_hour")
    print(f"  the view's columns now: {[f.name for f in t.schema]}")
    lab._try("council", f"SELECT COUNT(*) FROM `{P}.{lab.SHARE}.trips_by_zone_hour`", "the view after the attempt")


def deny_admin():
    me = _gcloud("config", "get-value", "account").stdout.strip()
    r = _gcloud("projects", "add-iam-policy-binding", P, f"--member=user:{me}", "--role=roles/iam.denyAdmin",
                "--condition=None", "--format=none")
    print("granted yourself Deny Admin (roles/iam.denyAdmin) on the project" if r.returncode == 0
          else f"grant Deny Admin on the project: REFUSED {r.stderr.strip()[-300:]}")
    time.sleep(60)


def deny():
    body = {"displayName": "Chapter 25: ops may not read table data", "rules": [{"denyRule": {
        "deniedPrincipals": [f"principal://iam.googleapis.com/projects/-/serviceAccounts/{lab.SA['ops']}"],
        "deniedPermissions": ["bigquery.googleapis.com/tables.getData"]}}]}
    lab._try("ops", f"SELECT COUNT(*) FROM `{P}.{lab.CORE}.trips`", "count core.trips before the deny policy")
    for attempt in range(6):
        st, r = rest("POST", lab.DENY_API, body, params={"policyId": lab.DENY_ID})
        if st == 200 or "denypolicies.create" not in str(r):
            break
        time.sleep(30)           # the Deny Admin grant may still be on its way
    t0 = time.time()
    if st != 200:
        print(f"create deny policy: REFUSED HTTP {st}: {str(r.get('error', r))[:400]}")
        return
    print(f"deny policy {lab.DENY_ID}: accepted at {time.strftime('%H:%M:%S', time.gmtime(t0))} UTC (a long-running operation)")
    while time.time() - t0 < 900:
        try:
            rows = list(lab._as("ops").query(f"SELECT COUNT(*) FROM `{P}.{lab.CORE}.trips`",
                                             job_config=bigquery.QueryJobConfig(labels={"lab": "verify-ch25"})).result())
            last = f"OK {tuple(rows[0].values())}"
        except Exception as e:      # noqa: BLE001
            print(f"  ops     count core.trips: REFUSED {err(e)[:330]}")
            print(f"  refused {time.time() - t0:.0f} s after the deny policy was accepted")
            break
        time.sleep(10)
    else:
        print(f"  ops still reads core.trips 900 s after the deny policy was accepted: {last}")
    lab._try("council", f"SELECT start_zone, SUM(trips) FROM `{P}.{lab.SHARE}.trips_by_zone_hour` GROUP BY 1 ORDER BY 2 DESC LIMIT 1",
             "the authorised view (not denied)")


def cleanup():
    lab.cleanup()
    me = _gcloud("config", "get-value", "account").stdout.strip()
    r = _gcloud("projects", "remove-iam-policy-binding", P, f"--member=user:{me}", "--role=roles/iam.denyAdmin",
                "--condition=None", "--format=none")
    print("Deny Admin removed from you" if r.returncode == 0 else "Deny Admin: none to remove")
    r = _gcloud("projects", "get-iam-policy", P, "--flatten=bindings[]",
                "--filter=bindings.role:roles/iam.denyAdmin", "--format=value(bindings.role)")
    print(f"listing: Deny Admin bindings on the project: {len(r.stdout.split())}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

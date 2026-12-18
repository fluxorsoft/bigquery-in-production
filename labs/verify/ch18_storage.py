"""Live checks for chapter 18 (and chapter 19, section 19.6): what tables.get returns, and the region-level
TABLE_STORAGE view once the owner holds BigQuery Metadata Viewer on the project.

Steps (python labs/verify/ch18_storage.py <step>):
  keys    the raw tables.get JSON of northlight.trips: every key, and whether any fail-safe field is there
  grant   grant the signed-in user roles/bigquery.metadataViewer on the project (kept until the day-1 re-check)
  read    TABLE_STORAGE as the signed-in user: Northlight's tables, with fail-safe bytes
  models  the chapter 18 lab's step 2 (labs/ch18/storage.py billing_models), fail-safe column from TABLE_STORAGE
  revoke  remove that grant again (run after the day-1 re-check)
Free: tables.get is free, each query bills the 10 MiB minimum inside the free tier.
Day 0 (2026-12-18): bash labs/verify/run.sh ch18_storage keys grant read 2>&1 | tee labs/verify/ch18_storage_day0.out.txt
Day 1 (2026-12-19): bash labs/verify/run.sh ch18_storage read models revoke 2>&1 | tee labs/verify/ch18_storage_day1.out.txt
"""
import json
import os
import subprocess
import sys
import time

from northlight import clients, config
from northlight.clients import err, rest, run, size

P = config.PROJECT
BQ = f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}"
ROLE = "roles/bigquery.metadataViewer"


def _me():
    return subprocess.run([clients.GCLOUD, "config", "get-value", "account"], capture_output=True,
                          text=True).stdout.strip()


def keys():
    st, body = rest("GET", f"{BQ}/datasets/{config.CORE}/tables/trips")
    print(f"tables.get northlight.trips: HTTP {st}")
    print("top-level keys:", ", ".join(sorted(body)))
    num = {k: body[k] for k in sorted(body) if k.startswith("num")}
    print("num* fields:")
    for k, v in num.items():
        print(f"  {k} = {v}")
    fs = [k for k in json.dumps(body).split('"') if "fail" in k.lower()]
    print(f"any key with 'fail' in its name: {sorted(set(fs)) or 'none'}")


def grant():
    me = _me()
    r = subprocess.run([clients.GCLOUD, "projects", "add-iam-policy-binding", P, f"--member=user:{me}",
                        f"--role={ROLE}", "--condition=None", "--format=none"], capture_output=True, text=True)
    print(f"granted {ROLE} on the project to the signed-in owner" if r.returncode == 0
          else f"grant: {r.stderr.strip()[-200:]}")
    print(time.strftime("granted at %Y-%m-%d %H:%M:%S UTC", time.gmtime()))


def read():
    c = clients.bq()
    _, rows = run(c, """SELECT option_name, option_value FROM `region-eu`.INFORMATION_SCHEMA.PROJECT_OPTIONS
        WHERE option_name LIKE '%storage%'""")
    print(f"project options about storage: {[(r.option_name, r.option_value) for r in rows] or 'none set'}")
    q = """SELECT table_schema, table_name, total_logical_bytes AS logical, total_physical_bytes AS physical,
               time_travel_physical_bytes AS tt, fail_safe_physical_bytes AS fs, storage_last_modified_time AS modified
           FROM `region-eu`.INFORMATION_SCHEMA.TABLE_STORAGE
           WHERE table_schema IN ('northlight', 'northlight_landing') AND NOT deleted
           ORDER BY table_schema, table_name"""
    for attempt in range(10):
        try:
            job, rows = run(c, q, label="TABLE_STORAGE as the owner")
            break
        except Exception as e:      # noqa: BLE001
            print(f"  attempt {attempt + 1}: {err(e)[:220]}")
            time.sleep(30)
    else:
        return
    print(f"{len(rows)} Northlight tables in TABLE_STORAGE")
    print(f"  {'table':40s} {'logical':>10s} {'physical':>10s} {'time travel':>11s} {'fail-safe':>10s}")
    for r in rows:
        print(f"  {r.table_schema + '.' + r.table_name:40s} {size(r.logical):>10s} {size(r.physical):>10s}"
              f" {size(r.tt):>11s} {size(r.fs):>10s}")


def models():
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ch18"))
    import storage
    storage.billing_models()


def revoke():
    me = _me()
    r = subprocess.run([clients.GCLOUD, "projects", "remove-iam-policy-binding", P, f"--member=user:{me}",
                        f"--role={ROLE}", "--condition=None", "--format=none"], capture_output=True, text=True)
    print(f"removed {ROLE} from the signed-in owner" if r.returncode == 0 else f"revoke: {r.stderr.strip()[-200:]}")
    r = subprocess.run([clients.GCLOUD, "projects", "get-iam-policy", P, "--format=json"], capture_output=True,
                       text=True)
    left = [b for b in json.loads(r.stdout)["bindings"] if b["role"] == ROLE and f"user:{me}" in b["members"]]
    print("listing: the owner holds Metadata Viewer on the project:", "yes" if left else "no")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

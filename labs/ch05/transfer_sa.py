"""Chapter 5, the Data Transfer Service run for real: the weather files loaded by a Cloud Storage transfer that
runs as its own service account (python transfer_sa.py <step>).

The first chapter 5 run showed that a transfer config made from code with a person's token alone is refused (it
needs an OAuth consent in a browser, or a service account). This lab gives the transfer a service account with the
least it needs: BigQuery Job User on the project, WRITER on one scratch dataset, Object Viewer on the raw bucket.
Everything it makes is deleted at the end, also after a failure (run_transfer.sh calls `teardown`).
"""
import datetime as dt
import json
import os
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery
from google.cloud import bigquery_datatransfer_v1 as dts
from google.protobuf import struct_pb2, timestamp_pb2

from northlight import clients, config
from northlight.clients import err, rest, run

P = config.PROJECT
DS = "nl_scratch_ch05"
SA_NAME = "nl-ch05-dts"
SA = f"{SA_NAME}@{P}.iam.gserviceaccount.com"
CRM = f"https://cloudresourcemanager.googleapis.com/v1/projects/{P}"
PARENT = f"projects/{P}/locations/eu"
GS = f"gs://{config.BUCKET}/northlight"
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch05-dts-{os.environ.get('BQP_LAB_START', '0')}.json")


def _save(**kv):
    d = json.load(open(STATE)) if os.path.exists(STATE) else {}
    d.update(kv)
    json.dump(d, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _tc():
    return dts.DataTransferServiceClient(credentials=clients.creds())


def _policy():
    return rest("POST", f"{CRM}:getIamPolicy", {"options": {"requestedPolicyVersion": 3}})[1]


def setup():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    c.create_dataset(ds, exists_ok=True)
    c.create_table(bigquery.Table(f"{P}.{DS}.weather_dts", schema=[
        bigquery.SchemaField("ts", "TIMESTAMP"), bigquery.SchemaField("temp_c", "FLOAT64"),
        bigquery.SchemaField("rain_mm", "FLOAT64"), bigquery.SchemaField("wind_kmh", "FLOAT64"),
        bigquery.SchemaField("condition", "STRING")]), exists_ok=True)
    print(f"scratch dataset {DS} (EU) with an empty table weather_dts")

    st, body = rest("POST", f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts",
                    {"accountId": SA_NAME, "serviceAccount": {"displayName": "Northlight chapter 5 transfer"}})
    if st not in (200, 409):
        print(f"create service account {SA_NAME}: REFUSED HTTP {st} {json.dumps(body)[:300]}")
        sys.exit(1)
    print(f"service account {SA_NAME} created")
    time.sleep(5)
    for attempt in range(8):
        pol = _policy()
        pol.setdefault("bindings", []).append({"role": "roles/bigquery.jobUser", "members": [f"serviceAccount:{SA}"]})
        st, body = rest("POST", f"{CRM}:setIamPolicy", {"policy": pol})
        if st == 200:
            break
        print(f"  project grant, try {attempt + 1}: HTTP {st} {json.dumps(body)[:200]}")
        time.sleep(10)
    if st != 200:
        sys.exit(1)
    print("  roles/bigquery.jobUser on the project (to run its load jobs)")
    d = c.get_dataset(f"{P}.{DS}")
    d.access_entries = list(d.access_entries) + [bigquery.AccessEntry("WRITER", "userByEmail", SA)]
    c.update_dataset(d, ["access_entries"])
    print(f"  WRITER on dataset {DS} only")
    b = clients.gcs().bucket(config.BUCKET)
    for attempt in range(10):
        try:
            pol = b.get_iam_policy(requested_policy_version=3)
            pol.bindings.append({"role": "roles/storage.objectViewer", "members": {f"serviceAccount:{SA}"}})
            b.set_iam_policy(pol)
            break
        except exceptions.GoogleAPICallError as e:
            print(f"  bucket grant, try {attempt + 1}: {err(e)[:160]}")
            time.sleep(10)
    print(f"  roles/storage.objectViewer on gs://{config.BUCKET} (read only)")


def _create(tc, path):
    params = struct_pb2.Struct()
    params.update({"data_path_template": path, "destination_table_name_template": "weather_dts",
                   "file_format": "CSV", "skip_leading_rows": "1", "write_disposition": "APPEND",
                   "max_bad_records": "0"})
    cfg = dts.TransferConfig(destination_dataset_id=DS, display_name="nl-ch05-weather",
                             data_source_id="google_cloud_storage", params=params,
                             schedule_options=dts.ScheduleOptions(disable_auto_scheduling=True))
    for attempt in range(8):      # the new account's grants take a little while to be seen everywhere
        try:
            made = tc.create_transfer_config(request=dts.CreateTransferConfigRequest(
                parent=PARENT, transfer_config=cfg, service_account_name=SA))
            print(f"transfer config created as {SA_NAME}: data source {made.data_source_id}, auto scheduling off,"
                  f" location {made.name.split('/')[3]}, data_path_template {path}")
            return made
        except exceptions.GoogleAPICallError as e:
            print(f"create transfer config as {SA_NAME}, try {attempt + 1}: REFUSED {err(e)[:300]}")
            time.sleep(20)
    sys.exit(1)


def transfer():
    tc = _tc()
    made = _create(tc, f"{GS}/weather/*.csv")
    print(f"  owner info shows the account it runs as: {made.owner_info.email or '(not shown)'}")
    print("  (the files sit one folder deeper, in weather/dt=YYYY-MM-DD/weather.csv)")
    _run_once(tc, made.name, 1)
    params = struct_pb2.Struct()
    params.update(dict(made.params) | {"data_path_template": f"{GS}/weather/*"})
    made.params = params
    try:
        tc.update_transfer_config(request={"transfer_config": made, "update_mask": {"paths": ["params"]},
                                           "service_account_name": SA})
        print("transfer config updated")
    except exceptions.GoogleAPICallError as e:
        print(f"change the path of the existing config: REFUSED {err(e)[:200].replace(chr(10), ' ')}")
    tc.delete_transfer_config(name=made.name)
    print("  so each path below is a new config (the old one deleted)")
    made = _create(tc, f"{GS}/weather/*")
    _run_once(tc, made.name, 2)
    tc.delete_transfer_config(name=made.name)
    made = _create(tc, f"{GS}/weather/dt=*/weather.csv")
    _run_once(tc, made.name, 3)
    print("the same config again, nothing new in the bucket:")
    _run_once(tc, made.name, 4)
    tc.delete_transfer_config(name=made.name)
    print("the nightly pattern: a runtime parameter in the path picks one night's file by the run's date")
    made = _create(tc, f"{GS}/weather/" + 'dt={run_time|"%Y-%m-%d"}/weather.csv')
    _run_once(tc, made.name, 5, when=dt.datetime(2026, 12, 14, 6, 0, tzinfo=dt.timezone.utc))


def _run_once(tc, name, n, when=None):
    now = timestamp_pb2.Timestamp()
    now.FromDatetime(when or dt.datetime.now(dt.timezone.utc))
    t0 = time.time()
    resp = tc.start_manual_transfer_runs(request={"parent": name, "requested_run_time": now})
    r = resp.runs[0]
    print(f"manual run {n} requested at {time.strftime('%H:%M:%S', time.gmtime())} UTC"
          + (f" with run time {when:%Y-%m-%d %H:%M} UTC" if when else ""))
    while True:
        r = tc.get_transfer_run(name=r.name)
        if r.state.name in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(5)
    took = time.time() - t0
    print(f"  run {n}: {r.state.name} after {took:.0f} s (run state as the API reports it)")
    if r.error_status and r.error_status.message:
        print(f"  error: {r.error_status.message[:400]}")
    for m in tc.list_transfer_logs(parent=r.name):
        print(f"  log {m.severity.name}: {m.message_text[:220]}")
    c = clients.bq()
    t = c.get_table(f"{P}.{DS}.weather_dts")
    print(f"  weather_dts now holds {t.num_rows:,} rows")


def check():
    c = clients.bq()
    _, rows = run(c, f"""SELECT COUNT(*) AS n, COUNT(DISTINCT ts) AS hours, MIN(ts) AS first, MAX(ts) AS last
        FROM `{P}.{DS}.weather_dts`""", "check")
    r = rows[0]
    _, rows2 = run(c, f"SELECT COUNT(*) AS n FROM `{P}.{config.LANDING}.weather`")
    print(f"transfer loaded {r.n:,} rows, {r.hours:,} distinct hours, {r.first} to {r.last};"
          f" the load job of chapter 5 put {rows2[0].n:,} rows in northlight_landing.weather")
    # the load jobs the transfer ran, as the service account
    _, rows = run(c, """SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
          AND user_email LIKE 'nl-ch05-dts@%' GROUP BY job_type""")
    for x in rows:
        print(f"  jobs run as {SA_NAME}: {x.job_type} {x.jobs}, bytes billed {x.billed or 0}")


def teardown():
    d = _load()
    tc = _tc()
    for cfg in tc.list_transfer_configs(parent=PARENT):
        if cfg.display_name == "nl-ch05-weather":
            tc.delete_transfer_config(name=cfg.name)
            print("transfer config nl-ch05-weather deleted")
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"scratch dataset {DS} deleted")
    b = clients.gcs().bucket(config.BUCKET)
    for attempt in range(10):
        try:
            pol = b.get_iam_policy(requested_policy_version=3)
            for bnd in pol.bindings:
                bnd["members"] = {m for m in bnd["members"] if SA not in m}
            pol.bindings = [x for x in pol.bindings if x["members"]]
            b.set_iam_policy(pol)
            print("bucket grant removed")
            break
        except exceptions.GoogleAPICallError as e:
            print(f"  bucket grant removal, try {attempt + 1}: {err(e)[:160]}")
            time.sleep(5)
    for attempt in range(8):
        pol = _policy()
        if not any(f"serviceAccount:{SA}" in x.get("members", []) for x in pol.get("bindings", [])):
            break
        for x in pol["bindings"]:
            if f"serviceAccount:{SA}" in x.get("members", []):
                x["members"].remove(f"serviceAccount:{SA}")
        pol["bindings"] = [x for x in pol["bindings"] if x["members"]]
        st, _ = rest("POST", f"{CRM}:setIamPolicy", {"policy": pol})
        print(f"project grant removed: HTTP {st}")
        if st == 200:
            break
        time.sleep(5)
    st, _ = rest("DELETE", f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts/{SA}")
    if st == 200:
        print(f"service account {SA_NAME} deleted")
    if os.path.exists(STATE):
        os.remove(STATE)


def listing():
    tc = _tc()
    print(f"transfer configs in eu named nl-ch05*: "
          f"{[x.display_name for x in tc.list_transfer_configs(parent=PARENT) if x.display_name.startswith('nl-ch05')]}")
    c = clients.bq()
    print(f"datasets named nl_scratch_ch05*: {[x.dataset_id for x in c.list_datasets() if x.dataset_id.startswith('nl_scratch_ch05')]}")
    st, body = rest("GET", f"https://iam.googleapis.com/v1/projects/{P}/serviceAccounts")
    print(f"service accounts named nl-ch05*: {[x['email'].split('@')[0] for x in body.get('accounts', []) if x['email'].startswith('nl-ch05')]}")
    pol = _policy()
    print(f"project IAM members containing nl-ch05: {[m for x in pol.get('bindings', []) for m in x['members'] if 'nl-ch05' in m]}")
    bp = clients.gcs().bucket(config.BUCKET).get_iam_policy(requested_policy_version=3)
    print(f"raw bucket IAM members containing nl-ch05: {[m for x in bp.bindings for m in x['members'] if 'nl-ch05' in m]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

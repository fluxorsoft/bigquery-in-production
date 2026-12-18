"""Chapter 20, ELT with Dataform and dbt side by side: the steps run.sh calls one by one (python elt.py <step>).

The same staging and marts (elt/dataform and elt/dbt) built twice: Dataform in a repository in europe-west4 running
as its own service account, dbt Core from a local virtual environment (.venv-dbt) with your gcloud token. Then a
parity check, an incremental run of both, and what each records. Chapter 21 imports the Dataform helpers.
Deleted at the end: the Dataform repository, the service account and its grants, the scratch datasets.
"""
import base64
import glob
import json
import os
import subprocess
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run, size

P = config.PROJECT
NUMBER = os.environ.get("BQP_PROJECT_NUMBER", "")
REPO_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DF_DIR = os.path.join(REPO_DIR, "elt", "dataform")
DBT_DIR = os.path.join(REPO_DIR, "elt", "dbt")
DF_DS, DF_ASSERT_DS, DBT_DS = "nl_scratch_ch20_dataform", "nl_scratch_ch20_dataform_assertions", "nl_scratch_ch20_dbt"
DF = "https://dataform.googleapis.com/v1"
LOC = f"projects/{P}/locations/{config.REGION}"
REPO_ID = os.environ.get("BQP_DF_REPO", "nl-ch20-repo")
REPO = f"{LOC}/repositories/{REPO_ID}"
WS = f"{REPO}/workspaces/dev"   # "main" is refused: it must differ from the default branch name
SA_ID = os.environ.get("BQP_DF_SA", "nl-ch20-dataform")
SA = f"{SA_ID}@{P}.iam.gserviceaccount.com"
DF_AGENT = f"service-{NUMBER}@gcp-sa-dataform.iam.gserviceaccount.com"
TABLES = ["stg_docks", "trips_per_zone_hour", "bike_utilisation", "dock_balance"]
TMP = os.environ.get("TEMP", "/tmp")
STATE = os.path.join(TMP, f"nl-ch20-{os.environ.get('BQP_LAB_START', '0')}.json")


def _gcloud(*args):
    return subprocess.run([clients.GCLOUD, *args], capture_output=True, text=True)


def _save(key, value):
    data = json.load(open(STATE)) if os.path.exists(STATE) else {}
    data[key] = value
    json.dump(data, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _dataset(ds_id):
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{ds_id}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    c.create_dataset(ds, exists_ok=True)


def _acl(ds_id, role, add=True):
    """Add (or remove) the runner account on a dataset's access list."""
    c = clients.bq()
    for attempt in range(5):
        ds = c.get_dataset(f"{P}.{ds_id}")
        entries = [e for e in ds.access_entries if e.entity_id != SA]
        if add:
            entries.append(bigquery.AccessEntry(role, "userByEmail", SA))
        ds.access_entries = entries
        try:
            c.update_dataset(ds, ["access_entries"])
            return True
        except Exception as e:      # noqa: BLE001 someone else changed the dataset: read it again
            print(f"  access list of {ds_id}: {err(e)[:120]}; trying again")
            time.sleep(3)
    return False


# ---------------------------------------------------------------- Dataform helpers (chapter 21 imports these)

def runner_account(datasets_rw=(DF_DS, DF_ASSERT_DS), datasets_ro=(config.CORE, config.LANDING)):
    """The account Dataform runs as: Job User on the project, WRITER on its own datasets, READER on the sources,
    and Token Creator on it for the Dataform service agent (strict act-as)."""
    r = _gcloud("iam", "service-accounts", "create", SA_ID, f"--project={P}",
                "--display-name=Dataform runner for Northlight (deleted by the lab)")
    print(f"service account {SA_ID}: {'created' if r.returncode == 0 else r.stderr.strip().splitlines()[-1][:120]}")
    time.sleep(10)
    for attempt in range(6):
        r = _gcloud("projects", "add-iam-policy-binding", P, f"--member=serviceAccount:{SA}",
                    "--role=roles/bigquery.jobUser", "--condition=None", "--format=none")
        if r.returncode == 0:
            break
        time.sleep(10)
    print(f"  BigQuery Job User on the project: {'granted' if r.returncode == 0 else r.stderr.strip()[-150:]}")
    for ds in datasets_rw:
        _dataset(ds)
        print(f"  WRITER on {ds}: {'granted' if _acl(ds, 'WRITER') else 'FAILED'}")
    for ds in datasets_ro:
        print(f"  READER on {ds}: {'granted' if _acl(ds, 'READER') else 'FAILED'}")
    # The Dataform service agent exists once the API has been used in the project; it must mint tokens for the runner
    for attempt in range(6):
        r = _gcloud("iam", "service-accounts", "add-iam-policy-binding", SA, f"--project={P}",
                    f"--member=serviceAccount:{DF_AGENT}", "--role=roles/iam.serviceAccountTokenCreator", "--format=none")
        if r.returncode == 0:
            break
        time.sleep(10)
    print(f"  Token Creator on the runner for the Dataform service agent: {'granted' if r.returncode == 0 else r.stderr.strip()[-150:]}")


def repository():
    st, d = rest("POST", f"{DF}/{LOC}/repositories", {"labels": dict(config.LABELS)}, params={"repositoryId": REPO_ID})
    print(f"repository {REPO_ID} in {config.REGION} (no git remote): HTTP {st}"
          f"{'' if st == 200 else ' ' + json.dumps(d)[:200]}")
    if st != 200 and st != 409:
        sys.exit(1)
    st, d = rest("POST", f"{DF}/{REPO}/workspaces", {}, params={"workspaceId": "dev"})
    print(f"workspace dev: HTTP {st}{'' if st == 200 else ' ' + json.dumps(d)[:200]}")
    if st != 200 and st != 409:
        sys.exit(1)
    n = 0
    for path in sorted(glob.glob(os.path.join(DF_DIR, "**", "*"), recursive=True)):
        if os.path.isdir(path):
            continue
        rel = os.path.relpath(path, DF_DIR).replace("\\", "/")
        data = open(path, "rb").read()
        st, d = rest("POST", f"{DF}/{WS}:writeFile", {"path": rel, "contents": base64.b64encode(data).decode()})
        n += 1
        if st != 200:
            print(f"  writeFile {rel}: HTTP {st} {json.dumps(d)[:200]}")
    print(f"  {n} files from elt/dataform written to the workspace")
    st, d = rest("POST", f"{DF}/{WS}:installNpmPackages", {})
    print(f"  installNpmPackages: HTTP {st}")


def compile_(until_day):
    body = {"workspace": WS, "codeCompilationConfig": {"defaultDatabase": P, "defaultSchema": DF_DS,
                                                       "assertionSchema": DF_ASSERT_DS, "vars": {"until_day": until_day}}}
    st, d = rest("POST", f"{DF}/{REPO}/compilationResults", body)
    if st != 200:
        print(f"compile: HTTP {st} {json.dumps(d)[:400]}")
        sys.exit(1)
    errs = d.get("compilationErrors", [])
    print(f"compiled with until_day={until_day}: core version {d.get('dataformCoreVersion')}, {len(errs)} errors")
    for e in errs:
        print(f"  {e.get('path')}: {e.get('message')}")
    st, a = rest("GET", f"{DF}/{d['name']}:query")
    kinds = {}
    for x in a.get("compilationResultActions", []):
        kind = next(k for k in ("relation", "operations", "assertion", "declaration") if k in x)
        if kind == "relation":
            kind = x["relation"].get("relationType", "TABLE").lower()
        kinds.setdefault(kind, []).append(x["target"]["name"])
    for k, v in sorted(kinds.items()):
        print(f"  {k}: {', '.join(sorted(v))}")
    return d["name"]


def invoke(compilation, full_refresh=False, label="run"):
    body = {"compilationResult": compilation,
            "invocationConfig": {"serviceAccount": SA, "fullyRefreshIncrementalTablesEnabled": full_refresh}}
    t0 = time.time()
    for attempt in range(8):
        st, d = rest("POST", f"{DF}/{REPO}/workflowInvocations", body)
        if st == 200:
            break
        print(f"  invoke: HTTP {st} {json.dumps(d.get('error', d))[:200]}; trying again in 30 s")
        time.sleep(30)
    else:
        sys.exit(1)
    name = d["name"]
    while True:
        time.sleep(5)
        st, d = rest("GET", f"{DF}/{name}")
        if d.get("state") not in ("RUNNING", "STATE_UNSPECIFIED", None):
            break
    print(f"Dataform {label}: {d.get('state')} in {time.time() - t0:.0f} s (invocation, as {SA_ID})")
    st, a = rest("GET", f"{DF}/{name}:query")
    for x in a.get("workflowInvocationActions", []):
        ti = x.get("invocationTiming", {})
        print(f"  {x['state']:9s} {x['target']['schema'].replace(P, 'your-project-id')}.{x['target']['name']}"
              f"{'  ' + x.get('failureReason', '')[:160] if x.get('failureReason') else ''}")
    return d.get("state"), name


def delete_repository():
    st, _ = rest("DELETE", f"{DF}/{WS}")
    st2, _ = rest("DELETE", f"{DF}/{REPO}", params={"force": "true"})
    print(f"Dataform workspace deleted (HTTP {st}), repository {REPO_ID} deleted (HTTP {st2})")


def remove_runner(datasets=(config.CORE, config.LANDING)):
    for ds in datasets:
        try:
            _acl(ds, None, add=False)
        except Exception as e:      # noqa: BLE001
            print(f"  {ds}: {err(e)[:120]}")
    _gcloud("projects", "remove-iam-policy-binding", P, f"--member=serviceAccount:{SA}",
            "--role=roles/bigquery.jobUser", "--condition=None", "--format=none")
    r = _gcloud("iam", "service-accounts", "delete", SA, f"--project={P}", "--quiet")
    print(f"runner {SA_ID}: READER on the sources removed, Job User removed, account"
          f" {'deleted' if r.returncode == 0 else 'not found'}")


# ---------------------------------------------------------------- the chapter 20 steps

def setup():
    runner_account()
    _dataset(DBT_DS)
    print(f"dataset {DBT_DS} for dbt (dbt runs as you)")
    repository()
    print("waiting 120 s: the Token Creator grant takes a minute or two to apply (spike)")
    time.sleep(120)


def dataform_build():
    comp = compile_("2026-12-13")
    _save("first_compile", comp)
    state, _ = invoke(comp, full_refresh=True, label="first run (full refresh, up to 2026-12-13)")
    _save("df_first_state", state)


def _dbt(*args):
    py = os.path.join(REPO_DIR, ".venv-dbt", "Scripts", "dbt.exe")
    if not os.path.exists(py):
        py = os.path.join(REPO_DIR, ".venv-dbt", "bin", "dbt")
    env = dict(os.environ, BQP_DBT_TOKEN=clients.creds().token, DBT_SEND_ANONYMOUS_USAGE_STATS="false")
    cmd = [py, "--no-use-colors", *args, "--project-dir", DBT_DIR, "--profiles-dir", DBT_DIR,
           "--target-path", os.path.join(TMP, "nl-ch20-dbt-target"), "--log-path", os.path.join(TMP, "nl-ch20-dbt-logs")]
    t0 = time.time()
    r = subprocess.run(cmd, capture_output=True, text=True, env=env)
    return r, time.time() - t0


def _dbt_print(r):
    for line in r.stdout.splitlines():
        line = line.split(" ", 1)[1] if line[:2].isdigit() and ":" in line[:9] else line
        if any(k in line for k in ("OK created", "OK ", "PASS", "WARN", "FAIL", "ERROR", "Done.", "Finished running",
                                   "Completed", "Running with dbt", "Registered adapter")):
            print(f"  {line.strip()[:170]}")


def dbt_build():
    py = os.path.join(REPO_DIR, ".venv-dbt", "Scripts", "dbt.exe")
    if not os.path.exists(py):
        py = os.path.join(REPO_DIR, ".venv-dbt", "bin", "dbt")
    v = subprocess.run([py, "--version"], capture_output=True, text=True)
    print("dbt --version: " + "; ".join(x.strip(" -") for x in (v.stdout + v.stderr).splitlines()
                                       if "installed" in x or "bigquery:" in x))
    r, el = _dbt("build", "--full-refresh", "--vars", "{until_day: '2026-12-13'}")
    print(f"dbt build --full-refresh (up to 2026-12-13): exit {r.returncode} in {el:.0f} s (as you, with your gcloud token)")
    _dbt_print(r)


def parity(label="after the first runs"):
    """Every table in both datasets: rows and a fingerprint of every row."""
    c = clients.bq()
    same = 0
    for t in TABLES:
        out = []
        for ds in (DF_DS, DBT_DS):
            _, rows = run(c, f"""SELECT COUNT(*) AS n, BIT_XOR(FARM_FINGERPRINT(TO_JSON_STRING(t))) AS fp
                FROM `{P}.{ds}.{t}` AS t""")
            out.append((rows[0].n, rows[0].fp))
        ok = out[0] == out[1]
        same += ok
        print(f"  {t:20s} Dataform {out[0][0]:7,} rows  dbt {out[1][0]:7,} rows  fingerprints {'EQUAL' if ok else 'DIFFERENT'}")
    print(f"parity {label}: {same} of {len(TABLES)} tables identical, row for row")


def parity_again():
    parity("after the incremental runs")


def incremental():
    """One more day (2026-12-14): both tools add only the new hours to trips_per_zone_hour."""
    c = clients.bq()
    since = time.time()
    comp = compile_("2026-12-14")
    invoke(comp, label="incremental run (up to 2026-12-14)")
    t_df = time.time()
    r, el = _dbt("build", "--vars", "{until_day: '2026-12-14'}")
    print(f"dbt build (up to 2026-12-14): exit {r.returncode} in {el:.0f} s")
    _dbt_print(r)
    time.sleep(5)
    _, rows = run(c, f"""SELECT IF(user_email LIKE '{SA_ID}@%', 'Dataform', 'dbt') AS tool, statement_type,
          total_bytes_processed AS processed, total_bytes_billed AS billed, total_slot_ms AS slot_ms
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= TIMESTAMP_SECONDS({int(since)}) AND job_type = 'QUERY'
          AND destination_table.table_id = 'trips_per_zone_hour'
          AND statement_type IN ('MERGE', 'INSERT', 'CREATE_TABLE_AS_SELECT')
        ORDER BY creation_time""")
    for r_ in rows:
        print(f"  {r_.tool:8s} {r_.statement_type:24s} into trips_per_zone_hour: processed {size(r_.processed)},"
              f" billed {size(r_.billed)}, {r_.slot_ms / 1000:.1f} slot-s")
    _, rows = run(c, f"""SELECT 'Dataform' AS tool, COUNT(*) AS n, MAX(hour) AS last FROM `{P}.{DF_DS}.trips_per_zone_hour`
        UNION ALL SELECT 'dbt', COUNT(*), MAX(hour) FROM `{P}.{DBT_DS}.trips_per_zone_hour`""")
    for r_ in rows:
        print(f"  {r_.tool:8s} trips_per_zone_hour now {r_.n:,} rows up to {r_.last:%Y-%m-%d %H:%M}")


def what_each_records():
    """Descriptions in BigQuery, Dataform's assertion views, the failing rule."""
    c = clients.bq()
    for ds in (DF_DS, DBT_DS):
        t = c.get_table(f"{P}.{ds}.trips_per_zone_hour")
        print(f"{ds}.trips_per_zone_hour: description {t.description!r}; partitioning {t.time_partitioning.type_}"
              f" on {t.time_partitioning.field or 'the expression'}; clustering {t.clustering_fields}; labels {t.labels}")
    names = sorted(t.table_id for t in c.list_tables(f"{P}.{DF_ASSERT_DS}"))
    print(f"Dataform keeps each assertion as a view in {DF_ASSERT_DS} ({len(names)}): {', '.join(names)}")
    _, rows = run(c, f"SELECT COUNT(*) AS n FROM `{P}.{DF_ASSERT_DS}.every_trip_priced`")
    print(f"  the failing rule's view returns {rows[0].n:,} rows: members' classic bike trips under 30 minutes cost 0")
    print("dbt keeps no test objects in BigQuery here (store_failures: false); its results are in target/run_results.json")
    rr = os.path.join(TMP, "nl-ch20-dbt-target", "run_results.json")
    if os.path.exists(rr):
        res = json.load(open(rr))["results"]
        by = {}
        for x in res:
            by[x["status"]] = by.get(x["status"], 0) + 1
        print(f"  last dbt run: {len(res)} nodes, {by}")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT IF(user_email LIKE '{SA_ID}@%', 'Dataform (runner account)', 'dbt and the lab (you)') AS who,
          COUNT(*) AS jobs, COUNTIF(error_result IS NOT NULL) AS failed, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= TIMESTAMP_SECONDS({since}) AND job_type = 'QUERY'
          AND (user_email LIKE '{SA_ID}@%' OR EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch20')
               OR REGEXP_CONTAINS(query, r'{DBT_DS}'))
        GROUP BY 1 ORDER BY 1""")
    tb = 0
    _, fails = run(c, f"""SELECT statement_type, error_result.reason AS reason, COUNT(*) AS n,
          ANY_VALUE(SUBSTR(error_result.message, 1, 110)) AS example
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= TIMESTAMP_SECONDS({since}) AND user_email LIKE '{SA_ID}@%' AND error_result IS NOT NULL
        GROUP BY 1, 2 ORDER BY 3 DESC""")
    for r in rows:
        tb += r.billed or 0
        print(f"  {r.who:28s} {r.jobs:3} jobs ({r.failed} failed), billed {size(r.billed or 0)}, slot time {(r.slot_ms or 0) / 1000:,.0f} s")
    for f in fails:
        print(f"    Dataform's failed jobs: {f.n} x {f.statement_type} {f.reason}: {f.example}")
    print(f"  total billed {size(tb)}: USD {tb / 2**40 * 6.25:.4f} at list price, 0 inside the free 1 TiB;"
          " Dataform itself is free (it bills only the BigQuery jobs it runs)")


def cleanup():
    delete_repository()
    remove_runner()
    c = clients.bq()
    for ds in (DF_DS, DF_ASSERT_DS, DBT_DS):
        c.delete_dataset(f"{P}.{ds}", delete_contents=True, not_found_ok=True)
    print(f"datasets {DF_DS}, {DF_ASSERT_DS}, {DBT_DS} deleted")
    st, d = rest("GET", f"{DF}/{LOC}/repositories")
    print(f"Dataform repositories in {config.REGION}: {[x['name'].split('/')[-1] for x in d.get('repositories', [])]}")
    print(f"datasets named nl_scratch_ch20*: {[x.dataset_id for x in c.list_datasets() if x.dataset_id.startswith('nl_scratch_ch20')]}")
    r = _gcloud("iam", "service-accounts", "list", f"--project={P}", "--format=value(email)")
    print(f"service accounts named {SA_ID}: {[x for x in r.stdout.split() if x.startswith(SA_ID)]}")
    r = _gcloud("projects", "get-iam-policy", P, "--format=json")
    print(f"project IAM bindings naming {SA_ID}: {r.stdout.count(SA_ID)}")
    for ds in (config.CORE, config.LANDING):
        print(f"{ds} access entries naming {SA_ID}: {sum(1 for e in c.get_dataset(f'{P}.{ds}').access_entries if SA_ID in str(e.entity_id))}")
    if os.path.exists(STATE):
        os.remove(STATE)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

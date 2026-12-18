"""Chapter 21, scheduling and orchestration: the steps run.sh calls one by one (python orchestrate.py <step>).

One runner account, three ways to run Northlight's nightly work: a scheduled query (BigQuery Data Transfer Service),
a Dataform release and workflow configuration, and Workflows started by Cloud Scheduler (Dataform, then the morning
rebalancing plan). Each is created, run once now, read back and deleted. The Dataform project is elt/dataform
(chapter 20); the helpers come from labs/ch20/elt.py.
"""
import base64
import datetime
import json
import os
import sys
import time

os.environ.setdefault("BQP_DF_REPO", "nl-ch21-repo")
os.environ.setdefault("BQP_DF_SA", "nl-ch21-runner")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "ch20"))
import elt  # noqa: E402  the chapter 20 helpers, with this chapter's repository and account

from google.cloud import bigquery  # noqa: E402

from northlight import clients, config  # noqa: E402
from northlight.clients import err, rest, run, size  # noqa: E402

P = config.PROJECT
NUMBER = os.environ.get("BQP_PROJECT_NUMBER", "")
REGION = config.REGION
DS = "nl_scratch_ch21_dataform"
SCHED_DS = "nl_scratch_ch21_sched"
SA, SA_ID = elt.SA, elt.SA_ID
DTS = f"https://bigquerydatatransfer.googleapis.com/v1/projects/{P}/locations/eu"
DTS_AGENT = f"service-{NUMBER}@gcp-sa-bigquerydatatransfer.iam.gserviceaccount.com"
WF_AGENT = f"service-{NUMBER}@gcp-sa-workflows.iam.gserviceaccount.com"
WF = f"https://workflows.googleapis.com/v1/projects/{P}/locations/{REGION}/workflows"
WF_ID = "nl-ch21-nightly"
EXE = f"https://workflowexecutions.googleapis.com/v1/projects/{P}/locations/{REGION}/workflows/{WF_ID}/executions"
SCH = f"https://cloudscheduler.googleapis.com/v1/projects/{P}/locations/{REGION}/jobs"
SCH_ID = "nl-ch21-nightly-0500"
HERE = os.path.dirname(os.path.abspath(__file__))

elt.DF_DS, elt.DF_ASSERT_DS = DS, DS + "_assertions"


def _wait_op(op, what, timeout=300):
    t0 = time.time()
    while not op.get("done") and time.time() - t0 < timeout:
        time.sleep(3)
        st, op = rest("GET", f"https://workflows.googleapis.com/v1/{op['name']}")
    if "error" in op:
        print(f"  {what}: FAILED {json.dumps(op['error'])[:300]}")
    return op, time.time() - t0


def setup():
    elt.runner_account(datasets_rw=(DS, DS + "_assertions", SCHED_DS))
    # The runner starts its own Dataform invocations from Workflows: it acts as itself, edits the repository, and is
    # allowed to start the workflow (for Cloud Scheduler). The Data Transfer Service agent mints its tokens too.
    for role in ("roles/iam.serviceAccountUser", "roles/iam.serviceAccountTokenCreator"):
        member = f"serviceAccount:{SA}" if role.endswith("User") else f"serviceAccount:{DTS_AGENT}"
        r = elt._gcloud("iam", "service-accounts", "add-iam-policy-binding", SA, f"--project={P}", f"--member={member}",
                        f"--role={role}", "--format=none")
        who = "the runner itself" if role.endswith("User") else "the Data Transfer Service agent"
        print(f"  {role} on the runner for {who}: {'granted' if r.returncode == 0 else r.stderr.strip()[-150:]}")
    # The Workflows service agent mints the runner's tokens for the workflow's authenticated calls. Found in the lab:
    # right after the API is turned on, without this grant the first call fails "IAM permission denied for service
    # account ..." (AuthError).
    r = elt._gcloud("beta", "services", "identity", "create", "--service=workflows.googleapis.com", f"--project={P}")
    print(f"  Workflows service agent: {'present' if r.returncode == 0 else r.stderr.strip()[-150:]}")
    for attempt in range(6):
        r = elt._gcloud("iam", "service-accounts", "add-iam-policy-binding", SA, f"--project={P}",
                        f"--member=serviceAccount:{WF_AGENT}", "--role=roles/iam.serviceAccountTokenCreator", "--format=none")
        if r.returncode == 0:
            break
        time.sleep(10)
    print(f"  roles/iam.serviceAccountTokenCreator on the runner for the Workflows service agent:"
          f" {'granted' if r.returncode == 0 else r.stderr.strip()[-150:]}")
    for attempt in range(6):     # the project policy is shared: another lab's edit in between gives an ETag clash
        r = elt._gcloud("projects", "add-iam-policy-binding", P, f"--member=serviceAccount:{SA}",
                        "--role=roles/workflows.invoker", "--condition=None", "--format=none")
        if r.returncode == 0:
            break
        time.sleep(10)
    print(f"  Workflows Invoker on the project: {'granted' if r.returncode == 0 else r.stderr.strip()[-150:]}")
    # Added after the recorded run: a scheduled workflow configuration also needs the Dataform service agent to hold
    # Service Account User on the runner. With Token Creator only, every scheduled run failed "ERROR code 7: The caller
    # does not have permission to act as service account" (labs/verify/ch21_dataform.out.txt, 2026-12-18).
    for attempt in range(6):
        r = elt._gcloud("iam", "service-accounts", "add-iam-policy-binding", SA, f"--project={P}",
                        f"--member=serviceAccount:{elt.DF_AGENT}", "--role=roles/iam.serviceAccountUser", "--format=none")
        if r.returncode == 0:
            break
        time.sleep(10)
    print(f"  roles/iam.serviceAccountUser on the runner for the Dataform service agent:"
          f" {'granted' if r.returncode == 0 else r.stderr.strip()[-150:]}")
    elt.repository()
    st, pol = rest("POST", f"{elt.DF}/{elt.REPO}:getIamPolicy", {})
    pol = pol if st == 200 else {}
    pol.setdefault("bindings", []).append({"role": "roles/dataform.editor", "members": [f"serviceAccount:{SA}"]})
    st, _ = rest("POST", f"{elt.DF}/{elt.REPO}:setIamPolicy", {"policy": pol})
    print(f"  Dataform Editor on the repository only, for the runner: HTTP {st}")
    print("waiting 120 s for the grants to apply")
    time.sleep(120)


def scheduled_query():
    """A scheduled query in EU, run as the runner account, every day at 04:30; run once now."""
    sql = f"""CREATE TABLE IF NOT EXISTS `{P}.{SCHED_DS}.daily_trips` (day DATE, trips INT64, revenue_pence INT64, loaded_at TIMESTAMP);
MERGE `{P}.{SCHED_DS}.daily_trips` d
USING (SELECT DATE(start_date) AS day, COUNT(*) AS trips, SUM(price_pence) AS revenue_pence
       FROM `{P}.{config.CORE}.trips` GROUP BY 1) s
ON d.day = s.day
WHEN MATCHED THEN UPDATE SET trips = s.trips, revenue_pence = s.revenue_pence, loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT VALUES (s.day, s.trips, s.revenue_pence, CURRENT_TIMESTAMP());"""
    body = {"displayName": "nl-ch21 daily trips", "dataSourceId": "scheduled_query",
            "schedule": "every day 04:30", "params": {"query": sql}}
    st, d = rest("POST", f"{DTS}/transferConfigs", body, params={"serviceAccountName": SA})
    if st != 200:
        print(f"scheduled query: HTTP {st} {json.dumps(d.get('error', d))[:400]}")
        return
    name = d["name"]
    elt._save("transfer_config", name)
    print(f"scheduled query 'nl-ch21 daily trips': schedule {d.get('schedule')!r} (UTC), next run"
          f" {d.get('nextRunTime')}, runs as {SA_ID}")
    # Run it once now. Through REST the first call answered HTTP 404 seconds after the config was made; the Python
    # client (as in chapter 5), with a short retry on NotFound, is what the lab uses.
    from google.api_core import exceptions
    from google.cloud import bigquery_datatransfer_v1 as dts
    from google.protobuf import timestamp_pb2
    tc = dts.DataTransferServiceClient()
    ts = timestamp_pb2.Timestamp()
    ts.FromDatetime(datetime.datetime.now(datetime.timezone.utc))
    t0 = time.time()
    run_name = None
    for attempt in range(6):
        try:
            resp = tc.start_manual_transfer_runs(request={"parent": name, "requested_run_time": ts})
            run_name = resp.runs[0].name
            break
        except exceptions.NotFound as e:
            print(f"  run now, attempt {attempt + 1}: NotFound {str(e)[:150]}")
            time.sleep(10)
    print(f"  run now (startManualTransferRuns): {'requested' if run_name else 'not started'}")
    state, rr = None, {}
    while run_name and time.time() - t0 < 300:
        time.sleep(5)
        st, rr = rest("GET", f"https://bigquerydatatransfer.googleapis.com/v1/{run_name}")
        state = rr.get("state")
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
    print(f"  run {state} {time.time() - t0:.0f} s after the request"
          f"{'; ' + rr.get('errorStatus', {}).get('message', '')[:300] if state == 'FAILED' else ''}")
    st, logs = rest("GET", f"https://bigquerydatatransfer.googleapis.com/v1/{run_name}/transferLogs") if run_name else (0, {})
    for m in logs.get("transferMessages", [])[-3:]:
        print(f"    log {m.get('severity')}: {m.get('messageText', '')[:160]}")
    c = clients.bq()
    try:
        _, rows = run(c, f"SELECT COUNT(*) AS days, SUM(trips) AS trips, MAX(loaded_at) AS loaded FROM `{P}.{SCHED_DS}.daily_trips`")
        print(f"  {SCHED_DS}.daily_trips: {rows[0].days} days, {rows[0].trips:,} trips, loaded {rows[0].loaded:%H:%M:%S} UTC")
    except Exception as e:      # noqa: BLE001
        print(f"  {SCHED_DS}.daily_trips: {err(e)[:200]}")


def dataform_schedule():
    """A Dataform release configuration and workflow configuration: Dataform's own scheduler."""
    ccc = {"defaultDatabase": P, "defaultSchema": DS, "assertionSchema": DS + "_assertions"}
    body = {"gitCommitish": "main", "cronSchedule": "0 4 * * *", "timeZone": "Europe/London", "codeCompilationConfig": ccc}
    st, d = rest("POST", f"{elt.DF}/{elt.REPO}/releaseConfigs", body, params={"releaseConfigId": "nightly"})
    print(f"release configuration 'nightly' with a schedule (compile main every day at 04:00 London time): HTTP {st}"
          f"{'' if st == 200 else ' ' + json.dumps(d.get('error', d))[:300]}")
    if st != 200:
        st, d = rest("POST", f"{elt.DF}/{elt.REPO}/releaseConfigs", {"gitCommitish": "main", "codeCompilationConfig": ccc},
                     params={"releaseConfigId": "nightly"})
        print(f"release configuration 'nightly' without a schedule: HTTP {st}"
              f"{'' if st == 200 else ' ' + json.dumps(d.get('error', d))[:300]}")
    if st != 200:
        return
    # A release compiles a git branch. In a repository with no git remote, main exists only once a workspace's
    # changes are committed and pushed (the first try without this: "The git reference 'main' could not be resolved").
    st, x = rest("POST", f"{elt.DF}/{elt.WS}:commit", {"author": {"name": "Northlight lab", "emailAddress": "lab@example.com"},
                                                       "commitMessage": "chapter 21: the nightly marts"})
    print(f"  commit the workspace: HTTP {st}{'' if st == 200 else ' ' + json.dumps(x.get('error', x))[:200]}")
    st, x = rest("POST", f"{elt.DF}/{elt.WS}:push", {})
    print(f"  push it to main: HTTP {st}{'' if st == 200 else ' ' + json.dumps(x.get('error', x))[:200]}")
    st, c = rest("POST", f"{elt.DF}/{elt.REPO}/compilationResults", {"releaseConfig": d["name"]})
    print(f"  compile the release now (main in a repository with no git remote): HTTP {st}"
          f"{'' if st == 200 else ' ' + json.dumps(c.get('error', c))[:300]}")
    if st == 200:
        st2, rc = rest("PATCH", f"{elt.DF}/{d['name']}", {"gitCommitish": "main", "codeCompilationConfig": ccc,
                                                             "releaseCompilationResult": c["name"]})
        print(f"  the release now points at that compilation: HTTP {st2}"
              f"{'' if st2 == 200 else ' ' + json.dumps(rc.get('error', rc))[:200]}")
        n = len(c.get("compilationErrors", []))
        print(f"  compilation errors: {n}")
    body = {"releaseConfig": d["name"], "cronSchedule": "30 4 * * *", "timeZone": "Europe/London",
            "invocationConfig": {"serviceAccount": SA}}
    st, w = rest("POST", f"{elt.DF}/{elt.REPO}/workflowConfigs", body, params={"workflowConfigId": "nightly-marts"})
    print(f"workflow configuration 'nightly-marts' (run the release at 04:30 London time): HTTP {st}"
          f"{'' if st == 200 else ' ' + json.dumps(w.get('error', w))[:300]}")
    if st == 200:
        print(f"  read back: cron {w.get('cronSchedule')!r} {w.get('timeZone')}, runs as"
              f" {w.get('invocationConfig', {}).get('serviceAccount', '').split('@')[0]}")


def workflow():
    yaml = open(os.path.join(HERE, "nightly.workflow.yaml"), encoding="utf-8").read()
    yaml = yaml.replace("__RUNNER__", SA).replace("__DATASET__", DS)
    t0 = time.time()
    st, op = rest("POST", WF, {"description": "Northlight nightly: Dataform, then the morning plan (chapter 21)",
                               "sourceContents": yaml, "serviceAccount": f"projects/{P}/serviceAccounts/{SA}",
                               "labels": dict(config.LABELS)}, params={"workflowId": WF_ID})
    if st != 200:
        print(f"workflow: HTTP {st} {json.dumps(op.get('error', op))[:400]}")
        sys.exit(1)
    op, el = _wait_op(op, "deploy workflow")
    st, w = rest("GET", f"{WF}/{WF_ID}")
    print(f"workflow {WF_ID} in {REGION}: {w.get('state')}, revision {w.get('revisionId')}, deployed in {el:.0f} s,"
          f" runs as {SA_ID}")


def scheduler():
    """A Cloud Scheduler job that starts the workflow at 05:00 London time; forced to run now."""
    body = {"description": "Start Northlight's nightly workflow (chapter 21)", "schedule": "0 5 * * *",
            "timeZone": "Europe/London",
            "httpTarget": {"uri": EXE, "httpMethod": "POST",
                           "body": base64.b64encode(json.dumps({"argument": json.dumps({"until_day": "2026-12-14"})}).encode()).decode(),
                           "headers": {"Content-Type": "application/json"},
                           "oauthToken": {"serviceAccountEmail": SA, "scope": "https://www.googleapis.com/auth/cloud-platform"}},
            "retryConfig": {"retryCount": 1}}
    st, j = rest("POST", SCH, dict(body, name=f"projects/{P}/locations/{REGION}/jobs/{SCH_ID}"))
    if st != 200:
        print(f"scheduler job: HTTP {st} {json.dumps(j.get('error', j))[:400]}")
        sys.exit(1)
    print(f"Cloud Scheduler job {SCH_ID}: schedule {j['schedule']!r} {j['timeZone']}, state {j.get('state')},"
          f" next {j.get('scheduleTime')}")
    t0 = time.time()
    st, _ = rest("POST", f"{SCH}/{SCH_ID}:run", {})
    print(f"  forced to run now (jobs.run): HTTP {st}")
    def _poll(limit):
        start = time.time()
        found = None
        while time.time() - start < limit:
            time.sleep(10)
            st, d = rest("GET", EXE, params={"pageSize": 5})
            exs = d.get("executions", [])
            if exs:
                found = exs[0]
                if found.get("state") not in ("ACTIVE", "QUEUED"):
                    break
        return found

    ex = _poll(300)
    if not ex:
        # Seen once in the lab: jobs.run answered 200 and no execution came. Show what the scheduler job reports,
        # force it once more, and if that fails too start the execution directly (as the scheduler would).
        st, j = rest("GET", f"{SCH}/{SCH_ID}")
        print(f"  no execution 5 minutes after jobs.run; the scheduler job reports last attempt"
              f" {j.get('lastAttemptTime', '')[11:19] or 'none'}, status {j.get('status', {}) or 'OK'}")
        st, _ = rest("POST", f"{SCH}/{SCH_ID}:run", {})
        print(f"  forced again (jobs.run): HTTP {st}")
        ex = _poll(300)
    if not ex:
        st, j = rest("GET", f"{SCH}/{SCH_ID}")
        print(f"  still none; the scheduler job reports last attempt {j.get('lastAttemptTime', '')[11:19] or 'none'},"
              f" status {j.get('status', {}) or 'OK'}")
        st, ex = rest("POST", EXE, {"argument": json.dumps({"until_day": "2026-12-14"})})
        print(f"  the execution started directly (executions.create, as you): HTTP {st}")
        ex = _poll(300) if st == 200 else None
    if not ex:
        print("  no execution")
        return
    st, ex = rest("GET", f"https://workflowexecutions.googleapis.com/v1/{ex['name']}")
    print(f"  workflow execution {ex.get('state')}: started {ex.get('startTime', '')[11:19]}, ended"
          f" {ex.get('endTime', '')[11:19]} UTC ({time.time() - t0:.0f} s after jobs.run)")
    if ex.get("result"):
        res = json.loads(ex["result"])
        print(f"  result: Dataform {res.get('dataform_state')}, morning plan job done, {res.get('seconds')} s inside the"
              " workflow")
    if ex.get("error"):
        print(f"  error: {ex['error'].get('payload', '')[:400]}")
    st, j = rest("GET", f"{SCH}/{SCH_ID}")
    print(f"  scheduler job after the run: last attempt {j.get('lastAttemptTime', '')[11:19]} UTC, status"
          f" {j.get('status', {}) or 'OK'}")
    c = clients.bq()
    try:
        _, rows = run(c, f"SELECT zone_id, dock_id, net, bikes_to_bring FROM `{P}.{DS}.morning_plan` ORDER BY net LIMIT 3")
        _, n = run(c, f"SELECT COUNT(*) AS n FROM `{P}.{DS}.morning_plan`")
        print(f"  the morning plan for the vans: {n[0].n} docks short of bikes on 2026-12-14; first three:")
        for r in rows:
            print(f"    {r.zone_id} dock {r.dock_id}: net {r.net}, bring {r.bikes_to_bring}")
    except Exception as e:      # noqa: BLE001
        print(f"  morning plan: {err(e)[:200]}")


def steps_billed():
    """What the run used: Workflows steps from the execution, BigQuery jobs by the runner."""
    st, d = rest("GET", EXE, params={"pageSize": 5, "view": "FULL"})
    for ex in d.get("executions", [])[:1]:
        print(f"execution {ex['name'].split('/')[-1][:8]}...: {ex.get('state')}, duration {ex.get('duration')},"
              f" status {json.dumps(ex.get('status', {}))[:200]}")
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT statement_type, COUNT(*) AS jobs, COUNTIF(error_result IS NOT NULL) AS failed,
          SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE creation_time >= TIMESTAMP_SECONDS({since}) AND user_email LIKE '{SA_ID}@%'
        GROUP BY 1 ORDER BY 1""")
    for r in rows:
        print(f"  runner jobs {r.statement_type:24s} {r.jobs:3} ({r.failed} failed), billed {size(r.billed or 0)}")
    print("  Workflows: 5,000 internal steps a month free; Cloud Scheduler: 3 jobs a month free per billing account;"
          " the Data Transfer Service and Dataform charge nothing beyond the BigQuery jobs they run")


def cleanup():
    name = elt._load().get("transfer_config")
    st, d = rest("GET", f"{DTS}/transferConfigs", params={"dataSourceIds": "scheduled_query"})
    for t in d.get("transferConfigs", []) if st == 200 else []:
        if t.get("displayName", "").startswith("nl-ch21") or t["name"] == name:
            s, _ = rest("DELETE", f"https://bigquerydatatransfer.googleapis.com/v1/{t['name']}")
            print(f"scheduled query {t['displayName']!r} deleted (HTTP {s})")
    s, _ = rest("DELETE", f"{SCH}/{SCH_ID}")
    print(f"scheduler job {SCH_ID} deleted (HTTP {s})")
    s, op = rest("DELETE", f"{WF}/{WF_ID}")
    if s == 200:
        _wait_op(op, "delete workflow", timeout=120)
    print(f"workflow {WF_ID} deleted (HTTP {s})")
    for kind, ident in (("workflowConfigs", "nightly-marts"), ("releaseConfigs", "nightly")):
        rest("DELETE", f"{elt.DF}/{elt.REPO}/{kind}/{ident}")
    elt.delete_repository()
    elt._gcloud("projects", "remove-iam-policy-binding", P, f"--member=serviceAccount:{SA}",
                "--role=roles/workflows.invoker", "--condition=None", "--format=none")
    elt.remove_runner()
    c = clients.bq()
    for ds in (DS, DS + "_assertions", SCHED_DS):
        c.delete_dataset(f"{P}.{ds}", delete_contents=True, not_found_ok=True)
    print(f"datasets {DS}, {DS}_assertions, {SCHED_DS} deleted")
    print(f"datasets named nl_scratch_ch21*: {[x.dataset_id for x in c.list_datasets() if x.dataset_id.startswith('nl_scratch_ch21')]}")
    st, d = rest("GET", f"{DTS}/transferConfigs", params={"dataSourceIds": "scheduled_query"})
    print(f"scheduled queries in eu: {[t['displayName'] for t in d.get('transferConfigs', [])] if st == 200 else st}")
    st, d = rest("GET", WF)
    print(f"workflows in {REGION}: {[w['name'].split('/')[-1] for w in d.get('workflows', [])] if st == 200 else st}")
    st, d = rest("GET", SCH)
    print(f"scheduler jobs in {REGION}: {[j['name'].split('/')[-1] for j in d.get('jobs', [])] if st == 200 else st}")
    st, d = rest("GET", f"{elt.DF}/{elt.LOC}/repositories")
    print(f"Dataform repositories in {REGION}: {[x['name'].split('/')[-1] for x in d.get('repositories', [])]}")
    r = elt._gcloud("iam", "service-accounts", "list", f"--project={P}", "--format=value(email)")
    print(f"service accounts named {SA_ID}: {[x for x in r.stdout.split() if x.startswith(SA_ID)]}")
    r = elt._gcloud("projects", "get-iam-policy", P, "--format=json")
    print(f"project IAM bindings naming {SA_ID}: {r.stdout.count(SA_ID)}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

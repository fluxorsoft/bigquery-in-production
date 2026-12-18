"""Live checks for chapter 21, section 21.4: a Dataform workflow configuration left to fire on its own schedule, first
with Token Creator only for the Dataform service agent on the runner, then with Service Account User as well; and a
release configuration with a schedule in a repository linked to a git remote.

It reuses the chapter 20 helpers (labs/ch20/elt.py) with the chapter 21 names: runner nl-ch21-runner, repository
nl-ch21-repo with elt/dataform, datasets nl_scratch_ch21_dataform(_assertions). Run in one call, VERIFY_CLEANUP=1:
  bash labs/verify/run.sh ch21_dataform setup release fire_token_only fire_with_user remote
Steps:
  setup            the runner (Job User, WRITER on its datasets, READER on the sources, Token Creator on it for the
                   Dataform service agent) and the repository with the workspace committed and pushed to main
  release          a release configuration without a schedule, compiled now
  fire_token_only  a workflow configuration with cron '*/3 * * * *'; wait for invocations it starts by itself
  fire_with_user   grant the Dataform service agent Service Account User on the runner; wait for the next ones
  remote           a second repository linked to a git remote (a placeholder URL and a placeholder token in Secret
                   Manager), then a release configuration with a schedule in it; the answer only
  cleanup          configurations, both repositories, the secret, the runner and its grants, the datasets
Free: Dataform is free; the runs bill small queries inside the free tier; the secret exists for minutes.
"""
import json
import os
import sys
import time

os.environ.setdefault("BQP_DF_REPO", "nl-ch21-repo")
os.environ.setdefault("BQP_DF_SA", "nl-ch21-runner")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ch20"))
import elt  # noqa: E402  the chapter 20 helpers, with this chapter's repository and account

from northlight import clients, config  # noqa: E402
from northlight.clients import rest  # noqa: E402

P = config.PROJECT
DS = "nl_scratch_ch21_dataform"
elt.DF_DS, elt.DF_ASSERT_DS = DS, DS + "_assertions"
CCC = {"defaultDatabase": P, "defaultSchema": DS, "assertionSchema": DS + "_assertions"}
REMOTE_REPO = "nl-ch21-remote"
SECRET = "nl-ch21-git-token"
SM = f"https://secretmanager.googleapis.com/v1/projects/{P}"


def _err(st, d):
    return "" if st == 200 else " " + json.dumps(d.get("error", d) if isinstance(d, dict) else d)[:300]


def setup():
    elt.runner_account(datasets_rw=(DS, DS + "_assertions"))
    elt.repository()
    st, x = rest("POST", f"{elt.DF}/{elt.WS}:commit", {"author": {"name": "Northlight lab", "emailAddress": "lab@example.com"},
                                                       "commitMessage": "verify: the nightly marts"})
    print(f"  commit the workspace: HTTP {st}{_err(st, x)}")
    st, x = rest("POST", f"{elt.DF}/{elt.WS}:push", {})
    print(f"  push it to main: HTTP {st}{_err(st, x)}")
    st, r = rest("GET", f"{elt.DF}/{elt.REPO}")
    print(f"  repository read back: strictActAsChecks={r.get('strictActAsChecks')}")
    print("waiting 90 s for the grants to apply")
    time.sleep(90)


def release():
    st, d = rest("POST", f"{elt.DF}/{elt.REPO}/releaseConfigs", {"gitCommitish": "main", "codeCompilationConfig": CCC},
                 params={"releaseConfigId": "nightly"})
    print(f"release configuration 'nightly' without a schedule: HTTP {st}{_err(st, d)}")
    st, c = rest("POST", f"{elt.DF}/{elt.REPO}/compilationResults", {"releaseConfig": d["name"]})
    print(f"  compile it now: HTTP {st}{_err(st, c)}; compilation errors {len(c.get('compilationErrors', []))}")
    st, _ = rest("PATCH", f"{elt.DF}/{d['name']}", {"gitCommitish": "main", "codeCompilationConfig": CCC,
                                                       "releaseCompilationResult": c["name"]})
    print(f"  the release points at that compilation: HTTP {st}")


def _wait_runs(since, minutes):
    """Invocations started by the workflow configuration after `since`; print each once it has finished."""
    seen = {}
    t0 = time.time()
    while time.time() - t0 < minutes * 60:
        st, d = rest("GET", f"{elt.DF}/{elt.REPO}/workflowInvocations", params={"pageSize": 50})
        for inv in d.get("workflowInvocations", []) if st == 200 else []:
            if inv.get("workflowConfig", "").endswith("/nightly-marts") and inv.get("invocationTiming", {}).get("startTime", "") >= since:
                seen[inv["name"]] = inv
        done = [i for i in seen.values() if i.get("state") not in ("RUNNING", None)]
        if done:
            break
        time.sleep(20)
    for inv in seen.values():
        st, a = rest("GET", f"{elt.DF}/{inv['name']}:query")
        acts = a.get("workflowInvocationActions", [])
        fails = sorted({x.get("failureReason", "")[:200] for x in acts if x.get("failureReason")})
        print(f"  invocation started {inv.get('invocationTiming', {}).get('startTime', '?')[11:19]} UTC by the workflow"
              f" configuration: {inv.get('state')}; {len(acts)} actions, {sum(1 for x in acts if x.get('state') == 'SUCCEEDED')} succeeded"
              f"{'; failure: ' + fails[0] if fails else ''}")
    if not seen:
        print(f"  no invocation from the workflow configuration within {minutes} minutes")
    # The configuration keeps a record of its recent scheduled runs, with the error when one could not start
    st, w = rest("GET", f"{elt.DF}/{elt.REPO}/workflowConfigs/nightly-marts")
    for rec in w.get("recentScheduledExecutionRecords", []):
        if rec.get("executionTime", "") >= since:
            e = rec.get("errorStatus")
            print(f"  scheduled run {rec['executionTime'][11:19]} UTC: "
                  + (f"ERROR code {e.get('code')}: {e.get('message')}" if e else f"started {rec.get('workflowInvocation', '').split('/')[-1]}"))
    return seen


def fire_token_only():
    rel = f"{elt.REPO}/releaseConfigs/nightly"
    body = {"releaseConfig": rel, "cronSchedule": "*/3 * * * *", "timeZone": "Etc/UTC",
            "invocationConfig": {"serviceAccount": elt.SA}}
    st, w = rest("POST", f"{elt.DF}/{elt.REPO}/workflowConfigs", body, params={"workflowConfigId": "nightly-marts"})
    since = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
    print(f"workflow configuration 'nightly-marts', cron '*/3 * * * *' UTC, runs as {elt.SA_ID}: HTTP {st}{_err(st, w)}"
          f" at {since[11:]} UTC")
    print("the Dataform service agent holds Token Creator on the runner, not Service Account User")
    _wait_runs(since, 8)


def fire_with_user():
    st, w = rest("GET", f"{elt.DF}/{elt.REPO}/workflowConfigs/nightly-marts")
    print("the configuration's scheduled runs so far (Token Creator only):")
    for rec in sorted(w.get("recentScheduledExecutionRecords", []), key=lambda r: r.get("executionTime", "")):
        e = rec.get("errorStatus")
        print(f"  scheduled run {rec['executionTime'][11:19]} UTC: "
              + (f"ERROR code {e.get('code')}: {e.get('message')}" if e else f"started {rec.get('workflowInvocation', '').split('/')[-1]}"))
    for attempt in range(6):
        r = elt._gcloud("iam", "service-accounts", "add-iam-policy-binding", elt.SA, f"--project={P}",
                        f"--member=serviceAccount:{elt.DF_AGENT}", "--role=roles/iam.serviceAccountUser", "--format=none")
        if r.returncode == 0:
            break
        time.sleep(10)
    since = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
    print(f"granted the Dataform service agent Service Account User on the runner at {since[11:]} UTC:"
          f" {'OK' if r.returncode == 0 else r.stderr.strip()[-150:]}")
    time.sleep(60)
    since = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
    _wait_runs(since, 8)


def remote():
    st, s = rest("POST", f"{SM}/secrets", {"replication": {"userManaged": {"replicas": [{"location": config.REGION}]}},
                                           "labels": {"lab": "verify-ch21"}}, params={"secretId": SECRET})
    print(f"secret {SECRET} (a placeholder, not a real token): HTTP {st}{_err(st, s)}")
    import base64
    st, v = rest("POST", f"{SM}/secrets/{SECRET}:addVersion",
                 {"payload": {"data": base64.b64encode(b"placeholder-not-a-token").decode()}})
    print(f"  version: HTTP {st}{_err(st, v)}")
    st, pol = rest("POST", f"{SM}/secrets/{SECRET}:getIamPolicy", {})
    pol = pol if st == 200 else {}
    pol.setdefault("bindings", []).append({"role": "roles/secretmanager.secretAccessor",
                                           "members": [f"serviceAccount:{elt.DF_AGENT}"]})
    st, _ = rest("POST", f"{SM}/secrets/{SECRET}:setIamPolicy", {"policy": pol})
    print(f"  Secret Accessor on the secret for the Dataform service agent: HTTP {st}")
    body = {"labels": dict(config.LABELS), "gitRemoteSettings": {
        "url": "https://github.com/example/northlight-dataform.git", "defaultBranch": "main",
        "authenticationTokenSecretVersion": v.get("name", "")}}
    st, d = rest("POST", f"{elt.DF}/{elt.LOC}/repositories", body, params={"repositoryId": REMOTE_REPO})
    print(f"repository {REMOTE_REPO} linked to a git remote (placeholder URL): HTTP {st}{_err(st, d)}")
    st, r = rest("GET", f"{elt.DF}/{elt.LOC}/repositories/{REMOTE_REPO}")
    print(f"  read back: strictActAsChecks={r.get('strictActAsChecks')}, git remote set: {bool(r.get('gitRemoteSettings'))}")
    st, d = rest("POST", f"{elt.DF}/{elt.LOC}/repositories/{REMOTE_REPO}/releaseConfigs",
                 {"gitCommitish": "main", "cronSchedule": "0 4 * * *", "timeZone": "Europe/London", "codeCompilationConfig": CCC},
                 params={"releaseConfigId": "nightly"})
    print(f"release configuration with a schedule (04:00 London time) in the linked repository: HTTP {st}{_err(st, d)}")
    if st == 200:
        print(f"  read back: cron {d.get('cronSchedule')!r} {d.get('timeZone')}")


def cleanup():
    for kind, ident in (("workflowConfigs", "nightly-marts"), ("releaseConfigs", "nightly")):
        st, _ = rest("DELETE", f"{elt.DF}/{elt.REPO}/{kind}/{ident}")
        print(f"{kind} {ident}: delete HTTP {st}")
    rest("DELETE", f"{elt.DF}/{elt.LOC}/repositories/{REMOTE_REPO}/releaseConfigs/nightly")
    st, _ = rest("DELETE", f"{elt.DF}/{elt.LOC}/repositories/{REMOTE_REPO}", params={"force": "true"})
    print(f"repository {REMOTE_REPO}: delete HTTP {st}")
    elt.delete_repository()
    st, _ = rest("DELETE", f"{SM}/secrets/{SECRET}")
    print(f"secret {SECRET}: delete HTTP {st}")
    elt._gcloud("iam", "service-accounts", "remove-iam-policy-binding", elt.SA, f"--project={P}",
                f"--member=serviceAccount:{elt.DF_AGENT}", "--role=roles/iam.serviceAccountUser", "--format=none")
    elt.remove_runner()
    c = clients.bq()
    for ds in (DS, DS + "_assertions"):
        c.delete_dataset(f"{P}.{ds}", delete_contents=True, not_found_ok=True)
    print(f"datasets {DS}, {DS}_assertions deleted")
    st, d = rest("GET", f"{elt.DF}/{elt.LOC}/repositories")
    print(f"listing: Dataform repositories in {config.REGION}: {[x['name'].split('/')[-1] for x in d.get('repositories', [])]}")
    st, d = rest("GET", f"{SM}/secrets")
    print(f"listing: secrets named nl-ch21: {[x['name'].split('/')[-1] for x in d.get('secrets', []) if 'nl-ch21' in x['name']]}")
    print(f"listing: datasets named nl_scratch_ch21*: {[x.dataset_id for x in c.list_datasets() if x.dataset_id.startswith('nl_scratch_ch21')]}")
    r = elt._gcloud("iam", "service-accounts", "list", f"--project={P}", "--format=value(email)")
    print(f"listing: service accounts named {elt.SA_ID}: {[x for x in r.stdout.split() if x.startswith(elt.SA_ID)]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

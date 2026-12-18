"""The final listing for the live checks of chapters 17 to 33: what is left in the project after them.

Steps (python labs/verify/teardown.py <step>):
  listing  reservations and assignments in EU; scratch datasets; nl-ch service accounts and project grants that name
           them; Dataform repositories, secrets, Dataflow jobs, networks and buckets of these checks; clean rooms in eu;
           the chapter 26 key's versions; the Data Catalog API; the owner's extra Metadata Viewer grant (kept on purpose
           until the chapter 18 day-1 re-run)
Free: list calls only.
"""
import json
import subprocess
import sys

from northlight import clients, config
from northlight.clients import rest

P = config.PROJECT
CHAPTERS = tuple(f"ch{n}" for n in range(17, 34))


def _g(*args):
    r = subprocess.run([clients.GCLOUD, *args, f"--project={P}", "--format=json"], capture_output=True, text=True)
    return json.loads(r.stdout or "[]") if r.returncode == 0 else f"error: {r.stderr.strip()[-120:]}"


def _mine(name):
    return any(f"nl-{c}" in name or f"nl_{c}" in name or f"nl_scratch_{c}" in name for c in CHAPTERS)


def listing():
    res = "https://bigqueryreservation.googleapis.com/v1/projects/{P}/locations/EU".format(P=P)
    st, b = rest("GET", f"{res}/reservations")
    print(f"reservations in EU: {[r['name'].split('/')[-1] for r in b.get('reservations', [])] if st == 200 else st}")
    st, b = rest("GET", f"{res}/reservations/-/assignments")
    print(f"assignments in EU: {[a['name'].split('/')[-1] for a in b.get('assignments', [])] if st == 200 else st}")
    ds = [d.dataset_id for d in clients.bq().list_datasets() if _mine(d.dataset_id)]
    print(f"datasets of chapters 17 to 33 (nl_scratch_ch17..33, nl_ch17..33): {ds}")
    sas = _g("iam", "service-accounts", "list")
    print(f"service accounts named nl-ch17..33: {[s['email'].split('@')[0] for s in sas if _mine(s['email'])]}")
    pol = _g("projects", "get-iam-policy", P)
    members = sorted({m.split(':')[0] + ':' + m.split(':')[1].split('@')[0] for b in pol.get("bindings", [])
                      for m in b["members"] if _mine(m)})
    print(f"project IAM members naming nl-ch17..33 (deleted accounts included): {members}")
    st, b = rest("GET", f"https://dataform.googleapis.com/v1/projects/{P}/locations/europe-west4/repositories")
    print(f"Dataform repositories in europe-west4: {[r['name'].split('/')[-1] for r in b.get('repositories', [])] if st == 200 else st}")
    print(f"secrets named nl-ch: {[s['name'].split('/')[-1] for s in _g('secrets', 'list') if 'nl-ch' in s['name']]}")
    jobs = _g("dataflow", "jobs", "list", "--region=europe-west4", "--status=active")
    print(f"active Dataflow jobs in europe-west4: {[j.get('name') for j in jobs] if isinstance(jobs, list) else jobs}")
    print(f"networks named nl-ch: {[n['name'] for n in _g('compute', 'networks', 'list') if _mine(n['name'])]}")
    print(f"buckets named nl-ch: {['<project>-' + b['name'].split('-nl-')[-1] for b in _g('storage', 'buckets', 'list') if _mine(b['name'])]}")
    st, b = rest("GET", f"https://analyticshub.googleapis.com/v1/projects/{P}/locations/eu/dataExchanges")
    print(f"data exchanges and clean rooms in eu: {[x['name'].split('/')[-1] for x in b.get('dataExchanges', [])] if st == 200 else st}")
    key = f"projects/{P}/locations/europe/keyRings/nl-ch26-ring/cryptoKeys/nl-ch26-kek"
    st, b = rest("GET", f"https://cloudkms.googleapis.com/v1/{key}/cryptoKeyVersions")
    print(f"versions of nl-ch26-kek: {[(v['name'].split('/')[-1], v['state'], v.get('destroyTime', '')) for v in b.get('cryptoKeyVersions', [])] if st == 200 else st}")
    on = [s["config"]["name"] for s in _g("services", "list", "--enabled") if s["config"]["name"] == "datacatalog.googleapis.com"]
    print(f"Data Catalog API: {'ENABLED' if on else 'off'}")
    me = subprocess.run([clients.GCLOUD, "config", "get-value", "account"], capture_output=True, text=True).stdout.strip()
    held = [b["role"] for b in pol.get("bindings", []) if f"user:{me}" in b["members"] and b["role"] == "roles/bigquery.metadataViewer"]
    print(f"the signed-in owner holds Metadata Viewer on the project: {'yes (kept until the ch18 day-1 re-run)' if held else 'no'}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

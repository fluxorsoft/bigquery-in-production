"""Chapter 27, data quality, lineage and the catalog: the steps run.sh calls one by one (python quality.py <step>).

Two data quality scans and one data profile scan (Knowledge Catalog, formerly Dataplex Universal Catalog), a CTAS
chain read back through the Data Lineage API, and a catalog search. Scans are regional: the tables are in the `EU`
multi-region, so the scans are created in europe-west4 (a region inside it).
"""
import json
import os
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import run, sql_file

HERE = os.path.dirname(os.path.abspath(__file__))
P = config.PROJECT
SCRATCH = "nl_scratch_ch27"
SCAN_LOC = config.REGION                                  # europe-west4, inside the EU multi-region
DPX = f"https://dataplex.googleapis.com/v1/projects/{P}/locations/{SCAN_LOC}"
LINEAGE = f"https://datalineage.googleapis.com/v1/projects/{P}/locations/eu"
SCANS = {"dq": "nl-ch27-dq-dock-status", "dq2": "nl-ch27-dq-trips-history", "profile": "nl-ch27-profile-stations"}
AGENT = f"service-{os.environ.get('BQP_PROJECT_NUMBER', '123456789012')}@gcp-sa-dataplex.iam.gserviceaccount.com"
# The scans read these tables (and the stations table that a SQL rule joins to)
READ_TABLES = [f"{P}.{config.LANDING}.dock_status", f"{P}.{config.CORE}.trips_history", f"{P}.{config.CORE}.stations"]


def _resource(table):
    ds, t = table.split(".")[-2:]
    return f"//bigquery.googleapis.com/projects/{P}/datasets/{ds}/tables/{t}"


def _rest(method, url, body=None, params=None):
    """clients.rest with a back-off: Dataplex allows only a small number of requests a minute per user and region
    (the first recording hit it: "Quota exceeded for quota metric 'API requests without their own specific quota
    config' ... per minute per user per region"), so a 429 waits and tries again."""
    for attempt in range(10):
        st, b = clients.rest(method, url, body, params=params)
        if st != 429:
            return st, b
        time.sleep(15 + 5 * attempt)
    return st, b


def _check(status, body, what):
    if status >= 300:
        raise SystemExit(f"{what}: HTTP {status} {json.dumps(body)[:400]}")
    return body


def _op(body, what, timeout=300):
    """Wait for a long-running operation (Dataplex returns one for create and delete)."""
    name, t0 = body.get("name"), time.time()
    while not body.get("done"):
        if time.time() - t0 > timeout:
            raise SystemExit(f"{what}: still running after {timeout} s")
        time.sleep(10)
        body = _check(*_rest("GET", f"https://dataplex.googleapis.com/v1/{name}"), what)
    if "error" in body:
        raise SystemExit(f"{what}: {body['error']}")
    return body


def grants():
    """The scans run as the project's Knowledge Catalog service agent: it needs to read the tables it checks.
    Table-level grants only (not the datasets), removed again in cleanup."""
    # In a project that never ran a scan the service agent does not exist yet, and the grant fails with
    # "Service account ... does not exist": ask Service Usage to create it first (it does nothing if it exists)
    st, body = clients.rest("POST", f"https://serviceusage.googleapis.com/v1beta1/projects/{P}/services/"
                                    "dataplex.googleapis.com:generateServiceIdentity")
    _check(st, body, "generateServiceIdentity")
    print(f"Knowledge Catalog service agent: {body.get('response', {}).get('email', AGENT)}")
    c = clients.bq()
    for t in READ_TABLES:
        tb = c.get_table(t)
        pol = c.get_iam_policy(tb)
        for attempt in range(12):                       # a new service agent can take a minute to be grantable
            try:
                pol.bindings.append({"role": "roles/bigquery.dataViewer", "members": {f"serviceAccount:{AGENT}"}})
                c.set_iam_policy(tb, pol)
                break
            except Exception as e:  # noqa: BLE001
                if "does not exist" not in str(e) or attempt == 11:
                    raise
                if attempt == 0:
                    print(f"  grant refused for now: {clients.err(e)[:160]} (waiting)")
                time.sleep(10)
                pol = c.get_iam_policy(tb)
        print(f"granted BigQuery Data Viewer on {t.split('.', 1)[1]} to the Knowledge Catalog service agent"
              f" ({AGENT})")


DQ_DOCKS = {
    "rowFilter": "ts >= TIMESTAMP '2026-12-01'",
    "rules": [
        {"name": "dock-id-present", "column": "dock_id", "dimension": "COMPLETENESS", "nonNullExpectation": {},
         "threshold": 1.0},
        {"name": "bikes-not-negative", "column": "bikes_available", "dimension": "VALIDITY",
         "rangeExpectation": {"minValue": "0"}, "threshold": 1.0},
        {"name": "status-known", "column": "status", "dimension": "VALIDITY",
         "setExpectation": {"values": ["in_service", "out_of_service"]}, "threshold": 1.0},
        {"name": "no-more-bikes-than-stands", "dimension": "VALIDITY",
         "description": "A dock cannot hold more bikes than it has stands",
         "sqlAssertion": {"sqlStatement": (
             "SELECT d.dock_id, d.ts, d.bikes_available + d.ebikes_available AS held, s.docks_count "
             f"FROM ${{data()}} AS d JOIN `{P}.{config.CORE}.stations` AS s ON s.id = d.dock_id "
             "WHERE d.bikes_available + d.ebikes_available > s.docks_count")}},
        # This one fails on purpose: docks DO run empty, which is what the vans are for
        {"name": "never-empty-on-purpose", "dimension": "VALIDITY",
         "description": "Fails on purpose: every reading has at least one bike",
         "rowConditionExpectation": {"sqlExpression": "bikes_available + ebikes_available > 0"},
         "threshold": 1.0},
    ]}

DQ_HISTORY = {
    "rowFilter": "start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'",
    "rules": [
        {"name": "rental-id-unique", "column": "rental_id", "dimension": "UNIQUENESS", "uniquenessExpectation": {}},
        {"name": "end-station-present", "column": "end_station_id", "dimension": "COMPLETENESS",
         "nonNullExpectation": {}, "threshold": 1.0},
        {"name": "duration-not-negative", "column": "duration", "dimension": "VALIDITY",
         "rangeExpectation": {"minValue": "0"}, "threshold": 1.0},
        {"name": "ends-after-it-starts", "dimension": "VALIDITY",
         "rowConditionExpectation": {"sqlExpression": "end_date >= start_date"}, "threshold": 1.0},
        {"name": "bike-id-present-99pct", "column": "bike_id", "dimension": "COMPLETENESS",
         "nonNullExpectation": {}, "threshold": 0.99},
    ]}


def _create(scan_id, table, spec_key, spec):
    st, body = _rest("DELETE", f"{DPX}/dataScans/{scan_id}")   # a run that stopped half way left it behind
    if st < 300:
        _op(body, "delete the old scan")
        print(f"(deleted {scan_id} left by an earlier run)")
    body = {"data": {"resource": _resource(table)}, "executionSpec": {"trigger": {"onDemand": {}}},
            "labels": {"lab": "ch27", "book": "bigquery-in-production"}, spec_key: spec}
    t0 = time.time()
    _op(_check(*_rest("POST", f"{DPX}/dataScans", body, params={"dataScanId": scan_id}), "create"), "create")
    print(f"created scan {scan_id} on {table.split('.', 1)[1]} in {SCAN_LOC} ({time.time() - t0:.0f} s)")


def create_scans():
    _create(SCANS["dq"], READ_TABLES[0], "dataQualitySpec", DQ_DOCKS)
    _create(SCANS["dq2"], READ_TABLES[1], "dataQualitySpec", DQ_HISTORY)
    _create(SCANS["profile"], READ_TABLES[2], "dataProfileSpec", {})


def _run_and_wait(scan_id):
    t0 = time.time()
    job = _check(*_rest("POST", f"{DPX}/dataScans/{scan_id}:run", {}), "run")["job"]
    name = job["name"]
    while True:
        time.sleep(20)
        job = _check(*_rest("GET", f"https://dataplex.googleapis.com/v1/{name}", params={"view": "FULL"}),
                     "job")
        if job["state"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        if time.time() - t0 > 1200:
            raise SystemExit(f"{scan_id}: still {job['state']} after 20 minutes")
    print(f"\n{scan_id}: job {job['state']} in {time.time() - t0:.0f} s"
          f" (started {job.get('startTime', '')[11:19]}, ended {job.get('endTime', '')[11:19]} UTC)")
    if job["state"] != "SUCCEEDED":
        print("  message:", job.get("message"))
    return job


def run_quality():
    for key in ("dq", "dq2"):
        job = _run_and_wait(SCANS[key])
        r = job.get("dataQualityResult", {})
        print(f"  overall passed={r.get('passed', False)} score={r.get('score')} rows scanned={r.get('rowCount')}")
        for d in r.get("dimensions", []):
            print(f"  dimension {d['dimension']['name']}: passed={d.get('passed', False)} score={d.get('score')}")
        for rr in r.get("rules", []):
            rule = rr["rule"]
            kind = next(k for k in rule if k.endswith("Expectation") or k == "sqlAssertion")
            line = (f"  rule {rule['name']} ({kind}): passed={rr.get('passed', False)}"
                    f" evaluated={rr.get('evaluatedCount', '-')} passed_rows={rr.get('passedCount', '-')}"
                    f" null={rr.get('nullCount', '-')} pass_ratio={rr.get('passRatio', '-')}")
            if "assertionRowCount" in rr:
                line += f" assertion_rows={rr['assertionRowCount']}"
            print(line)
            if not rr.get("passed") and rr.get("failingRowsQuery"):
                print("    failing rows query:", " ".join(rr["failingRowsQuery"].split())[:300])
        if key == "dq":
            _failing_sample(r)


def _failing_sample(r):
    """Run the query the scan gives for the failed rule, so you see the rows behind the score."""
    for rr in r.get("rules", []):
        if rr["rule"]["name"] == "never-empty-on-purpose" and rr.get("failingRowsQuery"):
            q = rr["failingRowsQuery"].rstrip().rstrip(";")
            _, rows = run(clients.bq(), f"SELECT dock_id, ts, bikes_available, ebikes_available, empty_docks"
                                        f" FROM ({q}) ORDER BY ts DESC, dock_id LIMIT 3", label="  failing rows")
            for x in rows:
                print(f"    dock {x.dock_id} at {x.ts:%Y-%m-%d %H:%M:%S}: {x.bikes_available} bikes,"
                      f" {x.ebikes_available} e-bikes, {x.empty_docks} empty stands")


def run_profile():
    job = _run_and_wait(SCANS["profile"])
    prof = job.get("dataProfileResult", {})
    print(f"  rows {prof.get('rowCount')}; fields profiled {len(prof.get('profile', {}).get('fields', []))}")
    for f in prof.get("profile", {}).get("fields", []):
        if f["name"] not in ("id", "docks_count", "removal_date", "terminal_name", "latitude"):
            continue
        fp = f.get("profile", {})
        extra = ""
        for k in ("integerProfile", "doubleProfile", "stringProfile"):
            if k in fp:
                v = fp[k]
                extra = " ".join(f"{a}={v[a]}" for a in ("min", "max", "average", "minLength", "maxLength")
                                 if a in v)
        top = ", ".join(f"{t['value']} ({t['count']})" for t in fp.get("topNValues", [])[:3])
        print(f"  {f['name']} ({f['type']}): null_ratio={fp.get('nullRatio', 0)}"
              f" distinct_ratio={fp.get('distinctRatio')} {extra}" + (f"; top: {top}" if top else ""))


def lineage_chain():
    c = clients.bq()
    c.delete_dataset(f"{P}.{SCRATCH}", delete_contents=True, not_found_ok=True)
    ds = bigquery.Dataset(f"{P}.{SCRATCH}")
    ds.location, ds.labels = config.BQ_LOCATION, dict(config.LABELS)
    ds.default_table_expiration_ms = 24 * 3600 * 1000
    c.create_dataset(ds)
    run(c, sql_file(os.path.join(HERE, "lineage_chain.sql"), scratch=SCRATCH), label="CTAS chain (3 statements)")
    _, rows = run(c, f"SELECT dock_id, name, trips FROM `{P}.{SCRATCH}.ch27_busiest_docks` ORDER BY trips DESC"
                     " LIMIT 3")
    for r in rows:
        print(f"  {r.dock_id} {r.name}: {r.trips:,} trips in June 2022")


def _fqn(table):
    return f"bigquery:{P}.{table}"


def lineage():
    """Walk the lineage graph upstream from the last table, through the Data Lineage API (location eu)."""
    start, target = time.time(), f"{SCRATCH}.ch27_busiest_docks"
    links = []
    while time.time() - start < 900:
        st, body = _rest("POST", f"{LINEAGE}:searchLinks", {"target": {"fullyQualifiedName": _fqn(target)}})
        _check(st, body, "searchLinks")
        links = body.get("links", [])
        if links:
            break
        time.sleep(30)
    print(f"lineage for {target} visible {time.time() - start:.0f} s after this step started")
    seen, frontier = set(), [target]
    while frontier:
        t = frontier.pop()
        body = _check(*_rest("POST", f"{LINEAGE}:searchLinks",
                                        {"target": {"fullyQualifiedName": _fqn(t)}}), "searchLinks")
        for ln in body.get("links", []):
            src = ln["source"]["fullyQualifiedName"].replace(f"bigquery:{P}.", "")
            if (src, t) in seen:
                continue
            seen.add((src, t))
            print(f"  {src}  ->  {t}")
            if src.startswith(SCRATCH):
                frontier.append(src)
    st, body = _rest("POST", f"{LINEAGE}:searchLinks",
                            {"source": {"fullyQualifiedName": _fqn(f"{config.CORE}.trips_history")}})
    down = [ln["target"]["fullyQualifiedName"].replace(f"bigquery:{P}.", "") for ln in body.get("links", [])]
    print(f"downstream of northlight.trips_history (every lab so far): {len(down)} links, e.g. "
          + ", ".join(sorted(down)[:6]))
    # What made the last link: the process (a BigQuery job) and its runs
    st, body = _rest("POST", f"{LINEAGE}:searchLinks", {"target": {"fullyQualifiedName": _fqn(target)}})
    links = [ln["name"] for ln in body.get("links", [])]
    if links:
        st, body = _rest("POST", f"{LINEAGE}:batchSearchLinkProcesses", {"links": links[:1]})
        for pl in body.get("processLinks", [])[:1]:
            st, proc = _rest("GET", f"https://datalineage.googleapis.com/v1/{pl['process']}")
            attrs = proc.get("attributes", {})
            print(f"the process behind {target}: '{proc.get('displayName', '')[:60]}', origin"
                  f" {proc.get('origin', {}).get('sourceType')}, attributes {sorted(attrs)[:6]}")
            st, runs = _rest("GET", f"https://datalineage.googleapis.com/v1/{pl['process']}/runs")
            for r in runs.get("runs", [])[:2]:
                print(f"  run state {r.get('state')}, {r.get('startTime', '')[11:19]} to {r.get('endTime', '')[11:19]} UTC")


def catalog_search():
    st, body = _rest("POST", f"https://dataplex.googleapis.com/v1/projects/{P}/locations/global:searchEntries",
                            {"query": "dock_status", "pageSize": 10})
    _check(st, body, "searchEntries")
    res = body.get("results", [])
    print(f"catalog search 'dock_status': {len(res)} results")
    for r in res[:5]:
        e = r.get("dataplexEntry", {})
        print(f"  {e.get('entryType', '').split('/')[-1]}: {e.get('fullyQualifiedName', '').replace(P, 'your-project-id')}")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND (labels IS NULL OR EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch27'))
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  our {r.job_type} jobs: {r.jobs}, billed {(r.billed or 0) / 2**20:.0f} MiB")
    print("  the scans' own BigQuery work runs in the Knowledge Catalog's project and is billed as Dataplex"
          " premium processing (DCU-hours), not as our query bytes")


def cleanup():
    for scan_id in SCANS.values():
        try:
            st, body = _rest("DELETE", f"{DPX}/dataScans/{scan_id}")
            if st < 300:
                _op(body, "delete")
            print(f"scan {scan_id}: {'deleted' if st < 300 else 'not there (' + str(st) + ')'}")
        except BaseException as e:  # noqa: BLE001 go on with the rest of the clean-up, then say what is left
            print(f"scan {scan_id}: delete FAILED {e}")
    c = clients.bq()
    for t in READ_TABLES:
        tb = c.get_table(t)
        pol = c.get_iam_policy(tb)
        before = len(pol.bindings)
        pol.bindings = [b for b in pol.bindings if f"serviceAccount:{AGENT}" not in b["members"]]
        if len(pol.bindings) != before:
            c.set_iam_policy(tb, pol)
        print(f"grant on {t.split('.', 1)[1]} removed")
    c.delete_dataset(f"{P}.{SCRATCH}", delete_contents=True, not_found_ok=True)
    print(f"dataset {SCRATCH} deleted")
    st, body = _rest("GET", f"{DPX}/dataScans")
    left = [s["name"].split("/")[-1] for s in body.get("dataScans", []) if "nl-ch27" in s["name"]]
    print(f"data scans named nl-ch27 left in {SCAN_LOC}: {left}")
    left = [f"{t}" for t in READ_TABLES if AGENT in str(c.get_iam_policy(c.get_table(t)).bindings)]
    print(f"tables still granted to the service agent: {left}")
    print(f"datasets named nl_scratch_ch27: {[d.dataset_id for d in c.list_datasets() if d.dataset_id == SCRATCH]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

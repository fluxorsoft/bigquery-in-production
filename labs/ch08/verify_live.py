"""Chapter 8, live check after proofreading (python labs/ch08/verify_live.py).

The chapter's one Teradata statement through an interactive translation job: a Migration API workflow with the SQL
as a string literal and the result returned in the response (no Cloud Storage). Then translateQuery (v2alpha)
again, printing the whole error, to see whether it names its precondition. The Migration API has no charge.
"""
import json
import time

from google.api_core import exceptions

from northlight import clients, config
from northlight.clients import rest

P = config.PROJECT
LOCATION = "eu"
API = f"https://bigquerymigration.googleapis.com/v2/projects/{P}/locations/{LOCATION}"
Q = "SEL TOP 3 bike_id, COUNT(*) FROM northlight.trips_history GROUP BY 1 ORDER BY 2 DESC;"


def interactive_job():
    print(f"Teradata in: {Q}")
    body = {"displayName": "nl-ch08-interactive", "tasks": {"translate": {
        "type": "Teradata2BigQuery_Translation",
        "translationDetails": {
            "sourceTargetMapping": [{"sourceSpec": {"literal": {"relativePath": "top_bikes.sql", "literalString": Q}}}],
            "targetReturnLiterals": ["sql/top_bikes.sql"]}}}}
    st, wf = rest("POST", f"{API}/workflows", body)
    if st != 200:
        print(f"workflows.create: HTTP {st} {json.dumps(wf)[:400]}")
        return
    print(f"workflows.create in location {LOCATION}: HTTP {st}, state {wf.get('state')}")
    t0 = time.time()
    try:
        while wf.get("state") != "COMPLETED" and time.time() - t0 < 300:
            time.sleep(3)
            st, wf = rest("GET", f"https://bigquerymigration.googleapis.com/v2/{wf['name']}")
        task = wf["tasks"]["translate"]
        print(f"workflow {wf.get('state')} after {time.time() - t0:.0f} s; task {task.get('state')}")
        res = task.get("taskResult", {}).get("translationTaskResult", {})
        for lit in res.get("translatedLiterals", []):
            print(f"BigQuery out ({lit['relativePath']}):")
            for line in lit["literalString"].splitlines():
                if line.startswith("-- Translation job ID"):
                    line = "-- Translation job ID: (the workflow's name)"
                if line.startswith("-- Translation time"):
                    line = "-- Translation time: (when it ran)"
                print(f"  {line}")
        for m in res.get("reportLogMessages", []):
            print(f"  report: {m.get('severity')} {m.get('category')}: {m.get('message', '')[:200]}")
        if task.get("processingError"):
            print(f"  processing error: {task['processingError']}")
    finally:
        st, _ = rest("DELETE", f"https://bigquerymigration.googleapis.com/v2/{wf['name']}")
        print(f"workflow deleted: HTTP {st}")


def translate_query():
    from google.cloud import bigquery_migration_v2alpha as a
    sc = a.SqlTranslationServiceClient(credentials=clients.creds())
    try:
        r = sc.translate_query(request={"parent": f"projects/{P}/locations/{LOCATION}",
                                        "source_dialect": a.TranslateQueryRequest.SqlTranslationSourceDialect.TERADATA,
                                        "query": Q})
        print(f"translateQuery: BigQuery out: {r.translated_query.strip()}")
    except exceptions.GoogleAPICallError as e:
        print(f"translateQuery (v2alpha) in {LOCATION}: REFUSED {type(e).__name__}: {e.message}")
        print(f"  details: {[str(d)[:300] for d in (e.details or [])] or 'none'}")
    # the same method over REST, to see the raw error body
    st, d = rest("POST", f"https://bigquerymigration.googleapis.com/v2alpha/projects/{P}/locations/{LOCATION}:translateQuery",
                 {"sourceDialect": "TERADATA", "query": Q})
    print(f"translateQuery over REST: HTTP {st} {json.dumps(d)[:500]}")
    # and in location us, to see whether the refusal belongs to eu
    st, d = rest("POST", f"https://bigquerymigration.googleapis.com/v2alpha/projects/{P}/locations/us:translateQuery",
                 {"sourceDialect": "TERADATA", "query": Q})
    print(f"translateQuery over REST in us: HTTP {st} {json.dumps(d)[:500]}")


if __name__ == "__main__":
    interactive_job()
    translate_query()

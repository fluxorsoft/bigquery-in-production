"""Chapter 15, live checks after proofreading (python labs/ch15/verify_live.py <step>).

hbo:     busiest_pairs.sql ten more times with the cache off; optimizationDetails of each job (does a history-based
         entry ever appear?).
jobless: three short queries with JOB_CREATION_OPTIONAL, then INFORMATION_SCHEMA.JOBS_BY_USER for rows with no
         job_creation_reason in the last hour (do they appear, with the lab label and bytes billed?).
"""
import os
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import run, size, sql_file

P = config.PROJECT
HERE = os.path.dirname(os.path.abspath(__file__))
CORE = config.CORE


def hbo():
    c = clients.bq()
    sql = sql_file(os.path.join(HERE, "busiest_pairs.sql"), core=CORE)
    seen = {}
    for n in range(1, 11):
        job = c.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False, labels={"lab": "ch15"},
                                                              maximum_bytes_billed=20 * 2**30))
        list(job.result())
        qi = job._properties.get("statistics", {}).get("query", {}).get("queryInfo", {})
        od = qi.get("optimizationDetails")
        print(f"run {n:2}: billed {size(job.total_bytes_billed)}, slot_ms {job.slot_millis:,},"
              f" elapsed {(job.ended - job.started).total_seconds():.1f} s; optimizationDetails: {od or 'none'}")
        for k in (od or {}):
            seen[k] = seen.get(k, 0) + 1
    print(f"keys seen in optimizationDetails over ten runs: {seen or 'none'}")


def jobless():
    c_opt = bigquery.Client(project=P, credentials=clients.creds(), location=config.BQ_LOCATION,
                            default_job_creation_mode="JOB_CREATION_OPTIONAL")
    sql = f"SELECT COUNT(*) AS docks FROM `{P}.{CORE}.stations` WHERE removal_date IS NULL"
    qids = []
    for n in (1, 2, 3):
        it = c_opt.query_and_wait(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False,
                                                                         labels={"lab": "ch15"}))
        rows = list(it)
        qids.append(getattr(it, "query_id", None))
        print(f"JOB_CREATION_OPTIONAL query {n}: answer {rows[0].docks}; job_id {it.job_id};"
              f" query_id {'set' if qids[-1] else None}; total_bytes_processed {getattr(it, 'total_bytes_processed', None)}")
    print("waiting 60 s for INFORMATION_SCHEMA to catch up")
    time.sleep(60)
    c = clients.bq()
    _, rows = run(c, f"""SELECT job_id, job_creation_reason.code AS reason, statement_type,
          (SELECT value FROM UNNEST(labels) WHERE key = 'lab') AS lab, total_bytes_processed, total_bytes_billed,
          total_slot_ms, cache_hit
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
          AND job_creation_reason.code IS NULL AND query LIKE '%removal_date IS NULL%'
        ORDER BY creation_time""")
    print(f"JOBS_BY_USER rows in the last hour with job_creation_reason.code IS NULL and this query's text: {len(rows)}")
    for r in rows:
        print(f"  job_id matches a query_id above: {r.job_id in qids}; statement {r.statement_type}; label lab={r.lab};"
              f" processed {r.total_bytes_processed}; billed {r.total_bytes_billed}; slot_ms {r.total_slot_ms};"
              f" cache_hit {r.cache_hit}")
    _, rows = run(c, f"""SELECT job_creation_reason.code AS reason, COUNT(*) AS n
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
        GROUP BY reason ORDER BY reason""")
    print("JOBS_BY_USER in the last 10 minutes by job_creation_reason.code: "
          + ", ".join(f"{r.reason}={r.n}" for r in rows))


if __name__ == "__main__":
    globals()[sys.argv[1]]()

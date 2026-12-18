"""Live check for chapter 20, section 20.6: which tables the incremental MERGE jobs read (30.0 MiB billed each).

Reads the recorded run's jobs from INFORMATION_SCHEMA.JOBS_BY_PROJECT (kept for 180 days), so nothing is re-run.
Steps (python labs/verify/ch20_merge.py <step>):
  merge   every MERGE into trips_per_zone_hour on 2026-12-18: bytes billed and referenced_tables
Free: each query bills the 10 MiB minimum inside the free tier.
"""
import sys

from northlight import clients
from northlight.clients import run, size

WHERE = """creation_time >= TIMESTAMP '2026-12-18 00:00:00' AND creation_time < TIMESTAMP '2026-12-19 00:00:00'
          AND job_type = 'QUERY' AND statement_type = 'MERGE'
          AND destination_table.table_id = 'trips_per_zone_hour'"""


def merge():
    c = clients.bq()
    _, rows = run(c, f"""SELECT creation_time, destination_table.dataset_id AS ds, total_bytes_processed AS processed,
          total_bytes_billed AS billed,
          ARRAY(SELECT CONCAT(r.dataset_id, '.', r.table_id) FROM UNNEST(referenced_tables) r ORDER BY 1) AS refs
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT WHERE {WHERE} ORDER BY creation_time""")
    for r in rows:
        print(f"  {r.creation_time:%H:%M:%S} into {r.ds}: processed {size(r.processed)}, billed {size(r.billed)}")
        print(f"    referenced_tables ({len(r.refs)}): {r.refs}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

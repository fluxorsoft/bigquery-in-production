"""Chapter 7, live check after proofreading (python labs/ch07/verify_live.py <step>).

changes:  step 3's change-history table made again in a scratch dataset (CTAS of 1 December, MERGE of 2 December,
          DELETE of the forgotten), then CHANGES(TABLE ..., NULL, NULL) straight after the writes, again with an end
          of CURRENT_TIMESTAMP(), and once more ten minutes later: is a fresh window ever refused?
teardown: delete the scratch dataset.
"""
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, run

P = config.PROJECT
DS = "nl_scratch_ch07"
T = f"{P}.{DS}.memberships_history"
FORGOTTEN = ["m-00007", "m-00042", "m-01234"]


def _changes(c, label, end="NULL"):
    try:
        job, rows = run(c, f"""SELECT _CHANGE_TYPE AS change_type, COUNT(*) AS n
            FROM CHANGES(TABLE `{T}`, NULL, {end}) GROUP BY 1 ORDER BY 1""", label, use_query_cache=False)
        print("  " + ", ".join(f"{r.change_type}: {r.n:,}" for r in rows) if rows else "  no rows")
    except exceptions.GoogleAPICallError as e:
        print(f"{label}: REFUSED {err(e)[:300]}")


def changes():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    c.create_dataset(ds, exists_ok=True)
    run(c, f"""CREATE TABLE `{T}` CLUSTER BY membership_id
        OPTIONS (enable_change_history = TRUE) AS
        SELECT membership_id, plan, status, fee_pence, updated_at
        FROM `{P}.{config.LANDING}.memberships_snapshot` WHERE dt = '2026-12-01'""", "CTAS with change history")
    _changes(c, "CHANGES(TABLE memberships_history, NULL, NULL) straight after the CTAS")
    job, _ = run(c, f"""MERGE `{T}` T USING (
          SELECT membership_id, plan, status, fee_pence, updated_at
          FROM `{P}.{config.LANDING}.memberships_snapshot` WHERE dt = '2026-12-02') S
        ON T.membership_id = S.membership_id
        WHEN MATCHED AND T.updated_at <> S.updated_at THEN
          UPDATE SET plan = S.plan, status = S.status, fee_pence = S.fee_pence, updated_at = S.updated_at
        WHEN NOT MATCHED THEN INSERT ROW""")
    print(f"MERGE of 2 December: {job.num_dml_affected_rows} rows changed")
    job, _ = run(c, f"DELETE FROM `{T}` WHERE membership_id IN UNNEST({FORGOTTEN})")
    print(f"DELETE of the forgotten: {job.num_dml_affected_rows} rows")
    t_written = time.time()
    _changes(c, "CHANGES(TABLE memberships_history, NULL, NULL) straight after the DELETE")
    _changes(c, "CHANGES(TABLE memberships_history, NULL, CURRENT_TIMESTAMP()) straight after", "CURRENT_TIMESTAMP()")
    for mins in (2, 5, 10, 11):
        time.sleep(max(0, t_written + mins * 60 - time.time()))
        _changes(c, f"CHANGES(TABLE memberships_history, NULL, NULL), {mins} minutes after the last write")
    _changes(c, "CHANGES(TABLE memberships_history, NULL, now - 601 s), as the lab asks it",
             "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 601 SECOND)")


def teardown():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"deleted {DS}; datasets named nl_scratch_ch07*: "
          f"{[d.dataset_id for d in c.list_datasets() if d.dataset_id.startswith('nl_scratch_ch07')]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

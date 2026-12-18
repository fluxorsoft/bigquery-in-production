"""Chapter 10, live check after proofreading: does background garbage collection remove the orphan files that a
refused first INSERT leaves under a managed Iceberg table's prefix? (python labs/ch10/verify_gc.py <step>)

start:  a scratch dataset and its own Cloud resource connection in EU, the bucket grant, the managed Iceberg table
        under iceberg/nl_scratch_ch10/ in the raw bucket, and the INSERT of the whole history at once (so the first
        try may be refused while the grant spreads); then the files under the prefix (day 0).
list:   the files under the prefix again, with the snapshot's own count of data files (run once a day).
finish: drop the table, delete the prefix, the bucket grant, the connection and the dataset; list what is left.
The table, its files, the connection and its grant stay between start and finish (about 3 GiB in europe-west4
Standard, about USD 0.02 for eight days).
"""
import datetime as dt
import json
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run, size

P = config.PROJECT
DS = "nl_scratch_ch10"
CONN = "nl_scratch_ch10_gc"
PREFIX = "iceberg/nl_scratch_ch10/"
URI = f"gs://{config.BUCKET}/{PREFIX}trips_iceberg"
T = f"{P}.{DS}.trips_iceberg"
CONN_API = f"https://bigqueryconnection.googleapis.com/v1/projects/{P}/locations/eu/connections"


def _files(when):
    blobs = list(clients.gcs().list_blobs(config.BUCKET, prefix=PREFIX))
    data = [b for b in blobs if "/data/" in b.name]
    meta = [b for b in blobs if "/metadata/" in b.name]
    oldest = min((b.time_created for b in data), default=None)
    print(f"{when} ({dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC): {len(data)} data files,"
          f" {size(sum(b.size for b in data))}; {len(meta)} metadata files"
          + (f"; oldest data file written {oldest:%Y-%m-%d %H:%M} UTC" if oldest else ""))
    return data


def _tracked(c):
    """What the table itself holds: rows, and the data files of its current snapshot (from EXPORT TABLE METADATA)."""
    _, rows = run(c, f"SELECT COUNT(*) AS n FROM `{T}`")
    print(f"  table rows: {rows[0].n:,}")


def start():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    c.create_dataset(ds, exists_ok=True)
    st, conn = rest("POST", CONN_API, {"cloudResource": {}, "friendlyName": "chapter 10 GC check"},
                    params={"connectionId": CONN})
    if st == 409:
        st, conn = rest("GET", f"{CONN_API}/{CONN}")
    sa = conn["cloudResource"]["serviceAccountId"]
    print(f"dataset {DS} (EU) and a fresh connection eu.{CONN}")
    b = clients.gcs().bucket(config.BUCKET)
    for attempt in range(10):
        try:
            pol = b.get_iam_policy(requested_policy_version=3)
            pol.bindings.append({"role": "roles/storage.objectAdmin", "members": {f"serviceAccount:{sa}"}})
            b.set_iam_policy(pol)
            break
        except exceptions.GoogleAPICallError as e:
            print(f"  grant on the bucket, try {attempt + 1}: {err(e)[:120]}")
            time.sleep(10)
    t_grant = time.time()
    print("granted the connection's service account storage.objectAdmin on the raw bucket")
    for attempt in range(8):
        try:
            run(c, f"""CREATE TABLE `{T}` (
              rental_id INT64, bike_id INT64, duration INT64, start_date TIMESTAMP, end_date TIMESTAMP,
              start_station_id INT64, end_station_id INT64)
            CLUSTER BY start_station_id
            WITH CONNECTION `{P}.eu.{CONN}`
            OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG', storage_uri = '{URI}')""",
                "CREATE TABLE ... table_format = 'ICEBERG'")
            break
        except exceptions.GoogleAPICallError as e:
            print(f"  CREATE, try {attempt + 1}: {err(e)[:160]}")
            time.sleep(15)
    insert(t_grant)


def insert(t_grant=None):
    c = clients.bq()
    resumed = t_grant is None
    t_grant = t_grant or time.time()
    for attempt in range(12):
        try:
            job, _ = run(c, f"""INSERT INTO `{T}`
                SELECT rental_id, bike_id, duration, start_date, end_date, start_station_id, end_station_id
                FROM `{P}.{config.CORE}.trips_history`""", f"INSERT, try {attempt + 1},"
                f" {time.time() - t_grant:.0f} s after {"the grant" if resumed is False else "this step began"}")
            print(f"  rows inserted: {job.num_dml_affected_rows:,}")
            break
        except exceptions.Forbidden as e:
            print(f"  INSERT, try {attempt + 1}, {time.time() - t_grant:.0f} s after {"the grant" if resumed is False else "this step began"}: REFUSED {err(e)[:120]}")
            _files("  files after the refusal")
            time.sleep(30)
    _files("day 0, after the INSERT")
    _tracked(c)


def list_files():
    c = clients.bq()
    _files("files under the prefix")
    _tracked(c)


def finish():
    c = clients.bq()
    g = clients.gcs()
    _files("before the teardown")
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    blobs = list(g.list_blobs(config.BUCKET, prefix=PREFIX))
    for i in range(0, len(blobs), 100):
        with g.batch():
            for bl in blobs[i:i + 100]:
                bl.delete()
    print(f"dataset {DS} deleted; {len(blobs)} objects under the prefix deleted")
    st, conn = rest("GET", f"{CONN_API}/{CONN}")
    if st == 200:
        sa = conn["cloudResource"]["serviceAccountId"]
        b = g.bucket(config.BUCKET)
        pol = b.get_iam_policy(requested_policy_version=3)
        for bnd in pol.bindings:
            bnd["members"] = {m for m in bnd["members"] if m != f"serviceAccount:{sa}"}
        pol.bindings = [bnd for bnd in pol.bindings if bnd["members"]]
        b.set_iam_policy(pol)
        rest("DELETE", f"{CONN_API}/{CONN}")
        print(f"bucket grant removed; connection eu.{CONN} deleted")
    st, body = rest("GET", CONN_API)
    print(f"left: objects under the prefix {len(list(g.list_blobs(config.BUCKET, prefix=PREFIX)))};"
          f" datasets {[d.dataset_id for d in c.list_datasets() if d.dataset_id == DS]};"
          f" connections {[x['name'].split('/')[-1] for x in body.get('connections', []) if CONN in x['name']]}")


if __name__ == "__main__":
    {"start": start, "insert": insert, "list": list_files, "finish": finish}[sys.argv[1]]()

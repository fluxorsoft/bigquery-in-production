"""Chapter 6, live check after proofreading (python labs/ch06/verify_live.py <step> [where]).

The default-stream step of streaming.py (every dock every 5 s for a minute, 12 appends of 797 rows), written to a
scratch table instead of northlight_landing.dock_status, so that it can be run from the laptop and from inside
Google Cloud (Cloud Shell) and the append round trips compared.

table:     the scratch dataset nl_scratch_ch06 and its table (expires after a day).
stream:    12 appends through the default stream; median and slowest round trip; where = a label for the output.
teardown:  delete the scratch dataset.
"""
import datetime as dt
import os
import socket
import sys
import time

from google.cloud import bigquery
from google.cloud.bigquery_storage_v1 import BigQueryWriteClient

from labs.ch06 import streaming as S
from northlight import clients, config, gen
from northlight.clients import run

P = config.PROJECT
DS = "nl_scratch_ch06"
T = "dock_status_where"


def table():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.default_table_expiration_ms = 24 * 3600 * 1000
    c.create_dataset(ds, exists_ok=True)
    run(c, S.DOCK_DDL.format(t=f"{P}.{DS}.{T}").replace("partition_expiration_days = 90, ", ""))
    print(f"scratch table {DS}.{T} (EU), same schema as northlight_landing.dock_status")


def _where():
    """Where this process runs: the Cloud Shell or VM zone from the metadata server, else 'outside Google Cloud'."""
    try:
        import requests
        r = requests.get("http://metadata.google.internal/computeMetadata/v1/instance/zone",
                         headers={"Metadata-Flavor": "Google"}, timeout=2)
        if r.ok:
            return f"Google Cloud, zone {r.text.rsplit('/', 1)[-1]}"
    except Exception:      # noqa: BLE001
        pass
    if os.environ.get("CLOUD_SHELL"):
        return "Cloud Shell (zone not readable)"
    return "outside Google Cloud"


def stream(where="here"):
    sts = S._stations()
    wc = BigQueryWriteClient(credentials=clients.creds())
    parent = wc.table_path(P, DS, T)
    conn = S._stream(wc, f"{parent}/streams/_default")
    start = dt.datetime.now(S.UTC).replace(microsecond=0)
    ticks, every = 12, 5
    events = list(gen.dock_status(sts, start, ticks, every))
    per_tick = len(sts)
    lat = []
    t_first = time.time()
    for k in range(ticks):
        time.sleep(max(0, t_first + k * every - time.time()))
        t0 = time.time()
        S._append(conn, events[k * per_tick:(k + 1) * per_tick]).result()
        lat.append((time.time() - t0) * 1000)
    conn.close()
    print(f"{where} ({_where()}): {ticks} appends of {per_tick} rows = {len(events):,} rows; append round trip"
          f" median {sorted(lat)[len(lat) // 2]:.0f} ms, slowest {max(lat):.0f} ms, first {lat[0]:.0f} ms;"
          f" all: {', '.join(f'{x:.0f}' for x in lat)}")
    c = clients.bq()
    t0 = time.time()
    _, rows = run(c, f"SELECT COUNT(*) AS n FROM `{P}.{DS}.{T}` WHERE ts >= TIMESTAMP_MICROS({S._micros(start)})")
    print(f"  queried {time.time() - t0:.1f} s after the last append: {rows[0].n:,} rows visible")


def teardown():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"deleted {DS}; datasets named {DS}*: {[d.dataset_id for d in c.list_datasets() if d.dataset_id.startswith(DS)]}")


if __name__ == "__main__":
    globals()[sys.argv[1]](*sys.argv[2:])

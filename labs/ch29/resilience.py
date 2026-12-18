"""Chapter 29, resilience and recovery: the steps run.sh calls one by one (python resilience.py <step>).

A recovery drill on a copy of the real history (dropped, then brought back two ways, timed), a dropped dataset
undropped, a copy across locations (EU to europe-west4) and cross-region dataset replication with a promotion.
Everything lives in scratch datasets named nl_scratch_ch29* and is deleted at the end (run.sh calls `cleanup`).
"""
import datetime
import json
import os
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run, size

P = config.PROJECT
DS = "nl_scratch_ch29"                 # EU: the drill
DS_GONE = "nl_scratch_ch29_dropped"    # EU: dropped and undropped
DS_EW4 = "nl_scratch_ch29_ew4"         # europe-west4: the copy across locations
DS_REP = "nl_scratch_ch29_rep"         # EU primary with a replica
REPLICA = os.environ.get("BQP_REPLICA_LOCATION", "europe-west4")
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch29-{os.environ.get('BQP_LAB_START', '0')}.json")
BQ = f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}"


def _save(key, value):
    data = json.load(open(STATE)) if os.path.exists(STATE) else {}
    data[key] = value
    json.dump(data, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _dataset(ds_id, location=None):
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{ds_id}")
    ds.location = location or config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    return c.create_dataset(ds, exists_ok=True)


def _fingerprint(c, table, label=None):
    """Row count (free, from metadata) and a checksum of one month (June 2022): enough to prove a restore."""
    _, rows = run(c, f"""SELECT (SELECT COUNT(*) FROM `{table}`) AS n,
          BIT_XOR(FARM_FINGERPRINT(FORMAT('%d|%d|%t', rental_id, bike_id, start_date))) AS june_checksum
        FROM `{table}` WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'""", label=label)
    return rows[0].n, rows[0].june_checksum


def setup():
    c = clients.bq()
    _dataset(DS)
    t0 = time.time()
    job = c.copy_table(f"{P}.{config.CORE}.trips_history", f"{P}.{DS}.trips_history",
                       job_config=bigquery.CopyJobConfig(write_disposition="WRITE_TRUNCATE", labels={"lab": "ch29"}))
    job.result()
    print(f"copy job: northlight.trips_history to {DS}.trips_history (same location): {time.time() - t0:.1f} s,"
          " no bytes billed (copies are free)")
    n, ck = _fingerprint(c, f"{P}.{DS}.trips_history", label="fingerprint of the copy")
    print(f"  {n:,} rows, June 2022 checksum {ck}")
    _save("fingerprint", [n, ck])
    t0 = time.time()
    run(c, f"CREATE SNAPSHOT TABLE `{P}.{DS}.trips_history_snap_daily` CLONE `{P}.{DS}.trips_history`",
        label="the nightly snapshot")
    print(f"  snapshot made in {time.time() - t0:.1f} s of wall time")


def drill():
    """The accident: the trips table is dropped. Two ways back, each timed."""
    c = clients.bq()
    n0, ck0 = _load()["fingerprint"]
    time.sleep(2)
    before_ms = int(time.time() * 1000)
    time.sleep(2)
    t_drop = time.time()
    run(c, f"DROP TABLE `{P}.{DS}.trips_history`", label="DROP TABLE trips_history (the accident)")
    print(f"  dropped at {datetime.datetime.fromtimestamp(t_drop, datetime.timezone.utc):%H:%M:%S} UTC")
    try:
        run(c, f"SELECT COUNT(*) FROM `{P}.{DS}.trips_history`")
    except Exception as e:      # noqa: BLE001
        print(f"  the morning report now fails: {err(e)[:160]}")
    # Way 1: time travel on a dropped table, through a copy job with a snapshot decorator
    t0 = time.time()
    src = f"{P}.{DS}.trips_history@{before_ms}"
    try:
        job = c.copy_table(src, f"{P}.{DS}.trips_history",
                           job_config=bigquery.CopyJobConfig(labels={"lab": "ch29"}))
        job.result()
        print(f"way 1: copy job from trips_history@{before_ms} (the table as it was 2 s before the drop):"
              f" DONE in {time.time() - t0:.1f} s")
        n, ck = _fingerprint(c, f"{P}.{DS}.trips_history", label="  fingerprint after way 1")
        print(f"  {n:,} rows, checksum {ck}: {'SAME as before the drop' if (n, ck) == (n0, ck0) else 'DIFFERENT'}")
    except Exception as e:      # noqa: BLE001
        print(f"way 1: REFUSED {err(e)}")
    print(f"  from the drop to a checked table: {time.time() - t_drop:.1f} s")
    # Way 2: from the nightly snapshot, into a new name (the clock is the same accident again)
    t0 = time.time()
    run(c, f"CREATE TABLE `{P}.{DS}.trips_history_from_snapshot` CLONE `{P}.{DS}.trips_history_snap_daily`",
        label="way 2: CREATE TABLE ... CLONE the nightly snapshot")
    print(f"  {time.time() - t0:.1f} s of wall time")
    n, ck = _fingerprint(c, f"{P}.{DS}.trips_history_from_snapshot", label="  fingerprint after way 2")
    print(f"  {n:,} rows, checksum {ck}: {'SAME as before the drop' if (n, ck) == (n0, ck0) else 'DIFFERENT'}")
    # A decorator from before the table existed
    created = c.get_table(f"{P}.{DS}.trips_history_snap_daily").created
    old = int((created.timestamp() - 3600) * 1000)
    try:
        c.copy_table(f"{P}.{DS}.trips_history@{old}", f"{P}.{DS}.too_old").result()
        print("a decorator from an hour before the table existed: copied")
    except Exception as e:      # noqa: BLE001
        print(f"a decorator from an hour before the table existed: REFUSED {err(e)[:300]}")


def undrop():
    """A whole dataset dropped, then UNDROP SCHEMA. An undropped dataset cannot be deleted again for 7 days (found in
    the recorded run), so a second run within the week finds it and skips this step."""
    c = clients.bq()
    try:
        d = c.get_dataset(f"{P}.{DS_GONE}")
        print(f"{DS_GONE} is still there from a run less than 7 days ago (undelete cool-down): step skipped")
        return
    except Exception:      # noqa: BLE001 not there: go on
        pass
    _dataset(DS_GONE)
    run(c, f"CREATE TABLE `{P}.{DS_GONE}.zones` AS SELECT * FROM `{P}.{config.CORE}.zones`", label="a dataset with one table")
    t0 = time.time()
    c.delete_dataset(f"{P}.{DS_GONE}", delete_contents=True)
    print(f"dataset {DS_GONE} deleted with its contents")
    try:
        run(c, f"UNDROP SCHEMA `{P}.{DS_GONE}`", label="UNDROP SCHEMA")
        _, rows = run(c, f"SELECT COUNT(*) AS n FROM `{P}.{DS_GONE}.zones`")
        print(f"  back in {time.time() - t0:.1f} s of wall time with its table: {rows[0].n} zones")
    except Exception as e:      # noqa: BLE001
        print(f"UNDROP SCHEMA: REFUSED {err(e)}")
    try:
        run(c, f"UNDROP SCHEMA `{P}.{DS_GONE}`")
        print("UNDROP SCHEMA on a dataset that exists: ran")
    except Exception as e:      # noqa: BLE001
        print(f"UNDROP SCHEMA on a dataset that exists: REFUSED {err(e)[:200]}")


def cross_location():
    """A copy from EU to a europe-west4 dataset: the copy job crosses locations."""
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{DS}.trips_2022_06` PARTITION BY DATE(start_date) CLUSTER BY start_station_id AS
        SELECT * FROM `{P}.{DS}.trips_history` WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'""",
        label="June 2022 (1.27 million trips) to copy")
    _dataset(DS_EW4, location=config.REGION)
    for attempt in range(3):
        t0 = time.time()
        job = c.copy_table(f"{P}.{DS}.trips_2022_06", f"{P}.{DS_EW4}.trips_2022_06",
                           job_config=bigquery.CopyJobConfig(write_disposition="WRITE_TRUNCATE", labels={"lab": "ch29"}),
                           location=config.BQ_LOCATION)
        job.result()
        print(f"copy {DS}.trips_2022_06 (EU) to {DS_EW4}.trips_2022_06 ({config.REGION}), run {attempt + 1}:"
              f" {time.time() - t0:.1f} s, job location {job.location}")
    t = c.get_table(f"{P}.{DS_EW4}.trips_2022_06")
    print(f"  in {config.REGION}: {t.num_rows:,} rows, {size(t.num_bytes)} logical")
    try:
        run(c, f"SELECT COUNT(*) FROM `{P}.{DS_EW4}.trips_2022_06` t JOIN `{P}.{config.CORE}.stations` s"
               " ON s.id = t.start_station_id")
        print("a join across EU and europe-west4: ran")
    except Exception as e:      # noqa: BLE001
        print(f"a join across EU and europe-west4: REFUSED {err(e)[:220]}")


def replicate():
    """Cross-region dataset replication: a replica of an EU dataset, read there, promoted, removed."""
    c = clients.bq()
    _dataset(DS_REP)
    run(c, f"CREATE TABLE `{P}.{DS_REP}.trips_2022_06` AS SELECT * FROM `{P}.{DS}.trips_2022_06`",
        label="a dataset to protect: June 2022")
    t0 = time.time()
    try:
        run(c, f"ALTER SCHEMA `{P}.{DS_REP}` ADD REPLICA `{REPLICA}` OPTIONS (location = '{REPLICA}')",
            label=f"ALTER SCHEMA ... ADD REPLICA `{REPLICA}`")
    except Exception as e:      # noqa: BLE001
        print(f"ADD REPLICA in {REPLICA}: REFUSED {err(e)}")
        return
    _save("replica_added", t0)
    state = None
    for i in range(40):
        _, rows = run(c, f"""SELECT replica_name, location, replica_primary_assigned, replica_primary_assignment_complete,
              creation_complete, creation_time, replication_time
            FROM `region-eu`.INFORMATION_SCHEMA.SCHEMATA_REPLICAS WHERE schema_name = '{DS_REP}'""")
        state = [(r.replica_name, r.location, r.replica_primary_assigned, r.creation_complete) for r in rows]
        if i == 0:
            print(f"  +{time.time() - t0:.0f} s: replicas {state}")
        if rows and all(r.creation_complete for r in rows):
            print(f"  +{time.time() - t0:.0f} s: every replica complete: {state}")
            for r in rows:
                if r.replication_time:
                    print(f"    {r.replica_name}: replication_time {r.replication_time:%H:%M:%S} UTC (data up to then)")
            break
        time.sleep(15)
    else:
        print(f"  +{time.time() - t0:.0f} s: not complete yet: {state}")
    # Read the secondary: a query in the replica's location
    try:
        c2 = bigquery.Client(project=P, credentials=clients.creds(), location=REPLICA)
        job = c2.query(f"SELECT COUNT(*) AS n FROM `{P}.{DS_REP}.trips_2022_06`",
                       job_config=bigquery.QueryJobConfig(labels={"lab": "ch29"}))
        n = list(job.result())[0].n
        print(f"a query with location {REPLICA} reads the replica: {n:,} rows (job location {job.location})")
        try:
            c2.query(f"INSERT INTO `{P}.{DS_REP}.trips_2022_06` (rental_id) VALUES (1)",
                     job_config=bigquery.QueryJobConfig(labels={"lab": "ch29"})).result()
            print(f"a write in {REPLICA} (the secondary): ran")
        except Exception as e:      # noqa: BLE001
            print(f"a write in {REPLICA} (the secondary): REFUSED {err(e)[:240]}")
    except Exception as e:      # noqa: BLE001
        print(f"a query in {REPLICA}: REFUSED {err(e)[:240]}")
    # Promote the replica (a planned switchover)
    t0 = time.time()
    try:
        c2 = bigquery.Client(project=P, credentials=clients.creds(), location=REPLICA)
        c2.query(f"ALTER SCHEMA `{P}.{DS_REP}` SET OPTIONS (primary_replica = '{REPLICA}')",
                 job_config=bigquery.QueryJobConfig(labels={"lab": "ch29"})).result()
        print(f"promote {REPLICA} to primary: accepted in {time.time() - t0:.1f} s")
        for i in range(40):
            _, rows = run(c, f"""SELECT replica_name, replica_primary_assigned, replica_primary_assignment_complete
                FROM `region-eu`.INFORMATION_SCHEMA.SCHEMATA_REPLICAS WHERE schema_name = '{DS_REP}'""")
            done = [r for r in rows if r.replica_name.lower() == REPLICA and r.replica_primary_assigned
                    and r.replica_primary_assignment_complete]
            if done:
                print(f"  +{time.time() - t0:.0f} s: {REPLICA} is the primary"
                      f" ({[(r.replica_name, r.replica_primary_assigned, r.replica_primary_assignment_complete) for r in rows]})")
                break
            time.sleep(15)
        else:
            print(f"  +{time.time() - t0:.0f} s: switchover not complete: {[(r.replica_name, r.replica_primary_assigned, r.replica_primary_assignment_complete) for r in rows]}")
        c2.query(f"INSERT INTO `{P}.{DS_REP}.trips_2022_06` (rental_id, start_date) VALUES (1, TIMESTAMP '2022-06-30 23:59:00')",
                 job_config=bigquery.QueryJobConfig(labels={"lab": "ch29"})).result()
        print(f"a write in {REPLICA} after the promotion: ran")
    except Exception as e:      # noqa: BLE001
        print(f"promote or write in {REPLICA}: {err(e)[:300]}")


def jobs():
    since = int(os.environ.get("BQP_LAB_START", "0"))
    tb = 0
    for loc in (config.BQ_LOCATION, REPLICA):
        c = bigquery.Client(project=P, credentials=clients.creds(), location=loc)
        try:
            rows = list(c.query(f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
                  SUM(total_slot_ms) AS slot_ms
                FROM `region-{loc.lower()}`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
                  AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch29')
                GROUP BY 1 ORDER BY 1""").result())
        except Exception as e:      # noqa: BLE001
            print(f"  {loc}: {err(e)[:200]}")
            continue
        for r in rows:
            tb += r.billed or 0
            print(f"  {loc} {r.job_type}: {r.jobs} jobs, billed {size(r.billed or 0)}, slot time {(r.slot_ms or 0) / 1000:,.0f} s")
    print(f"  total billed {size(tb)}: USD {tb / 2**40 * 6.25:.4f} at list price, 0 inside the free 1 TiB")


def cleanup():
    c = clients.bq()
    # A replicated dataset: drop the replica first (from the primary's location), then the dataset
    for loc in (config.BQ_LOCATION, REPLICA):
        try:
            c2 = bigquery.Client(project=P, credentials=clients.creds(), location=loc)
            c2.get_dataset(f"{P}.{DS_REP}")
            other = REPLICA if loc == config.BQ_LOCATION else "eu"
            c2.query(f"ALTER SCHEMA `{P}.{DS_REP}` DROP REPLICA IF EXISTS `{other}`").result()
            print(f"replica `{other}` dropped (run in {loc})")
        except Exception as e:      # noqa: BLE001
            print(f"drop replica from {loc}: {err(e)[:160]}")
    for ds in (DS_REP, DS, DS_GONE, DS_EW4):
        try:
            c.delete_dataset(f"{P}.{ds}", delete_contents=True, not_found_ok=True)
            print(f"dataset {ds} deleted")
        except Exception as e:      # noqa: BLE001
            print(f"dataset {ds}: {err(e)[:200]}")
    names = [d.dataset_id for d in c.list_datasets() if d.dataset_id.startswith("nl_scratch_ch29")]
    print(f"datasets named nl_scratch_ch29*: {names}")
    if DS_GONE in names:
        for t in c.list_tables(f"{P}.{DS_GONE}"):
            c.delete_table(t.reference)
        print(f"  {DS_GONE} was undropped, so it cannot be deleted for 7 days; its tables are deleted, delete the empty"
              " dataset after that")
    if os.path.exists(STATE):
        os.remove(STATE)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

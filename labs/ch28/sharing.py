"""Chapter 28, sharing and clean rooms: the steps run.sh calls one by one (python sharing.py <step>).

Part 1, BigQuery sharing (formerly Analytics Hub) in EU: an exchange, a listing of a dataset of trips by zone and day
from the real history, and a subscription that gives the council a linked dataset with no copy. Part 2, a data
clean room in europe-west4 (a clean room in EU turns its listings metadata-only, see the spike): a zone-level table
copied from EU, a view with an aggregation threshold (privacy unit bike_id, threshold 50), the clean room, its
listing and a subscription, then what the council can and cannot ask. The council's side is simulated in the same
project. Everything is deleted at the end (run.sh calls `cleanup`, also after a failure).
"""
import json
import os
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run, size

P = config.PROJECT
EW4 = config.REGION
AH = f"https://analyticshub.googleapis.com/v1/projects/{P}/locations"
SHARE = "nl_scratch_ch28_share"            # EU: what Northlight shares
LINKED = "nl_scratch_ch28_council"         # EU: the council's linked dataset
BUILD = "nl_scratch_ch28_build"            # EU: where the zone-level table is built
DCR_DATA = "nl_scratch_ch28_ew4"           # europe-west4: the clean room's copy and view
DCR_LINKED = "nl_scratch_ch28_council_dcr" # europe-west4: the council's linked dataset in the clean room
EXCHANGE = "nl_ch28_exchange"
CLEAN_ROOM = "nl_ch28_clean_room"
POLICY = '{"aggregation_threshold_policy": {"threshold": 50, "privacy_unit_column": "bike_id"}}'


def _ds(ds_id, location):
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{ds_id}")
    ds.location = location
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    return c.create_dataset(ds, exists_ok=True)


def _show(what, st, body, keys=None):
    if st != 200:
        print(f"{what}: HTTP {st} {json.dumps(body.get('error', body) if isinstance(body, dict) else body)[:400]}")
        return False
    if keys:
        print(f"{what}: OK " + ", ".join(f"{k}={json.dumps(body.get(k))}" for k in keys))
    else:
        print(f"{what}: OK")
    return True


def _q(sql, location, label=None):
    c = bigquery.Client(project=P, credentials=clients.creds(), location=location)
    job = c.query(sql, job_config=bigquery.QueryJobConfig(labels={"lab": "ch28"}, use_query_cache=False))
    rows = list(job.result())
    if label:
        print(f"{label}: {clients.job_line(job)}")
    return rows


def share_setup():
    """The dataset Northlight shares: trips per zone per day in 2022, from the real history."""
    c = clients.bq()
    _ds(SHARE, config.BQ_LOCATION)
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{SHARE}.trips_by_zone_day` AS
        SELECT z.zone_id, DATE(t.start_date) AS day, COUNT(*) AS trips
        FROM `{P}.{config.CORE}.trips_history` t
        JOIN `{P}.{config.CORE}.stations` s ON s.id = t.start_station_id
        JOIN `{P}.{config.CORE}.zones` z ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude))
        WHERE t.start_date >= TIMESTAMP '2022-01-01' AND t.start_date < TIMESTAMP '2023-01-01'
        GROUP BY 1, 2""", label="trips_by_zone_day for 2022 (zones, never docks)")
    t = c.get_table(f"{P}.{SHARE}.trips_by_zone_day")
    print(f"  {t.num_rows:,} rows, {size(t.num_bytes)}")


def exchange():
    """An exchange in EU, a listing of the share dataset, a subscription: the council's linked dataset."""
    st, d = rest("POST", f"{AH}/eu/dataExchanges", {"displayName": "Northlight open data for the council",
                                                     "description": "Trips by zone and day (chapter 28)"},
                 params={"dataExchangeId": EXCHANGE})
    _show(f"exchange {EXCHANGE} in eu", st, d)
    st, d = rest("POST", f"{AH}/eu/dataExchanges/{EXCHANGE}/listings", {
        "displayName": "Trips by zone and day",
        "description": "Northlight trip counts per zone per day; the trip history is London's real cycle hire data.",
        "bigqueryDataset": {"dataset": f"projects/{P}/datasets/{SHARE}"}}, params={"listingId": "trips_by_zone_day"})
    _show("listing trips_by_zone_day (the whole dataset)", st, d, ["state"])
    t0 = time.time()
    st, d = rest("POST", f"{AH}/eu/dataExchanges/{EXCHANGE}/listings/trips_by_zone_day:subscribe", {
        "destinationDataset": {"datasetReference": {"projectId": P, "datasetId": LINKED}, "location": config.BQ_LOCATION,
                               "description": "The council's linked dataset (simulated in the same project)"}})
    _show(f"subscribe: linked dataset {LINKED}", st, d)
    print(f"  {time.time() - t0:.1f} s")


def linked():
    """The linked dataset: reads without a copy, refuses writes, sees changes at once."""
    c = clients.bq()
    ds = c.get_dataset(f"{P}.{LINKED}")
    print(f"linked dataset {LINKED}: type {ds._properties.get('type')}, linkedDatasetSource"
          f" {json.dumps(ds._properties.get('linkedDatasetSource', {}))}")
    t = c.get_table(f"{P}.{LINKED}.trips_by_zone_day")
    print(f"  its table: {t.num_rows:,} rows, numBytes {t.num_bytes:,}, physical"
          f" {t._properties.get('numTotalPhysicalBytes', 'not reported')}")
    rows = _q(f"""SELECT zone_id, SUM(trips) AS trips FROM `{P}.{LINKED}.trips_by_zone_day`
        GROUP BY 1 ORDER BY 2 DESC LIMIT 3""", config.BQ_LOCATION, label="the council's busiest zones in 2022")
    for r in rows:
        print(f"  {r.zone_id}: {r.trips:,} trips")
    try:
        _q(f"DELETE FROM `{P}.{LINKED}.trips_by_zone_day` WHERE TRUE", config.BQ_LOCATION)
        print("a DELETE through the linked dataset: ran")
    except Exception as e:      # noqa: BLE001
        print(f"a DELETE through the linked dataset: REFUSED {err(e)[:240]}")
    try:
        _q(f"CREATE TABLE `{P}.{LINKED}.mine` AS SELECT 1 AS x", config.BQ_LOCATION)
        print("a new table in the linked dataset: made")
    except Exception as e:      # noqa: BLE001
        print(f"a new table in the linked dataset: REFUSED {err(e)[:240]}")
    run(c, f"INSERT INTO `{P}.{SHARE}.trips_by_zone_day` VALUES ('z-99', DATE '2026-12-18', 1)",
        label="Northlight adds a row to the source")
    t0 = time.time()
    rows = _q(f"SELECT COUNT(*) AS n FROM `{P}.{LINKED}.trips_by_zone_day` WHERE zone_id = 'z-99'", config.BQ_LOCATION)
    print(f"  the council sees it {time.time() - t0:.1f} s later: {rows[0].n} row (no copy, no refresh)")


def zone_table():
    """The clean room's data: one row per trip in June 2022 with zones and the hour, bike_id as the privacy unit."""
    c = clients.bq()
    _ds(BUILD, config.BQ_LOCATION)
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{BUILD}.zone_trips_2022_06` AS
        WITH zs AS (SELECT s.id, z.zone_id FROM `{P}.{config.CORE}.stations` s
                    JOIN `{P}.{config.CORE}.zones` z ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude)))
        SELECT a.zone_id AS start_zone, b.zone_id AS end_zone, EXTRACT(HOUR FROM t.start_date) AS start_hour,
               t.bike_id, t.duration
        FROM `{P}.{config.CORE}.trips_history` t JOIN zs a ON a.id = t.start_station_id JOIN zs b ON b.id = t.end_station_id
        WHERE t.start_date >= TIMESTAMP '2022-06-01' AND t.start_date < TIMESTAMP '2022-07-01'""",
        label="zone_trips_2022_06 in EU (zones and hour; no docks, no times, no rental ids)")
    t = c.get_table(f"{P}.{BUILD}.zone_trips_2022_06")
    print(f"  {t.num_rows:,} rows, {size(t.num_bytes)}")
    _ds(DCR_DATA, EW4)
    t0 = time.time()
    job = c.copy_table(f"{P}.{BUILD}.zone_trips_2022_06", f"{P}.{DCR_DATA}.zone_trips_2022_06",
                       job_config=bigquery.CopyJobConfig(write_disposition="WRITE_TRUNCATE", labels={"lab": "ch28"}),
                       location=config.BQ_LOCATION)
    job.result()
    print(f"cross-location copy EU to {EW4}: {time.time() - t0:.1f} s (copy job, location {job.location})")
    _q(f"""CREATE OR REPLACE VIEW `{P}.{DCR_DATA}.council_flows`
        OPTIONS (privacy_policy = '{POLICY}')
        AS SELECT start_zone, end_zone, start_hour, bike_id, duration FROM `{P}.{DCR_DATA}.zone_trips_2022_06`""",
       EW4, label="view council_flows with an aggregation threshold (50 distinct bikes)")


def clean_room():
    # secureDcrEnabled false: ad hoc aggregated queries under the analysis rules. Left out, a region where the new
    # default has arrived makes a templates-only clean room (EU did on 2026-12-17; see labs/verify/ch28_cleanrooms.py)
    st, d = rest("POST", f"{AH}/{EW4}/dataExchanges", {"displayName": "Northlight & the council trip flows",
                                                      "sharingEnvironmentConfig": {"dcrExchangeConfig": {
                                                          "secureDcrEnabled": False}}},
                 params={"dataExchangeId": CLEAN_ROOM})
    _show(f"data clean room {CLEAN_ROOM} in {EW4}", st, d, ["sharingEnvironmentConfig"])
    st, d = rest("POST", f"{AH}/{EW4}/dataExchanges/{CLEAN_ROOM}/listings", {
        "displayName": "Council trip flows June 2022",
        "bigqueryDataset": {"dataset": f"projects/{P}/datasets/{DCR_DATA}",
                            "selectedResources": [{"table": f"projects/{P}/datasets/{DCR_DATA}/tables/council_flows"}]},
        "restrictedExportConfig": {"enabled": True}}, params={"listingId": "council_flows"})
    _show("listing council_flows (the view only, restricted export)", st, d, ["restrictedExportConfig"])
    st, d = rest("GET", f"{AH}/{EW4}/dataExchanges/{CLEAN_ROOM}/listings/council_flows")
    print(f"  read back: allowOnlyMetadataSharing={d.get('allowOnlyMetadataSharing', False)},"
          f" state={d.get('state')}")
    st, d = rest("POST", f"{AH}/{EW4}/dataExchanges/{CLEAN_ROOM}/listings/council_flows:subscribe", {
        "destinationDataset": {"datasetReference": {"projectId": P, "datasetId": DCR_LINKED}, "location": EW4}})
    _show("subscribe to the listing alone", st, d)
    t0 = time.time()
    st, d = rest("POST", f"{AH}/{EW4}/dataExchanges/{CLEAN_ROOM}:subscribe", {
        "destination": f"projects/{P}/locations/{EW4}", "subscription": "nl_ch28_council_sub",
        "destinationDataset": {"datasetReference": {"projectId": P, "datasetId": DCR_LINKED}, "location": EW4}})
    _show("subscribe to the clean room as a whole", st, d)
    for i in range(12):
        try:
            clients.bq().get_table(f"{P}.{DCR_LINKED}.council_flows")
            print(f"  the council's linked view is there {time.time() - t0:.0f} s after the subscribe")
            break
        except Exception:      # noqa: BLE001
            time.sleep(5)


def council_queries():
    lk = f"`{P}.{DCR_LINKED}.council_flows`"
    tries = [
        ("zone to zone flows", f"SELECT WITH AGGREGATION_THRESHOLD start_zone, end_zone, COUNT(*) AS trips FROM {lk}"
                               " GROUP BY start_zone, end_zone ORDER BY trips DESC"),
        ("flows by the hour", f"SELECT WITH AGGREGATION_THRESHOLD start_zone, end_zone, start_hour, COUNT(*) AS trips,"
                              f" AVG(duration) AS avg_s FROM {lk} GROUP BY start_zone, end_zone, start_hour ORDER BY trips DESC"),
        ("3 am flows", f"SELECT WITH AGGREGATION_THRESHOLD start_zone, end_zone, COUNT(*) AS trips FROM {lk}"
                       " WHERE start_hour = 3 GROUP BY start_zone, end_zone ORDER BY trips DESC"),
        ("SELECT *", f"SELECT * FROM {lk} LIMIT 5"),
        ("a plain GROUP BY", f"SELECT start_zone, COUNT(*) AS trips FROM {lk} GROUP BY 1"),
        ("one bike's trips", f"SELECT WITH AGGREGATION_THRESHOLD bike_id, COUNT(*) AS trips FROM {lk} GROUP BY bike_id"),
    ]
    for what, sql in tries:
        try:
            rows = _q(sql, EW4)
            first = dict(rows[0]) if rows else None
            if first:
                first = {k: (round(v, 1) if isinstance(v, float) else v) for k, v in first.items()}
            print(f"  council, {what}: OK {len(rows):,} groups; first {first}")
        except Exception as e:      # noqa: BLE001
            print(f"  council, {what}: REFUSED {err(e)[:240]}")
    rows = _q(f"""SELECT COUNT(*) AS n_groups, COUNTIF(bikes >= 50) AS kept FROM (
          SELECT start_zone, end_zone, start_hour, COUNT(DISTINCT bike_id) AS bikes
          FROM `{P}.{DCR_DATA}.zone_trips_2022_06` GROUP BY 1, 2, 3)""", EW4)
    print(f"  owner's check on the base table: {rows[0].n_groups:,} zone pair x hour groups, {rows[0].kept:,} with at"
          " least 50 distinct bikes")
    rows = _q(f"""SELECT COUNT(*) AS n_groups, COUNTIF(bikes >= 50) AS kept FROM (
          SELECT start_zone, end_zone, COUNT(DISTINCT bike_id) AS bikes
          FROM `{P}.{DCR_DATA}.zone_trips_2022_06` WHERE start_hour = 3 GROUP BY 1, 2)""", EW4)
    print(f"  at 3 am: {rows[0].n_groups:,} zone pairs in the base table, {rows[0].kept:,} with at least 50 bikes")


def query_template():
    """A query template: the council may run only this shape of query (GA since 11 August 2026). This step submits
    and calls approve only; the full approval (routine, routine listing, approve) is in labs/verify/ch28_cleanrooms.py."""
    qt = f"{AH}/{EW4}/dataExchanges/{CLEAN_ROOM}/queryTemplates"
    import subprocess
    me = subprocess.run([clients.GCLOUD, "config", "get-value", "account"], capture_output=True, text=True).stdout.strip()
    # Found in the lab: the body is "name(arguments) AS (query)" with the template's id as the name (a CREATE TABLE
    # FUNCTION statement is refused: "Query template routine name should be same as the template name."), and the
    # primary contact must be the signed-in user ("Primary contact must be the same as the authenticated user's email.")
    body = {"displayName": "Flows from one zone", "description": "Trips from a zone to every other zone, by hour",
            "primaryContact": me,
            "routine": {"routineType": "TABLE_VALUED_FUNCTION", "definitionBody": (
                "flows_from_zone(from_zone STRING) AS ("
                f"SELECT WITH AGGREGATION_THRESHOLD end_zone, start_hour, COUNT(*) AS trips "
                f"FROM `{P}.{DCR_DATA}.council_flows` WHERE start_zone = from_zone GROUP BY end_zone, start_hour)")}}
    st, d = rest("POST", qt, body, params={"queryTemplateId": "flows_from_zone"})
    msg = d.get("error", {}).get("message") if isinstance(d, dict) and "error" in d else d.get("state")
    print(f"query template flows_from_zone: HTTP {st} {str(msg)[:300]}")
    if st != 200:
        return
    for verb in ("submit", "approve"):
        st, d = rest("POST", f"{qt}/flows_from_zone:{verb}", {})
        msg = d.get("error", {}).get("message") if "error" in d else d.get("state")
        print(f"  {verb}: HTTP {st} {str(msg)[:200]}")
    st, d = rest("GET", qt)
    for t in d.get("queryTemplates", []):
        print(f"  template {t['name'].split('/')[-1]}: state {t.get('state')}, routine type"
              f" {t.get('routine', {}).get('routineType')}")
    c = clients.bq()
    for ds in (DCR_DATA, DCR_LINKED):
        print(f"  routines in {ds}: {[r.routine_id for r in c.list_routines(f'{P}.{ds}')]}")


def jobs():
    since = int(os.environ.get("BQP_LAB_START", "0"))
    tb = 0
    for loc in (config.BQ_LOCATION, EW4):
        try:
            rows = _q(f"""SELECT job_type, COUNT(*) AS jobs, COUNTIF(error_result IS NOT NULL) AS refused,
                  SUM(total_bytes_billed) AS billed
                FROM `region-{loc.lower()}`.INFORMATION_SCHEMA.JOBS_BY_USER
                WHERE creation_time >= TIMESTAMP_SECONDS({since})
                  AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch28')
                GROUP BY 1 ORDER BY 1""", loc)
        except Exception as e:      # noqa: BLE001
            print(f"  {loc}: {err(e)[:200]}")
            continue
        for r in rows:
            tb += r.billed or 0
            print(f"  {loc} {r.job_type}: {r.jobs} jobs ({r.refused} refused), billed {size(r.billed or 0)}")
    print(f"  total billed {size(tb)}: USD {tb / 2**40 * 6.25:.4f} at list price, 0 inside the free 1 TiB")


def cleanup():
    for loc in ("eu", EW4):
        st, d = rest("GET", f"{AH}/{loc}/subscriptions")
        for s in d.get("subscriptions", []) if st == 200 else []:
            if "nl_ch28" in s["name"] or "nl_ch28" in json.dumps(s.get("linkedDatasetMap", {})) \
                    or "nl_scratch_ch28" in json.dumps(s):
                s2, _ = rest("DELETE", f"https://analyticshub.googleapis.com/v1/{s['name']}")
                print(f"subscription {s['name'].split('/')[-1]} in {loc} deleted (HTTP {s2})")
        for ex in (EXCHANGE, CLEAN_ROOM):
            st, d = rest("GET", f"{AH}/{loc}/dataExchanges/{ex}/listings")
            for li in d.get("listings", []) if st == 200 else []:
                s2, _ = rest("DELETE", f"https://analyticshub.googleapis.com/v1/{li['name']}")
                print(f"listing {li['name'].split('/')[-1]} in {loc} deleted (HTTP {s2})")
            st, _ = rest("DELETE", f"{AH}/{loc}/dataExchanges/{ex}")
            if st == 200:
                print(f"exchange {ex} in {loc} deleted")
    c = clients.bq()
    for ds in (LINKED, DCR_LINKED, SHARE, BUILD, DCR_DATA):
        try:
            c.delete_dataset(f"{P}.{ds}", delete_contents=True, not_found_ok=True)
            print(f"dataset {ds} deleted")
        except Exception as e:      # noqa: BLE001
            print(f"dataset {ds}: {err(e)[:200]}")
    print(f"datasets named nl_scratch_ch28*: {[d.dataset_id for d in c.list_datasets() if d.dataset_id.startswith('nl_scratch_ch28')]}")
    for loc in ("eu", EW4):
        st, d = rest("GET", f"{AH}/{loc}/dataExchanges")
        print(f"exchanges and clean rooms in {loc}: {[x['name'].split('/')[-1] for x in d.get('dataExchanges', [])]}")
        st, d = rest("GET", f"{AH}/{loc}/subscriptions")
        print(f"subscriptions in {loc}: {[x['name'].split('/')[-1] for x in d.get('subscriptions', [])]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

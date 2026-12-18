"""Live checks for chapter 28: a data clean room in EU created with secureDcrEnabled false (and one with the field
left out), and the API approval of a query template in three steps (routine, routine listing, approve).

Steps (python labs/verify/ch28_cleanrooms.py <step>); run them in one call with VERIFY_CLEANUP=1:
  data       the lab's zone-level table for June 2022, built in EU, and the view council_flows with its aggregation
             threshold (privacy unit bike_id, threshold 50), all in EU
  rooms      clean room nl_ch28_dcr_eu with "secureDcrEnabled": false, and nl_ch28_dcr_eu_default with the field
             left out; each read back
  listing    the view listed in nl_ch28_dcr_eu; the listing read back
  template   query template flows_from_zone: create, submit, then the approver's three steps
  subscribe  the council subscribes to nl_ch28_dcr_eu; what its linked dataset holds
  queries    the council's zone-to-zone query, a plain SELECT, and the template's function
  cleanup    subscriptions, listings, templates, clean rooms, datasets; the listing that proves it
Free: a few queries inside the free tier; sharing costs nothing.
"""
import json
import subprocess
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run, size

P = config.PROJECT
LOC = "eu"
AH = f"https://analyticshub.googleapis.com/v1/projects/{P}/locations/{LOC}"
BUILD = "nl_scratch_ch28_build"
DATA = "nl_scratch_ch28_dcr_eu"            # EU: the clean room's view and the template's function
LINKED = "nl_scratch_ch28_council_eu"      # EU: the council's linked dataset
ROOM = "nl_ch28_dcr_eu"
ROOM_DEFAULT = "nl_ch28_dcr_eu_default"
POLICY = '{"aggregation_threshold_policy": {"threshold": 50, "privacy_unit_column": "bike_id"}}'


def _ds(ds_id):
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{ds_id}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    return c.create_dataset(ds, exists_ok=True)


def _msg(st, d):
    if st == 200:
        return "HTTP 200"
    return f"HTTP {st} {(d.get('error', {}).get('message') if isinstance(d, dict) else str(d))!s:.300}"


def data():
    c = clients.bq()
    _ds(DATA)
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{DATA}.zone_trips_2022_06` AS
        WITH zs AS (SELECT s.id, z.zone_id FROM `{P}.{config.CORE}.stations` s
                    JOIN `{P}.{config.CORE}.zones` z ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude)))
        SELECT a.zone_id AS start_zone, b.zone_id AS end_zone, EXTRACT(HOUR FROM t.start_date) AS start_hour,
               t.bike_id, t.duration
        FROM `{P}.{config.CORE}.trips_history` t JOIN zs a ON a.id = t.start_station_id JOIN zs b ON b.id = t.end_station_id
        WHERE t.start_date >= TIMESTAMP '2022-06-01' AND t.start_date < TIMESTAMP '2022-07-01'""",
        label="zone_trips_2022_06 in EU")
    t = c.get_table(f"{P}.{DATA}.zone_trips_2022_06")
    print(f"  {t.num_rows:,} rows, {size(t.num_bytes)}")
    run(c, f"""CREATE OR REPLACE VIEW `{P}.{DATA}.council_flows` OPTIONS (privacy_policy = '{POLICY}')
        AS SELECT start_zone, end_zone, start_hour, bike_id, duration FROM `{P}.{DATA}.zone_trips_2022_06`""",
        label="view council_flows in EU with an aggregation threshold (50 distinct bikes)")


def rooms():
    for rid, cfg in ((ROOM, {"dcrExchangeConfig": {"secureDcrEnabled": False}}), (ROOM_DEFAULT, {"dcrExchangeConfig": {}})):
        st, d = rest("POST", f"{AH}/dataExchanges", {"displayName": f"Northlight council flows {rid}",
                                                     "sharingEnvironmentConfig": cfg}, params={"dataExchangeId": rid})
        print(f"clean room {rid} in {LOC}, sent sharingEnvironmentConfig {json.dumps(cfg)}: {_msg(st, d)}")
        st, d = rest("GET", f"{AH}/dataExchanges/{rid}")
        print(f"  read back: sharingEnvironmentConfig {json.dumps(d.get('sharingEnvironmentConfig'))}")


def listing():
    st, d = rest("POST", f"{AH}/dataExchanges/{ROOM}/listings", {
        "displayName": "Council trip flows June 2022",
        "bigqueryDataset": {"dataset": f"projects/{P}/datasets/{DATA}",
                            "selectedResources": [{"table": f"projects/{P}/datasets/{DATA}/tables/council_flows"}]},
        "restrictedExportConfig": {"enabled": True}}, params={"listingId": "council_flows"})
    print(f"listing council_flows (the view, restricted export): {_msg(st, d)}")
    st, d = rest("GET", f"{AH}/dataExchanges/{ROOM}/listings/council_flows")
    print(f"  read back: allowOnlyMetadataSharing={d.get('allowOnlyMetadataSharing', False)}, state={d.get('state')}")


def template():
    qt = f"{AH}/dataExchanges/{ROOM}/queryTemplates"
    me = subprocess.run([clients.GCLOUD, "config", "get-value", "account"], capture_output=True, text=True).stdout.strip()
    tvf = ("flows_from_zone(from_zone STRING) AS ("
           "SELECT WITH AGGREGATION_THRESHOLD end_zone, start_hour, COUNT(*) AS trips "
           f"FROM `{P}.{DATA}.council_flows` WHERE start_zone = from_zone GROUP BY end_zone, start_hour)")
    st, d = rest("POST", qt, {"displayName": "Flows from one zone", "primaryContact": me,
                              "description": "Trips from a zone to every other zone, by hour",
                              "routine": {"routineType": "TABLE_VALUED_FUNCTION", "definitionBody": tvf}},
                 params={"queryTemplateId": "flows_from_zone"})
    print(f"query template flows_from_zone: {_msg(st, d)} state {d.get('state') if st == 200 else '-'}")
    st, d = rest("POST", f"{qt}/flows_from_zone:submit", {})
    print(f"  submit: {_msg(st, d)} state {d.get('state') if st == 200 else '-'}")
    # The approver's three steps (query templates page, "Approve a query template", API)
    c = clients.bq()
    try:
        c.query(f"CREATE OR REPLACE TABLE FUNCTION `{P}.{DATA}.{tvf.replace('(from_zone', '`(from_zone', 1)}",
                job_config=bigquery.QueryJobConfig(labels={"lab": "verify-ch28"})).result()
        print("  1. the routine created from the template with a query (CREATE TABLE FUNCTION): OK")
    except Exception as e:      # noqa: BLE001
        print(f"  1. the routine: REFUSED {err(e)[:300]}")
    ds = c.get_dataset(f"{P}.{DATA}")
    ds.access_entries = list(ds.access_entries) + [bigquery.AccessEntry(None, "routine", {
        "projectId": P, "datasetId": DATA, "routineId": "flows_from_zone"})]
    c.update_dataset(ds, ["access_entries"])
    print("     the routine authorised on its own dataset (the page: you must authorize the TVF)")
    st, d = rest("POST", f"{AH}/dataExchanges/{ROOM}/listings", {
        "displayName": "Flows from one zone function",
        "bigqueryDataset": {"dataset": f"projects/{P}/datasets/{DATA}",
                            "selectedResources": [{"routine": f"projects/{P}/datasets/{DATA}/routines/flows_from_zone"}]},
        # a first run without it was refused: "Restricted data egress has to be enabled for listing underneath Data
        # Clean Room."
        "restrictedExportConfig": {"enabled": True}},
        params={"listingId": "flows_from_zone"})
    print(f"  2. the routine listed in the clean room: {_msg(st, d)}")
    st, d = rest("POST", f"{qt}/flows_from_zone:approve", {})
    print(f"  3. approve: {_msg(st, d)} state {d.get('state') if st == 200 else '-'}")
    st, d = rest("GET", f"{qt}/flows_from_zone")
    print(f"  read back: state {d.get('state')}")


def subscribe():
    t0 = time.time()
    st, d = rest("POST", f"{AH}/dataExchanges/{ROOM}:subscribe", {
        "destination": f"projects/{P}/locations/{LOC}", "subscription": "nl_ch28_council_eu_sub",
        "destinationDataset": {"datasetReference": {"projectId": P, "datasetId": LINKED}, "location": config.BQ_LOCATION}})
    print(f"the council subscribes to {ROOM}: {_msg(st, d)}")
    c = clients.bq()
    for i in range(24):
        try:
            tables = [t.table_id for t in c.list_tables(f"{P}.{LINKED}")]
            routines = [r.routine_id for r in c.list_routines(f"{P}.{LINKED}")]
            if tables or routines:
                print(f"  linked dataset {LINKED} after {time.time() - t0:.0f} s: tables {tables}, routines {routines}")
                return
        except Exception:      # noqa: BLE001
            pass
        time.sleep(5)
    print(f"  linked dataset {LINKED}: nothing in it {time.time() - t0:.0f} s after the subscribe")


def queries():
    lk = f"`{P}.{LINKED}.council_flows`"
    for what, sql in (
            ("zone to zone flows", f"SELECT WITH AGGREGATION_THRESHOLD start_zone, end_zone, COUNT(*) AS trips FROM {lk}"
                                   " GROUP BY start_zone, end_zone ORDER BY trips DESC"),
            ("a plain GROUP BY", f"SELECT start_zone, COUNT(*) AS trips FROM {lk} GROUP BY 1"),
            ("the template's function", f"SELECT * FROM `{P}.{LINKED}.flows_from_zone`('z-23') ORDER BY trips DESC")):
        try:
            _, rows = run(clients.bq(), sql)
            print(f"  council, {what}: OK {len(rows):,} groups; first {dict(rows[0]) if rows else None}")
        except Exception as e:      # noqa: BLE001
            print(f"  council, {what}: REFUSED {err(e)[:260]}")


def cleanup():
    st, d = rest("GET", f"{AH}/subscriptions")
    for s in d.get("subscriptions", []) if st == 200 else []:
        if "nl_ch28" in s["name"] or "nl_scratch_ch28" in json.dumps(s):
            s2, _ = rest("DELETE", f"https://analyticshub.googleapis.com/v1/{s['name']}")
            print(f"subscription {s['name'].split('/')[-1]} deleted (HTTP {s2})")
    for room in (ROOM, ROOM_DEFAULT):
        st, d = rest("GET", f"{AH}/dataExchanges/{room}/queryTemplates")
        for t in d.get("queryTemplates", []) if st == 200 else []:
            s2, _ = rest("DELETE", f"https://analyticshub.googleapis.com/v1/{t['name']}")
            print(f"query template {t['name'].split('/')[-1]} deleted (HTTP {s2})")
        st, d = rest("GET", f"{AH}/dataExchanges/{room}/listings")
        for li in d.get("listings", []) if st == 200 else []:
            s2, _ = rest("DELETE", f"https://analyticshub.googleapis.com/v1/{li['name']}")
            print(f"listing {li['name'].split('/')[-1]} deleted (HTTP {s2})")
        st, _ = rest("DELETE", f"{AH}/dataExchanges/{room}")
        print(f"clean room {room}: delete HTTP {st}")
    c = clients.bq()
    for ds in (LINKED, DATA, BUILD):
        try:
            c.delete_dataset(f"{P}.{ds}", delete_contents=True, not_found_ok=True)
            print(f"dataset {ds} deleted")
        except Exception as e:      # noqa: BLE001
            print(f"dataset {ds}: {err(e)[:200]}")
    print(f"listing: datasets named nl_scratch_ch28*: {[d.dataset_id for d in c.list_datasets() if d.dataset_id.startswith('nl_scratch_ch28')]}")
    st, d = rest("GET", f"{AH}/dataExchanges")
    print(f"listing: exchanges and clean rooms in {LOC}: {[x['name'].split('/')[-1] for x in d.get('dataExchanges', [])]}")
    st, d = rest("GET", f"{AH}/subscriptions")
    print(f"listing: subscriptions in {LOC}: {[x['name'].split('/')[-1] for x in d.get('subscriptions', [])]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

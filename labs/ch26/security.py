"""Chapter 26, row and column security: the steps run.sh calls one by one (python security.py <step>).

Three service accounts: the fares team, the operations team and a zone manager. Row access policies give the zone
manager two zones; policy tags guard the payment columns and the rider id; dynamic data masking shows operations a
hash or a default instead of an error; the encryption functions pseudonymise rider ids. The lab signs in as each
account by impersonation. Deleted at the end: the scratch dataset, the taxonomy and its data policies, the accounts
and every grant (run.sh calls `cleanup`, also after a failure).
"""
import json
import os
import subprocess
import sys
import time

import google.oauth2.credentials
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, rest, run

P = config.PROJECT
DS = "nl_scratch_ch26"
TEAMS = {"fares": "nl-ch26-fares", "ops": "nl-ch26-ops", "zone": "nl-ch26-zone"}
SA = {k: f"{v}@{P}.iam.gserviceaccount.com" for k, v in TEAMS.items()}
LOC = "eu"                                 # policy tags and data policies live in the dataset's location
DC = f"https://datacatalog.googleapis.com/v1/projects/{P}/locations/{LOC}"
DP = f"https://bigquerydatapolicy.googleapis.com/v1/projects/{P}/locations/{LOC}"
TAXONOMY = "nl-ch26-northlight"
STATE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch26-{os.environ.get('BQP_LAB_START', '0')}.json")
_TOKENS = {}


def _gcloud(*args):
    return subprocess.run([clients.GCLOUD, *args], capture_output=True, text=True)


def _save(key, value):
    data = json.load(open(STATE)) if os.path.exists(STATE) else {}
    data[key] = value
    json.dump(data, open(STATE, "w"))


def _load():
    return json.load(open(STATE)) if os.path.exists(STATE) else {}


def _as(team):
    if team not in _TOKENS:
        for attempt in range(8):
            r = _gcloud("auth", "print-access-token", f"--impersonate-service-account={SA[team]}")
            if r.returncode == 0:
                break
            time.sleep(15)
        _TOKENS[team] = r.stdout.strip().splitlines()[-1]
    return bigquery.Client(project=P, credentials=google.oauth2.credentials.Credentials(_TOKENS[team]),
                           location=config.BQ_LOCATION)


def _try(team, sql, what, expect_ok=None, wait=0, show=1):
    t0 = time.time()
    while True:
        try:
            if team == "you":
                rows = run(clients.bq(), sql)[1]
            else:
                rows = list(_as(team).query(sql, job_config=bigquery.QueryJobConfig(labels={"lab": "ch26"})).result())
            out, ok = "OK " + "; ".join(str(tuple(r.values())) for r in rows[:show]), True
        except Exception as e:      # noqa: BLE001
            out, ok = f"REFUSED {err(e)[:280]}", False
        if expect_ok is None or ok == expect_ok or time.time() - t0 > wait:
            break
        time.sleep(10)
    late = f" (after {time.time() - t0:.0f} s of retries)" if time.time() - t0 > 5 else ""
    print(f"  {team:5s} {what}: {out}{late}")
    return ok


def setup():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    c.create_dataset(ds, exists_ok=True)
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{DS}.trips` AS
        SELECT t.rental_id, t.rider_id, t.start_date, t.start_station_id, t.end_station_id, t.duration, t.price_pence,
               z.zone_id AS start_zone
        FROM `{P}.{config.CORE}.trips` t
        JOIN `{P}.{config.CORE}.stations` s ON s.id = t.start_station_id
        JOIN `{P}.{config.CORE}.zones` z ON ST_CONTAINS(z.boundary, ST_GEOGPOINT(s.longitude, s.latitude))""",
        label="trips with a start zone")
    run(c, f"CREATE OR REPLACE TABLE `{P}.{DS}.payments` AS SELECT * FROM `{P}.{config.LANDING}.payments_raw`",
        label="payments")
    _, rows = run(c, f"SELECT start_zone, COUNT(*) AS n FROM `{P}.{DS}.trips` GROUP BY 1 ORDER BY 2 DESC LIMIT 2")
    zones = [r.start_zone for r in rows]
    _save("zones", zones)
    print(f"the zone manager will look after the two busiest zones: {zones}")
    for team, sa_id in TEAMS.items():
        r = _gcloud("iam", "service-accounts", "create", sa_id, f"--project={P}",
                    f"--display-name=Chapter 26 {team} (deleted by the lab)")
        print(f"service account for {team}: {'created' if r.returncode == 0 else r.stderr.strip()[-120:]}")
    time.sleep(10)
    me = _gcloud("config", "get-value", "account").stdout.strip()
    d = c.get_dataset(f"{P}.{DS}")
    entries = list(d.access_entries)
    for team in TEAMS:
        for attempt in range(6):
            r = _gcloud("projects", "add-iam-policy-binding", P, f"--member=serviceAccount:{SA[team]}",
                        "--role=roles/bigquery.jobUser", "--condition=None", "--format=none")
            if r.returncode == 0:
                break
            time.sleep(10)
        _gcloud("iam", "service-accounts", "add-iam-policy-binding", SA[team], f"--project={P}", f"--member=user:{me}",
                "--role=roles/iam.serviceAccountTokenCreator", "--format=none")
        entries.append(bigquery.AccessEntry("READER", "userByEmail", SA[team]))
    d.access_entries = entries
    c.update_dataset(d, ["access_entries"])
    print("each account: Job User on the project, READER on the dataset; you: Token Creator on each account")
    time.sleep(60)
    for team in TEAMS:
        _try(team, f"SELECT COUNT(*) FROM `{P}.{DS}.trips`", "count trips (no policies yet)", expect_ok=True, wait=180)


def _ddl(c, sql, label):
    """Run a DDL statement; some (a second row access policy) come back with no byte counts, so print what there is."""
    job, _ = run(c, sql)
    el = (job.ended - job.started).total_seconds() if job.ended and job.started else 0
    print(f"{label}: bytes_billed={job.total_bytes_billed or 0:,} elapsed_s={el:.1f}", flush=True)


def row_policies():
    c = clients.bq()
    zones = _load()["zones"]
    zl = ", ".join(f"'{z}'" for z in zones)
    _ddl(c, f"""CREATE OR REPLACE ROW ACCESS POLICY zone_manager ON `{P}.{DS}.trips`
        GRANT TO ('serviceAccount:{SA['zone']}') FILTER USING (start_zone IN ({zl}))""",
        f"row access policy zone_manager: start_zone IN ({zl})")
    for team in ("zone", "ops", "you"):
        _try(team, f"SELECT COUNT(*) AS trips, COUNT(DISTINCT start_zone) AS zones FROM `{P}.{DS}.trips`",
             "trips and zones it can see")
    _ddl(c, f"""CREATE OR REPLACE ROW ACCESS POLICY operations_all ON `{P}.{DS}.trips`
        GRANT TO ('serviceAccount:{SA['ops']}', 'serviceAccount:{SA['fares']}') FILTER USING (TRUE)""",
        "row access policy operations_all: TRUE for ops and fares")
    for team in ("zone", "ops", "you"):
        _try(team, f"SELECT COUNT(*) AS trips, COUNT(DISTINCT start_zone) AS zones FROM `{P}.{DS}.trips`",
             "trips and zones it can see")
    # INFORMATION_SCHEMA.ROW_ACCESS_POLICIES has the name and the filter but not who is granted (no grantee column:
    # "Unrecognized name: grantee_list"); the rowAccessPolicies API returns the grantees.
    _, rows = run(c, f"""SELECT row_access_policy_name, filter_predicate
        FROM `{P}.{DS}`.INFORMATION_SCHEMA.ROW_ACCESS_POLICIES WHERE table_name = 'trips' ORDER BY 1""")
    for r in rows:
        print(f"  INFORMATION_SCHEMA: policy {r.row_access_policy_name}, filter {r.filter_predicate}")
    st, d = rest("GET", f"https://bigquery.googleapis.com/bigquery/v2/projects/{P}/datasets/{DS}/tables/trips/rowAccessPolicies")
    for p in d.get("rowAccessPolicies", []):
        who = [g.split(":")[-1].split("@")[0] for g in p.get("grantees", [])]
        print(f"  API: policy {p['rowAccessPolicyReference']['policyId']}, grantees {who or 'not returned'}")
    _try("zone", f"SELECT COUNT(*) FROM `{P}.{DS}.trips` WHERE start_zone = 'z-00'",
         "trips in a zone it does not manage (a filter, not an error)")


def taxonomy():
    """A taxonomy in eu with two policy tags, fine-grained access control switched on."""
    st, t = rest("POST", f"{DC}/taxonomies", {"displayName": TAXONOMY,
                                              "description": "Northlight: payment details and rider identity (chapter 26)",
                                              "activatedPolicyTypes": ["FINE_GRAINED_ACCESS_CONTROL"]})
    if st != 200:
        print(f"taxonomy: HTTP {st} {json.dumps(t)[:400]}")
        sys.exit(1)
    print(f"taxonomy {t['displayName']!r} in {LOC}, policy types {t.get('activatedPolicyTypes')}")
    tags = {}
    for name, desc in (("payment_detail", "amount, method and the partner's reference"),
                       ("rider_identity", "the pseudonymous rider id")):
        st, tag = rest("POST", f"https://datacatalog.googleapis.com/v1/{t['name']}/policyTags",
                       {"displayName": name, "description": desc})
        tags[name] = tag["name"]
        print(f"  policy tag {name}: HTTP {st}")
    _save("taxonomy", t["name"])
    _save("tags", tags)


def tag_columns():
    c = clients.bq()
    tags = _load()["tags"]
    for table, cols in (("payments", {"amount_pence": "payment_detail", "method": "payment_detail",
                                      "partner_ref": "payment_detail", "rider_id": "rider_identity"}),
                        ("trips", {"rider_id": "rider_identity"})):
        t = c.get_table(f"{P}.{DS}.{table}")
        schema = []
        for f in t.schema:
            if f.name in cols:
                f = bigquery.SchemaField(f.name, f.field_type, mode=f.mode, description=f.description,
                                         policy_tags=bigquery.PolicyTagList([tags[cols[f.name]]]))
            schema.append(f)
        t.schema = schema
        c.update_table(t, ["schema"])
        print(f"tagged {table}: {cols}")
    q = f"SELECT status, SUM(amount_pence) AS pence FROM `{P}.{DS}.payments` GROUP BY 1 ORDER BY 1 LIMIT 1"
    for team in ("fares", "ops", "you"):
        _try(team, q, "sum amount_pence")
    _try("ops", f"SELECT * EXCEPT (amount_pence, method, partner_ref, rider_id) FROM `{P}.{DS}.payments` LIMIT 1",
         "SELECT * EXCEPT the tagged columns")
    _try("ops", f"SELECT COUNT(*) FROM `{P}.{DS}.payments`", "COUNT(*)")


def fine_grained_reader():
    tags = _load()["tags"]
    pol = {"policy": {"bindings": [{"role": "roles/datacatalog.categoryFineGrainedReader",
                                    "members": [f"serviceAccount:{SA['fares']}"]}]}}
    st, _ = rest("POST", f"https://datacatalog.googleapis.com/v1/{tags['payment_detail']}:setIamPolicy", pol)
    print(f"granted: fares gets Fine-Grained Reader on the policy tag payment_detail (HTTP {st})")
    _try("fares", f"SELECT status, SUM(amount_pence) AS pence FROM `{P}.{DS}.payments` GROUP BY 1 ORDER BY 1",
         "sum amount_pence by status", expect_ok=True, wait=180, show=3)
    _try("fares", f"SELECT payment_id, rider_id FROM `{P}.{DS}.payments` LIMIT 1", "rider_id (another tag)")


def masking():
    """Data policies on the two tags: operations gets a masked value instead of an error."""
    tags = _load()["tags"]
    made = []
    for dp_id, tag, rule in (("nl_ch26_rider_hash", "rider_identity", {"predefinedExpression": "SHA256"}),
                             ("nl_ch26_payment_default", "payment_detail", {"predefinedExpression": "DEFAULT_MASKING_VALUE"})):
        st, d = rest("POST", f"{DP}/dataPolicies", {"dataPolicyId": dp_id, "dataPolicyType": "DATA_MASKING_POLICY",
                                                    "policyTag": tags[tag], "dataMaskingPolicy": rule})
        print(f"data policy {dp_id} on {tag}: {rule['predefinedExpression']} (HTTP {st}"
              f"{'' if st == 200 else ' ' + json.dumps(d)[:300]})")
        if st == 200:
            made.append(d["name"])
            st2, _ = rest("POST", f"https://bigquerydatapolicy.googleapis.com/v1/{d['name']}:setIamPolicy",
                          {"policy": {"bindings": [{"role": "roles/bigquerydatapolicy.maskedReader",
                                                    "members": [f"serviceAccount:{SA['ops']}"]}]}})
            print(f"  granted: ops gets Masked Reader on it (HTTP {st2})")
    _save("data_policies", made)
    q = f"SELECT payment_id, rider_id, amount_pence, method, partner_ref FROM `{P}.{DS}.payments` ORDER BY payment_id LIMIT 2"
    _try("ops", q, "a payment row", expect_ok=True, wait=180, show=2)
    _try("fares", q, "the same row", show=1)
    _try("ops", f"SELECT COUNT(DISTINCT rider_id) AS riders FROM `{P}.{DS}.trips`",
         "distinct riders (hashes still count and join)")
    _try("ops", f"SELECT SUM(amount_pence) FROM `{P}.{DS}.payments`", "SUM(amount_pence) under DEFAULT_MASKING_VALUE")


def encryption():
    """The encryption functions: a keyed pseudonym that joins, and reversible encryption for the fares team."""
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE TABLE `{P}.{DS}.keys` AS
        SELECT 'riders' AS purpose, KEYS.NEW_KEYSET('DETERMINISTIC_AEAD_AES_SIV_CMAC_256') AS keyset
        UNION ALL SELECT 'payments', KEYS.NEW_KEYSET('AEAD_AES_GCM_256')""", label="two keysets in a table")
    _, rows = run(c, f"""WITH k AS (SELECT keyset FROM `{P}.{DS}.keys` WHERE purpose = 'riders')
        SELECT rider_id, TO_BASE64(DETERMINISTIC_ENCRYPT((SELECT keyset FROM k), rider_id, 'rider')) AS rider_key,
               DETERMINISTIC_DECRYPT_STRING((SELECT keyset FROM k),
                 DETERMINISTIC_ENCRYPT((SELECT keyset FROM k), rider_id, 'rider'), 'rider') AS back
        FROM (SELECT DISTINCT rider_id FROM `{P}.{config.CORE}.trips` ORDER BY rider_id LIMIT 2)""",
                  label="DETERMINISTIC_ENCRYPT: the same rider always gets the same key")
    for r in rows:
        print(f"  {r.rider_id} -> {r.rider_key[:32]}... -> {r.back}")
    _, rows = run(c, f"""WITH k AS (SELECT keyset FROM `{P}.{DS}.keys` WHERE purpose = 'riders')
        SELECT COUNT(DISTINCT rider_id) AS riders,
               COUNT(DISTINCT DETERMINISTIC_ENCRYPT((SELECT keyset FROM k), rider_id, 'rider')) AS n_keys
        FROM `{P}.{config.CORE}.trips`""")
    print(f"  {rows[0].riders:,} riders, {rows[0].n_keys:,} distinct keys: one to one, so counts and joins still work")
    _, rows = run(c, f"""WITH k AS (SELECT keyset FROM `{P}.{DS}.keys` WHERE purpose = 'payments')
        SELECT partner_ref, LENGTH(AEAD.ENCRYPT((SELECT keyset FROM k), partner_ref, payment_id)) AS bytes,
               AEAD.ENCRYPT((SELECT keyset FROM k), partner_ref, payment_id)
                 = AEAD.ENCRYPT((SELECT keyset FROM k), partner_ref, payment_id) AS same_twice
        FROM `{P}.{config.LANDING}.payments_raw` ORDER BY payment_id LIMIT 1""", label="AEAD.ENCRYPT: random, so never the same twice")
    r = rows[0]
    print(f"  partner_ref of {len(r.partner_ref)} characters -> {r.bytes} bytes of ciphertext; equal when encrypted"
          f" twice: {r.same_twice}")
    try:
        run(c, "SELECT DLP_DETERMINISTIC_ENCRYPT(DLP_KEY_CHAIN('gcp-kms://projects/p/locations/eu/keyRings/r/cryptoKeys/k',"
               " b'wrapped'), 'r-000123', 'rider', '')")
        print("DLP_DETERMINISTIC_ENCRYPT: ran")
    except Exception as e:      # noqa: BLE001
        print(f"DLP_DETERMINISTIC_ENCRYPT (format-preserving, needs a Cloud KMS key; none made by this lab):"
              f" REFUSED {err(e)[:220]}")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT user_email, COUNT(*) AS jobs, COUNTIF(error_result IS NOT NULL) AS refused,
          SUM(total_bytes_billed) AS billed
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch26')
        GROUP BY 1 ORDER BY 1""")
    for r in rows:
        who = r.user_email.split("@")[0] + " (service account)" if r.user_email.startswith("nl-ch26") else "you"
        print(f"  {who:32s} {r.jobs:3} jobs, {r.refused:2} refused, billed {(r.billed or 0) / 2**20:.0f} MiB")


def cleanup():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted (tables, row access policies, keysets)")
    st, body = rest("GET", f"{DP}/dataPolicies")
    for d in body.get("dataPolicies", []) if st == 200 else []:
        if d["dataPolicyId"].startswith("nl_ch26"):
            s, _ = rest("DELETE", f"https://bigquerydatapolicy.googleapis.com/v1/{d['name']}")
            print(f"data policy {d['dataPolicyId']} deleted (HTTP {s})")
    st, body = rest("GET", f"{DC}/taxonomies")
    for t in body.get("taxonomies", []) if st == 200 else []:
        if t["displayName"] == TAXONOMY:
            s, _ = rest("DELETE", f"https://datacatalog.googleapis.com/v1/{t['name']}")
            print(f"taxonomy {TAXONOMY} deleted with its policy tags (HTTP {s})")
    for team in TEAMS:
        _gcloud("projects", "remove-iam-policy-binding", P, f"--member=serviceAccount:{SA[team]}",
                "--role=roles/bigquery.jobUser", "--condition=None", "--format=none")
        r = _gcloud("iam", "service-accounts", "delete", SA[team], f"--project={P}", "--quiet")
        print(f"service account for {team}: {'deleted' if r.returncode == 0 else 'none to delete'}")
    print(f"datasets named {DS}: {[d.dataset_id for d in c.list_datasets() if d.dataset_id == DS]}")
    st, body = rest("GET", f"{DP}/dataPolicies")
    print(f"data policies in {LOC}: {[d['dataPolicyId'] for d in body.get('dataPolicies', [])] if st == 200 else st}")
    st, body = rest("GET", f"{DC}/taxonomies")
    print(f"taxonomies in {LOC}: {[t['displayName'] for t in body.get('taxonomies', [])] if st == 200 else st}")
    r = _gcloud("iam", "service-accounts", "list", f"--project={P}", "--format=value(email)")
    print(f"service accounts named nl-ch26: {[x for x in r.stdout.split() if x.startswith('nl-ch26')]}")
    r = _gcloud("projects", "get-iam-policy", P, "--format=json")
    print(f"project IAM bindings naming nl-ch26: {r.stdout.count('nl-ch26')}")
    if os.path.exists(STATE):
        os.remove(STATE)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

"""Live checks for chapter 26: INFORMATION_SCHEMA.ROW_ACCESS_POLICIES after a dataset is deleted and made again, the
KMS-wrapped FPE and DLP functions with a key in Cloud KMS location europe, and what a Standard edition reservation
does with row access policies, policy tags and masking.

It reuses the chapter 26 lab (labs/ch26/security.py) for the dataset, the three accounts, the row access policies,
the taxonomy, Fine-Grained Reader and the data masking policies. Run every step in one call (the lab keeps its state
per run): bash labs/verify/run.sh ch26_security api_on build rebuild tags standard_setup kms standard_test rap_again
with VERIFY_CLEANUP=1, so that `cleanup` runs at the end, also after a failure.

Steps:
  api_on / api_off  turn the Data Catalog API on for the policy tags, and off again if this run turned it on
  build             the lab's setup and row access policies, then the view with creation_time
  rebuild           delete the dataset, make it again with the same name and policies, read the view again
  tags              the lab's taxonomy, tagged columns, Fine-Grained Reader for fares, masking for ops
  standard_setup    a Standard edition reservation (baseline 0, autoscale max 50) with QUERY assignments for the
                    fares and ops service accounts only (principal assignments: nobody else's queries move)
  kms               a key ring and key in Cloud KMS location europe; FPE_FF1 and DLP functions round trips
  standard_test     the same reads as fares, ops and you in the Standard reservation, with the job's reservation
  rap_again         the view once more, minutes later
  cleanup           the reservation and assignments, the key version destroyed, the grant on the key removed,
                    then the lab's own cleanup (dataset, taxonomy, data policies, accounts, grants)
Cost: Standard slots for a few queries (pennies); a key version for minutes before its destruction is scheduled
(about USD 0.06 a month, prorated); KMS operations a few hundredths of a cent; queries inside the free tier.
"""
import base64
import datetime as dt
import json
import os
import subprocess
import sys
import time

from google.cloud import bigquery

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ch26"))
import security as lab  # noqa: E402  the chapter 26 lab

from northlight import clients, config  # noqa: E402
from northlight.clients import err, rest, run  # noqa: E402

P = config.PROJECT
DS = lab.DS
RES_API = f"https://bigqueryreservation.googleapis.com/v1/projects/{P}/locations/EU"
RES_ID = "nl-ch26-standard"
RES_NAME = f"projects/{P}/locations/EU/reservations/{RES_ID}"
KMS_LOC = "europe"
RING = "nl-ch26-ring"
KEY = "nl-ch26-kek"
KMS = f"https://cloudkms.googleapis.com/v1/projects/{P}/locations/{KMS_LOC}"
KEY_NAME = f"projects/{P}/locations/{KMS_LOC}/keyRings/{RING}/cryptoKeys/{KEY}"


def _now():
    return dt.datetime.now(dt.timezone.utc)


def _gcloud(*args):
    return subprocess.run([clients.GCLOUD, *args], capture_output=True, text=True)


def api_on():
    r = _gcloud("services", "list", "--enabled", f"--project={P}", "--format=value(config.name)")
    if "datacatalog.googleapis.com" in r.stdout.split():
        print("Data Catalog API already on")
        return
    r = _gcloud("services", "enable", "datacatalog.googleapis.com", f"--project={P}")
    print("Data Catalog API turned on for the policy tags" if r.returncode == 0 else f"enable: {r.stderr[-200:]}")
    lab._save("verify_api_on", True)


def api_off():
    if lab._load().get("verify_api_on"):
        r = _gcloud("services", "disable", "datacatalog.googleapis.com", f"--project={P}", "--quiet")
        print("Data Catalog API turned off again" if r.returncode == 0 else f"disable: {r.stderr[-200:]}")


def _rap(c, title):
    _, rows = run(c, f"""SELECT table_name, row_access_policy_name AS name, creation_time
        FROM `{P}.{DS}`.INFORMATION_SCHEMA.ROW_ACCESS_POLICIES ORDER BY 2, 3""")
    print(f"{title}: {len(rows)} rows in INFORMATION_SCHEMA.ROW_ACCESS_POLICIES")
    for r in rows:
        print(f"  {r.table_name}.{r.name} created {r.creation_time:%Y-%m-%d %H:%M:%S} UTC")
    t = c.get_table(f"{P}.{DS}.trips")
    print(f"  the table trips now: created {t.created:%Y-%m-%d %H:%M:%S} UTC")


def build():
    lab.setup()
    lab.row_policies()
    _rap(clients.bq(), "after the first build")


def rebuild():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted {_now():%H:%M:%S} UTC; made again with the same name")
    lab.setup()
    lab.row_policies()
    _rap(c, "after delete and rebuild")


def tags():
    lab.taxonomy()
    lab.tag_columns()
    lab.fine_grained_reader()
    lab.masking()


def standard_setup():
    # a first try without ignoreIdleSlots was refused: "STANDARD Reservation can not share idle slots, please set
    # ignore_idle_slots to true."
    st, r = rest("POST", f"{RES_API}/reservations", {"edition": "STANDARD", "slotCapacity": 0, "ignoreIdleSlots": True,
                                                     "autoscale": {"maxSlots": 50}}, params={"reservationId": RES_ID})
    if st != 200:
        raise SystemExit(f"create reservation: HTTP {st} {json.dumps(r)[:300]}")
    print(f"reservation {RES_ID}: edition {r.get('edition')}, baseline {r.get('slotCapacity', 0)},"
          f" autoscale max {r.get('autoscale', {}).get('maxSlots')}, created {_now():%H:%M:%S} UTC")
    for team in ("fares", "ops"):
        st, a = rest("POST", f"{RES_API}/reservations/{RES_ID}/assignments",
                     {"assignee": f"projects/{P}", "jobType": "QUERY",
                      "principal": f"principal://iam.googleapis.com/projects/-/serviceAccounts/{lab.SA[team]}"})
        print(f"  QUERY assignment for the {team} account only: HTTP {st}"
              f"{'' if st == 200 else ' ' + json.dumps(a)[:300]} {_now():%H:%M:%S} UTC")
    lab._save("standard_made", _now().isoformat())


def _reservation_of(job_id):
    _, rows = run(clients.bq(), f"""SELECT reservation_id, error_result.reason AS reason
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT WHERE job_id = '{job_id}'""")
    return (str(rows[0].reservation_id).split(".")[-1] if rows and rows[0].reservation_id else "on demand")


def _in_standard(team, sql, what, override=False):
    """Run as a team (or you); print OK or REFUSED and the reservation the job ran in."""
    c = clients.bq() if team == "you" else lab._as(team)
    cfg = bigquery.QueryJobConfig(labels={"lab": "verify-ch26"}, use_query_cache=False)
    if override:
        cfg.reservation = RES_NAME
    job = None
    try:
        job = c.query(sql, job_config=cfg)
        rows = list(job.result())
        out = "OK " + "; ".join(str(tuple(r.values())) for r in rows[:2])
    except Exception as e:      # noqa: BLE001
        out = f"REFUSED {err(e)[:300]}"
    time.sleep(3)
    where = _reservation_of(job.job_id) if job else "no job"
    print(f"  {team:5s} {what}: {out} [reservation: {where}]")
    return where


def kms():
    st, _ = rest("POST", f"{KMS}/keyRings", {}, params={"keyRingId": RING})
    print(f"key ring {RING} in {KMS_LOC}: HTTP {st}{' (already there)' if st == 409 else ''}")
    st, k = rest("POST", f"{KMS}/keyRings/{RING}/cryptoKeys",
                 {"purpose": "ENCRYPT_DECRYPT", "destroyScheduledDuration": "86400s",
                  "labels": {"lab": "verify-ch26"}}, params={"cryptoKeyId": KEY})
    print(f"key {KEY} (symmetric, software): HTTP {st}{'' if st == 200 else ' ' + json.dumps(k)[:200]}")
    me = _gcloud("config", "get-value", "account").stdout.strip()
    r = _gcloud("kms", "keys", "add-iam-policy-binding", KEY, f"--keyring={RING}", f"--location={KMS_LOC}",
                f"--project={P}", f"--member=user:{me}", "--role=roles/cloudkms.cryptoKeyDecrypterViaDelegation",
                "--format=none")
    print("you: Cloud KMS CryptoKey Decrypter Via Delegation on the key" if r.returncode == 0
          else f"grant on key: {r.stderr[-200:]}")
    time.sleep(60)
    c = clients.bq()
    uri = f"gcp-kms://{KEY_NAME}"
    # (1) FPE_FF1 with a wrapped keyset, on a 16-digit card-like number as an array of digits
    try:
        job, rows = run(c, f"""DECLARE kms STRING DEFAULT '{uri}';
            DECLARE wrapped BYTES;
            SET wrapped = (SELECT KEYS.NEW_WRAPPED_KEYSET(kms, 'FPE_FF1', metadata => '{{"radix": 10, "input_length": 16}}'));
            WITH d AS (SELECT [4,5,3,9,1,4,8,8,0,3,4,3,6,4,6,7] AS plain),
            e AS (SELECT plain, FPE_ENCRYPT(KEYS.KEYSET_CHAIN(kms, wrapped), plain, b'card') AS enc FROM d)
            SELECT ARRAY_TO_STRING(ARRAY(SELECT CAST(x AS STRING) FROM UNNEST(plain) x WITH OFFSET o ORDER BY o), '') AS plain,
                   ARRAY_TO_STRING(ARRAY(SELECT CAST(x AS STRING) FROM UNNEST(enc) x WITH OFFSET o ORDER BY o), '') AS enc,
                   ARRAY_TO_STRING(ARRAY(SELECT CAST(x AS STRING) FROM UNNEST(FPE_DECRYPT(KEYS.KEYSET_CHAIN(kms, wrapped), enc, b'card')) x
                                         WITH OFFSET o ORDER BY o), '') AS back,
                   LENGTH(wrapped) AS wrapped_bytes FROM e""", label="FPE_FF1 with a KMS-wrapped keyset")
        r = rows[0]
        print(f"  {r.plain} -> {r.enc} ({len(r.enc)} digits) -> {r.back}; round trip {'equal' if r.plain == r.back else 'DIFFERENT'};"
              f" wrapped keyset {r.wrapped_bytes} bytes")
    except Exception as e:      # noqa: BLE001
        print(f"FPE_FF1 with a KMS-wrapped keyset: REFUSED {err(e)[:300]}")
    dlp()


def dlp():
    c = clients.bq()
    uri = f"gcp-kms://{KEY_NAME}"
    # (2) DLP_DETERMINISTIC_ENCRYPT and _DECRYPT with a wrapped key: 32 random bytes encrypted by the KMS key
    st, w = rest("POST", f"https://cloudkms.googleapis.com/v1/{KEY_NAME}:encrypt",
                 {"plaintext": base64.b64encode(os.urandom(32)).decode()})
    print(f"a wrapped key: 32 random bytes encrypted with {KEY} (HTTP {st}, {len(base64.b64decode(w.get('ciphertext', '')))} bytes)")
    # The wrapped key must be a literal or a query parameter: FROM_BASE64(...) in its place was refused, "Argument 2
    # to BIGQUERYGOOGLESQL:DLP_KEY_CHAIN must be a literal or query parameter"
    wrapped = bigquery.ScalarQueryParameter("wrapped", "BYTES", base64.b64decode(w.get("ciphertext", "")))
    try:
        # DLP_KEY_CHAIN must sit directly inside each call: a key chain from a WITH clause was refused, "The STRUCT
        # input to dlp encryption functions must be the direct output of DLP_KEY_CHAIN function without transformations"
        k = f"DLP_KEY_CHAIN('{uri}', @wrapped)"
        job, rows = run(c, f"""SELECT DLP_DETERMINISTIC_ENCRYPT({k}, 'r-000123', '', 'rider') AS enc,
                   DLP_DETERMINISTIC_ENCRYPT({k}, 'r-000123', 'RID', 'rider') AS with_surrogate,
                   DLP_DETERMINISTIC_DECRYPT({k}, DLP_DETERMINISTIC_ENCRYPT({k}, 'r-000123', '', 'rider'), '', 'rider') AS back,
                   DLP_DETERMINISTIC_ENCRYPT({k}, 'r-000123', '', 'rider') = DLP_DETERMINISTIC_ENCRYPT({k}, 'r-000123', '', 'rider') AS same""",
                        label="DLP_DETERMINISTIC_ENCRYPT with a KMS-wrapped key", query_parameters=[wrapped])
        r = rows[0]
        print(f"  'r-000123' -> {r.enc!r} ({len(r.enc)} characters); with surrogate 'RID': {r.with_surrogate!r};"
              f" decrypted {r.back!r}; same value twice: {r.same}")
    except Exception as e:      # noqa: BLE001
        print(f"DLP functions with a KMS-wrapped key: REFUSED {err(e)[:300]}")


def standard_test():
    made = dt.datetime.fromisoformat(lab._load()["standard_made"])
    wait = 300 - (_now() - made).total_seconds()
    if wait > 0:
        print(f"waiting {wait:.0f} s: the assignments page asks for 5 minutes before the first query")
        time.sleep(wait)
    trips, pay = f"`{P}.{DS}.trips`", f"`{P}.{DS}.payments`"
    print("control, no policies on the table:")
    for team in ("ops", "fares"):
        _in_standard(team, f"SELECT COUNT(*) FROM `{P}.{config.CORE}.stations`", "count core stations")
    _in_standard("you", f"SELECT COUNT(*) FROM `{P}.{config.CORE}.stations`", "count core stations (query names the reservation)", override=True)
    print("a table with row access policies:")
    _in_standard("ops", f"SELECT COUNT(*) FROM {trips}", "count trips (row policy TRUE for ops)")
    _in_standard("you", f"SELECT COUNT(*) FROM {trips}", "count trips (no policy for you)", override=True)
    print("policy tags (fares holds Fine-Grained Reader on payment_detail):")
    _in_standard("fares", f"SELECT SUM(amount_pence) FROM {pay}", "sum amount_pence")
    _in_standard("fares", f"SELECT COUNT(*) FROM {pay}", "count payments (no tagged column read)")
    print("data masking (ops holds Masked Reader):")
    _in_standard("ops", f"SELECT payment_id, rider_id, amount_pence FROM {pay} ORDER BY payment_id LIMIT 1", "a masked payment row")
    print("the same reads on demand, as you (job-level reservation 'none' is not used; you have no assignment):")
    _in_standard("you", f"SELECT COUNT(*) FROM {trips}", "count trips on demand")


def standard_crypto():
    """The encryption functions in a Standard reservation (the editions page does not list them), as you, with the
    reservation named on the query only."""
    st, r = rest("POST", f"{RES_API}/reservations", {"edition": "STANDARD", "slotCapacity": 0, "ignoreIdleSlots": True,
                                                     "autoscale": {"maxSlots": 50}}, params={"reservationId": RES_ID})
    print(f"reservation {RES_ID} (Standard, autoscale max 50, no assignment): HTTP {st} at {_now():%H:%M:%S} UTC")
    # a first try straight after the create was refused ("project does not have the reservation in the data
    # region"): a new reservation takes minutes to be usable, as in standard_test
    time.sleep(300)
    for what, sql in (
            ("AEAD.ENCRYPT with a new keyset", "SELECT LENGTH(AEAD.ENCRYPT(KEYS.NEW_KEYSET('AEAD_AES_GCM_256'), 'r-000123', 'rider'))"),
            ("DETERMINISTIC_ENCRYPT round trip", """WITH k AS (SELECT KEYS.NEW_KEYSET('DETERMINISTIC_AEAD_AES_SIV_CMAC_256') AS ks)
                SELECT DETERMINISTIC_DECRYPT_STRING(ks, DETERMINISTIC_ENCRYPT(ks, 'r-000123', 'rider'), 'rider') FROM k"""),
            ("FPE_ENCRYPT with a raw FPE_FF1 keyset", """SELECT ARRAY_LENGTH(FPE_ENCRYPT(KEYS.NEW_KEYSET('FPE_FF1',
                metadata => '{"radix": 10, "input_length": 16}'), [4,5,3,9,1,4,8,8,0,3,4,3,6,4,6,7], b'card'))""")):
        _in_standard("you", sql, what, override=True)


def rap_again():
    _rap(clients.bq(), f"again at {_now():%H:%M} UTC")


def cleanup():
    st, b = rest("GET", f"{RES_API}/reservations/{RES_ID}/assignments")
    for a in b.get("assignments", []) if st == 200 else []:
        s2, _ = rest("DELETE", f"https://bigqueryreservation.googleapis.com/v1/{a['name']}")
        print(f"assignment deleted (HTTP {s2}) {_now():%H:%M:%S} UTC")
    for attempt in range(8):
        st, b = rest("DELETE", f"{RES_API}/reservations/{RES_ID}")
        if st < 300 or st == 404:
            break
        time.sleep(15)
    print(f"reservation {RES_ID}: {'deleted' if st < 300 else 'not there' if st == 404 else f'HTTP {st}'} {_now():%H:%M:%S} UTC")
    st, b = rest("GET", f"https://cloudkms.googleapis.com/v1/{KEY_NAME}/cryptoKeyVersions")
    for v in b.get("cryptoKeyVersions", []) if st == 200 else []:
        if v.get("state") == "ENABLED":
            s2, d = rest("POST", f"https://cloudkms.googleapis.com/v1/{v['name']}:destroy", {})
            print(f"key version {v['name'].split('/')[-1]}: destroy requested (HTTP {s2}), state {d.get('state')},"
                  f" destroyed at {d.get('destroyTime', '?')[:16]} UTC")
    me = _gcloud("config", "get-value", "account").stdout.strip()
    r = _gcloud("kms", "keys", "remove-iam-policy-binding", KEY, f"--keyring={RING}", f"--location={KMS_LOC}",
                f"--project={P}", f"--member=user:{me}", "--role=roles/cloudkms.cryptoKeyDecrypterViaDelegation",
                "--format=none")
    print("grant on the key removed" if r.returncode == 0 else "grant on the key: none to remove")
    api = lab._load().get("verify_api_on")
    lab.cleanup()
    if api:
        r = _gcloud("services", "disable", "datacatalog.googleapis.com", f"--project={P}", "--quiet")
        print("Data Catalog API turned off again" if r.returncode == 0 else f"disable: {r.stderr[-200:]}")
    st, b = rest("GET", f"{RES_API}/reservations")
    print(f"listing: reservations in EU {[x['name'].split('/')[-1] for x in b.get('reservations', [])]}")
    st, b = rest("GET", f"https://cloudkms.googleapis.com/v1/{KEY_NAME}/cryptoKeyVersions")
    print(f"listing: versions of {KEY} {[(v['name'].split('/')[-1], v['state']) for v in b.get('cryptoKeyVersions', [])]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

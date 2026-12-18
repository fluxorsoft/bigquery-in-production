"""Chapter 31, generative AI and vector search in SQL: the steps run.sh calls one by one (python genai.py <step>).

Everything goes through one Cloud resource connection in `EU` (the dataset's location), whose service account gets
Vertex AI User on the project and Storage Object Viewer on the raw bucket for the lab, both removed at the end.
"""
import io
import json
import os
import subprocess
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, run, sql_file

HERE = os.path.dirname(os.path.abspath(__file__))
P = config.PROJECT
SCRATCH = "nl_scratch_ch31"
CONN_ID = "nl-ch31-ai"
CONN = f"{P}.eu.{CONN_ID}"
CONN_API = f"https://bigqueryconnection.googleapis.com/v1/projects/{P}/locations/eu/connections"
ENDPOINT = "gemini-3.5-flash-lite"           # the documented default for AI.GENERATE, named here on purpose
EMBED_ENDPOINT = "text-embedding-005"
PHOTO_PREFIX = "northlight/photos/dt=2026-12-14"
NAMES = dict(scratch=SCRATCH, connection=CONN, endpoint=ENDPOINT, embed_endpoint=EMBED_ENDPOINT)
TOKENS_FILE = os.path.join(os.environ.get("TEMP", "/tmp"), f"nl-ch31-tokens-{os.environ.get('BQP_LAB_START', '0')}.json")


def _sql(name, **extra):
    return sql_file(os.path.join(HERE, name), **NAMES, **extra)


def _gcloud(*args):
    return subprocess.run([clients.GCLOUD, *args, f"--project={P}", "--quiet"], capture_output=True, text=True)


def _conn_sa():
    st, body = clients.rest("GET", f"{CONN_API}/{CONN_ID}")
    return body["cloudResource"]["serviceAccountId"] if st == 200 else None


# ---- set up ------------------------------------------------------------------------------------------------------

def setup():
    c = clients.bq()
    c.delete_dataset(f"{P}.{SCRATCH}", delete_contents=True, not_found_ok=True)
    ds = bigquery.Dataset(f"{P}.{SCRATCH}")
    ds.location, ds.labels = config.BQ_LOCATION, dict(config.LABELS)
    ds.default_table_expiration_ms = 24 * 3600 * 1000
    c.create_dataset(ds)
    run(c, _sql("feedback_sample.sql"), label="300 feedback rows")
    _, rows = run(c, f"SELECT COUNT(*) n, COUNT(DISTINCT text) d, COUNTIF(rating <= 2) low,"
                     f" SUM(LENGTH(text)) chars FROM `{P}.{SCRATCH}.ch31_feedback`")
    r = rows[0]
    print(f"  {r.n} rows, {r.d} distinct texts, {r.low} rated 1 or 2, {r.chars:,} characters in all")
    clients.rest("DELETE", f"{CONN_API}/{CONN_ID}")
    st, body = clients.rest("POST", CONN_API, {"friendlyName": "Northlight chapter 31: Gemini and embeddings",
                                               "cloudResource": {}}, params={"connectionId": CONN_ID})
    if st >= 300:
        raise SystemExit(f"create connection: HTTP {st} {body}")
    sa = body["cloudResource"]["serviceAccountId"]
    print(f"connection eu.{CONN_ID} created; its service account {sa}")
    # Vertex AI User on the project: the connection calls Gemini and the embedding model as this account
    for attempt in range(12):
        r = _gcloud("projects", "add-iam-policy-binding", P, f"--member=serviceAccount:{sa}",
                    "--role=roles/aiplatform.user", "--condition=None", "--format=none")
        if r.returncode == 0:
            break
        if attempt == 0:
            print(f"  grant refused for now: {r.stderr.strip().splitlines()[-1][:160]} (waiting)")
        time.sleep(10)
    else:
        raise SystemExit(f"grant Vertex AI User: {r.stderr.strip()[-300:]}")
    print("granted Vertex AI User (roles/aiplatform.user) on the project to the connection's service account")
    b = clients.gcs().bucket(config.BUCKET)
    pol = b.get_iam_policy(requested_policy_version=3)
    pol.bindings.append({"role": "roles/storage.objectViewer", "members": {f"serviceAccount:{sa}"}})
    b.set_iam_policy(pol)
    print("granted Storage Object Viewer on the raw bucket to the connection's service account (for the photos)")
    print("waiting 60 s for the grants to take effect")
    time.sleep(60)


# ---- damage photos: a handful of small synthetic images in the raw bucket --------------------------------------

def _draw(flat=False, cut=False, no_saddle=False, chain_off=False):
    from PIL import Image, ImageDraw
    im = Image.new("RGB", (640, 420), (214, 221, 226))
    d = ImageDraw.Draw(im)
    d.rectangle([0, 330, 640, 420], fill=(120, 124, 128))                          # pavement
    rear, front, r = (170, 280), (470, 280), 95
    for (x, y) in (rear, front):
        squash = 28 if flat and (x, y) == front else 0
        d.ellipse([x - r, y - r + squash, x + r, y + r], outline=(25, 25, 25), width=14)
        d.ellipse([x - 12, y - 12, x + 12, y + 12], fill=(90, 90, 90))
        for k in range(0, 360, 30):
            import math
            d.line([x, y, x + (r - 8) * math.cos(math.radians(k)), y + (r - 8) * math.sin(math.radians(k))],
                   fill=(150, 150, 150), width=2)
    seat, bb, head = (250, 140), (300, 280), (430, 130)
    col = (196, 74, 52)
    for a, b in ((rear, bb), (rear, seat), (seat, bb), (bb, head), (seat, (420, 165)), (head, front)):
        d.line([a, b], fill=col, width=12)
    if not no_saddle:
        d.rounded_rectangle([212, 118, 290, 136], radius=8, fill=(30, 30, 30))
    d.line([seat, (250, 118)], fill=(60, 60, 60), width=8)
    d.line([head, (440, 95)], fill=(60, 60, 60), width=8)
    d.line([(400, 92), (490, 92)], fill=(30, 30, 30), width=10)                     # handlebar
    d.line([(488, 100), (505, 125)], fill=(30, 30, 30), width=5)                    # brake lever
    if cut:   # cable from the lever, cut and hanging loose half way down
        d.line([(505, 125), (500, 170), (492, 200)], fill=(20, 20, 20), width=4)
        d.line([(474, 232), (470, 255)], fill=(20, 20, 20), width=4)
        d.line([(486, 205), (498, 214)], fill=(20, 20, 20), width=2)
    else:
        d.line([(505, 125), (500, 170), (480, 230), (470, 255)], fill=(20, 20, 20), width=4)
    d.rectangle([455, 250, 485, 262], fill=(70, 70, 70))                            # brake calliper
    if chain_off:
        d.arc([150, 255, 330, 330], 10, 200, fill=(60, 60, 60), width=4)
        d.line([(200, 330), (290, 345)], fill=(60, 60, 60), width=4)
    else:
        d.line([rear[0], rear[1] - 18, bb[0], bb[1] - 18], fill=(60, 60, 60), width=4)
        d.line([rear[0], rear[1] + 18, bb[0], bb[1] + 18], fill=(60, 60, 60), width=4)
    d.ellipse([bb[0] - 22, bb[1] - 22, bb[0] + 22, bb[1] + 22], outline=(60, 60, 60), width=5)
    buf = io.BytesIO()
    im.save(buf, "PNG")
    return buf.getvalue()


PHOTOS = {"photo-302037-ok.png": {}, "photo-302379-chain-off.png": {"chain_off": True},
          "photo-303001-brake-cable-cut.png": {"cut": True}, "photo-303308-flat-front.png": {"flat": True},
          "photo-304508-no-saddle.png": {"no_saddle": True},
          "photo-300585-cable-cut-and-flat.png": {"cut": True, "flat": True}}


def photos():
    """Six small synthetic photos (drawn by this script, not real photos), kept in the raw bucket for chapters 9
    and 31. The file names say what was drawn, so the model's answer can be checked."""
    b = clients.gcs().bucket(config.BUCKET)
    total = 0
    for name, kw in PHOTOS.items():
        data = _draw(**kw)
        b.blob(f"{PHOTO_PREFIX}/{name}").upload_from_string(data, content_type="image/png")
        total += len(data)
    print(f"uploaded {len(PHOTOS)} PNG photos, {total / 1024:.0f} KiB in all, to gs://.../{PHOTO_PREFIX}/")


# ---- the AI functions --------------------------------------------------------------------------------------------

def _save_tokens(key, prompt, out, thoughts=0, calls=0):
    data = json.load(open(TOKENS_FILE)) if os.path.exists(TOKENS_FILE) else {}
    data[key] = {"prompt": prompt, "output": out, "thoughts": thoughts, "calls": calls}
    json.dump(data, open(TOKENS_FILE, "w"))


def ai_generate():
    c = clients.bq()
    t0 = time.time()
    run(c, _sql("ai_generate.sql"), label="AI.GENERATE on 300 rows")
    print(f"  wall clock {time.time() - t0:.0f} s")
    t = f"`{P}.{SCRATCH}.ch31_feedback_ai`"
    _, rows = run(c, f"""SELECT COUNT(*) n, COUNTIF(ai.status = '') ok, COUNTIF(ai.status != '') failed,
        SUM(CAST(JSON_VALUE(ai.full_response, '$.usage_metadata.prompt_token_count') AS INT64)) p,
        SUM(CAST(JSON_VALUE(ai.full_response, '$.usage_metadata.candidates_token_count') AS INT64)) o,
        SUM(IFNULL(CAST(JSON_VALUE(ai.full_response, '$.usage_metadata.thoughts_token_count') AS INT64), 0)) th,
        ANY_VALUE(JSON_VALUE(ai.full_response, '$.model_version')) mv,
        ANY_VALUE(NULLIF(ai.status, '')) any_error FROM {t}""")
    r = rows[0]
    if r.p is None:   # field names differ between versions: look for camelCase
        _, rows = run(c, f"""SELECT
            SUM(CAST(JSON_VALUE(ai.full_response, '$.usageMetadata.promptTokenCount') AS INT64)) p,
            SUM(CAST(JSON_VALUE(ai.full_response, '$.usageMetadata.candidatesTokenCount') AS INT64)) o,
            SUM(IFNULL(CAST(JSON_VALUE(ai.full_response, '$.usageMetadata.thoughtsTokenCount') AS INT64), 0)) th,
            ANY_VALUE(JSON_VALUE(ai.full_response, '$.modelVersion')) mv FROM {t}""")
        r2 = rows[0]
        p, o, th, mv = r2.p, r2.o, r2.th, r2.mv
    else:
        p, o, th, mv = r.p, r.o, r.th, r.mv
    print(f"  {r.n} calls: {r.ok} answered, {r.failed} failed" + (f" (e.g. {r.any_error[:160]})" if r.any_error else ""))
    print(f"  model version {mv}; tokens: prompt {p or 0:,}, output {o or 0:,}, thinking {th or 0:,}")
    _save_tokens("ai_generate", p or 0, o or 0, th or 0, r.n)
    _, rows = run(c, f"SELECT ai.topic, ai.sentiment, COUNT(*) n FROM {t} GROUP BY 1, 2 ORDER BY n DESC LIMIT 8")
    print("  topic and sentiment, most common first:")
    for x in rows:
        print(f"    {x.topic} / {x.sentiment}: {x.n}")
    _, rows = run(c, f"""SELECT text, ai.topic, ai.sentiment, ai.vehicle_id FROM {t}
        ORDER BY feedback_id LIMIT 4""")
    print("  a sample:")
    for x in rows:
        print(f"    \"{x.text}\" -> topic={x.topic}, sentiment={x.sentiment}, vehicle_id={x.vehicle_id}")
    _, rows = run(c, f"""SELECT COUNTIF(REGEXP_CONTAINS(text, r'\\b3\\d{{5}}\\b')) named,
        COUNTIF(REGEXP_CONTAINS(text, r'\\b3\\d{{5}}\\b')
                AND CAST(REGEXP_EXTRACT(text, r'\\b(3\\d{{5}})\\b') AS INT64) = ai.vehicle_id) matched FROM {t}""")
    print(f"  vehicle id: {rows[0].matched} of the {rows[0].named} texts that name a vehicle got the right id back")


def ml_generate_text():
    c = clients.bq()
    _, rows = run(c, _sql("ml_generate_text.sql"), label="remote model + ML.GENERATE_TEXT on 5 rows")
    for x in rows:
        print(f"  \"{x.text}\"\n    -> {(x.reply or '').strip()} {('[' + x.status + ']') if x.status else ''}")


def ai_classify():
    c = clients.bq()
    t0 = time.time()
    run(c, _sql("ai_classify.sql"), label="AI.CLASSIFY on 300 rows")
    print(f"  wall clock {time.time() - t0:.0f} s")
    _, rows = run(c, f"""SELECT k.topic, COUNT(*) n, COUNTIF(k.topic = g.ai.topic) same_as_generate
        FROM `{P}.{SCRATCH}.ch31_feedback_class` k JOIN `{P}.{SCRATCH}.ch31_feedback_ai` g USING (feedback_id)
        GROUP BY 1 ORDER BY n DESC""")
    tot = sum(x.n for x in rows)
    same = sum(x.same_as_generate for x in rows)
    for x in rows:
        print(f"  {x.topic}: {x.n} (AI.GENERATE gave the same topic for {x.same_as_generate})")
    print(f"  AI.CLASSIFY and AI.GENERATE agree on {same} of {tot} rows")
    _, rows = run(c, f"""SELECT k.text, k.topic AS classify, g.ai.topic AS generate
        FROM `{P}.{SCRATCH}.ch31_feedback_class` k JOIN `{P}.{SCRATCH}.ch31_feedback_ai` g USING (feedback_id)
        WHERE k.topic IS DISTINCT FROM g.ai.topic ORDER BY k.feedback_id LIMIT 3""")
    for x in rows:
        print(f"  disagree: \"{x.text}\" classify={x.classify} generate={x.generate}")


def ai_if_score():
    c = clients.bq()
    t0 = time.time()
    run(c, _sql("ai_if_score.sql"), label="AI.IF filter + AI.SCORE")
    print(f"  wall clock {time.time() - t0:.0f} s")
    _, rows = run(c, f"SELECT COUNT(*) n FROM `{P}.{SCRATCH}.ch31_safety`")
    print(f"  AI.IF kept {rows[0].n} of 300 rows as a safety risk")
    _, rows = run(c, f"""SELECT text, ROUND(urgency, 1) AS urgency, COUNT(*) OVER (PARTITION BY text) AS copies
        FROM `{P}.{SCRATCH}.ch31_safety` QUALIFY ROW_NUMBER() OVER (PARTITION BY text ORDER BY feedback_id) = 1
        ORDER BY urgency DESC, text LIMIT 5""")
    print("  most urgent (AI.SCORE, 1 to 10):")
    for x in rows:
        print(f"    {x.urgency}: \"{x.text}\"")
    _, rows = run(c, f"""SELECT ROUND(MIN(urgency), 1) lo, ROUND(MAX(urgency), 1) hi,
        COUNT(DISTINCT REGEXP_REPLACE(text, r'\\d+', '#')) templates FROM `{P}.{SCRATCH}.ch31_safety`""")
    print(f"  urgency from {rows[0].lo} to {rows[0].hi}; the kept rows come from {rows[0].templates} comment templates")


def ai_agg():
    c = clients.bq()
    _, rows = run(c, _sql("ai_agg.sql"), label="AI.AGG per channel")
    for x in rows:
        print(f"  {x.channel} ({x.rows_read} rows rated 1 or 2):")
        for line in (x.summary or "").strip().splitlines():
            if line.strip():
                print(f"    {line.strip()}")


def embeddings():
    c = clients.bq()
    t0 = time.time()
    run(c, _sql("embeddings.sql"), label="remote embedding model + ML.GENERATE_EMBEDDING on 300 rows")
    print(f"  wall clock {time.time() - t0:.0f} s")
    _, rows = run(c, f"""SELECT COUNT(*) n, COUNTIF(status = '') ok, ANY_VALUE(ARRAY_LENGTH(embedding)) dims
        FROM `{P}.{SCRATCH}.ch31_feedback_emb`""")
    print(f"  {rows[0].ok} of {rows[0].n} rows embedded, {rows[0].dims} dimensions each")
    for q in ("the brakes do not work properly", "I was charged twice"):
        _, rows = run(c, _sql("vector_search.sql", question=q), label=f"VECTOR_SEARCH '{q}'")
        for x in rows:
            print(f"    {x.distance}  \"{x.text}\"")


def vector_index():
    c = clients.bq()
    try:
        run(c, _sql("vector_index.sql"), label="CREATE VECTOR INDEX on 300 rows")
    except Exception as e:  # noqa: BLE001
        print(f"CREATE VECTOR INDEX: REFUSED {err(e)[:300]}")
        return
    time.sleep(20)
    _, rows = run(c, f"""SELECT index_name, index_status, coverage_percentage, last_refresh_time,
        disable_reason FROM `{P}.{SCRATCH}`.INFORMATION_SCHEMA.VECTOR_INDEXES""")
    for x in rows:
        print(f"  {x.index_name}: status={x.index_status} coverage={x.coverage_percentage}%"
              f" disable_reason={x.disable_reason}")
    job, rows = run(c, _sql("vector_search.sql", question="the brakes do not work properly"))
    stats = (job._properties.get("statistics", {}).get("query", {}).get("vectorSearchStatistics", {}))
    print(f"  VECTOR_SEARCH after the index: index usage mode {stats.get('indexUsageMode')};"
          f" reasons {[r.get('message', '')[:140] for r in stats.get('indexUnusedReasons', [])]}")


def photo_check():
    c = clients.bq()
    uris = "[" + ", ".join(f"'gs://{config.BUCKET}/{PHOTO_PREFIX}/{n}'" for n in PHOTOS) + "]"
    t0 = time.time()
    _, rows = run(c, _sql("photos.sql", uris=uris), label="AI.GENERATE on 6 ObjectRef photos")
    print(f"  wall clock {time.time() - t0:.0f} s")
    p = o = th = 0
    for x in rows:
        a = x.ai
        fr = a.get("full_response") or {}
        if isinstance(fr, str):
            fr = json.loads(fr)
        um = fr.get("usage_metadata") or fr.get("usageMetadata") or {}
        p += um.get("prompt_token_count", um.get("promptTokenCount", 0))
        o += um.get("candidates_token_count", um.get("candidatesTokenCount", 0))
        th += um.get("thoughts_token_count", um.get("thoughtsTokenCount", 0))
        name = x.uri.rsplit("/", 1)[-1]
        print(f"  {name}: brake_cable_cut={a.get('brake_cable_cut')} tyre_flat={a.get('tyre_flat')}"
              f" other={(a.get('other_damage') or '')[:110]!r}" + (f" [{a.get('status')}]" if a.get("status") else ""))
    print(f"  tokens: prompt {p:,}, output {o:,}, thinking {th:,}")
    _save_tokens("photos", p, o, th, len(rows))


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT job_type, statement_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch31')
        GROUP BY 1, 2 ORDER BY 1, 2""")
    for r in rows:
        print(f"  {r.job_type} {r.statement_type}: {r.jobs} jobs, billed {(r.billed or 0) / 2**20:.0f} MiB,"
              f" slot time {(r.slot_ms or 0) / 1000:,.0f} s")
    if os.path.exists(TOKENS_FILE):
        for k, v in json.load(open(TOKENS_FILE)).items():
            print(f"  measured tokens, {k}: {v['calls']} calls, prompt {v['prompt']:,}, output {v['output']:,},"
                  f" thinking {v['thoughts']:,}")
    print("  AI.CLASSIFY, AI.IF, AI.SCORE, AI.AGG and the embeddings return no token counts; docs/spend.md"
          " estimates them from the characters sent")


def cleanup():
    c = clients.bq()
    c.delete_dataset(f"{P}.{SCRATCH}", delete_contents=True, not_found_ok=True)
    print(f"dataset {SCRATCH} deleted (tables, the two remote models, the vector index)")
    sa = _conn_sa()
    if sa:
        r = _gcloud("projects", "remove-iam-policy-binding", P, f"--member=serviceAccount:{sa}",
                    "--role=roles/aiplatform.user", "--condition=None", "--format=none")
        print("project grant removed" if r.returncode == 0 else f"project grant: {r.stderr.strip()[-200:]}")
        b = clients.gcs().bucket(config.BUCKET)
        pol = b.get_iam_policy(requested_policy_version=3)
        pol.bindings = [x for x in pol.bindings if f"serviceAccount:{sa}" not in x["members"]]
        b.set_iam_policy(pol)
        print("bucket grant removed")
        st, _ = clients.rest("DELETE", f"{CONN_API}/{CONN_ID}")
        print(f"connection eu.{CONN_ID} deleted (HTTP {st})")
    st, body = clients.rest("GET", CONN_API)
    print(f"connections in eu named nl-ch31: {[x['name'].split('/')[-1] for x in body.get('connections', []) if 'nl-ch31' in x['name']]}")
    print(f"datasets named {SCRATCH}: {[d.dataset_id for d in c.list_datasets() if d.dataset_id == SCRATCH]}")
    if sa:
        r = _gcloud("projects", "get-iam-policy", P, "--format=json")
        print(f"project IAM bindings for the connection's account: {r.stdout.count(sa)}")
        pol = clients.gcs().bucket(config.BUCKET).get_iam_policy(requested_policy_version=3)
        print(f"bucket IAM bindings for the connection's account: {str(pol.bindings).count(sa)}")
    if os.path.exists(TOKENS_FILE):
        os.remove(TOKENS_FILE)
    print(f"kept on purpose: the {len(PHOTOS)} synthetic photos under gs://.../{PHOTO_PREFIX}/ (part of the raw zone)")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

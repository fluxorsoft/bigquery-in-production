"""Clients for the labs.

Credentials come from gcloud (`gcloud auth print-access-token`, under the configuration named in .env), refreshed
whenever they expire, so the labs use exactly the account and configuration you chose and never Application
Default Credentials by surprise. Quota is billed to your project.
"""
import datetime
import shutil
import subprocess
import time

import google.auth.credentials

from northlight import config

GCLOUD = shutil.which("gcloud.cmd") or shutil.which("gcloud") or "gcloud"


class GcloudCredentials(google.auth.credentials.CredentialsWithQuotaProject):
    """User credentials taken from gcloud; refreshed before the token expires (at most every 45 minutes)."""

    def __init__(self, quota_project_id=None):
        super().__init__()
        self._quota_project_id = quota_project_id

    def refresh(self, request):
        self.token = subprocess.check_output([GCLOUD, "auth", "print-access-token"], text=True).strip()
        # gcloud may hand back a cached token that expires soon: ask Google how long this one has left
        left = 45 * 60
        try:
            import requests
            r = requests.get("https://oauth2.googleapis.com/tokeninfo", params={"access_token": self.token},
                             timeout=30)
            left = min(left, int(r.json().get("expires_in", left)) - 60)
        except Exception:      # noqa: BLE001 fall back to the 45 minutes
            pass
        self.expiry = (datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
                       + datetime.timedelta(seconds=max(left, 60)))

    def with_quota_project(self, quota_project_id):
        return GcloudCredentials(quota_project_id)


_CREDS = None


def creds() -> GcloudCredentials:
    global _CREDS
    if _CREDS is None:
        _CREDS = GcloudCredentials(config.PROJECT)
        _CREDS.refresh(None)
    return _CREDS


def bq():
    from google.cloud import bigquery
    return bigquery.Client(project=config.PROJECT, credentials=creds(), location=config.BQ_LOCATION)


def gcs():
    from google.cloud import storage
    return storage.Client(project=config.PROJECT, credentials=creds())


def rest(method, url, body=None, params=None):
    """A REST call with the same credentials, for APIs the labs reach without a client library."""
    import requests
    c = creds()
    if not c.valid:
        c.refresh(None)
    h = {"Authorization": f"Bearer {c.token}", "x-goog-user-project": config.PROJECT,
         "Content-Type": "application/json"}
    r = requests.request(method, url, headers=h, json=body, params=params, timeout=120)
    try:
        return r.status_code, r.json()
    except ValueError:
        return r.status_code, r.text


def gib(n) -> str:
    return "0" if n is None else f"{n / 2**30:.2f} GiB"


def mib(n) -> str:
    return "0" if n is None else f"{n / 2**20:.1f} MiB"


def size(n) -> str:
    """Bytes in the unit a person reads: MiB under 1 GiB, GiB above."""
    if n is None:
        return "0"
    return f"{n / 2**30:.2f} GiB" if n >= 2**30 else f"{n / 2**20:.1f} MiB"


def job_line(job) -> str:
    """One line with what a query job read, billed, used and took: the numbers the book prints."""
    el = (job.ended - job.started).total_seconds() if job.ended and job.started else 0
    return (f"bytes_processed={job.total_bytes_processed:,} bytes_billed={job.total_bytes_billed:,}"
            f" ({size(job.total_bytes_billed)}) slot_ms={job.slot_millis or 0:,} elapsed_s={el:.1f}"
            f" cache_hit={job.cache_hit}")


def run(client, sql, label=None, **cfg):
    """Run a query with a 50 GiB maximum bytes billed (the labs' guard rail) and print its job line."""
    import os
    from google.cloud import bigquery
    cfg.setdefault("maximum_bytes_billed", 50 * 2**30)
    if os.environ.get("BQP_LAB"):     # every lab labels its jobs, so INFORMATION_SCHEMA.JOBS can add them up
        cfg.setdefault("labels", {"lab": os.environ["BQP_LAB"]})
    job = client.query(sql, job_config=bigquery.QueryJobConfig(**cfg))
    rows = list(job.result())
    if label:
        print(f"{label}: {job_line(job)}", flush=True)
    return job, rows


def wait(seconds):
    time.sleep(seconds)


def step(text):
    print(f"\n== {text}", flush=True)


def err(e) -> str:
    """An exception as one line: its class and the first line of its message (no stack trace)."""
    import re
    msg = getattr(e, "message", None) or str(e)
    msg = re.sub(r"^(GET|POST|PUT|PATCH|DELETE) \S+: ", "", msg.splitlines()[0] if msg else "")
    return f"{type(e).__name__}: {msg}"


def sql_file(path, **params) -> str:
    """Read a .sql file and fill in {project}, {core}, {landing} and any other names given."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    names = {"project": config.PROJECT, "core": config.CORE, "landing": config.LANDING, "marts": config.MARTS,
             "bucket": config.BUCKET}
    names.update(params)
    return text.format(**names)

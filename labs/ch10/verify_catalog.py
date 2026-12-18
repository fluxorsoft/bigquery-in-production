"""Chapter 10, live checks after proofreading, part (b) again (python labs/ch10/verify_catalog.py <step>).
Reuses open_tables.py; only two things differ:

second_catalog: a second catalog over the same europe-west4 bucket WITHOUT a primary location, then the catalogs
                listed on the global and the europe-west4 regional endpoint (is the primary location what keeps
                nl_ch10_lake off the regional list?); the second catalog is deleted at once.
spark_dml:      open_tables.spark with the job's CREATE TABLE carrying
                'gcp.biglake.bigquery-dml.enabled' = 'true' (the only change to fleet_telemetry.py).
Everything else (APIs, bucket, catalog, network, service account, BigQuery reads, teardown) is open_tables.py's.
"""
import os
import shutil
import sys
import tempfile

from labs.ch10 import open_tables as A
from northlight import config
from northlight.clients import rest

P = config.PROJECT
SECOND = "nl_ch10_lake_noprimary"


def _list(host):
    st, body = rest("GET", f"https://{host}/iceberg/v1/restcatalog/extensions/projects/{P}/catalogs")
    return st, [c["name"].split("/")[-1] for c in body.get("iceberg-catalogs", body.get("catalogs", []))]


def second_catalog():
    body = {"catalog-type": "CATALOG_TYPE_BIGLAKE", "credential-mode": "CREDENTIAL_MODE_END_USER",
            "default-location": f"gs://{A.LAKE_BUCKET}/warehouse2", "description": "chapter 10 check, no primary location"}
    st, cat = rest("POST", f"{A.BL}/extensions/projects/{P}/catalogs", body, params={"iceberg-catalog-id": SECOND})
    print(f"create catalog {SECOND} over the same bucket, no primary_location: HTTP {st}")
    if st != 200:
        print(f"  {str(cat)[:300]}")
        return
    st, cat = rest("GET", f"{A.BL}/extensions/projects/{P}/catalogs/{SECOND}")
    show = {k: v for k, v in cat.items() if k not in ("create-time", "update-time", "name")}
    print(f"  read back: {show}".replace(A.LAKE_BUCKET, "<project>-nl-ch10-lake"))
    st, cat = rest("GET", f"{A.BL}/extensions/projects/{P}/catalogs/{A.CATALOG}")
    print(f"  {A.CATALOG} for comparison: replicas {cat.get('replicas')}, storage-regions {cat.get('storage-regions')}")
    for host in ("biglake.googleapis.com", f"biglake.{A.REGION}.rep.googleapis.com"):
        st, names = _list(host)
        print(f"  list catalogs on {host}: HTTP {st}, {sorted(names)}")
    st, _ = rest("DELETE", f"{A.BL}/extensions/projects/{P}/catalogs/{SECOND}")
    print(f"  {SECOND} deleted: HTTP {st}")


def cleanup_second():
    st, _ = rest("DELETE", f"{A.BL}/extensions/projects/{P}/catalogs/{SECOND}")
    if st in (200, 204):
        print(f"catalog {SECOND} deleted")


def spark_dml():
    tmp = tempfile.mkdtemp(prefix="nl-ch10-")
    try:
        os.makedirs(os.path.join(tmp, "labs", "ch10", "spark"))
        os.makedirs(os.path.join(tmp, "northlight"))
        for f in ("__init__.py", "gen.py"):
            shutil.copy(os.path.join(A.REPO, "northlight", f), os.path.join(tmp, "northlight", f))
        src = open(os.path.join(A.REPO, "labs", "ch10", "spark", "fleet_telemetry.py"), encoding="utf-8").read()
        old = "TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')"
        new = ("TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd',"
               " 'gcp.biglake.bigquery-dml.enabled' = 'true')")
        assert old in src
        open(os.path.join(tmp, "labs", "ch10", "spark", "fleet_telemetry.py"), "w", encoding="utf-8").write(
            src.replace(old, new))
        print(f"the job's CREATE TABLE now ends: {new}")
        A.REPO = tmp
        A.spark()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    globals()[sys.argv[1]]()

"""Chapter 5 (and 1), live check after proofreading: what the public dataset itself says about its source and
licence. The Marketplace listing opens only in a signed-in console; the dataset and table metadata can be read
through the BigQuery API (datasets.get, tables.get). Free, creates nothing."""
from northlight import clients

BASE = "https://bigquery.googleapis.com/bigquery/v2/projects/bigquery-public-data/datasets/london_bicycles"

st, d = clients.rest("GET", BASE)
print(f"datasets.get london_bicycles: HTTP {st}; location {d.get('location')}; description {d.get('description')!r};"
      f" labels {d.get('labels')}")
for t in ("cycle_hire", "cycle_stations"):
    st, d = clients.rest("GET", f"{BASE}/tables/{t}")
    print(f"tables.get {t}: HTTP {st}; description {d.get('description')!r}; rows {int(d.get('numRows', 0)):,}")
    for f in d.get("schema", {}).get("fields", [])[:3]:
        print(f"  column {f['name']}: description {f.get('description')!r}")

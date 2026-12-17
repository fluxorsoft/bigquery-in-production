"""Write Northlight's generated data as the files its partners and systems would send, and upload them.

Layout under the raw-zone bucket (gs://<project>-northlight-raw/northlight/...), all paths Hive-style where a
day applies, so external tables can read the day as a column later:

    zones/zones.csv                               the 30 zones as WKT polygons
    vehicles/vehicles.csv                         the 6,000 bikes, e-bikes and scooters
    vans/vans.csv                                 the 12 rebalancing vans
    trips/dt=YYYY-MM-DD/trips.parquet             trips, the history's columns plus Northlight's own
    payments/dt=YYYY-MM-DD/payments_YYYYMMDD.csv  the payment partner's nightly file
    memberships/dt=YYYY-MM-DD/memberships.jsonl   the memberships snapshot at the end of the day (nested JSON)
    weather/dt=YYYY-MM-DD/weather.csv             hourly weather
    rebalancing/dt=YYYY-MM-DD/jobs.csv            the vans' jobs
    feedback/dt=YYYY-MM-DD/feedback.jsonl         rider feedback
    formats/payments_YYYYMMDD.{csv,jsonl,parquet,avro,orc}   one day in every format (chapter 5)
    bad/payments_YYYYMMDD_bad.csv                 the same day with broken rows (chapter 5)
    manifest.json                                 row counts per file, for the load checks
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import os
from typing import Sequence

import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq

from northlight import gen

TRIP_SCHEMA = pa.schema([
    ("rental_id", pa.int64()), ("duration", pa.int64()), ("duration_ms", pa.int64()), ("bike_id", pa.int64()),
    ("bike_model", pa.string()), ("end_date", pa.timestamp("us", tz="UTC")), ("end_station_id", pa.int64()),
    ("end_station_name", pa.string()), ("start_date", pa.timestamp("us", tz="UTC")), ("start_station_id", pa.int64()),
    ("start_station_name", pa.string()), ("end_station_logical_terminal", pa.int64()),
    ("start_station_logical_terminal", pa.int64()), ("end_station_priority_id", pa.int64()),
    ("vehicle_type", pa.string()), ("rider_id", pa.string()), ("is_member", pa.bool_()), ("price_pence", pa.int64()),
])
PAYMENT_SCHEMA = pa.schema([
    ("payment_id", pa.string()), ("rental_id", pa.int64()), ("rider_id", pa.string()), ("amount_pence", pa.int64()),
    ("currency", pa.string()), ("method", pa.string()), ("status", pa.string()),
    ("paid_at", pa.timestamp("us", tz="UTC")), ("partner_ref", pa.string()),
])
PAYMENT_AVRO = {
    "type": "record", "name": "Payment", "namespace": "northlight",
    "fields": [
        {"name": "payment_id", "type": "string"}, {"name": "rental_id", "type": ["null", "long"]},
        {"name": "rider_id", "type": "string"}, {"name": "amount_pence", "type": "long"},
        {"name": "currency", "type": "string"}, {"name": "method", "type": "string"},
        {"name": "status", "type": "string"},
        {"name": "paid_at", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "partner_ref", "type": "string"},
    ],
}


def _jsonable(v):
    if isinstance(v, dt.datetime):
        return v.astimezone(gen.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(v, dt.date):
        return v.isoformat()
    return v


def write_csv(path: str, header: Sequence[str], rows) -> int:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    n = 0
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        for r in rows:
            w.writerow([gen._csv(x) for x in (r if isinstance(r, (list, tuple)) else [r[c] for c in header])])
            n += 1
    return n


def write_jsonl(path: str, rows) -> int:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    n = 0
    with open(path, "w", newline="\n", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps({k: _jsonable(v) for k, v in r.items()}, separators=(",", ":")) + "\n")
            n += 1
    return n


def write_parquet(path: str, schema: pa.Schema, rows: list[dict]) -> int:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, path, compression="zstd")
    return table.num_rows


def write_orc(path: str, schema: pa.Schema, rows: list[dict]) -> int:
    """ORC with timestamps written as UTC wall-clock values. The ORC writer looks for a time zone database, which
    Windows does not have: the tzdata package provides one."""
    if not os.environ.get("TZDIR"):
        try:
            import tzdata
            os.environ["TZDIR"] = os.path.join(os.path.dirname(tzdata.__file__), "zoneinfo")
        except ImportError:
            pass
    os.makedirs(os.path.dirname(path), exist_ok=True)
    plain = pa.schema([pa.field(f.name, pa.timestamp("us")) if pa.types.is_timestamp(f.type) else f for f in schema])
    rows = [{k: (v.astimezone(gen.UTC).replace(tzinfo=None) if isinstance(v, dt.datetime) else v)
             for k, v in r.items()} for r in rows]
    table = pa.Table.from_pylist(rows, schema=plain)
    orc.write_table(table, path, compression="zstd")
    return table.num_rows


def write_avro(path: str, rows: list[dict]) -> int:
    from fastavro import parse_schema, writer
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        # a fixed sync marker (normally random) keeps the file byte for byte the same on every run
        writer(f, parse_schema(PAYMENT_AVRO), rows, codec="deflate", sync_marker=hashlib.md5(b"northlight").digest())
    return len(rows)


def build(out: str, stations: Sequence[gen.Station], start: dt.date = gen.GEN_START, n_days: int = 14,
          formats_day: dt.date | None = None) -> dict:
    """Write every file for `n_days` days from `start` under `out`. Returns the manifest (also written)."""
    formats_day = formats_day or start
    zs = gen.zones(stations)
    counts: dict[str, int] = {}
    root = os.path.join(out, "northlight")

    def put(rel, n):
        counts[rel] = n

    put("zones/zones.csv", write_csv(os.path.join(root, "zones/zones.csv"),
        ["zone_id", "name", "boundary_wkt"], [[z.zone_id, z.name, z.wkt] for z in zs]))
    put("vehicles/vehicles.csv", write_csv(os.path.join(root, "vehicles/vehicles.csv"),
        ["bike_id", "vehicle_type", "bike_model", "commissioned_on"],
        [[v.bike_id, v.vehicle_type, v.bike_model, v.commissioned_on] for v in gen.vehicles()]))
    put("vans/vans.csv", write_csv(os.path.join(root, "vans/vans.csv"), ["van_id", "depot_zone", "capacity"],
        [[v.van_id, v.depot_zone, v.capacity] for v in gen.vans(zs)]))
    for day in gen.days(start, n_days):
        d, ymd = day.isoformat(), f"{day:%Y%m%d}"
        ts = gen.trips(day, stations)
        rel = f"trips/dt={d}/trips.parquet"
        put(rel, write_parquet(os.path.join(root, rel), TRIP_SCHEMA, [gen.as_dict(t) for t in ts]))
        pays = gen.payments(day, ts)
        rel = f"payments/dt={d}/payments_{ymd}.csv"
        put(rel, write_csv(os.path.join(root, rel), gen.PAYMENT_COLUMNS, pays))
        rel = f"memberships/dt={d}/memberships.jsonl"
        put(rel, write_jsonl(os.path.join(root, rel), gen.memberships(day)))
        rel = f"weather/dt={d}/weather.csv"
        put(rel, write_csv(os.path.join(root, rel), ["ts", "temp_c", "rain_mm", "wind_kmh", "condition"],
                           gen.weather(day)))
        rel = f"rebalancing/dt={d}/jobs.csv"
        jobs = gen.rebalancing_jobs(day, stations)
        put(rel, write_csv(os.path.join(root, rel), list(jobs[0]), jobs))
        rel = f"feedback/dt={d}/feedback.jsonl"
        put(rel, write_jsonl(os.path.join(root, rel), gen.feedback(day, ts)))
        if day == formats_day:
            ymd_f = f"formats/payments_{ymd}"
            put(f"{ymd_f}.csv", write_csv(os.path.join(root, f"{ymd_f}.csv"), gen.PAYMENT_COLUMNS, pays))
            put(f"{ymd_f}.jsonl", write_jsonl(os.path.join(root, f"{ymd_f}.jsonl"), pays))
            put(f"{ymd_f}.parquet", write_parquet(os.path.join(root, f"{ymd_f}.parquet"), PAYMENT_SCHEMA, pays))
            put(f"{ymd_f}.orc", write_orc(os.path.join(root, f"{ymd_f}.orc"), PAYMENT_SCHEMA, pays))
            put(f"{ymd_f}.avro", write_avro(os.path.join(root, f"{ymd_f}.avro"), pays))
            bad = gen.bad_payment_lines(day, pays)
            rel = f"bad/payments_{ymd}_bad.csv"
            put(rel, write_csv(os.path.join(root, rel), gen.PAYMENT_COLUMNS, bad))
    manifest = {"seed": gen.SEED, "start": start.isoformat(), "days": n_days, "stations": len(stations),
                "rows": counts, "sha256": {}}
    for rel in counts:
        with open(os.path.join(root, rel), "rb") as f:
            manifest["sha256"][rel] = hashlib.sha256(f.read()).hexdigest()
    with open(os.path.join(root, "manifest.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(manifest, f, indent=1, sort_keys=True)
    return manifest


def upload(out: str, bucket_name: str, client) -> tuple[int, int]:
    """Upload everything under out/northlight to gs://bucket/northlight/. Returns (files, bytes)."""
    root = os.path.join(out, "northlight")
    bucket = client.bucket(bucket_name)
    n = size = 0
    for dirpath, _, names in os.walk(root):
        for name in sorted(names):
            path = os.path.join(dirpath, name)
            rel = os.path.relpath(path, out).replace(os.sep, "/")
            bucket.blob(rel).upload_from_filename(path)
            n += 1
            size += os.path.getsize(path)
    return n, size

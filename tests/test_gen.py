import datetime as dt
import json
import os

import pytest

from northlight import files, gen

DAY = dt.date(2026, 12, 2)   # a Wednesday


@pytest.fixture(scope="module")
def stations():
    """90 invented stations on a 9 x 10 grid around a city centre (the labs pass the real ones)."""
    out = []
    for i in range(90):
        out.append(gen.Station(i + 1, f"Station {i + 1}", 51.48 + (i // 9) * 0.006, -0.18 + (i % 9) * 0.015,
                               15 + (i * 7) % 25))
    return out


def test_active_stations_skips_removed_ones():
    rows = [{"id": 2, "name": "B", "latitude": 51.5, "longitude": -0.1, "docks_count": 20, "removal_date": None},
            {"id": 1, "name": "A", "latitude": 51.4, "longitude": -0.2, "docks_count": 10, "removal_date": None},
            {"id": 3, "name": "C", "latitude": 51.4, "longitude": -0.2, "docks_count": 10,
             "removal_date": dt.date(2020, 1, 1)}]
    assert [s.station_id for s in gen.active_stations(rows)] == [1, 2]


def test_zones_cover_every_station_once(stations):
    zs = gen.zones(stations)
    assert [z.zone_id for z in zs] == [f"z-{i:02d}" for i in range(30)]
    assert len({z.name for z in zs}) == 30
    for s in stations:
        assert sum(z.contains(s.lat, s.lon) for z in zs) == 1
    counts = [sum(z.contains(s.lat, s.lon) for s in stations) for z in zs]
    assert min(counts) >= 1
    w = zs[0].wkt
    assert w.startswith("POLYGON((") and w.split("((")[1].split(",")[0] == w.rstrip(")").split(", ")[-1]


def test_fleet_riders_members_vans(stations):
    vs = gen.vehicles()
    assert len(vs) == 6000 == len({v.bike_id for v in vs})
    assert sum(v.vehicle_type == "scooter" for v in vs) == 1200
    assert min(v.bike_id for v in vs) == gen.FIRST_VEHICLE_ID
    assert vs == gen.vehicles()
    m = gen.members()
    assert len(m) == gen.N_MEMBERS and set(m) <= set(gen.riders()) and m == gen.members()
    assert gen.rider_id(123) == "r-000123"
    assert [v.van_id for v in gen.vans(gen.zones(stations))][:2] == ["v-01", "v-02"]


@pytest.mark.parametrize("vtype,member,secs,pence", [
    ("bike", False, 600, 165), ("bike", False, 1801, 330), ("bike", True, 3600, 0), ("bike", True, 3700, 100),
    ("ebike", False, 600, 300), ("ebike", True, 600, 100), ("scooter", False, 61, 150), ("scooter", True, 60, 15),
])
def test_price(vtype, member, secs, pence):
    assert gen.price(vtype, member, secs) == pence


def test_trips_are_deterministic_and_plausible(stations):
    one = gen.trips(DAY, stations)
    assert one == gen.trips(DAY, stations)
    assert one != gen.trips(DAY + dt.timedelta(days=1), stations)
    assert len(one) == gen.trips_per_day(DAY) and 8000 < len(one) < 15000
    ids = {s.station_id for s in stations}
    midnight = dt.datetime(2026, 12, 2, tzinfo=gen.UTC)
    assert len({t.rental_id for t in one}) == len(one)
    assert min(t.rental_id for t in one) > gen.FIRST_RENTAL_ID
    for t in one:
        assert midnight <= t.start_date < midnight + dt.timedelta(days=1)
        assert t.end_date - t.start_date == dt.timedelta(seconds=t.duration) and t.duration_ms == t.duration * 1000
        assert t.start_station_id in ids and t.end_station_id in ids
        assert t.price_pence == gen.price(t.vehicle_type, t.is_member, t.duration)
        assert t.rider_id.startswith("r-")
    # the morning peak is busier than the night
    by_hour = [sum(t.start_date.hour == h for t in one) for h in range(24)]
    assert by_hour[8] > 10 * by_hour[3]
    assert gen.HISTORY_COLUMNS == [
        "rental_id", "duration", "duration_ms", "bike_id", "bike_model", "end_date", "end_station_id",
        "end_station_name", "start_date", "start_station_id", "start_station_name", "end_station_logical_terminal",
        "start_station_logical_terminal", "end_station_priority_id"]


def test_payments_match_trips(stations):
    ts = gen.trips(DAY, stations)
    pays = gen.payments(DAY, ts)
    assert pays == gen.payments(DAY, ts)
    trip_pays = [p for p in pays if p["rental_id"] is not None]
    assert len(trip_pays) == sum(t.price_pence > 0 for t in ts)
    assert len({p["payment_id"] for p in pays}) == len(pays)
    price = {t.rental_id: t.price_pence for t in ts}
    assert all(p["amount_pence"] == price[p["rental_id"]] for p in trip_pays)
    assert {p["status"] for p in pays} <= {"captured", "failed", "refunded"}
    assert all("card_number" not in p for p in pays)


def test_bad_rows(stations):
    pays = gen.payments(DAY, gen.trips(DAY, stations))
    bad = gen.bad_payment_lines(DAY, pays, every=500)
    assert len(bad) == len(pays)
    broken = [r for r in bad if len(r) != 9 or "twelve pounds" in r or "2026-13-45 25:61:00" in r]
    assert len(broken) == len(pays) // 500


def test_memberships_and_changes():
    snap = gen.memberships(DAY)
    assert snap == gen.memberships(DAY)
    assert 3000 < len(snap) <= gen.N_MEMBERS
    assert {m["status"] for m in snap} == {"active", "cancelled"}
    assert all(set(m["preferences"]) == {"marketing_opt_in", "language"} for m in snap)
    changes = gen.membership_changes(DAY)
    assert changes and {c["op"] for c in changes} <= {"I", "U", "D"}


def test_dock_status(stations):
    start = dt.datetime(2026, 12, 17, 8, tzinfo=gen.UTC)
    ev = list(gen.dock_status(stations, start, ticks=3, every_s=5))
    assert len(ev) == 3 * len(stations)
    docks = {s.station_id: s.docks for s in stations}
    for e in ev:
        assert e["bikes_available"] >= 0 and e["empty_docks"] >= 0
        assert e["bikes_available"] + e["ebikes_available"] + e["empty_docks"] == docks[e["dock_id"]]
    assert ev == list(gen.dock_status(stations, start, ticks=3, every_s=5))
    assert ev[-1]["ts"] == start + dt.timedelta(seconds=10)


def test_positions_weather_jobs_feedback(stations):
    start = dt.datetime(2026, 12, 17, 8, tzinfo=gen.UTC)
    pos = list(gen.positions(start, ticks=2, n_vehicles=50, stations=stations))
    assert len(pos) == 100 and {p["vehicle_type"] for p in pos} <= {"ebike", "scooter"}
    w = gen.weather(DAY)
    assert len(w) == 24 and w == gen.weather(DAY)
    jobs = gen.rebalancing_jobs(DAY, stations)
    assert jobs and all(j["finished_at"] > j["started_at"] for j in jobs)
    fb = gen.feedback(DAY, gen.trips(DAY, stations))
    assert 50 < len(fb) < 200 and all(1 <= f["rating"] <= 5 for f in fb)
    assert all("{" not in f["text"] for f in fb)


def test_build_writes_the_same_files_twice(tmp_path, stations):
    m1 = files.build(str(tmp_path / "a"), stations, n_days=2)
    m2 = files.build(str(tmp_path / "b"), stations, n_days=2)
    assert m1["sha256"] == m2["sha256"]
    assert m1["rows"]["zones/zones.csv"] == 30
    assert m1["rows"]["vehicles/vehicles.csv"] == 6000
    for ext in ("csv", "jsonl", "parquet", "orc", "avro"):
        assert m1["rows"][f"formats/payments_20261201.{ext}"] == m1["rows"]["payments/dt=2026-12-01/payments_20261201.csv"]
    with open(tmp_path / "a" / "northlight" / "manifest.json") as f:
        assert json.load(f)["rows"] == m1["rows"]
    assert os.path.exists(tmp_path / "a" / "northlight" / "trips" / "dt=2026-12-02" / "trips.parquet")

"""Northlight City Bikes: everything that happens from "today" onwards, generated from a fixed seed.

Northlight is invented. Its trip history (2015 to January 2023) is London's real cycle hire data, copied from the
BigQuery public dataset in chapter 3. This module makes the rest, in the same shape: trips that continue from the
real stations, the payment partner's nightly files, membership snapshots and changes, dock status and vehicle
positions every few seconds, zones as polygons, vans and their rebalancing jobs, hourly weather and rider feedback.

Every function is deterministic: the same seed, stations and dates give the same rows on every machine, so the
recorded outputs in the labs can be compared with your own. Nothing here touches the network; the labs pass in the
stations they read from BigQuery. Riders are ids such as r-000123 and nothing else: no names, no contact details,
no card numbers. See docs/design.md.
"""
from __future__ import annotations

import bisect
import dataclasses
import datetime as dt
import math
import random
from dataclasses import dataclass
from typing import Iterable, Iterator, Sequence

SEED = 20261217
GEN_START = dt.date(2026, 12, 1)       # the first generated day; the real history ends on 2023-01-15
UTC = dt.timezone.utc

N_BIKES, N_EBIKES, N_SCOOTERS = 4200, 600, 1200     # 6,000 vehicles
N_RIDERS, N_MEMBERS = 12000, 4800
N_VANS = 12
FIRST_VEHICLE_ID = 300001          # above every bike_id in the history
FIRST_RENTAL_ID = 200_000_000      # above every rental_id in the history
ZONE_COLS, ZONE_ROWS = 6, 5        # 30 zones

ZONE_NAMES = [
    "Ashbrook", "Bellmoor", "Calder Quay", "Dunmere", "Eastgate", "Fenwick", "Glenholt", "Harrow Fields",
    "Ivybridge", "Juniper Row", "Kestrel Park", "Larkhill", "Millbank Wharf", "Northlight Central", "Oakvale",
    "Pennington", "Quarry Hill", "Rookwood", "Saltmarsh", "Thornbury", "Upton Cross", "Valewood", "Westerley",
    "Yarrow Green", "Alder Court", "Brightwater", "Copperfield", "Dovecote", "Elmstead", "Foxley",
]

# Trip starts per hour of the day (relative weights): commuter peaks on weekdays, a midday hump at weekends
_WEEKDAY_HOURS = [2, 1, 1, 1, 2, 6, 18, 45, 70, 38, 22, 24, 28, 27, 26, 30, 42, 70, 58, 34, 22, 15, 10, 5]
_WEEKEND_HOURS = [5, 4, 2, 1, 1, 2, 4, 8, 14, 24, 34, 42, 46, 48, 47, 45, 40, 34, 27, 20, 15, 12, 9, 7]
_SPEED_KMH = {"bike": 12.0, "ebike": 16.0, "scooter": 15.0}
_MODEL = {"bike": "CLASSIC", "ebike": "PBSC_EBIKE", "scooter": "SCOOTER"}
_PLANS = [("annual", 9000, 365), ("monthly", 1500, 30), ("student", 1000, 30)]   # name, pence, days

FEEDBACK_TEMPLATES = [
    (1, "The brakes on bike {bike} felt weak going downhill. Please check it."),
    (2, "Dock {station} was full when I arrived, I had to ride to another one and pay extra."),
    (2, "The app charged me twice for one ride, payment {payment}."),
    (1, "Scooter {bike} cut out in the middle of the road. That is dangerous."),
    (3, "Bike {bike} had a flat-ish tyre but I managed."),
    (4, "Quick unlock at {station}, smooth ride."),
    (5, "Great ride along the river, the e-bike was fully charged."),
    (5, "Love the service, I use it every morning to get to work."),
    (2, "No bikes at {station} at 8 in the morning again."),
    (3, "Seat on bike {bike} would not stay up."),
    (4, "Fair price for a short trip."),
    (1, "Chain came off bike {bike} twice."),
]


# ---------------------------------------------------------------------------------------------------------------
# Reference data
# ---------------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Station:
    station_id: int
    name: str
    lat: float
    lon: float
    docks: int


@dataclass(frozen=True)
class Zone:
    zone_id: str
    name: str
    lon_min: float
    lon_max: float
    lat_min: float
    lat_max: float

    @property
    def wkt(self) -> str:
        a, b, c, d = self.lon_min, self.lon_max, self.lat_min, self.lat_max
        return f"POLYGON(({a:.6f} {c:.6f}, {b:.6f} {c:.6f}, {b:.6f} {d:.6f}, {a:.6f} {d:.6f}, {a:.6f} {c:.6f}))"

    def contains(self, lat: float, lon: float) -> bool:
        return self.lon_min <= lon < self.lon_max and self.lat_min <= lat < self.lat_max


@dataclass(frozen=True)
class Vehicle:
    bike_id: int
    vehicle_type: str  # bike, ebike, scooter
    bike_model: str
    commissioned_on: str


@dataclass(frozen=True)
class Van:
    van_id: str
    depot_zone: str
    capacity: int


def _rng(*parts) -> random.Random:
    # A string seed is hashed with SHA-512 by random.Random: the same on every machine and Python run
    return random.Random("-".join(str(p) for p in (SEED,) + parts))


def active_stations(rows: Iterable[dict]) -> list[Station]:
    """Stations from rows of northlight.stations (or the public cycle_stations): the ones not removed."""
    out = [Station(int(r["id"]), str(r["name"]), float(r["latitude"]), float(r["longitude"]), int(r["docks_count"]))
           for r in rows if not r.get("removal_date") and r.get("latitude") is not None]
    return sorted(out, key=lambda s: s.station_id)


def zones(stations: Sequence[Station]) -> list[Zone]:
    """30 rectangles that cover every station: 6 bands west to east by longitude, each cut into 5 by latitude,
    with the cut lines placed so that each zone holds about the same number of stations."""
    pad = 0.002
    by_lon = sorted(stations, key=lambda s: s.lon)
    lon_cuts = [by_lon[0].lon - pad] + [
        (by_lon[i * len(by_lon) // ZONE_COLS - 1].lon + by_lon[i * len(by_lon) // ZONE_COLS].lon) / 2
        for i in range(1, ZONE_COLS)] + [by_lon[-1].lon + pad]
    lat_lo, lat_hi = min(s.lat for s in stations) - pad, max(s.lat for s in stations) + pad
    out, n = [], 0
    for c in range(ZONE_COLS):
        band = sorted((s for s in stations if lon_cuts[c] <= s.lon < lon_cuts[c + 1]), key=lambda s: s.lat)
        lat_cuts = [lat_lo] + [
            (band[i * len(band) // ZONE_ROWS - 1].lat + band[i * len(band) // ZONE_ROWS].lat) / 2
            for i in range(1, ZONE_ROWS)] + [lat_hi]
        for r in range(ZONE_ROWS):
            out.append(Zone(f"z-{n:02d}", ZONE_NAMES[n], round(lon_cuts[c], 6), round(lon_cuts[c + 1], 6),
                            round(lat_cuts[r], 6), round(lat_cuts[r + 1], 6)))
            n += 1
    return out


def zone_of(station: Station, zs: Sequence[Zone]) -> str:
    for z in zs:
        if z.contains(station.lat, station.lon):
            return z.zone_id
    raise ValueError(f"station {station.station_id} is in no zone")


def vehicles() -> list[Vehicle]:
    rng = _rng("vehicles")
    out, vid = [], FIRST_VEHICLE_ID
    for vtype, n in (("bike", N_BIKES), ("ebike", N_EBIKES), ("scooter", N_SCOOTERS)):
        for _ in range(n):
            day = dt.date(2024, 1, 1) + dt.timedelta(days=rng.randrange(1000))
            out.append(Vehicle(vid, vtype, _MODEL[vtype], day.isoformat()))
            vid += 1
    return out


def rider_id(n: int) -> str:
    return f"r-{n:06d}"


def riders() -> list[str]:
    return [rider_id(i) for i in range(1, N_RIDERS + 1)]


def members() -> list[str]:
    """The riders who hold a membership: a fixed, shuffled 4,800 of the 12,000."""
    rs = riders()
    _rng("members").shuffle(rs)
    return sorted(rs[:N_MEMBERS])


def vans(zs: Sequence[Zone]) -> list[Van]:
    rng = _rng("vans")
    return [Van(f"v-{i:02d}", zs[rng.randrange(len(zs))].zone_id, rng.choice([16, 20, 24]))
            for i in range(1, N_VANS + 1)]


# ---------------------------------------------------------------------------------------------------------------
# Trips
# ---------------------------------------------------------------------------------------------------------------

@dataclass
class Trip:
    # The columns of the real history (bigquery-public-data.london_bicycles.cycle_hire), same names and order ...
    rental_id: int
    duration: int                  # seconds
    duration_ms: int
    bike_id: int
    bike_model: str
    end_date: dt.datetime
    end_station_id: int
    end_station_name: str
    start_date: dt.datetime
    start_station_id: int
    start_station_name: str
    end_station_logical_terminal: int | None
    start_station_logical_terminal: int | None
    end_station_priority_id: int | None
    # ... then what Northlight's own system adds
    vehicle_type: str
    rider_id: str
    is_member: bool
    price_pence: int


HISTORY_COLUMNS = [f.name for f in dataclasses.fields(Trip)][:14]


def km(a: Station, b: Station) -> float:
    """Great-circle distance in kilometres."""
    p1, p2 = math.radians(a.lat), math.radians(b.lat)
    dp, dl = p2 - p1, math.radians(b.lon - a.lon)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(h))


class _Network:
    """Station popularity and, for each station, cumulative weights of where a trip from it ends."""

    def __init__(self, stations: Sequence[Station]):
        rng = _rng("popularity")
        self.stations = list(stations)
        self.pop = [s.docks * rng.lognormvariate(0, 0.6) for s in self.stations]
        self.start_cum = list(_accumulate(self.pop))
        self.dest_cum = []
        for i, a in enumerate(self.stations):
            w = [self.pop[j] * math.exp(-km(a, b) / 1.8) * (0.08 if i == j else 1.0)
                 for j, b in enumerate(self.stations)]
            self.dest_cum.append(list(_accumulate(w)))


def _accumulate(ws):
    t = 0.0
    for w in ws:
        t += w
        yield t


def _pick(rng: random.Random, cum: list[float]) -> int:
    return bisect.bisect_right(cum, rng.random() * cum[-1])


_NETWORK_CACHE: dict[tuple, _Network] = {}


def _network(stations: Sequence[Station]) -> _Network:
    key = tuple(s.station_id for s in stations)
    if key not in _NETWORK_CACHE:
        _NETWORK_CACHE.clear()
        _NETWORK_CACHE[key] = _Network(stations)
    return _NETWORK_CACHE[key]


def day_index(day: dt.date) -> int:
    return (day - GEN_START).days


def rain_mm(day: dt.date) -> float:
    """Total rain for the day (from the hourly weather)."""
    return round(sum(w["rain_mm"] for w in weather(day)), 1)


def trips_per_day(day: dt.date) -> int:
    rng = _rng("volume", day.isoformat())
    base = 13000 if day.weekday() < 5 else 9500        # December: about half a London summer day
    wet = 0.75 if rain_mm(day) > 4 else 1.0
    return int(base * wet * rng.uniform(0.93, 1.07))


def price(vtype: str, member: bool, seconds: int) -> int:
    minutes = math.ceil(seconds / 60)
    if vtype == "bike":
        if member:
            return 0 if minutes <= 60 else 100 * math.ceil((minutes - 60) / 30)
        return 165 * math.ceil(minutes / 30)
    per_min = {"ebike": (20, 10), "scooter": (25, 15)}[vtype][1 if member else 0]
    return (0 if member else 100) + per_min * minutes


def trips(day: dt.date, stations: Sequence[Station]) -> list[Trip]:
    """One day's trips, started between 00:00 and 24:00 UTC on `day`."""
    net = _network(stations)
    rng = _rng("trips", day.isoformat())
    fleet = vehicles()
    by_type = {t: [v for v in fleet if v.vehicle_type == t] for t in _SPEED_KMH}
    member_ids, all_riders = members(), riders()
    member_set = set(member_ids)
    hours = _WEEKDAY_HOURS if day.weekday() < 5 else _WEEKEND_HOURS
    hour_cum = list(_accumulate(hours))
    n = trips_per_day(day)
    base_id = FIRST_RENTAL_ID + day_index(day) * 100_000
    midnight = dt.datetime(day.year, day.month, day.day, tzinfo=UTC)
    out = []
    for i in range(n):
        start = midnight + dt.timedelta(hours=_pick(rng, hour_cum), seconds=rng.randrange(3600))
        a = _pick(rng, net.start_cum)
        b = _pick(rng, net.dest_cum[a])
        sa, sb = net.stations[a], net.stations[b]
        r = rng.random()
        vtype = "bike" if r < 0.70 else ("ebike" if r < 0.80 else "scooter")
        v = rng.choice(by_type[vtype])
        if a == b:   # a round trip: a ride in the park
            secs = int(rng.uniform(15, 75) * 60)
        else:
            secs = int(km(sa, sb) * 1.3 / _SPEED_KMH[vtype] * 3600 * rng.lognormvariate(0, 0.25) + rng.uniform(60, 180))
        member = rng.random() < 0.6
        rider = rng.choice(member_ids) if member else rng.choice(all_riders)
        if rider in member_set and not member:
            member = True
        out.append(Trip(base_id + i, secs, secs * 1000, v.bike_id, v.bike_model, start + dt.timedelta(seconds=secs),
                        sb.station_id, sb.name, start, sa.station_id, sa.name, None, None, None,
                        vtype, rider, member, price(vtype, member, secs)))
    out.sort(key=lambda t: (t.start_date, t.rental_id))
    return out


# ---------------------------------------------------------------------------------------------------------------
# Payments (the payment partner's nightly file) and memberships
# ---------------------------------------------------------------------------------------------------------------

PAYMENT_COLUMNS = ["payment_id", "rental_id", "rider_id", "amount_pence", "currency", "method", "status",
                   "paid_at", "partner_ref"]


def _membership_rows(as_of: dt.date) -> list[dict]:
    rng = _rng("memberships")
    out = []
    for i, r in enumerate(members(), start=1):
        plan, fee, days = rng.choice(_PLANS)
        started = dt.date(2025, 6, 1) + dt.timedelta(days=rng.randrange(540))
        out.append({"membership_id": f"m-{i:05d}", "rider_id": r, "plan": plan, "fee_pence": fee,
                    "term_days": days, "started_on": started, "home_zone": f"z-{rng.randrange(30):02d}",
                    "marketing_opt_in": rng.random() < 0.35, "language": rng.choice(["en"] * 8 + ["fr", "pl"]),
                    "cancel_on": started + dt.timedelta(days=rng.randrange(200, 2000))})
    return out


def memberships(as_of: dt.date) -> list[dict]:
    """The memberships snapshot as the operational database holds it at the end of `as_of` (nested JSON)."""
    out = []
    for m in _membership_rows(as_of):
        if m["started_on"] > as_of:
            continue
        cancelled = m["cancel_on"] <= as_of
        terms = (as_of - m["started_on"]).days // m["term_days"]
        renews = m["started_on"] + dt.timedelta(days=(terms + 1) * m["term_days"])
        last_change = m["cancel_on"] if cancelled else m["started_on"] + dt.timedelta(days=terms * m["term_days"])
        out.append({
            "membership_id": m["membership_id"], "rider_id": m["rider_id"], "plan": m["plan"],
            "status": "cancelled" if cancelled else "active",
            "started_on": m["started_on"].isoformat(),
            "renews_on": None if cancelled else renews.isoformat(),
            "fee_pence": m["fee_pence"], "home_zone": m["home_zone"],
            "preferences": {"marketing_opt_in": m["marketing_opt_in"], "language": m["language"]},
            "updated_at": f"{last_change.isoformat()}T06:00:00Z",
        })
    return out


def membership_changes(day: dt.date) -> list[dict]:
    """What changed in the memberships table during `day`: the change stream a CDC tool would read
    (op I = insert, U = update, D = delete). Used by the CDC chapter."""
    before = {m["membership_id"]: m for m in memberships(day - dt.timedelta(days=1))}
    after = {m["membership_id"]: m for m in memberships(day)}
    out = []
    for k in sorted(set(before) | set(after)):
        if k not in before:
            out.append({"op": "I", **after[k]})
        elif k not in after:
            out.append({"op": "D", **before[k]})
        elif before[k] != after[k]:
            out.append({"op": "U", **after[k]})
    return out


def payments(day: dt.date, day_trips: Sequence[Trip]) -> list[dict]:
    """The payment partner's file for `day`: one row per charged trip, plus the membership fees due that day."""
    rng = _rng("payments", day.isoformat())
    out = []
    for t in day_trips:
        if t.price_pence <= 0:
            continue
        r = rng.random()
        status = "captured" if r < 0.975 else ("failed" if r < 0.99 else "refunded")
        out.append({"payment_id": f"p-{t.rental_id}", "rental_id": t.rental_id, "rider_id": t.rider_id,
                    "amount_pence": t.price_pence, "currency": "GBP",
                    "method": "card" if rng.random() < 0.7 else "wallet", "status": status,
                    "paid_at": t.end_date + dt.timedelta(seconds=rng.randrange(2, 40)),
                    "partner_ref": "%016x" % rng.getrandbits(64)})
    midnight = dt.datetime(day.year, day.month, day.day, 6, tzinfo=UTC)
    due = {m["membership_id"] for m in memberships(day - dt.timedelta(days=1)) if m["renews_on"] == day.isoformat()}
    for m in memberships(day):
        if m["status"] == "active" and (m["membership_id"] in due or m["started_on"] == day.isoformat()):
            out.append({"payment_id": f"p-{m['membership_id']}-{day:%Y%m%d}", "rental_id": None,
                        "rider_id": m["rider_id"], "amount_pence": m["fee_pence"], "currency": "GBP",
                        "method": "card", "status": "captured",
                        "paid_at": midnight + dt.timedelta(seconds=rng.randrange(3600)),
                        "partner_ref": "%016x" % rng.getrandbits(64)})
    return out


def bad_payment_lines(day: dt.date, good: Sequence[dict], every: int = 500) -> list[list[str]]:
    """The same file with a few broken rows, the kind a partner sends now and then: a missing column, a text
    amount, an impossible date. One bad row every `every` rows."""
    rows = [[_csv(p[c]) for c in PAYMENT_COLUMNS] for p in good]
    breakers = [lambda r: r[:-2],                                     # two columns short
                lambda r: r[:3] + ["twelve pounds"] + r[4:],          # not a number
                lambda r: r[:7] + ["2026-13-45 25:61:00"] + r[8:]]    # not a timestamp
    for n, i in enumerate(range(every - 1, len(rows), every)):
        rows[i] = breakers[n % len(breakers)](rows[i])
    return rows


def _csv(v) -> str:
    if v is None:
        return ""
    if isinstance(v, dt.datetime):
        return v.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    return str(v)


# ---------------------------------------------------------------------------------------------------------------
# Every few seconds: dock status and vehicle positions
# ---------------------------------------------------------------------------------------------------------------

def dock_status(stations: Sequence[Station], start: dt.datetime, ticks: int, every_s: int = 5) -> Iterator[dict]:
    """Dock status events: every `every_s` seconds each dock reports what it holds. The fill level drifts: docks
    in the central zones fill up in the morning peak and empty in the evening, the outer ones the other way."""
    rng = _rng("docks", start.strftime("%Y%m%dT%H%M%S"))
    zs = zones(stations)
    centre = {z.zone_id for z in zs[10:20]}
    in_centre = {s.station_id: zone_of(s, zs) in centre for s in stations}
    state = {}
    for s in stations:
        bikes = rng.randrange(0, s.docks + 1)
        ebikes = min(rng.randrange(0, 4), s.docks - bikes)
        state[s.station_id] = [bikes, ebikes]
    for k in range(ticks):
        ts = start + dt.timedelta(seconds=k * every_s)
        hour = ts.hour + ts.minute / 60
        flow = 1 if 6.5 <= hour < 10 else (-1 if 16 <= hour < 19.5 else 0)
        for s in stations:
            b = state[s.station_id]
            drift = flow if in_centre[s.station_id] else -flow
            step = rng.choice([-1, 0, 0, 0, 1]) + (drift if rng.random() < 0.15 else 0)
            b[0] = max(0, min(s.docks - b[1], b[0] + step))
            out_of_service = rng.random() < 0.002
            yield {"dock_id": s.station_id, "ts": ts, "bikes_available": b[0], "ebikes_available": b[1],
                   "empty_docks": s.docks - b[0] - b[1], "status": "out_of_service" if out_of_service else "in_service"}


def positions(start: dt.datetime, ticks: int, n_vehicles: int = 200, every_s: int = 10,
              stations: Sequence[Station] | None = None) -> Iterator[dict]:
    """GPS positions from `n_vehicles` e-bikes and scooters on a ride, every `every_s` seconds."""
    rng = _rng("positions", start.strftime("%Y%m%dT%H%M%S"))
    fleet = ([v for v in vehicles() if v.vehicle_type == "ebike"][:n_vehicles // 2]
             + [v for v in vehicles() if v.vehicle_type == "scooter"][:n_vehicles - n_vehicles // 2])
    if stations:
        origin = [(s.lat, s.lon) for s in rng.sample(list(stations), min(len(fleet), len(stations)))]
    else:
        origin = [(51.50 + rng.uniform(-0.04, 0.04), -0.12 + rng.uniform(-0.1, 0.1)) for _ in fleet]
    state = []
    for v, (lat, lon) in zip(fleet, origin):
        state.append([v, lat, lon, rng.uniform(0, 2 * math.pi), rng.randrange(25, 100)])
    for k in range(ticks):
        ts = start + dt.timedelta(seconds=k * every_s)
        for st in state:
            v, lat, lon, heading, batt = st
            speed = rng.uniform(8, 20)
            heading += rng.uniform(-0.4, 0.4)
            d = speed / 3600 * every_s       # km in this tick
            lat += d / 111.0 * math.cos(heading)
            lon += d / (111.0 * math.cos(math.radians(lat))) * math.sin(heading)
            if rng.random() < 0.05:
                batt = max(0, batt - 1)
            st[1:] = [lat, lon, heading, batt]
            yield {"vehicle_id": v.bike_id, "vehicle_type": v.vehicle_type, "ts": ts, "lat": round(lat, 6),
                   "lon": round(lon, 6), "speed_kmh": round(speed, 1), "battery_pct": batt}


# ---------------------------------------------------------------------------------------------------------------
# Weather, vans, feedback
# ---------------------------------------------------------------------------------------------------------------

def weather(day: dt.date) -> list[dict]:
    """Hourly weather for the city on `day` (December: cool, often wet)."""
    rng = _rng("weather", day.isoformat())
    wet_day = rng.random() < 0.45
    base = rng.uniform(2, 9)
    out = []
    for h in range(24):
        rain = round(rng.expovariate(1.5), 1) if wet_day and rng.random() < 0.4 else 0.0
        temp = base + 3 * math.sin((h - 9) / 24 * 2 * math.pi) + rng.uniform(-0.5, 0.5)
        out.append({"ts": dt.datetime(day.year, day.month, day.day, h, tzinfo=UTC), "temp_c": round(temp, 1),
                    "rain_mm": rain, "wind_kmh": round(rng.uniform(5, 35), 1),
                    "condition": "rain" if rain > 0 else rng.choice(["cloudy", "cloudy", "overcast", "clear"])})
    return out


def rebalancing_jobs(day: dt.date, stations: Sequence[Station]) -> list[dict]:
    """The vans' jobs on `day`: each moves bikes from a full dock to an emptier one."""
    rng = _rng("rebalancing", day.isoformat())
    zs = zones(stations)
    vs = vans(zs)
    out, n = [], 0
    for v in vs:
        t = dt.datetime(day.year, day.month, day.day, 6, tzinfo=UTC) + dt.timedelta(minutes=rng.randrange(60))
        for _ in range(rng.randrange(6, 12)):
            a, b = rng.sample(list(stations), 2)
            moved = rng.randrange(4, v.capacity + 1)
            drive = int(km(a, b) * 1.4 / 18 * 3600) + rng.randrange(300, 900)
            n += 1
            out.append({"job_id": f"j-{day:%Y%m%d}-{n:04d}", "van_id": v.van_id, "from_dock": a.station_id,
                        "to_dock": b.station_id, "bikes_moved": moved, "started_at": t,
                        "finished_at": t + dt.timedelta(seconds=drive)})
            t += dt.timedelta(seconds=drive + rng.randrange(300, 1200))
    return out


def feedback(day: dt.date, day_trips: Sequence[Trip]) -> list[dict]:
    """Rider feedback for `day`: about one trip in a hundred gets a rating and a comment."""
    rng = _rng("feedback", day.isoformat())
    out = []
    for t in day_trips:
        if rng.random() >= 0.01:
            continue
        rating, text = rng.choice(FEEDBACK_TEMPLATES)
        station = rng.choice([t.start_station_name, t.end_station_name])
        out.append({"feedback_id": f"f-{t.rental_id}", "rental_id": t.rental_id, "rider_id": t.rider_id,
                    "submitted_at": t.end_date + dt.timedelta(minutes=rng.randrange(1, 240)),
                    "channel": rng.choice(["app", "app", "app", "web"]), "rating": rating,
                    "text": text.format(bike=t.bike_id, station=station, payment=f"p-{t.rental_id}")})
    return out


def days(start: dt.date = GEN_START, n: int = 14) -> list[dt.date]:
    return [start + dt.timedelta(days=i) for i in range(n)]


def as_dict(obj) -> dict:
    return dataclasses.asdict(obj)

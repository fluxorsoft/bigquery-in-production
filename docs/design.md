# Northlight City Bikes: the data design the labs build

Northlight City Bikes is an invented operator of a city bike and e-scooter share. Its trip history is real: London's
cycle hire data, published by Transport for London and copied from the BigQuery public dataset
`bigquery-public-data.london_bicycles` (see "The real history" below). Everything from "today" onwards is generated
by `northlight/gen.py` from a fixed seed, in the same shape, so every reader gets the same rows.

Attribution, printed wherever the data appears: "Contains Transport for London cycle hire data. Powered by TfL Open
Data. Published as a Google BigQuery public dataset." (The listing's own licence text is still to be read in a
signed-in console; see lab-notes.md, open questions.)

## What Northlight asks of its data

| # | Question | Who asks | Chapters |
|---|---|---|---|
| Q1 | Where are the bikes and scooters now, and which docks are about to run empty? | operations, vans | 6, 22, 24 |
| Q2 | Trips per zone per hour last month, for pennies | planning | 12, 13, 20 |
| Q3 | What did last night's payments add up to, and do they match the trips? | fares team | 5, 20, 26 |
| Q4 | Which memberships changed today? | fares team, CRM | 5, 7 |
| Q5 | Which zones will need bikes at 8 tomorrow morning? | operations | 30 |
| Q6 | What are riders complaining about; is this photo a broken bike? | customer care | 31 |
| Q7 | Trips by zone for the city council, without copies and without any rider | council | 28 |
| Q8 | What does the warehouse cost a month, and who spends it? | finance, platform | 17 to 19 |

## Where it lives

- **BigQuery:** every dataset in the **`EU` multi-region**. The public London dataset is in `EU`, and a query runs
  in one location, so Northlight's tables sit next to it.
- **Cloud Storage and single-region services:** **europe-west4** (Netherlands). The raw-zone bucket
  `<project>-northlight-raw`; later Datastream, the Dataform repository, Dataflow, serverless Spark, Workflows and
  Cloud Scheduler. BigQuery reads a europe-west4 bucket from an `EU` dataset, and exports from `EU` to europe-west4
  are free.
- **Exceptions, each tested in the spike:** the Cloud resource connection for BigLake and Iceberg tables lives in
  `EU` (a europe-west4 connection is "Not found" from an `EU` dataset); the council's clean room lives in
  europe-west4 over a small zone-level copy (a clean room in `EU` makes its listing metadata-only).

## Datasets

| Dataset | Location | Holds | Created in |
|---|---|---|---|
| `northlight_landing` | EU | Files and streams exactly as they arrive: payment files, membership snapshots, dock status and positions streams, weather, vans' jobs, feedback | ch03 |
| `northlight` | EU | The modelled core: the real history (`trips_history`, `stations`), zones, vehicles, generated `trips`, typed `payments`, current `memberships`; later the star schema | ch03 |
| `northlight_marts` | EU | What people query: trips per zone per hour, bike utilisation, dock balance (built by Dataform and dbt) | ch12, ch20 |
| `northlight_share` | EU | Authorised views and the zone-level tables shared with the council | ch25, ch28 |
| `northlight_council_ew4` | europe-west4 | The clean room's copy of the zone-level table (no traces) | ch28 |
| `nl_scratch_chNN` | EU | A lab's scratch: created and deleted in the same lab | any |

Every dataset uses **physical storage billing** (set when it is created): the real history is 9.57 GiB logical and
about 1.07 GiB physical, so under logical billing it alone would use almost all of the 10 GiB a month free.
Every dataset and bucket carries the labels `book=bigquery-in-production` and `app=northlight`.

## The real history (chapter 3, kept for the whole book)

| Table | From | Design |
|---|---|---|
| `northlight.trips_history` | `bigquery-public-data.london_bicycles.cycle_hire` (83,434,866 hires, 2015-01-04 to 2023-01-15, 14 columns) | `CREATE TABLE ... PARTITION BY DATE(start_date) CLUSTER BY start_station_id AS SELECT *`: 2,916 daily partitions (the limit is 10,000); clustered by start station because most questions start from a dock or a zone |
| `northlight.stations` | `bigquery-public-data.london_bicycles.cycle_stations` (800 stations, 797 not removed) | A plain copy; station ids and names stay as published (public places, not people) |

Why a copy and not the public tables in place: the partitioning, clustering and cost chapters need a table we
designed; a public dataset can change or move without notice; and repeated scans of our clustered table read far
less (measured in chapter 5). The same two tables are exported once as Parquet (ZSTD) into the raw zone,
`gs://<project>-northlight-raw/london_bicycles/`, for the lakehouse chapters (9, 10).

Northlight's **docks are London's stations** (797 active, 21,064 docking points), grouped into 30 invented
**zones**. The outline's "400 docks" is the invented operator's size before the real data was chosen; the labs use
the real station count.

## Generated data: from "today" onwards

`northlight/gen.py` (seed `20261217`). Generated days start on **2026-12-01** (the real history stops on
2023-01-15; the book says plainly that the gap is the years between the public data and Northlight's own systems).
`northlight/files.py` writes the files; `labs/ch05` uploads 14 days (2026-12-01 to 2026-12-14).

| Data | Shape | Where it lands | Chapters |
|---|---|---|---|
| Zones | 30 rectangles `z-00` to `z-29` with invented names, as WKT polygons; each holds about 26 stations (6 bands by longitude, 5 by latitude, cut at station quantiles) | `northlight/zones/zones.csv` then `northlight.zones` (GEOGRAPHY) | 5, 11, 12 |
| Vehicles | 6,000: 4,200 classic bikes, 600 e-bikes, 1,200 scooters; ids from 300001 (above every history bike id) | `vehicles/vehicles.csv` | 5, 12 |
| Trips | The history's 14 columns, same names and order, plus `vehicle_type`, `rider_id`, `is_member`, `price_pence`; about 13,000 a weekday and 9,500 a weekend day in December (a quarter fewer on wet days); commuter peaks; destinations weighted by popularity and distance; rental ids from 200,000,000 | `trips/dt=YYYY-MM-DD/trips.parquet` then `northlight.trips` | 5, 12, 13 |
| Payments | The payment partner's nightly CSV: one row per charged trip, plus membership fees on renewal days; amounts in pence, GBP; status captured, failed or refunded; the partner's opaque reference; never a card number | `payments/dt=.../payments_YYYYMMDD.csv` then `northlight_landing.payments_raw` | 5, 20, 26 |
| Memberships | Snapshot of the operational table at the end of each day, nested JSON (`preferences`), 4,800 members of 12,000 riders; `membership_changes(day)` gives the inserts, updates and deletes for CDC | `memberships/dt=.../memberships.jsonl` | 5, 7 |
| Dock status | Every few seconds each dock reports bikes, e-bikes, empty docks, status; central zones fill in the morning peak and empty in the evening | streamed: `northlight_landing.dock_status` | 6, 22, 24 |
| Vehicle positions | E-bikes and scooters on a ride, every 10 seconds: position, speed, battery | Pub/Sub then `northlight_landing.vehicle_positions` | 6, 11 |
| Vans and jobs | 12 vans `v-01` to `v-12`; each day's rebalancing jobs (from dock, to dock, bikes moved) | `vans/vans.csv`, `rebalancing/dt=.../jobs.csv` | 21, 24 |
| Weather | Hourly temperature, rain, wind, condition | `weather/dt=.../weather.csv` | 5, 9, 30 |
| Feedback | About 1 trip in 100: rating and a short comment from fixed templates | `feedback/dt=.../feedback.jsonl` | 31 |
| Damage photos | Not generated yet: built for the object tables in chapters 9 and 31 (small synthetic images) | `photos/` | 9, 31 |

One day of payments is also written in every load format (`formats/`: CSV, JSON lines, Parquet, ORC, Avro) and once
with broken rows (`bad/`) for chapter 5.

## Tables, partitioning and clustering

| Table | Partitioned by | Clustered by | Why |
|---|---|---|---|
| `northlight.trips_history` | `DATE(start_date)`, daily | `start_station_id` | Questions are "in this period, from these docks" |
| `northlight.trips` | `DATE(start_date)`, daily | `start_station_id` | Same as the history, so the two union cleanly |
| `northlight.zones` | none (30 rows) | | Small |
| `northlight_landing.payments_raw` | `dt` (the file's day, from its path), daily | `status`, `rider_id` | Nightly reconciliation reads one file; a rerun replaces one partition |
| `northlight_landing.memberships_snapshot` | `dt` (the snapshot day, from its path) | `membership_id` | One partition per day's snapshot |
| `northlight_landing.dock_status` | `DATE(ts)`, daily, kept 90 days | `dock_id` | Streamed; the empty-dock alert reads the last minutes of a few docks |
| `northlight_landing.vehicle_positions` | `DATE(ts)`, daily, kept 90 days | `vehicle_id` | Raw positions are personal-looking data: kept short |

## Naming

- Datasets and tables in `snake_case`; tables are plural nouns (`trips`, `payments`); landing tables say what they
  are (`payments_raw`, `memberships_snapshot`).
- Ids: `rider_id` `r-000123`, `zone_id` `z-07`, `van_id` `v-03`, `membership_id` `m-00042`, `payment_id`
  `p-<rental_id>`. Docks keep the history's integer `station_id`; in Northlight's own tables the column is
  `dock_id`, the same number.
- Money in pence as `INT64` (`*_pence`), never `FLOAT64`. Times are `TIMESTAMP` in UTC; event times end in `_at`,
  except the history's own `start_date` and `end_date`, kept as published.
- Lab scratch: `nl_scratch_chNN` datasets and `nl-scratch-chNN` resources, deleted in the same lab.

## Privacy rules (every chapter follows them)

1. **No direct identifiers anywhere.** No names, email addresses, phone numbers, home addresses or card numbers are
   generated. Any address that appears is an `example.com` placeholder. The real history has no rider identity at
   all.
2. **Riders are pseudonymous ids.** `rider_id` (`r-000123`) exists only in `northlight_landing` and `northlight`.
   Anything that leaves the core (marts, shares, clean room) carries a keyed hash `rider_key` instead, or nothing.
3. **Exact traces are for the fleet team only.** Trips with docks and times, and raw positions, are readable by the
   fleet team; others see zones and hours (row and column security, chapters 25 and 26).
4. **Payment columns are the fares team's.** `amount_pence`, `method` and `partner_ref` carry policy tags
   (chapter 26).
5. **The council sees zones, never points,** and only through the clean room with an aggregation threshold of at
   least 50 distinct privacy units (chapter 28); `bike_id` is the privacy unit for the real history, `rider_key`
   for generated trips.
6. **Raw positions and dock status are kept 90 days** (partition expiration); trips are kept longer (chapter 18).

## What stays between chapters

The base built in chapter 3 and filled in chapters 5 and 6 stays for the rest of the book: the datasets
`northlight_landing` and `northlight`, the raw-zone bucket with the Parquet copy of the history and the generated
files, and the budget alert. `scripts/teardown_all.sh` removes all of it; the README lists what it costs a month.

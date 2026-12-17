# Spend ledger: foundation labs (Parts 1 and 2)

Every resource the labs created, with its size, when it was created and deleted (UTC) and an estimate from list
prices (`EU` and europe-west4, Cloud Billing Catalog, read 2026-12-17). The cap for these labs is **USD 2**; they
are meant to stay inside the free tier plus pennies. The billing export is the real figure; this ledger is the
estimate made during the runs.

Prices used: on-demand queries USD 6.25 per TiB after the free 1 TiB a month; physical storage USD 0.044 per
GiB-month active, 0.022 long-term, after the free 10 GiB a month; load, copy and extract jobs (EU to europe-west4)
free; Storage Write API free up to 2 TiB a month; legacy streaming inserts USD 0.00005 per MiB (each row counted as
at least 1 KB); Cloud Storage Standard in europe-west4 USD 0.020 per GiB-month (Cloud Storage's Always Free tier
does not apply in Europe); Pub/Sub USD 40 per TiB after the free 10 GiB a month; budgets free.

APIs: none enabled for these labs. Already enabled in the project and used: bigquery, bigquerystorage,
bigquerydatatransfer, bigquerymigration, billingbudgets, cloudbilling, pubsub, storage, serviceusage (read only).

| Resource | Size | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| ch03 datasets `northlight_landing`, `northlight` (EU, physical billing) | `trips_history` 9.57 GiB logical, about 1.07 GiB physical; `stations` 800 rows | 2026-12-17 22:55 | stays | 0 (inside the free 10 GiB) |
| ch03 bucket `<project>-northlight-raw` (europe-west4, Standard, soft delete off) | Parquet history 1.78 GiB (107 files) | 2026-12-17 22:55 | stays | 0.036 a month |
| ch03 budget `northlight-labs` (GBP 5, alerts at 50/90/100% and forecast 100%) | | 2026-12-17 22:55 | stays | 0 |
| ch03 queries (CTAS, checks, Python client, DataFrames) | 11.46 GiB billed, 3.7 slot-hours | 2026-12-17 22:55 | | 0 (free 1 TiB; 0.07 if the free tier were used up) |
| ch03 extracts EU to europe-west4 | 1.78 GiB written | 2026-12-17 22:56 | | 0 (free) |
| ch04 queries (three runs of the lab; the `SELECT * ... LIMIT 10` runs are most of it) | 48.1 GiB billed | 2026-12-17 23:03 | | 0 (free 1 TiB; 0.29 if it were used up) |
| ch05 generated files in the bucket (`northlight/`) | 94 files, 30.6 MiB | 2026-12-17 23:05 | stays | under 0.001 a month |
| ch05 tables in `northlight_landing` and `northlight` (payments_raw, memberships_snapshot, weather, rebalancing_jobs, feedback, trips, zones, vehicles, vans) | about 45 MiB logical | 2026-12-17 23:05 | stays | 0 (free 10 GiB) |
| ch05 load jobs (19 a run, three trial runs and the recorded one) | about 30 MiB a run | 2026-12-17 23:05 | | 0 (loads are free) |
| ch05 queries | 0.1 GiB a run | 2026-12-17 23:05 | | 0 |
| ch05 scratch dataset `nl_scratch_ch05` (formats, bad rows) | under 1 MiB | 2026-12-17 23:05 | 2026-12-17 23:12 | 0 |
| ch06 tables `northlight_landing.dock_status`, `vehicle_positions` (90-day partitions) | 9,564 and 600 rows, under 1 MiB | 2026-12-17 23:16 | stays (rows expire after 90 days) | 0 |
| ch06 Storage Write API (default, committed, pending streams; four runs) | about 45,000 rows, under 5 MiB | 2026-12-17 23:16 | | 0 (free 2 TiB) |
| ch06 Pub/Sub topic `nl-scratch-ch06-positions` and BigQuery subscription (three runs) | 600 messages a run, about 0.6 MB billed size | 2026-12-17 23:18 | 2026-12-17 23:28 (deleted in each run) | 0 (free 10 GiB) |
| ch06 table grant to the Pub/Sub service agent on `vehicle_positions` | | 2026-12-17 23:18 | removed in each run | 0 |
| ch06 legacy streaming inserts (four runs) | 800 rows, 800 KB billed size | 2026-12-17 23:16 | | 0.00004 |
| ch06 scratch dataset `nl_scratch_ch06` | under 1 MiB | 2026-12-17 23:16 | 2026-12-17 23:28 | 0 |
| ch08 Migration Service workflows (three runs) and their files in the bucket | 4 input files, 5 outputs a run | 2026-12-17 23:31 | 2026-12-17 23:33 (in each run) | 0 (free) |
| ch08 queries (translations run, traps, validation; two runs) | about 7.6 GiB a run | 2026-12-17 23:31 | | 0 (free 1 TiB) |
| ch08 scratch dataset `nl_scratch_ch08` (`trips_monthly`, procedure) | 10,310 rows | 2026-12-17 23:31 | 2026-12-17 23:33 | 0 |

**Running total (estimate): USD 0 billed so far; the kept base costs about USD 0.04 a month.**

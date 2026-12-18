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

**Totals (INFORMATION_SCHEMA.JOBS_BY_USER in `EU`, 2026-12-17 22:30 to 23:40 UTC, trial runs included):** 213
query jobs billed **69.21 GiB** (6.8% of the free 1 TiB a month; USD 0.42 if the free tier had been used up), 4.4
slot-hours on demand (not billed separately); 53 load jobs and 2 extract jobs billed 0. With the spike earlier the
same evening, this month's queries in `EU` total 87.46 GiB. Legacy streaming inserts: about USD 0.00004.

**Running total (estimate): about USD 0.00 billed (all inside free tiers; at most USD 0.01 with Cloud Storage
pennies for the evening). Hard cap USD 2: not approached.**

## Paid labs: chapters 7, 10, 17 and 22 (2026-12-17 and 18)

Cap for these four labs together: **USD 6**. Prices: Cloud Billing Catalog, list, USD, read 2026-12-17 23:55 UTC:
Cloud SQL for PostgreSQL zonal micro instance USD 0.0116 an hour, storage USD 0.187 per GiB-month (europe-west4);
Datastream CDC USD 2.202 per GiB processed, backfill USD 0.44 per GiB after the first 500 GiB a month;
serverless Spark batch USD 0.066 per DCU-hour, shuffle storage USD 0.044 per GB-month (europe-west4); BigQuery
Enterprise edition USD 0.066 per slot-hour (`EU`); Dataflow streaming vCPU USD 0.0759 an hour, memory USD 0.004268
per GB-hour, Streaming Engine compute unit USD 0.093 (europe-west4). Every resource below was made by the lab that
names it and deleted by the same run (trial runs included), proven by the listing at the end of each recorded run.

| Resource | Size | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| ch07 Cloud SQL `nl-ch07-pg-1797552137` (second run, stopped at the seed step) | db-f1-micro, 10 GB HDD, zonal | 2026-12-18 00:03:46 | 00:15:46 | 0.003 |
| ch07 Cloud SQL `nl-ch07-pg-1797552984` (recorded run) | db-f1-micro, 10 GB HDD, zonal | 00:17:45 | 00:36:25 | 0.004 |
| ch07 Datastream profiles (PostgreSQL source, BigQuery destination) | | 00:21:30 | 00:34:10 | 0 |
| ch07 Datastream stream `nl-ch07-stream` | backfill 13,956 rows, CDC about 600 changed rows (under 5 MiB) | 00:26:54 | 00:33:45 | under 0.01 (backfill inside the free 500 GiB) |
| ch07 scratch dataset `nl_ch07_cdc` (both parts) | under 5 MiB | 00:16 | 00:36 | 0 |
| ch07 Storage Write API CDC writes (three runs) | about 6,200 rows a run | 00:00 | | 0 (free 2 TiB) |
| ch07 queries (labelled, plus unlabelled polling) | about 0.5 GiB over three runs | 00:00 | | 0 (free 1 TiB) |
| ch07 API `datastream.googleapis.com` | | enabled at 00:16 | disabled at 00:36 (in each run) | 0 |
| ch10 connection `nl_ch10_conn` (EU) and its grant on the raw bucket (five runs) | | 2026-12-17 23:58 | 2026-12-18 00:18 (in each run) | 0 |
| ch10 scratch dataset `nl_ch10_open` with the Iceberg table (five runs) | | 23:58 | 00:18 (in each run) | 0 |
| ch10 Iceberg files in the raw bucket under `iceberg/nl_ch10/` (five runs) | up to 3.15 GiB for a few minutes | 23:58 | 00:18 (in each run) | under 0.001 |
| ch10 queries: INSERT of the history, DML, checks (five runs) | about 25 GiB billed in all | 23:58 | | 0 (free 1 TiB) |
| ch10 scratch bucket `<project>-nl-ch10-lake` (europe-west4, soft delete off; three runs) | 27 objects, 105 MiB (jars) | 23:59 | 00:18:38 | under 0.001 |
| ch10 Lakehouse catalog `nl_ch10_lake` (primary location EU; three runs) | | 23:59:55 | 00:18:33 | 0 |
| ch10 network `nl-ch10-net`, subnet, firewall (three runs) | | 00:00:48 | 00:18:45 | 0 |
| ch10 service account `nl-ch10-spark` and its 3 project grants + 1 bucket grant (three runs) | | 00:00:50 | 00:18:40 | 0 |
| ch10 serverless Spark batches (trial 4 and the recorded run) | 0.198 DCU-hours, 20 GB-hours shuffle each | 00:06:26, 00:14:45 | done at 00:08:42, 00:17:01 | 0.03 |
| ch10 API `biglake.googleapis.com` | | enabled in each run | disabled at the end of each run | 0 |

## What stays, and what it costs a month

| Resource | Size (2026-12-17 23:40 UTC) | A month |
|---|---|---|
| Dataset `northlight` (EU, physical billing): `trips_history`, `stations`, `trips`, `zones`, `vehicles`, `vans` | 9.6 GiB logical, about 1.1 GiB physical | 0 inside the free 10 GiB; USD 0.05 without it |
| Dataset `northlight_landing` (EU, physical billing): `payments_raw`, `memberships_snapshot`, `weather`, `rebalancing_jobs`, `feedback`, `dock_status`, `vehicle_positions` | 12.9 MiB logical, under 3 MiB physical | 0 |
| Bucket `<project>-northlight-raw` (europe-west4, Standard, soft delete off) | 201 files, 1.81 GiB (`london_bicycles/` 1.78 GiB, `northlight/` 30.6 MiB) | USD 0.036 |
| Budget `northlight-labs` (GBP 5, alerts only) | | 0 |
| **Total** | | **about USD 0.04 a month** |

Nothing else is left: no scratch dataset, topic, subscription, transfer config, migration workflow, service account
or IAM grant (checked with `bash scripts/teardown_all.sh`, which lists without deleting).

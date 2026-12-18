# Spend ledger: foundation labs (Parts 1 and 2)

Every resource the labs created, with its size, when it was created and deleted (UTC) and an estimate from list
prices (`EU` and europe-west4, Cloud Billing Catalog, read 2026-12-17). The cap for these labs is **USD 2**; they
are meant to stay inside the free tier plus pennies. The billing export is the real figure; this ledger is the
estimate made during the runs.

Prices used: on-demand queries USD 6.25 per TiB after the free 1 TiB a month; physical storage USD 0.044 per
GiB-month active, 0.022 long-term, after the free 10 GiB a month; load, copy and extract jobs (EU to europe-west4)
free; Storage Write API free up to 2 TiB a month; legacy streaming inserts USD 0.00005 per MiB (each row counted as
at least 1 KB); Cloud Storage Standard in europe-west4 USD 0.020 per GiB-month (Cloud Storage's Always Free tier
does not apply in Europe); Pub/Sub BigQuery subscriptions USD 50 per TiB delivered, the first 10 GiB not free
(Pub/Sub pricing page, read 2026-12-18; publishing itself free); budgets free.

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
| ch06 Pub/Sub topic `nl-scratch-ch06-positions` and BigQuery subscription (three runs) | 600 messages a run, about 0.6 MB billed size | 2026-12-17 23:18 | 2026-12-17 23:28 (deleted in each run) | about 0.00003 a run (USD 50 per TiB delivered; corrected 2026-12-18) |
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
| ch17 reservation `nl-ch17-enterprise` (EU, Enterprise, baseline 0, autoscale 50) and QUERY assignment, trial 2 | about 6,600 autoscaled slot-seconds (as measured in the next run) | 2026-12-17 23:43:05 | 23:46:52 | 0.12 |
| ch17 the same, first full run | 6,650 autoscaled slot-seconds (RESERVATIONS_TIMELINE) | 23:48:47 | 23:52:37 | 0.122 |
| ch17 the same, run stopped by the state-file error | about 6,600 slot-seconds | 2026-12-18 01:37:33 | 01:40:52 | 0.12 |
| ch17 the same, recorded run | 6,550 autoscaled slot-seconds = 1.819 slot-hours | 01:42:38 | 01:46:19 | 0.120 |
| ch17 queries (on demand and in the reservation, four runs; trial 1 failed before the reservation) | about 12.5 GiB a run | 23:41 | 01:47 | 0 (free 1 TiB) |
| ch22 Dataflow job, trial 1 (watermark subscription refused; cancelled) | 1 x e2-standard-2, Streaming Engine | 2026-12-18 00:07:18 | about 00:14 | 0.02 |
| ch22 Dataflow job, trial 2 (module missing on the worker; cancelled) | same | 00:19:41 | about 00:25 | 0.02 |
| ch22 Dataflow job, trial 3 (timestamp type; cancelled) | same | 00:32:04 | about 00:37 | 0.02 |
| ch22 Dataflow job, trial 4 (publisher token expired; cancelled) | same | 00:43:40 | about 01:02 | 0.06 |
| ch22 Dataflow job `nl-ch22-dock-zones-1797555916` (recorded run, drained) | 0.734 vCPU-h, 2.94 GB-h memory, 11.0 GB-h disk, 0.077 Streaming Engine units | 01:08:59 | drained 01:32:58 | 0.076 |
| ch22 network `nl-ch22-net`, subnet, firewall (five runs) | | 00:05 (first) | 01:34 (each run) | 0 |
| ch22 service account `nl-ch22-dataflow`, 1 project grant + dataset, subscription, bucket grants (five runs) | | 00:05 (first) | 01:34 (each run) | 0 |
| ch22 scratch bucket `<project>-nl-ch22-dataflow` (europe-west4, soft delete off; five runs) | staging and temp files (3 objects at teardown in the recorded run) | 00:05 (first) | 01:34 (each run) | under 0.001 |
| ch22 topic `nl-ch22-dock-status` and subscription (five runs) | 191,280 messages in the recorded run | 00:05 (first) | 01:34 (each run) | 0 (free 10 GiB) |
| ch22 Storage Write API (at-least-once stream) and scratch dataset `nl_ch22_stream` | about 200,000 rows a run, under 30 MiB | 00:05 (first) | 01:34 (each run) | 0 (free 2 TiB) |

**Total for these four labs (estimate, trial runs included): about USD 0.73** (ch07 0.02, ch10 0.03, ch17 0.48,
ch22 0.20), against the cap of USD 6. Nothing they made is left: the final listings at the end of each recorded
`run.out.txt` show no Cloud SQL instance, Datastream stream or profile (API disabled again), reservation or
assignment, Dataflow job, Spark batch, Lakehouse catalog, topic or subscription, `nl-ch*` network, subnet,
firewall, bucket, service account, project grant or scratch dataset. APIs `dataflow`, `dataproc` and `sqladmin`
were already on and stay on (free while unused).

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

# Spend ledger: paid labs for chapters 23, 24, 27 and 31 (2026-12-17 and 18)

Run on the night of 2026-12-17 to 18 (UTC), alongside the chapter 7, 10, 17 and 22 labs (their own section). Cap
for these four labs together: **USD 6**. Estimates from list prices read from the Cloud Billing Catalog on
2026-12-17: Managed Service for Apache Spark (serverless batches) in europe-west4 USD 0.066 per DCU-hour (premium
tier USD 0.098, not used), shuffle storage USD 0.044 per GiB-month; Spark stored procedures at the BigQuery
Enterprise pay-as-you-go rate (USD 0.066 a slot-hour in `EU`) whatever the pricing model; Storage Read API in `EU`
USD 1.10 per TiB; Enterprise edition autoscaled slots in `EU` USD 0.066 a slot-hour; Knowledge Catalog (Dataplex)
premium processing in europe-west4 USD 0.098 per DCU-hour; Gemini 3.5 Flash Lite (regional endpoint) USD 0.33 per
million input tokens (text and image) and USD 2.75 per million output tokens; text embeddings USD 0.025 per million
characters; on-demand queries inside the free 1 TiB a month. The billing export had no rows for the night when this
was written (it lags by hours): confirm there.

API enabled for these labs: `dataproc.googleapis.com` (2026-12-17 23:40 UTC, for chapter 23). Left enabled while the
chapter 10 lab also uses serverless Spark; disable it when both are finished. Already enabled and used: bigquery,
bigqueryconnection, bigqueryreservation, bigquerystorage, dataplex, datalineage, aiplatform, pubsub, compute, iam,
storage.

| Lab | Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|---|
| ch23 | Network `nl-ch23-net`, subnet `nl-ch23-ew4` (europe-west4, Private Google Access), firewall `nl-ch23-internal` | | 17th 23:53 (four times) | 18th 00:38 (each run; the first run's network, left because its subnet was still in use, removed by hand about 00:00) | 0 |
| ch23 | Bucket `<project>-nl-ch23` (europe-west4): job file and staging | under 1 MiB | 17th 23:53 | 18th 00:38 (each run) | 0 |
| ch23 | Service account `nl-ch23-spark` and its 6 grants | | 17th 23:54 | 18th 00:38 (each run) | 0 |
| ch23 | Serverless Spark batches (2 failed, 1 debug, 1 recorded), default size (4-core driver, 2 executors of 4 cores) | about 585 s from create to end in all, about 12 DCU: at most 2 DCU-hours | 17th 23:55 | 18th 00:31 | 0.13 |
| ch23 | Storage Read API from the batches | about 5 GB a successful run, two runs | 18th 00:14 | | 0.01 |
| ch23 | Spark connection `nl-ch23-spark` (EU) and its grants; Spark procedure calls (debug and recorded) | 1,304,451 slot-ms = 0.36 slot-hours | 18th 00:19 | 18th 00:38 | 0.03 |
| ch23 | Scratch dataset `nl_scratch_ch23`; queries | 1.24 GiB billed (free tier) | 17th 23:53 | 18th 00:38 | 0 |
| ch24 | Reservation `nl-ch24-cq` (EU, Enterprise, baseline 0, autoscale 50) and CONTINUOUS assignment, five runs | recorded run: 50 autoscaled slots 00:29 to 00:43, about 12.5 slot-hours; the four failed runs never scaled (0 slots in the timeline) | 18th 00:10 (first), 00:28:15 (recorded) | 18th 00:43:55 (recorded; each run deleted its own) | 0.83 |
| ch24 | Continuous query (as `nl-ch24-cq`) | 13.7 minutes, 0.76 slot-hours of its own | 18th 00:29:52 | cancelled 00:43:37 | (in the slots above) |
| ch24 | Topic `nl-ch24-empty-dock-alerts`, subscription; service account `nl-ch24-cq` and its 3 grants; dataset `nl_scratch_ch24` | 4,249 messages, under 5 MB | 18th 00:10 (first) | 18th 00:44 (each run) | 0 (Pub/Sub free 10 GiB) |
| ch24 | Storage Write API | about 130,000 rows, about 10 MB | 18th 00:14 | | 0 (free 2 TiB) |
| ch27 | Three scans (2 data quality, 1 profile) in europe-west4; 6 scan jobs ran (2 full runs) | DCUs not reported by the API: estimate at most 0.2 DCU-hours a job | 17th 23:43 | 18th 00:04 (each run; one scan left by a failed run was removed by the next) | 0.12 (worst case) |
| ch27 | Table grants to the Knowledge Catalog service agent (3 tables); scratch dataset `nl_scratch_ch27` | | 17th 23:42 | 18th 00:04 | 0 |
| ch27 | Queries (CTAS chain, failing rows) | 256 MiB a run (free tier) | 17th 23:46 | | 0 |
| ch31 | Connection `nl-ch31-ai` (EU), grants (Vertex AI User on the project, Object Viewer on the raw bucket), dataset `nl_scratch_ch31` with two remote models | | 17th 23:58 | 18th 00:02 | 0 |
| ch31 | AI.GENERATE, 300 calls (measured) | 44,559 input, 9,382 output tokens | 17th 23:59 | | 0.041 |
| ch31 | AI.GENERATE on 6 photos (measured) | 7,338 input, 203 output tokens | 18th 00:02 | | 0.003 |
| ch31 | ML.GENERATE_TEXT (5), AI.CLASSIFY (300), AI.IF (300), AI.SCORE (134), AI.AGG (2 groups, 160 rows): no token counts returned | about 70,000 input and 5,000 output tokens, estimated from 16,621 characters and the prompts | 18th 00:00 | | 0.04 |
| ch31 | Embeddings (300 rows, 4 questions) | about 17,000 characters | 18th 00:01 | | under 0.001 |
| ch31 | Queries | about 270 MiB (free tier) | | | 0 |
| ch31 | Six synthetic photos in the raw bucket `northlight/photos/dt=2026-12-14/` | 49 KiB | 18th 00:00 | **stays** (raw zone, chapters 9 and 31) | under 0.0001 a month |

**Total for the four labs (estimate): about USD 1.2** (ch23 0.17, ch24 0.83, ch27 at most 0.12, ch31 0.08), against
the cap of USD 6. The biggest item is the continuous query's 50 autoscaled slots: the query itself averaged 3.3.

**Proof that nothing paid is left** (each `run.out.txt` ends with the listing; checked again at 00:46 UTC):
reservations in `EU` none, CONTINUOUS assignments none, running `nl-ch24` jobs none; Spark batches labelled `ch23`
none, connections named `nl-ch23` / `nl-ch31` none; data scans named `nl-ch27` none; topics and subscriptions named
`nl-ch24` none; datasets `nl_scratch_ch23`, `_ch24`, `_ch27`, `_ch31` none; service accounts `nl-ch23-spark`,
`nl-ch24-cq` none and no project IAM member containing `nl-ch23` or `nl-ch24` (the one `nl-ch2` member left is the chapter 22 lab's own account, running at the time); networks and firewall rules named `nl-ch23` none;
buckets `*-nl-ch23` and `dataproc-*` none; the table grants to the Knowledge Catalog agent and the bucket and project
grants to the connections' accounts removed. What stays: the six photos (49 KiB) and the `dataproc` API (see above).

# Spend ledger: chapters 5 (transfer run), 9, 11 to 16 (2026-12-18)

Run on 2026-12-18 (UTC) alongside the labs of chapters 18 to 33. Cap for these labs together: **USD 1**. Prices as
in the first section (on-demand queries inside the free 1 TiB a month; loads, copies and extracts free; Cloud
Storage Standard in europe-west4 USD 0.020 per GiB-month). Every resource below was made and deleted by the lab that
names it, proven by the listing at the end of each recorded `run.out.txt`.

| Lab | Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|---|
| ch05 | Service account `nl-ch05-dts`, its project grant (Job User), dataset grant and bucket grant; dataset `nl_scratch_ch05` (five runs: three trials, one path experiment, the recorded run) | | 01:55 (first) | 02:22 (each run) | 0 |
| ch05 | Transfer configs `nl-ch05-weather` (eight over the five runs) and 10 manual transfer runs | 4 load jobs, 720 rows in all | 01:58 (first) | 02:22 (each run) | 0 (loads are free) |
| ch09 | Connections `nl-ch09-lake` (EU), `nl-ch09-ew4` (europe-west4), `nl-ch09-pg` (EU, Cloud SQL); the bucket grant to the first; Cloud SQL Client for the connection service agent (two runs: one trial, the recorded run) | | 02:04 (first) | 02:33 (each run) | 0 |
| ch09 | Cloud SQL `nl-ch09-pg-1000` (trial) and `nl-ch09-pg-1797560638` (recorded), db-f1-micro, 10 GB HDD, zonal | about 9 and 8.5 minutes | 02:10:54, 02:24:10 | 02:19:51, 02:32:33 | 0.004 (USD 0.0116 an hour plus storage) |
| ch09 | Service account `nl-ch09-analyst`, its project grant and Token Creator for the person running the lab | | 02:13 (first) | 02:33 (each run) | 0 |
| ch09 | Scratch files under `scratch/nl-ch09/` in the raw bucket (per-day export, Delta Lake) | 1.18 GiB for up to 10 minutes | 02:05 (first) | 02:33 (each run) | under 0.0001 |
| ch09 | Queries (trial steps and the recorded run), as the person running the lab and as the analyst | 26.48 GiB and 3.73 GiB billed | 02:04 | | 0 (free 1 TiB; USD 0.18 if the free tier were used up) |
| ch11 | Dataset `nl_scratch_ch11` (docks, view, June 2022 trips, flat and nested GPS points; three runs) | under 100 MiB | 02:21 (first) | 02:30 (each run) | 0 |
| ch11 | Queries and one load a run (three runs) | 1.31 GiB billed in all | 02:21 | | 0 (free 1 TiB) |
| ch12 | Dataset `nl_scratch_ch12` (star, one big table, nested model; two runs) | up to 3.4 GiB logical for a few minutes | 02:22 (first) | 02:27 (each run) | under 0.0001 |
| ch12 | Queries (two runs) | 6.05 GiB billed in all | 02:22 | | 0 (free 1 TiB) |
| ch13 | Dataset `nl_scratch_ch13` (2021 in five layouts; four runs) | up to 3.2 GiB logical for a few minutes | about 02:25 (first) | 02:36 (each run) | under 0.0001 |
| ch13 | Queries (four runs, the first with the 1.3 slot-hour `ST_CONTAINS` join) | 19.26 GiB billed in all, 3.45 slot-hours | about 02:25 | | 0 (free 1 TiB) |
| ch14 | Dataset `nl_scratch_ch14` (dock zones, daily counts, routines; two runs) | under 1 MiB | 02:38 (first) | 02:47 (each run) | 0 |
| ch14 | Queries, JavaScript and Python UDF calls on three rows (two runs) | 1.2 GiB billed in all | 02:38 | | 0 (free 1 TiB; Python UDF compute not separately read) |
| ch15 | Queries only (trial runs and the recorded run) | 7.59 GiB billed in all | 02:44 | | 0 (free 1 TiB) |
| ch16 | Dataset `nl_scratch_ch16` (dock readings, materialized views, app logs and search index; trial runs and the recorded run) | up to about 250 MiB logical for 15 minutes a run | 02:53 (first) | 03:42 (each run) | under 0.0001 |
| ch16 | BI Engine reservation in `EU`, 1 GiB, preferred tables only (four runs) | 0.8, 3.1, 5.2 and 5.2 minutes | 03:13 (first) | about 03:41:45 (last set to 0) | 0.012 (USD 0.0499 per GiB-hour) |
| ch16 | Loads and queries (all runs) | 4.94 GiB billed in all | 02:53 | | 0 (free 1 TiB) |
| All | Total for this section | about 72 GiB billed (all inside the free 1 TiB), Cloud SQL, BI Engine | | | about 0.016 |

# Spend ledger: chapters 18 to 21, 25, 26, 28 to 30 and 33 (2026-12-18)

Run on 2026-12-18 (UTC) alongside the labs of chapters 5, 9 and 11 to 16. Cap for these labs together: **USD 2**. Prices
as in the first section (on-demand queries USD 6.25 per TiB inside the free 1 TiB a month; loads, copies and extracts
free; storage inside the free 10 GiB). No reservation was made by these labs. Every resource below was made and
deleted by the lab that names it, proven by the listing at the end of each recorded `run.out.txt`, unless the table
says it stays. Times are the recorded runs; trial runs made and deleted the same resources a few minutes earlier.

### Chapter 18: storage

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Datasets `nl_scratch_ch18` and `nl_scratch_ch18_logical` (a copy of the history and its snapshot, June 2022 tables restored and cloned, a partitioned demo table) | up to about 10 GiB logical, about 1.2 GiB physical, for about 25 minutes | 02:09 | 02:35 | under 0.001 |
| Service account `nl-ch18-meta` (Metadata Viewer and Job User for the storage views) | | 02:09 | 02:35 | 0 |
| Project option `region-eu.enable_info_schema_storage` = TRUE (needed for `INFORMATION_SCHEMA.TABLE_STORAGE`) | | during the run, 02:09 to 02:35 | **stays on** | 0 |
| Queries, copies and DML | 676 MiB billed | 02:09 | | 0 (free 1 TiB; USD 0.004 at list price) |

### Chapter 20: Dataform and dbt

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Dataform repository `nl-ch20-repo` (europe-west4, no git remote) and workspace `dev` | | 02:32 | 02:38 | 0 |
| Service account `nl-ch20-dataform`, Job User, READER on `northlight` and `northlight_landing`, Token Creator for the Dataform agent | | 02:32 | 02:38 | 0 |
| Datasets `nl_scratch_ch20_dataform`, `_dataform_assertions`, `_dbt` | small (marts of a few thousand rows) | 02:32 | 02:38 | 0 |
| Queries: Dataform's runner 145 jobs, dbt and the lab 61 jobs | 1.57 GiB billed | 02:32 | | 0 (free 1 TiB; USD 0.0096 at list price) |
| Local dbt virtual environment `.venv-dbt` (in `.gitignore`) | | | stays on the laptop | 0 |

### Chapter 25: access control

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Datasets `nl_scratch_ch25_core` and `nl_scratch_ch25_share` (authorised view, dataset and routine) | small | 02:19 | 02:24 | 0 |
| Service accounts `nl-ch25-ops`, `nl-ch25-fares`, `nl-ch25-council` with Job User and Token Creator for the person running the lab | | 02:19 | 02:24 | 0 |
| Queries | 100 MiB billed | 02:19 | | 0 |

### Chapter 28: sharing and clean rooms

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Exchange `nl_ch28_exchange` (eu), listing, subscription and linked dataset | | 02:39 | 02:41 | 0 |
| Data clean room `nl_ch28_clean_room` (europe-west4), listing, query template, subscription | | 02:39 | 02:41 | 0 |
| Datasets `nl_scratch_ch28_share`, `_build` (EU) and `_ew4` (europe-west4) | 41.3 MiB in europe-west4 for 2 minutes | 02:39 | 02:41 | 0 |
| Queries and one cross-location copy | 402 MiB billed | 02:39 | | 0 (USD 0.0024 at list price) |

### Chapter 29: resilience

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Dataset `nl_scratch_ch29` (copy of the whole history, a snapshot, the drill) | 9.6 GiB logical for about 8 minutes | 02:28 | 02:35 | under 0.001 |
| Dataset `nl_scratch_ch29_ew4` (europe-west4, three copies of June 2022) | 148 MiB | 02:28 | 02:35 | under 0.0001 |
| Dataset `nl_scratch_ch29_rep` replicated to europe-west4 and promoted | 149 MiB, a few minutes | 02:28 | 02:35 | under 0.001 |
| Dataset `nl_scratch_ch29_dropped` (undropped, so not deletable for 7 days; emptied, 1-hour table expiry) | 0 bytes | 02:32 | **stays until 2026-12-25 02:32 UTC**, then delete | 0 |
| Queries | 458 MiB billed | 02:28 | | 0 (USD 0.0027 at list price) |

### Chapter 30: BigQuery ML

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Dataset `nl_scratch_ch30` (series, ARIMA_PLUS model, forecasts) | small | 02:36 | 02:37 | 0 |
| Queries, one CREATE MODEL (11 MiB) and AI.FORECAST / AI.DETECT_ANOMALIES | 187 MiB billed | 02:36 | | 0 (free tier; any separate BigQuery ML SKU to be read from the billing export) |

### Chapter 33: end to end

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Dataset `nl_scratch_ch33` (the broken nightly run, the dropped table) | small | 02:48 | 02:49 | 0 |
| Queries (19 jobs, 2 failed on purpose) | 100.0 MiB billed (as `run.out.txt` step 9 prints) | 02:48 | | 0 (USD 0.0006 at list price) |

### Chapter 26: row and column security

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Dataset `nl_scratch_ch26` (trips, payments, row access policies, keysets; four runs) | small | 02:41 (first) | 03:19 (each run) | 0 |
| Service accounts `nl-ch26-fares`, `nl-ch26-ops`, `nl-ch26-zone`, Job User, Token Creator for the person running the lab | | 02:41 (first) | 03:19 (each run) | 0 |
| Taxonomy `nl-ch26-northlight` (eu) with two policy tags, data policies `nl_ch26_rider_hash` and `nl_ch26_payment_default` | | about 03:01 (first) | 03:19 (each run) | 0 |
| Data Catalog API, turned on for each run and off again | | 02:41 | 03:19 | 0 |
| Queries (recorded run) | 150 MiB billed | 03:13 | | 0 |

### Chapter 19: watching the money

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Service account `nl-ch19-meta` (Metadata Viewer and Job User on the project; three runs) | | 03:20 (first) | 03:29 (each run) | 0 |
| Alert policy `nl-ch19-bytes-billed` (Cloud Monitoring, no notification channel) | | 03:29 | 03:29 | 0 |
| Queries on `INFORMATION_SCHEMA` and the billing export (recorded run) | 211 MiB billed | 03:26 | | 0 (USD 0.0013 at list price) |

### Chapter 21: scheduling and orchestration

| Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|
| Service account `nl-ch21-runner` and its grants; Dataform repository `nl-ch21-repo` (europe-west4) with release and workflow configurations; datasets `nl_scratch_ch21_*` (five runs) | small | about 02:40 (first) | 03:52 (each run) | 0 |
| Scheduled query `nl-ch21 daily trips` (eu), one manual run a run | | 02:43 (first) | 03:52 (each run) | 0 |
| Workflow `nl-ch21-nightly` (europe-west4) and Cloud Scheduler job `nl-ch21-nightly-0500`, one forced run a run | a few dozen workflow steps a run | 02:43 (first) | 03:52 (each run) | 0 (free tiers) |
| Queries by the runner and the lab (recorded run) | 530 MiB billed by the runner, plus a few small lab queries | 03:46 | | 0 |

**Total for chapters 18 to 21, 25, 26, 28 to 30 and 33 (trials and recorded runs):** measured from
`INFORMATION_SCHEMA.JOBS_BY_PROJECT` at 03:55 UTC (jobs labelled with these labs or run by their `nl-chNN` accounts
since 01:30): `EU` 1,007 jobs, 8.70 GiB billed, 1.35 slot-hours; europe-west4 42 jobs, 0.48 GiB. **9.18 GiB = USD
0.056 at list price, USD 0 inside the free 1 TiB.** Storage of the scratch datasets for minutes, the chapter 29 replica
and the europe-west4 copies: under USD 0.01 together. No reservation, no paid API. **Estimate: under USD 0.01 against
the USD 2 cap.**

**What stays:** the empty dataset `nl_scratch_ch29_dropped` (cannot be deleted until 2026-12-25 02:32 UTC; delete it
then); the project option `region-eu.enable_info_schema_storage` = TRUE (free); the local `.venv-dbt` (not in git).

# Spend ledger: live checks after proofreading, chapters 1 to 16 (2026-12-18)

Run on 2026-12-18 from 04:45 UTC, alongside the live checks of chapters 17 to 33. Cap for this run: **USD 1**. Scripts
`labs/chNN/verify_*.sh`, each with its `.out.txt`.

| Lab | Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|---|
| ch03 | Cloud Shell session (the `bq` dry run) | one dry run | 04:58 | session ends by itself | 0 |
| ch06 | Dataset `nl_scratch_ch06`, table `dock_status_where`; a folder and venv in Cloud Shell | 38,256 rows | 05:02 | 05:06 | 0 (Write API free 2 TiB) |
| ch07 | Dataset `nl_scratch_ch07` (change-history table) | 4,800 rows | 04:55 | 05:07 | 0 |
| ch08 | One Migration API workflow (interactive translation) | one statement | 04:59 | at once | 0 (no charge) |
| ch10 | Dataset `nl_scratch_ch10`, managed Iceberg table, connection `eu.nl_scratch_ch10_gc` and its grant on the raw bucket, files under `iceberg/nl_scratch_ch10/` | 405 data files, 3.15 GiB (196 orphans, 1.52 GiB) | 05:05 | **kept until on or after 2026-12-26 05:10** (`bash labs/ch10/verify_gc.sh finish`) | about 0.017 (3.15 GiB x USD 0.020 per GiB-month x 8 days) |
| ch10 | Bucket `<project>-nl-ch10-lake`, catalogs `nl_ch10_lake` (primary EU) and `nl_ch10_lake_noprimary`, network, subnet, firewall, service account `nl-ch10-spark` and grants, API `biglake` | 31 objects | 05:10 | 05:16 to 05:17 | 0 |
| ch10 | One serverless Spark batch | 0.201 DCU-hours, 20.3 GB-hours shuffle | 05:12:55 | done 05:15 | 0.0145 |
| ch14 | Dataset `nl_scratch_ch14`; project option `region-eu.reusable_column_aliases_mode` (on, then NULL); Python UDF built once, called twice | | 04:47 | 04:51 (option NULL at 04:49) | under 0.001 (UDF: 1,000 slot-ms of `MANAGED_ROUTINE_EXECUTION` a call) |
| ch16 | Dataset `nl_scratch_ch16` (twice); service account `nl-ch16-search` with Job User and a table grant | | 04:54, 05:20 | 05:15, 05:22 | 0 |
| ch16 | BI Engine in `EU`, 1 GiB, preferred tables only | 5.2 minutes | 05:07:47 | about 05:13 (set to 0) | 0.0043 |
| All | Queries labelled ch06 to ch16 (and a few unlabelled helper queries) | about 9.8 GiB billed (inside the free 1 TiB) | | | 0 (0.06 if the free tier were used up) |
| All | **Total for this run** | | | | **about USD 0.04** (0.017 of it still accruing until the ch10 check ends) |

# Spend ledger: live checks after proofreading, chapters 17 to 33 (2026-12-18)

Run on 2026-12-18 from 04:45 UTC, alongside the live checks of chapters 1 to 16. Cap for this run: **USD 3**. Scripts
`labs/verify/<chapter>_<topic>.py`, run with `bash labs/verify/run.sh <module> <step> ...`, each with its `.out.txt`.

| Lab | Resource | Size or use | Created (UTC) | Deleted (UTC) | Estimate (USD) |
|---|---|---|---|---|---|
| ch18 | `roles/bigquery.metadataViewer` on the project for the signed-in owner | free | 04:46:12, again 04:53:21 | 04:46:34; **kept until the day-1 re-run on or after 2026-12-19 04:53 UTC** | 0 |
| ch21 | Service account `nl-ch21-runner` and grants, Dataform repositories `nl-ch21-repo` and `nl-ch21-remote` (europe-west4), release and workflow configurations (a 3-minute cron), secret `nl-ch21-git-token` (a placeholder), datasets `nl_scratch_ch21_dataform*` | 4 scheduled runs, 1 invocation | 05:14 | 05:28 | 0 |
| ch22 | Pub/Sub to BigQuery flex template job, 1 x e2-standard-2, private subnet; network, subnet, firewall, service account, bucket, topic, subscription, dataset `nl_ch22_stream` | TotalVcpuTime 258 s, 1,059,051 MB-s memory, 3,878 GB-s disk; 4 minutes | 05:23 | 05:31 | about 0.01 |
| ch24 | Reservation `nl-ch24-shared` (Enterprise, baseline 0, max 50) with a CONTINUOUS assignment for the project; two continuous queries; dataset `nl_scratch_ch24` | 400 slot-minutes (RESERVATIONS_TIMELINE) | 05:00:32 | 05:09:03 (the dataset at 05:43:56, kept for the `after` step) | 0.44 |
| ch23 | The chapter 23 batch again (network, bucket, service account, dataset from `labs/ch23/spark.py`), read until its usage showed | 0.237 DCU-hours, 24 GB-hours shuffle | 05:51 | 05:57 | 0.02 |
| ch24 | Two refused reservation creates (max 20, baseline 20) | | 05:00 | refused | 0 |
| ch25 | Datasets `nl_scratch_ch25_*`, service accounts `nl-ch25-fares/ops/council` and Job User grants | | 05:05 | 05:08 (a leftover jobUser binding of a deleted account removed by hand; cleanup now retries) | 0 |
| ch26 | Reservation `nl-ch26-standard` (Standard, baseline 0, max 50), QUERY assignments for two service accounts only, then a second one named on the owner's jobs only | 150 slot-minutes (RESERVATIONS_TIMELINE) | 05:18:17, 05:27:46 | 05:24:18, 05:33:06 | 0.11 (2.5 slot-hours at USD 0.044) |
| ch26 | Cloud KMS key ring `nl-ch26-ring` and key `nl-ch26-kek` (europe), one software key version, a few dozen operations | | 05:18 | version 1 DESTROY_SCHEDULED, destroyed 2026-12-19 05:24 UTC; ring and key cannot be deleted (no charge without versions) | under 0.01 |
| ch26 | Datasets `nl_scratch_ch26`, taxonomy, data policies, service accounts (two runs); Data Catalog API on and off | | 05:05 (first) | 05:33 | 0 |
| ch28 | Datasets `nl_scratch_ch28_*`, clean rooms `nl_ch28_dcr_eu` and the default one (eu), listings, a query template, a subscription | | 05:11 (recorded run) | 05:12 | 0 |
| All | Queries labelled `verify-ch18` to `verify-ch28` | 1,126 MiB billed (inside the free 1 TiB) | | | 0 (0.007 if the free tier were used up) |
| All | **Total for this run** | | | | **about USD 0.59** |

Measured, not estimated, from the billing export for the earlier lab runs (see `labs/verify/billing_reads.out.txt`):
automatic lineage for **every** BigQuery job in the project while the Data Lineage API is on was 3.91 DCU-hours, GBP
0.35, between 2026-12-17 22:00 and 2026-12-18 03:00 UTC, spread over seven EU regions; no earlier ledger has a line for
it. The chapter 27 scans used 0.048 DCU-hours (GBP 0.0036), far below the ledger's worst case; the chapter 23 hour
of batches 1.52 DCU-hours (GBP 0.077), inside its estimate.

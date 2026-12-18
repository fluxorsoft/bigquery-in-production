# Lab notes: what the live runs showed

For whoever writes the chapters: this is the source of truth for numbers and surprises. Everything here was run
live on 2026-12-17 in one project, BigQuery in the `EU` multi-region and the bucket in europe-west4, with Python
3.12, google-cloud-bigquery 3.47.2, google-cloud-bigquery-storage 2.44.0, google-cloud-pubsub 2.44.1,
bigframes 2.55.0 and gcloud 560.0.0, from a laptop. The recorded outputs (`labs/chNN/run.out.txt`) hold the exact
lines; this file lists the measured numbers, the exact errors and what was surprising. Elapsed times include the
network from the laptop and vary between runs; bytes billed do not.

## All labs

- Every `run.sh` calls `hide_project` (scripts/lib.sh): the output goes through `sed`, which swaps the project id,
  project number, organisation, billing account, email addresses (service agents become `SERVICE_ACCOUNT[...]`)
  and home paths for placeholders. `scripts/check_outputs.sh` refuses a commit that still carries any of them.
- Credentials: the labs take a token from `gcloud auth print-access-token` under the configuration named in `.env`
  (`northlight/clients.py`), refreshed at most every 45 minutes, so they never pick up Application Default Credentials by
  surprise. gcloud can return a cached token that has only minutes left, so `refresh` asks
  `oauth2.googleapis.com/tokeninfo` how long it has (`expires_in`) and refreshes 60 s before that (found by the
  chapter 22 lab, whose publisher runs for 20 minutes). The `bq` command-line tool is not used in the recorded runs
  (it is broken on the machine that recorded them); every step is Python or gcloud. The chapter text can still show `bq` commands, but they were NOT run here:
  see the open questions.
- Every query job carries the label `lab=chNN`, so `INFORMATION_SCHEMA.JOBS_BY_USER` adds up what a lab billed.
  Every lab ends with that summary.
- Queries run with `maximum_bytes_billed` = 50 GiB as a guard rail (`clients.run`).

## Chapter 3: your first project

What ran (`labs/ch03/run.sh`, 2026-12-17 22:55 UTC): location check, datasets, bucket, cost guards (dry run,
maximum bytes billed, the custom quota, a budget), the real-history CTAS, the Parquet export to the raw zone, the
Python client and BigQuery DataFrames, then the job summary.

Measured:
- Public dataset: location `EU`; `cycle_hire` 83,434,866 rows, 9.57 GiB logical, modified 2025-07-24, not
  partitioned, not clustered; `cycle_stations` 800 rows, modified 2025-06-07.
- **CTAS `northlight.trips_history`** (`PARTITION BY DATE(start_date) CLUSTER BY start_station_id`): 10,275,732,558
  bytes processed, 10,276,044,800 billed (9.57 GiB), slot time 12,934,044 ms (3.6 slot-hours), **24.7 s**. 2,916
  daily partitions, `20150104` to `20230115`. The spike's run of the same statement used 7.6 M slot-ms in 24.2 s:
  slot time varies between runs, bytes do not. Physical size is `None` straight after the copy (it appears some
  minutes later; the spike measured 1.07 GiB physical against 9.57 GiB logical; chapter 4 reads it).
- `stations` CTAS: 80,084 bytes processed, **10 MiB billed** (the minimum per query), 0.8 s. 800 stations, 797 not
  removed, 21,064 docking points in all. (The outline says 400 docks; Northlight's docks are the real 797
  stations. See design.md.)
- **Parquet export** of the public `cycle_hire` (ZSTD, `part-*.parquet`) from `EU` to the europe-west4 bucket:
  12.6 s, **106 files, 1,911,503,151 bytes (1.78 GiB)**, largest 17.4 MiB; stations 1 file, 34,979 bytes. At USD
  0.020 per GiB-month: USD 0.036 a month. The extract jobs billed 0 bytes (free).
- **Dry run** of `SELECT * FROM cycle_hire`: 10,275,732,558 bytes, 0.93% of the free 1 TiB; USD 0.058 once the free
  tier is used up. A dry run of `SELECT COUNT(*)` on the same table reports **0 bytes** (answered from metadata).
- **Maximum bytes billed** 1 GiB on `SELECT * ... LIMIT 10`: refused with `bytesBilledLimitExceeded`: "Query
  exceeded limit for bytes billed: 1073741824. 10276044800 or higher required." The job ends `DONE` with the error,
  bytes billed `None`. Note: the `LIMIT 10` does not lower the bytes; the required figure is the whole table.
- **Custom quota** "Query usage" read through the Service Usage API: per project per day, effective and default
  limit 209,715,200 MiB = **200 TiB a day** (no override set); per user per day unlimited. The lab reads the quota;
  it does not change it (the project is shared with other work). Setting an override is a console or `gcloud
  alpha services quota` step for the chapter text, not run here.
- **Budget** `northlight-labs`: GBP 5 (the billing account's currency is GBP; the amount was given without a
  currency so it took the account's), scoped to the project, alerts at 50%, 90%, 100% of current spend and 100% of
  forecast. Created through the Budget API with the user's token. It alerts; it does not cap.
- Python client, trips per year (one column): 667,942,912 bytes billed (637 MiB), 7.8 s. Trips per year: 2015
  9,768,810; 2016 10,212,909; 2017 10,331,874; 2018 10,441,884; 2019 10,310,063; 2020 10,287,040; 2021 10,821,289;
  2022 11,027,519; 2023 (to 15 January) 233,478.
- BigQuery DataFrames (`read_gbq_table` with two columns, a filter, `groupby().agg()`): busiest start station 191
  (657,504 trips, median 1,560 s), then 14, 154, 303, 307. It ran 2 jobs without our lab label, billing 1.24 GiB
  between them (two columns of the whole table).
- Whole lab: 6 labelled query jobs billed 10.22 GiB (3.66 slot-hours), 2 extract jobs billed 0, the DataFrames jobs
  1.24 GiB.

Surprises and exact errors:
- **A job in the wrong location does not say "wrong location".** A dry run of a query on the `EU` public table with
  the job location set to europe-west2 is refused with `403 Access Denied: Table
  bigquery-public-data:london_bicycles.cycle_hire: User does not have permission to query table ..., or perhaps it
  does not exist.` The chapter should warn that a location mistake looks like a permission error.
- The Python client raises the `bytesBilledLimitExceeded` refusal as `InternalServerError` (an HTTP 500 class),
  although nothing failed on the server side. Catch `GoogleAPICallError` and read `job.error_result["reason"]`.
- The bucket was created with **soft delete off** (`retention_duration_seconds = 0`). The default keeps deleted
  objects, billed, for 7 days: scratch files deleted at the end of a lab would still cost money for a week.
- Not run: the **sandbox** (`billingNotEnabled`). Showing it needs a project without billing, and these labs use one
  project only. Open question below.

## Chapter 4: under the hood

What ran (`labs/ch04/run.sh`, recorded 2026-12-17 23:20 UTC; two earlier runs the same evening give the ranges
below): storage sizes, the bytes of each column, `SELECT *` against fewer columns, partitions and clusters, the same
question on the public table and on our copy, one query's execution graph, the result cache.

Measured:
- **Compression:** `trips_history` logical 10,275,732,558 bytes (9.57 GiB), **physical 1,145,003,379 bytes (1.07
  GiB), 9.0 to 1**; `stations` 80,084 logical, 29,987 physical (2.7 to 1). Physical size was still 0 (not
  reported) about 15 minutes after the CTAS and present after about 25 minutes.
- **Bytes per column** (dry runs; a full scan of one column): each `INT64` and `TIMESTAMP` column about 667 MB (8
  bytes x 83.4 million rows; `end_*` columns slightly less where they are NULL); `start_station_name` 2,433,941,427
  and `end_station_name` 2,432,632,709 bytes (**23.7% each**: the two name columns are almost half the table);
  `bike_model` 70,615,014 (0.7%, mostly NULL before 2022); the three logical-terminal and priority columns 1,837,112
  each (almost all NULL). On-demand bills logical bytes, so compression does not lower a query's bill.
- `SELECT *` dry run 10,275,732,558; `SELECT * EXCEPT` the three name and model columns 5,338,543,408; two columns
  1,334,801,040; two columns for one day (partition filter) **1,133,640**; one day and one station 1,511,520 (more
  than one day alone in the estimate, because the filter adds the `start_station_id` column; billed the 10 MiB
  minimum).
- **`LIMIT` does not lower the estimate, and on the public (unclustered) table it does not lower the bill:**
  `SELECT * ... LIMIT 10` on `cycle_hire` billed the full 10,276,044,800 bytes (9.57 GiB) in two runs, while using
  only 95 to 203 slot-ms. **On our clustered copy the same query billed less than the estimate, and a different
  amount each time:** 5.48, 0.51, 3.68, 5.44 and 5.34 GiB over five runs (estimate 9.57 GiB). The documentation
  says a clustered table's estimate is an upper bound; the chapter should show the range and say the bill is not
  predictable, so `LIMIT` is never a cost control.
- **Same question, public table against our copy** (rides per start station, June 2022): public 1,333,788,672
  bytes billed (1.24 GiB), about 7,000 to 9,000 slot-ms; ours **20,971,520 (20 MiB)**, about 230 to 320 slot-ms;
  same answer (station 191, 11,527 rides). About 64 times fewer bytes, as in the spike.
- **Execution graph** of a join and aggregate over 2022 (trips joined to stations, `GROUP BY` name, `APPROX_QUANTILES`,
  top 5): 265,289,728 bytes billed (253 MiB), 18,540 slot-ms in 0.32 s, so about **58 slots on average** (35 in an
  earlier run). Stages: `S00: Input` (800 station rows, 1 worker), `S02: Build` (the hash table for the join, 8
  workers, broadcast), `S03: Join+` (**376 parallel inputs**, 11,030,519 trip rows read for 11,027,519 trips in 2022:
  partition and block boundaries, 193,140 rows written, 94.7 MiB shuffled, 88% of the slot time), `S04: Sort+`
  (20 to 37 workers), `S05: Output` (5 rows). Compute dominates every stage (wait, read and write ratios near 0).
  Busiest start station in 2022: Hyde Park Corner, 73,427 trips. The median from `APPROX_QUANTILES` moved between
  runs (1,440 and 1,500 s): it is approximate.
- **Result cache:** a repeated query: 0 bytes, 0 slot-ms, `cache_hit=True`, 0.1 s. One extra space in the text:
  a miss, billed again (335 MiB). `use_query_cache=False`: billed. A query with `CURRENT_TIMESTAMP()`: never cached
  (billed twice, 342 MiB each).
- Whole recorded run: 14 query jobs (1 from the cache), 23.52 GiB billed.

Surprises:
- `region-eu.INFORMATION_SCHEMA.TABLE_STORAGE` is **still refused** for the project owner (403 "User does not have
  permission to query table ... or perhaps it does not exist"), as in the spike. `tables.get`
  (`numTotalPhysicalBytes`, `numActiveLogicalBytes`, `numLongTermLogicalBytes`, `numTimeTravelPhysicalBytes`) gives
  the same figures per table. Open question for chapters 18 and 19.
- The result cache survives between runs of a lab (about 24 hours): a rerun's "first" query was served from the
  previous run's cache. The lab now puts a per-run comment in the query text.

## Chapter 5: batch loading

What ran (`labs/ch05/run.sh`, recorded 2026-12-17 23:11 UTC): 14 generated days written and uploaded, one night of
payments loaded in five formats, the nightly payment loads (truncate, append, a rerun, a partition replaced), bad
rows, nested JSON memberships, Parquet trips next to the history, reference data (zones as GEOGRAPHY), checks against
the generator's manifest, the Data Transfer Service, then the scratch dataset deleted.

Measured:
- **Generator** (seed 20261217, 797 active stations, 2026-12-01 to 2026-12-14): 150,858 trips (6,932 to 13,500 a
  day; weekends and wet days lower), 72,920 payments (GBP 197,514.50), 67,200 membership rows (14 snapshots of 4,800),
  336 weather hours, 1,444 van jobs, 1,496 feedback rows, 30 zones, 6,000 vehicles, 12 vans. 7 s to generate; **94
  files, 30.6 MiB**, uploaded in 20 s. The same seed gives byte-identical files (unit test).
- **Five formats, one night (4,456 payments):** CSV 0.4 MiB, JSON lines 0.9 MiB, Parquet, ORC and Avro 0.1 MiB each.
  Every load 0.9 to 4.1 s, billed 0. Types: all five agree (`INTEGER`, `STRING`, `TIMESTAMP`); **only Avro makes
  columns `REQUIRED`** (from the non-null Avro types); CSV and JSON detection, Parquet and ORC give `NULLABLE`.
- **Nightly payments** into `northlight_landing.payments_raw` (partitioned by `dt`, the file's day from its path,
  clustered by status and rider): 13 files `WRITE_TRUNCATE` 66,933 rows in 1.8 s; the last night `WRITE_APPEND`
  5,987 rows; **the same night appended again doubled it** (11,974 rows, 5,987 distinct ids); a load into the
  partition decorator `payments_raw$20261214` with `WRITE_TRUNCATE` replaced just that day (5,987 rows) and left the
  others alone. Final: 72,920 rows, 72,920 distinct ids. 213 payments were paid after midnight UTC: they sit in their
  file's partition, not their timestamp's day.
- **Bad rows** (8 broken rows in 4,456: 3 short rows, 3 text amounts, 2 impossible timestamps): default
  `max_bad_records = 0` refused the whole file ("CSV processing encountered too many errors, giving up. Rows: 4453;
  errors: 8; max bad: 0"); `max_bad_records = 20` loaded 4,448 rows and listed the 8 skipped ones in `job.errors`
  ("CSV table references column position 8, but line contains only 7 columns.; line_number: 501 ...").
- **Memberships**, nested JSON with an explicit schema (`preferences` RECORD), 14 snapshots through hive
  partitioning (`dt` from the path): 67,200 rows, 16.9 MiB, 1.5 s. 4,504 active on 1 December, 4,481 on 14 December.
- **Trips**: table made with DDL (`trips.sql`: the history's 14 columns plus 4) then 14 Parquet files, 150,858 rows
  in 1.5 s. Read together with the real history (`UNION ALL`): December 2022 had 19,638 London trips a day (median
  705 to 711 s), generated December 2026 10,776 a day (median 920 to 928 s; the generator's trips run a little
  long). 20 MiB billed.
- **Zones**: WKT text loaded straight into a `GEOGRAPHY` column. Check with `ST_CONTAINS`: all 797 active docks in
  exactly one zone; zones hold 26 to 27 docks; 184.2 km2 in all. The check billed 20 MiB: **the 10 MiB minimum
  applies per table referenced**.
- Checks against the manifest: all nine tables match the files exactly.
- Whole lab: 19 load jobs billed 0; 9 queries billed 0.10 GiB.

Surprises and exact errors:
- A load that **creates** a table partitioned on a hive key fails: "The field specified for partitioning cannot be
  found in the schema." (the hive key is not in the file's schema). Create the table first (with `dt`), then load.
- Hive partitioning on a load into an existing table still wants the file's schema or autodetect: "Hive partitioning
  requires autodetect to be set or a non-empty schema to be provided."
- **Data Transfer Service from code with a user's token is refused:** `InvalidArgument: Failed to find a valid
  credential. The field 'version_info' or 'service_account_name' must be specified.` The Cloud Storage data source
  reports authorization `FIRST_PARTY_OAUTH` and a minimum schedule interval of 15 minutes; 37 data sources are
  offered in `eu`. A transfer therefore needs either the console (which runs the OAuth consent) or a service account
  with its own grants. Run with a service account on 2026-12-18: see "Chapter 5, the Data Transfer Service run"
  below.
- ORC files written on Windows need a time zone database (`tzdata` in requirements.txt): pyarrow's ORC writer
  otherwise stops with "Time zone file /usr/share/zoneinfo/GMT does not exist".

## Chapter 5, the Data Transfer Service run (2026-12-18)

What ran (`labs/ch05/run_transfer.sh`, recorded 2026-12-18 02:14 to 02:22 UTC): a service account `nl-ch05-dts`
with BigQuery Job User on the project, `WRITER` on the scratch dataset `nl_scratch_ch05` only and Object Viewer on
the raw bucket; Cloud Storage transfer configs (CSV, `APPEND`, auto scheduling off) made from Python with
`service_account_name`, each started by hand (`start_manual_transfer_runs`); then everything deleted and listed.

Measured:
- With the service account the config is accepted at once: no OAuth consent, no extra grant for the transfer
  service agent (same project). The three grants above were enough for the load to run.
- A config made under `projects/.../locations/eu` comes back named `.../locations/europe/transferConfigs/...`.
- **Every manual run took 76 to 79 s** from the request to `SUCCEEDED`, also when there was nothing to load.
- Paths, on the weather files that sit in `northlight/weather/dt=YYYY-MM-DD/weather.csv`:
  - `.../weather/*.csv`: `SUCCEEDED`, log "No files found matching", 0 rows. **A run that finds no files still
    succeeds**: only the log says so.
  - `.../weather/*`: also "No files found matching", 0 rows (the wildcard did not reach into the `dt=` folders).
  - `.../weather/dt=*/weather.csv`: "Loading 14 file(s)", one load job, "Number of records: 336, with errors: 0".
  - The same config run again straight away: "No files found matching", 0 jobs: a Cloud Storage transfer loads only
    files added or changed since its last run.
  - A runtime parameter, `.../weather/dt={run_time|"%Y-%m-%d"}/weather.csv`, run with a requested run time of
    2026-12-14 06:00 UTC: "Loading 1 file(s) matching .../dt=2026-12-14/weather.csv", 24 records, "Transfer load
    date: 20261214". This is the nightly-file pattern (and how a backfill picks a past night).
- The table ended with 360 rows for 336 distinct hours: the last night was loaded twice (by the third and the fifth
  config), because each config keeps its own record of what it loaded and `APPEND` adds again. Load jobs billed 0.

Exact errors:
- Changing the path of an existing config: `InvalidArgument: Immutable parameter data_path_template with value ...
  cannot be changed to ...`. A new path means a new config.
- (First recording attempt) `create_transfer_config(..., service_account_name=...)` as a keyword is refused by the
  Python client (`TypeError: ... unexpected keyword argument 'service_account_name'`); it goes in the request object
  (`CreateTransferConfigRequest(parent=..., transfer_config=..., service_account_name=...)`).
- A lookup of the transfer's jobs in `region-eu.INFORMATION_SCHEMA.JOBS_BY_PROJECT` filtered on the service
  account's email returned no rows within the hour; not investigated (the run logs name each load job instead).

Teardown proven in the recording: no transfer config, dataset, service account, project grant or bucket grant left
(one listing straight after a delete still showed the account for a few seconds; the next listing did not).

## Chapter 6: streaming in

What ran (`labs/ch06/run.sh`, recorded 2026-12-17 23:27 UTC, after three trial runs): the two landing tables for
streams, dock status for every dock every 5 seconds for a minute through the Storage Write API default stream, a
committed stream with offsets, a pending stream committed as a batch, vehicle positions through a Pub/Sub BigQuery
subscription, the legacy streaming API, then the scratch dataset, topic, subscription and table grant deleted.

Measured:
- Landing tables kept: `northlight_landing.dock_status` and `vehicle_positions`, partitioned by `DATE(ts)` with
  `partition_expiration_days = 90`, clustered by `dock_id` and `vehicle_id`.
- **Default stream:** 12 appends of 797 rows (one per dock), paced every 5 seconds: **9,564 rows in 56 s**; append
  round trip from the laptop median 311 to 554 ms over four runs, slowest 892 to 1,222 ms. A query **0.8 to 0.9 s
  after the last append saw all 9,564 rows**. Proto messages built in code from a `DescriptorProto` (no `.proto`
  file); `TIMESTAMP` sent as microseconds since the epoch.
  Live check 2026-12-18 05:02 UTC (`labs/ch06/verify_live.sh`, scratch table): laptop medians 453 and 627 ms, slowest
  994 and 950 ms; Cloud Shell (zone europe-west1-c) medians 437 and 327 ms, slowest 966 and 903 ms; fastest single
  appends 95 ms (laptop) and 40 ms (Cloud Shell). Inside Google Cloud the median fell a little, the slow appends did not.
- **Committed stream with offsets:** appends at offsets 0 and 100 accepted; the first batch again at offset 0 (a
  retry) refused with `AlreadyExists: The offset is within stream, expected offset 200, received 0`; a gap (offset
  300) refused with `OutOfRange: The offset is beyond stream, expected offset 200, received 300`; offset 200 then
  accepted; finalize reported 300 rows; the table held **300 rows, 300 distinct**: exactly once.
- **Pending stream:** 1,000 rows in 4 appends, **0 visible** before the commit; `finalize` then
  `batch_commit_write_streams`: all 1,000 appeared at once.
- **Pub/Sub BigQuery subscription** (`use_table_schema`, `drop_unknown_fields`): 600 JSON messages (200 vehicles, 3
  readings; each with an extra field the table does not have) published in 0.1 s; **all 600 rows in the table about
  11 s later**, the extra field dropped. Timestamps were sent as text `YYYY-MM-DD HH:MM:SS.ffffff UTC` and accepted.
  The Pub/Sub service agent needed `roles/bigquery.dataEditor`: granted on the one table only (not the dataset or
  project), removed at the end. The subscription was `ACTIVE` straight away.
- **Legacy streaming API** (`insert_rows_json`, 100 rows, 116 to 638 ms): billed as at least 1 KB a row: 100 KB =
  USD 0.0000049. The same rows sent again with the same `insertId`: no error, and a query saw 100 rows, not 200
  (best-effort dedupe worked this time; in a trial run where the table already held rows, a query saw 200).
- **DML on fresh rows:** `UPDATE` on rows in the legacy streaming buffer is refused: "UPDATE or DELETE statement over
  table ... would affect rows in the streaming buffer, which is not supported". **The same `UPDATE` on rows written
  through the Write API default stream a moment earlier was accepted** (50 rows). A `DELETE` of all rows written by
  the default stream and by the Pub/Sub subscription seconds earlier also worked (used to clear trial rows).
- Whole lab: 21 query jobs, under 1 MiB billed each (the 10 MiB minimum does not show at this size: billed bytes
  rounded to 0 MiB in the summary). Write API and Pub/Sub writes are not query jobs.

Surprises and exact errors:
- **A table dropped and made again under the same name confuses the Write API for a while.** After the lab deleted
  and recreated its scratch dataset and table, `create_write_stream` returned `NotFound: Requested entity was not
  found.` for about 15 s, and the next append then failed with `Unknown: There was a problem opening the stream.`
  The lab now gives its scratch tables a new name on every run. Worth a "What can go wrong" box: never drop and
  recreate a table that a writer streams into; truncate it, or use a new name.
- `tables.get` reports a `streamingBuffer` for a table fed by the Write API default stream too, and the estimate is
  stale: 28,692 estimated rows and an oldest entry from a run 5 minutes earlier, although trial rows had been deleted
  and the table held 9,564. For the legacy table, `streamingBuffer` was still empty 3 s after the insert, yet the
  `UPDATE` was refused: the buffer statistics lag behind the buffer.
- Nothing was charged for the Write API (free up to 2 TiB a month); Pub/Sub moved about 0.6 MB (each message counted
  as at least 1 KB), inside its free 10 GiB.

## Chapter 7: change data capture

What ran (`labs/ch07/run.sh`, recorded 2026-12-18 00:16 to 00:37 UTC, the third run; the first two stopped early, see
below): part 1 (free) upserts and deletes through the Storage Write API with `_CHANGE_TYPE`, what CDC refuses, a
change-history table with `APPENDS` and `CHANGES`; part 2 (paid) a Cloud SQL for PostgreSQL instance with
Northlight's memberships and rentals, replicated by Datastream to the `EU` dataset `nl_ch07_cdc`; inserts, updates and
deletes timed from PostgreSQL to BigQuery; then everything deleted.

Measured, part 1 (Storage Write API as a CDC writer):
- Table `memberships_wapi`: `PRIMARY KEY (membership_id) NOT ENFORCED`, `CLUSTER BY membership_id`, `max_staleness =
  INTERVAL 15 MINUTE`. Proto message built in code with two extra fields, `_CHANGE_TYPE` (STRING) and
  `_CHANGE_SEQUENCE_NUMBER` (hex sections such as `1352A31/1F`), sent to the **default stream**.
- The 1 December snapshot (4,800 rows) as `UPSERT` in 2.2 s; the changes for 2 to 14 December (the generator's
  `membership_changes`: 0 inserts, 1,374 updates; no member joins in December) as `UPSERT`; 3 `DELETE`s (riders who
  asked to be forgotten). 6,177 rows sent.
- **The staleness trap:** a `COUNT(*)` straight after the writes with `max_staleness` 15 minutes returned **0 rows**
  (the table was seconds old, so an empty answer was "fresh enough"). After `ALTER TABLE ... SET OPTIONS
  (max_staleness = INTERVAL 0 MINUTE)` the same query returned **4,797 memberships (4,478 active), none of the
  forgotten**: exactly the generator's 14 December snapshot minus the 3 deleted, and chapter 5's loaded snapshot for
  14 December minus the 3 (4,797). Both queries billed 0 bytes (about 2,000 slot-ms each). About 15 minutes later
  (step 10), with `max_staleness` 15 minutes again, the table answered 4,797 (4,478 active) and
  `upsert_stream_apply_watermark` had moved from `1970-01-01` (nothing applied yet) to the time of the writes.
- `tables.get` does not return `max_staleness`; `INFORMATION_SCHEMA.TABLE_OPTIONS` does (`0-0 0 0:15:0`).
- **What CDC refuses** (exact messages): an `UPSERT` into a table without a primary key: `Unknown: There was a
  problem opening the stream. Try turning on DEBUG level logs to see the error.` (the table was made 20 s before, so
  this is not the new-table delay of chapter 6, but the message does not say why); an `UPSERT` through a COMMITTED
  stream: `InvalidArgument: Errors found while processing rows. Please refer to the row_errors field for details.`;
  `_CHANGE_TYPE = 'MERGE'` on the default stream: the same `InvalidArgument` (in an earlier run: the generic "problem
  opening the stream"); DML on the CDC table: `DELETE/UPDATE/MERGE DMLs are currently not supported over tables that
  had UPSERT streams.`; `APPENDS` on the CDC table: `The change history time window is invalid for the table that
  had upsert data. Please provide an end timestamp smaller or equal to 0`.
- **Change history on a plain table** (`enable_change_history = TRUE`, the 1 December snapshot by CTAS, a `MERGE` of
  2 December changing 96 rows, a `DELETE` of 3): `APPENDS(TABLE ..., NULL, NULL)` at once: 4,800 rows (the CTAS
  only; updates and deletes do not show). `CHANGES(TABLE ..., NULL, NULL)` straight away is refused (the end must be
  at least 10 minutes old); after waiting, `CHANGES(..., NULL, CURRENT_TIMESTAMP() - 601 s)`: INSERT 4,800, UPDATE 96,
  **DELETE 99** (an update shows as a DELETE of the old row plus an UPDATE; 96 + 3 real deletes); a forgotten rider's
  rows: `INSERT` then `DELETE`.
  Live check 2026-12-18 04:55 UTC (`labs/ch07/verify_live.sh`): `CHANGES(TABLE ..., NULL, NULL)` and
  `CHANGES(..., NULL, CURRENT_TIMESTAMP())` straight after the writes were **not** refused and already returned
  INSERT 4,800, UPDATE 96, DELETE 99; the same at 2, 5, 10 and 11 minutes. The earlier refusal did not recur.

Measured, part 2 (Cloud SQL and Datastream):
- APIs: `sqladmin` was already enabled in the project (by other work); `datastream` was enabled for the lab and
  disabled again at the end.
- **Cloud SQL**: `POSTGRES_16`, tier `db-f1-micro` (shared core), edition `ENTERPRISE` (the default edition for
  PostgreSQL 16+ is Enterprise Plus, which has no shared-core tier), `ZONAL`, 10 GB HDD, backups off, deletion
  protection off, flag `cloudsql.logical_decoding=on`, public IP with authorized networks = this machine's address
  and Datastream's **5 static IP addresses for europe-west4** (`locations/europe-west4:fetchStaticIps`). RUNNABLE
  after **3.5 minutes** in the recorded run (9.7 minutes in the run before). PostgreSQL 16.16, `wal_level`
  logical.
- Seeded with `COPY ... FROM STDIN` (pg8000): 4,800 memberships (`preferences` as `jsonb`) and 9,156 rentals of 1
  December, 3.6 s from the laptop. `ALTER USER postgres WITH REPLICATION`, a `datastream` user with REPLICATION and
  SELECT, publication `nl_pub` (both tables), slot `nl_slot` (`pgoutput`).
- **Datastream** (europe-west4): source profile with static IP connectivity 58 s, BigQuery destination profile 43 s,
  stream created in 74 s (single target dataset `your-project-id:nl_ch07_cdc` in `EU`, `dataFreshness` 60s, merge
  mode, backfill all) and RUNNING 148 s later: **5.4 minutes from the first profile request to a running stream**.
  So the spike's validate-only result holds for real: a europe-west4 stream writes to an `EU` dataset.
- **Backfill**: both tables complete in BigQuery 1.4 minutes after the stream started (4,800 and 9,156 rows). Tables
  are named `public_memberships` and `public_rentals` (schema_table), get the source primary key as a BigQuery
  primary key, are clustered by it, and get `max_staleness` = the stream's `dataFreshness` (`0-0 0 0:1:0`).
  `jsonb` arrives as `JSON`. Each row has `datastream_metadata` STRUCT<`uuid`, `source_timestamp` (ms since the
  epoch)>; in merge mode there is no change-type column (that is append-only mode).
- **Latency, PostgreSQL to a BigQuery query** (polled every 3 s, `max_staleness` 1 minute): INSERT of 500 rentals:
  **70 s**; UPDATE of 96 memberships (from the generator's 2 December changes) plus one `jsonb_set` on
  `preferences` and one rental: **73 s**; DELETE of 3 memberships and 1 rental: **72 s**. All three about one
  `dataFreshness` interval plus a few seconds. Afterwards BigQuery and PostgreSQL agreed: 4,797 memberships (4,499
  active). Stream state RUNNING, no errors; both backfill jobs COMPLETED.
- Lifetimes: stream 7 minutes (00:26:54 to 00:33:45), Cloud SQL 19 minutes (00:17:45 to 00:36:25). Whole recorded
  run 21 minutes; the outline's "about 2 hours" is far too long.
- BigQuery: 29 labelled query jobs billed 120 MiB (part 1 and checks; the polling queries are unlabelled and
  bill 10 to 20 MiB each).

Surprises and exact errors:
- First run: the query straight after the Write API writes returned 0 rows, and the no-primary-key test ran on a
  table made a second earlier (generic error). Fixed by showing the staleness effect on purpose and making the test
  table earlier.
- Second run: pg8000 1.31.5 with scramp 1.5.0 fails to log in: `AttributeError: module 'scramp' has no attribute
  'make_channel_binding'`. Pinned `scramp==1.4.6` in requirements.txt. That run's Cloud SQL instance (12 minutes)
  was deleted by the teardown.
- A Cloud SQL instance name cannot be reused for about a week after deletion, so the lab adds the run's start time
  to the name (`nl-ch07-pg-<epoch>`).
- `tables.get` has no `maxStaleness` field in the Python client's resource; read `TABLE_OPTIONS`.
- The listing at the end shows no Datastream streams or profiles only by implication: the API is disabled after the
  deletes (the disable call succeeds only when nothing is left). The teardown lines show each delete.

## Chapter 8: migrating a warehouse

What ran (`labs/ch08/run.sh`, recorded 2026-12-17 23:32 UTC): four of Northlight's "old warehouse" reports written in
Teradata SQL (`labs/ch08/old_reports/`) translated by the BigQuery Migration Service in batch through the bucket;
the outputs (kept in `labs/ch08/translated/`) run on the real history; the interactive translation API; the traps;
and the chapter 3 copy validated against its source. Everything created was deleted at the end.

Measured:
- **Batch translation** (location `eu`, task `Translation_Teradata2BQ`, default database set to the project): the
  workflow **COMPLETED in 5 s**, task SUCCEEDED, four files out plus `batch_translation_report.csv` (38 findings: 4
  ERROR `RelationNotFound`, 6 INFO `ExplicitCastOfUnknownOrErrorType`, 3 `OptimizationTransform`, 1
  `NoTargetSupportForFeature` for the primary index, and file-quality lines). The errors say the translator had no
  metadata for `northlight.trips_history` (no DDL or metadata dump was given); the translation still came out
  usable, with `/* expression of unknown or erroneous type */` comments where a type was unknown. Giving it the
  table's DDL or a metadata dump would remove them.
- What it did: `SEL TOP 10` became `SELECT ... LIMIT 10`; `ZEROIFNULL(x)` became `coalesce(x, 0.0)`; `||` became
  `concat(...)`; date minus date became `date_diff(..., DAY)`; `ADD_MONTHS` became `date_add(..., interval 1 MONTH)`;
  `(NOT CASESPECIFIC) LIKE '%hyde park%'` became `upper(...) LIKE '%HYDE PARK%'`; `QUALIFY` stayed; `CREATE MULTISET
  TABLE ... PRIMARY INDEX (start_station_id)` became `CREATE TABLE ... CLUSTER BY start_station_id` with
  `DECIMAL(18,2)` as `NUMERIC(31, 2)`; `TRUNC(date, 'MM')` became `date_trunc(..., MONTH)`; the division became
  `CAST(ROUND(sum(...) / NUMERIC '60.00', 2, 'ROUND_HALF_EVEN') as NUMERIC)`; the procedure became `CREATE OR REPLACE
  PROCEDURE` with `ACTIVITY_COUNT` as `@@row_count`, and `SIGNAL SQLSTATE '75000' SET MESSAGE_TEXT = 'no trips for
  this month'` became `RAISE USING MESSAGE = 'SQL_STATE_75000'`: **the message text was lost**.
- **All four translations ran unchanged** on the real history (the summary table and procedure redirected to a
  scratch dataset): busiest stations June 2022 (65 MiB billed; station 191, 11,527 trips, 38.6 minutes on average);
  each bike's last 2022 trip from a Hyde Park station (782 MiB, 22,666 bikes); the monthly summary (253 MiB, 10,310
  rows, 11,027,519 trips); `CALL refresh_month('2022-06-01')` (40 MiB, 3.5 to 4.5 s; 792 rows, 1,268,701 trips); a
  month with no trips raised `SQL_STATE_75000 at [your-project-id.nl_scratch_ch08.refresh_month:19:7]`.
- **Interactive translation API** (`v2alpha` `translateQuery`, location `eu`): refused with `FailedPrecondition:
  Precondition check failed.` The console's interactive translator was not tried (needs a browser). Open question.
- **Traps:** a literal `NULL = NULL` is refused at compile time ("Operands of = cannot be literal NULL"), and so is
  `'text' || NULL` ("Operands of || cannot be literal NULL"); with a NULL column, `x = x` is NULL, `x IS NULL` true,
  `'' IS NULL` false (unlike Oracle); `3 NOT IN (1, 2, NULL)` is NULL, not true; `'Hyde Park' = 'hyde park'` false,
  true with `COLLATE(..., 'und:ci')`; `7 / 2` is 3.5 (FLOAT64), `DIV(7, 2)` 3, `CAST(7 / 2 AS INT64)` **4** (it
  rounds, not truncates); `ROUND(2.5)` 3, `ROUND(-2.5)` -3 (half away from zero), `CAST(2.5 AS INT64)` 3.
- **Time zones on the real history:** 15 June 2022: 47,235 trips by UTC date, 46,908 by London date (327 move to
  another day); 15 December 2022: 17,133 both ways (London is on UTC in winter). Whether the public data's
  `start_date` is true UTC or London wall-clock time stored as UTC is UNCONFIRMED (TfL's files carry local times);
  the chapter should say so.
- **Validation of the move** (source = the public table, copy = `trips_history`): rows 83,434,866, sum of durations
  109,105,314,858 s, first start 2015-01-04 00:00, last 2023-01-15 23:59, 31,929 distinct bikes, and an XOR of
  per-row `FARM_FINGERPRINT`s over the key columns: **identical on every check**. 6.21 GiB billed, 4.6 s (1.4 M
  slot-ms).
- Whole lab: 24 jobs, 7.64 GiB billed; the translation service is free.

## Chapter 9: external tables and querying in place

What ran (`labs/ch09/run.sh`, recorded 2026-12-18 02:24 to 02:33 UTC, deltalake 1.7.0 and pg8000 1.31.5 added to
the tools above): a scratch dataset; a Cloud resource connection `nl-ch09-lake` in `EU` with Object Viewer on the raw
bucket (and one in europe-west4 for the trap); the 106 Parquet files of the real history (`london_bicycles/
cycle_hire/`) as an external table and as BigLake tables with and without a metadata cache; the same history
exported again as small files; two questions on every table, three runs each, cache off; a late file; an analyst
service account with BigQuery access only; row access policies; an object table over the damage photos; a Delta Lake
table; a federated query to a Cloud SQL for PostgreSQL (db-f1-micro, europe-west4, made and deleted by the lab).

Measured:
- DDL for every external, BigLake, object and Delta Lake table billed 0. A BigLake table's metadata says
  `num_rows` 0: BigQuery stores no rows.
- `CALL BQ.REFRESH_EXTERNAL_METADATA_CACHE`: 106 files 3.1 s (8,779 slot-ms), 3,124 files 4.4 s (176,168 slot-ms);
  each billed the 10 MiB minimum.
- Export of `northlight.trips_history` (partitioned by day, clustered) to Parquet ZSTD: **3,124 files,
  1,262,190,554 bytes (1.18 GiB), about 395 KB a file**, 10 s, billed 0; the extract job still reports 1.23
  slot-hours in `INFORMATION_SCHEMA.JOBS` (not billed: extracts use the free shared pool).
- **Query A, rides per start station in June 2022 (`q_june_2022.sql`), three runs, median:**

  | Table | Billed | Slot-ms (median) | Elapsed s (median) |
  |---|---|---|---|
  | native `northlight.trips_history` (partitioned, clustered) | 20 MiB | 288 | 0.1 |
  | external, 106 files | 1.24 GiB (1,333,788,672 B) | 15,612 | 0.4 |
  | BigLake, 106 files | 1.24 GiB | 16,740 | 0.4 |
  | BigLake + metadata cache, 106 files | 1.24 GiB | 16,688 | 0.4 |
  | external, 3,124 per-day files | 20 MiB | 307,743 | 0.7 |
  | BigLake + metadata cache, 3,124 files | 20 MiB | 225,695 | 0.5 |

  Same answer everywhere: station 191, 11,527 rides. Native is **about 64 times cheaper in bytes** than the 106
  files and uses about 54 times less slot time. The per-day files bill the same 20 MiB as native (BigQuery skips
  whole files by their Parquet statistics) but use **about 800 to 1,100 times the slot time** of native and 13 to 20
  times that of the 106 files: on demand bills bytes, editions bill slots.
- **Query B, all 83,434,866 rides by year (`q_years.sql`, two columns of every row):** every table billed
  1.24 GiB (1,334,837,248 B), native included. Slot-ms medians: native 287,686, external 106 files 20,803, BigLake
  with cache 18,285, BigLake with cache over 3,124 files 265,655; elapsed 0.3 to 0.6 s. For a full scan the native
  table is not cheaper in bytes and used more slot time than the 106 large files in this run.
- Metadata caching made no difference to bytes, and no clear difference to slot time at this size.
- **A late file** (a copy of the largest per-day file, 1.0 MiB, 72,503 rows): the external table saw it at once
  (83,507,369 rows); the BigLake table with a `MANUAL` cache did not (83,434,866) until
  `BQ.REFRESH_EXTERNAL_METADATA_CACHE`, then it did.
- **Who needs the bucket:** the analyst account `nl-ch09-analyst` had BigQuery Job User on the project and `READER`
  on the scratch dataset, nothing on the bucket. Through the BigLake table it got the answer (station 191, 11,527
  rides, billed 1.24 GiB); through the plain external table it was refused (below). Token Creator on that one
  account, granted to the person running the lab, took about 90 s to work (six 403s, 15 s apart).
- **Row access policy on the BigLake table** (`GRANT TO` the analyst, `FILTER USING (start_station_id BETWEEN 1 AND
  100)`): the analyst saw 160,464 June 2022 rides from 97 docks; the project owner, not a grantee, saw **0 rides**.
  On a table with a row access policy **the job's bytes processed and bytes billed come back empty** (None in the
  Python client) for both users; slot time is still reported.
- Object table over `northlight/photos/*` (6 PNG files, 8,011 to 8,774 bytes): columns `uri, generation,
  content_type, size, md5_hash, updated, metadata, ref`; billed the 10 MiB minimum.
- **Delta Lake**: written by the `deltalake` Python package (two appends of 37,780 and 44,864 June 2022 rides, then a
  delete of docks above 400: table version 2, one live data file; six files with the `_delta_log`), uploaded,
  read by a BigLake table with `format = 'DELTA_LAKE'`: 21,146 and 24,539 rides, highest dock 400, so the delete in
  the log is honoured. Hudi was not tried.
- **Federated query**: a Cloud SQL connection in `EU` to an instance in **europe-west4** works. The instance was
  RUNNABLE 7.8 minutes after the request (7.7 in a trial). The connection runs as the BigQuery Connection service
  agent (`SERVICE_ACCOUNT[gcp-sa-bigqueryconnection]`), which needs Cloud SQL Client on the project; the first query
  after the grant worked. The join of December's generated trips with PostgreSQL's 4,800 memberships
  (`federated_members.sql`) processed 3,988,051 bytes, billed 10 MiB, 2.8 s; `EXTERNAL_QUERY` alone processed 32
  bytes, billed 10 MiB, 1.1 s.
- Whole lab (recorded run): 64 query jobs billed 26.39 GiB (most of it the 1.24 GiB scans of the 106 files), plus
  1.24 GiB billed to the analyst's query; 1.34 slot-hours on demand.

Exact errors:
- Metadata cache on a plain external table: `metadataCacheMode provided for non BigLake external table.`
- A BigLake table from an `EU` dataset through the europe-west4 connection: `Not found: Connection nl-ch09-ew4`.
- The analyst on the plain external table: `Access Denied: BigQuery BigQuery: Permission denied while globbing file
  pattern. SERVICE_ACCOUNT[...] does not have storage.objects.list access to the Google Cloud Storage bucket.`
- A row access policy on the plain external table: `Row access policies are only supported on BigQuery tables,
  BigLake external tables, and BigQuery tables for Apache Iceberg`.
- Grant to a new connection's service account on the bucket, first try: `Service account ... does not exist`
  (propagation; worked on the retry).
- Generating a token for the analyst straight after granting Token Creator: `Permission
  'iam.serviceAccounts.getAccessToken' denied on resource (or it may not exist).` (about 90 s).

Teardown lesson: in a trial run the connection was deleted before its bucket grant, and the bucket kept a member
`deleted:serviceAccount:...?uid=...` with Object Viewer (removed by hand). The lab now removes the bucket grant
first. The recorded run's listing shows no dataset, connection, Cloud SQL instance, service account, project grant,
bucket grant or scratch file left.

## Chapter 10: open tables, Iceberg and the Lakehouse runtime catalog

What ran (`labs/ch10/run.sh`, recorded 2026-12-18 00:11 to 00:19 UTC after four trial runs): (a) the real history
as a BigQuery managed Iceberg table in the europe-west4 raw-zone bucket from an `EU` dataset; (b) a Lakehouse runtime
catalog with primary location `EU` over a europe-west4 scratch bucket, written by one serverless Spark batch and read
by BigQuery; then everything deleted and listed.

Measured, (a) BigQuery managed Iceberg table:
- Connection `eu.nl_ch10_conn` (Cloud resource, `EU`); its service account got `roles/storage.objectAdmin` on the raw
  bucket (removed at the end). The first bucket grant failed for a few seconds: `Service account ... does not
  exist.` (propagation, as in the spike).
- `CREATE TABLE ... WITH CONNECTION ... OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG', storage_uri =
  'gs://<raw-bucket>/iceberg/nl_ch10/trips_iceberg')`, `CLUSTER BY start_station_id`, seven columns of the history.
- **INSERT of the whole real history: 83,434,866 rows, 4.35 GiB billed, 3.0 s** (about 0.77 M slot-ms); 209 Parquet
  data files, 1.63 GiB, in a clean run. `tables.get` reports `numRows` 0 and `numBytes` 0 for an Iceberg table
  (the data is not BigQuery storage) and a `biglakeConfiguration` with `tableFormatVersion` 2 and
  `metadataExportMode` MANUAL.
- **A failed write leaves files behind.** In the recorded run the first INSERT was refused 2.5 minutes after the
  grant (`Access Denied: BigQuery BigQuery: Permission denied while writing data. ... does not have
  storage.objects.create access`), but it had already written part of its files: after the retry succeeded the
  prefix held **399 data files, 3.11 GiB, for a 1.63 GiB table**. Orphaned files in your bucket cost storage until
  something removes them; the chapter should say so (the lab deletes the whole prefix at the end).
- UPDATE (DML) of 114 rows: 180 MiB billed, 2.8 s. Time travel `FOR SYSTEM_TIME AS OF` a time before the UPDATE
  returned the old values (0 rows without an end station, against 114 after). The time must come from BigQuery's
  clock (`CURRENT_TIMESTAMP()`): in a trial the laptop's clock gave a time before the INSERT and the query returned
  0 trips.
- Refused, exact: `CLONE`: `Cannot clone ... because it is BigQuery tables for Apache Iceberg.`; `CREATE SNAPSHOT
  TABLE`: `Cannot snapshot ... because it is BigQuery tables for Apache Iceberg.`
- `EXPORT TABLE METADATA FROM ...`: 1.4 s; writes `metadata/v<epoch>.metadata.json`, `version-hint.text` (and a
  `v0.metadata.json`) beside the data.
- Same question (June 2022, busiest station) on the Iceberg table: **1.21 GiB billed**, 37,857 slot-ms; on the native
  partitioned and clustered `trips_history`: **20 MiB**, 242 slot-ms; same answer (station 191, 11,527 rides). The
  Iceberg table is clustered but not partitioned, and BigQuery read about a full column scan of two columns.

Measured, (b) Lakehouse runtime catalog, Spark and BigQuery (settles spike open item 3):
- API `biglake.googleapis.com` enabled for the lab and disabled at the end; `dataproc.googleapis.com` was already
  enabled (other work) and left on.
- gcloud 560's `gcloud beta biglake iceberg catalogs create` has no primary-location flag; the REST call does:
  `POST https://biglake.googleapis.com/iceberg/v1/restcatalog/extensions/projects/PROJECT/catalogs?iceberg-catalog-id=nl_ch10_lake&primary_location=EU`
  with body `{"catalog-type": "CATALOG_TYPE_BIGLAKE", "credential-mode": "CREDENTIAL_MODE_END_USER",
  "default-location": "gs://<lake-bucket>/warehouse"}`. Created in about 1 s. Read back: `storage-regions
  ["europe-west4"]`, `replicas [{"region": "EU"}]`, `restricted-locations` = the default location. The Iceberg REST
  `GET /v1/config?warehouse=bl://projects/PROJECT/catalogs/nl_ch10_lake` returns `prefix
  projects/<number>/catalogs/nl_ch10_lake` and format-version 2 by default.
- The catalog is **not listed** on the europe-west4 regional endpoint (`biglake.europe-west4.rep.googleapis.com`
  returned an empty list) and `biglake.eu.rep.googleapis.com` does not resolve.
- Network for Spark: network `nl-ch10-net`, subnet 10.10.0.0/24 in europe-west4 with Private Google Access, firewall
  for internal traffic only; no public IPs, so the Iceberg jars come from Maven Central through the bucket
  (`iceberg-spark-runtime-3.5_2.13-1.10.0.jar` 45.0 MiB, `iceberg-gcp-bundle-1.10.0.jar` 58.5 MiB; runtime 2.3 is
  Spark 3.5 with Scala 2.13).
- Service account `nl-ch10-spark`: project roles `dataproc.worker`, `biglake.editor`,
  `serviceusage.serviceUsageConsumer` (for the `x-goog-user-project` header); `storage.objectAdmin` on the lake bucket
  only. Creating it and its grants was allowed. The bucket grant failed once with `Service account ... does not
  exist.` (propagation; retried after 10 s).
- Batch properties (manual configuration, catalog named `lake`): `spark.sql.catalog.lake =
  org.apache.iceberg.spark.SparkCatalog`, `.type = rest`, `.uri = https://biglake.googleapis.com/iceberg/v1/restcatalog`,
  `.warehouse = bl://projects/PROJECT/catalogs/nl_ch10_lake`, `.header.x-goog-user-project = PROJECT`,
  `.rest.auth.type = org.apache.iceberg.gcp.auth.GoogleAuthManager`, `.io-impl = org.apache.iceberg.gcp.gcs.GCSFileIO`,
  `.rest-metrics-reporting-enabled = false`, `spark.sql.extensions =
  org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions`; smallest batch: driver 4 cores, 2 executors of 4
  cores, `maxExecutors` 2; runtime `2.3`; staging bucket = the lake bucket (so no Google-made staging bucket).
- **The batch**: PENDING 84 s, RUNNING 52 s, SUCCEEDED 136 s after submit (Spark 3.5.3). It created namespace
  `fleet` and table `fleet.telemetry` (`PARTITIONED BY (days(ts))`, format-version 2, zstd), appended 36,000 rows
  (15.4 s) and 36,000 more (7.8 s): two snapshots, two Parquet files of about 468 KB each under
  `warehouse/fleet/telemetry/<id>/data/ts_day=2026-12-17/`, plus metadata JSON and Avro manifests. Usage (known about
  60 s after the batch ended): **0.198 DCU-hours, 20 GB-hours of shuffle storage, about USD 0.014**.
- **BigQuery reads it from an `EU` job**: `SELECT ... FROM your-project-id.nl_ch10_lake.fleet.telemetry` (project.catalog.
  namespace.table): 72,000 rows, the same figures Spark printed (ebike and scooter 36,000 each, 14.0 km/h, lowest
  battery 13% and 11%), 10 MiB billed (2.3 MB processed), 0.6 s. A **JOIN with the native `EU` table
  `northlight.vehicles`** worked (20 MiB billed): 3,616 e-bike and 4,983 scooter readings under 30% battery.
- Refused, exact: BigQuery `INSERT` into the catalog table: `DML statements are only supported over tables that have
  data stored in BigQuery. Unsupported table: your-project-id:nl_ch10_lake.fleet.telemetry` (the outline's "and back
  (BigQuery write Preview)" did not work here; the Preview may need enrolment or a different table type). The same
  `SELECT` from a **europe-west4** job: `Not found: Dataset your-project-id:nl_ch10_lake.fleet was not found in
  location europe-west4`: with primary location `EU`, the catalog is visible to `EU` queries only.
- Teardown order that worked: delete the batch record; drop the table through the Iceberg REST API (`DELETE
  /v1/{prefix}/namespaces/fleet/tables/telemetry?purgeRequested=true`, HTTP 200) and the namespace (200); delete the
  catalog (`DELETE .../extensions/projects/PROJECT/catalogs/nl_ch10_lake`); then the bucket (27 objects), grants,
  service account, firewall, subnet, network, dataset, the Iceberg files in the raw bucket (411 objects with the
  orphans), the bucket grant and the connection.
- Whole recorded run: 15 labelled query jobs, 5.86 GiB billed.

Surprises:
- Spike open item 3 is **settled**: a Lakehouse runtime catalog with primary location `EU` over a europe-west4 bucket,
  written by Spark through the Iceberg REST endpoint, is read by BigQuery from `EU` and joins `EU` tables.
- A BigQuery managed Iceberg table writes in seconds but is read like an external table: about 60 times the bytes
  of the native table for the same answer.

## Chapter 11: tables, types and nested data

What ran (`labs/ch11/run.sh`, recorded 2026-12-18, ended 02:29 UTC): a scratch dataset with a default table expiry;
Northlight's docks as one table using GEOGRAPHY, RANGE, STRUCT and JSON (`docks.sql`, read back by
`types_tour.sql`); a view; primary and foreign keys that are not enforced; 286,920 generated GPS points flat and
nested; docks as points and zones as polygons (`zones_geo.sql`).

Measured:
- Dataset options read back: location `EU`, storage billing `PHYSICAL`, default table expiry 24 h, labels.
- `docks` (800 rows: the London stations, 797 still in service): `dock_id INTEGER REQUIRED`, `location GEOGRAPHY`,
  `in_service RANGE<DATE>` (installed to removed, open end while in service), `capacity RECORD<docks, bikes, empty>`,
  `source_extra JSON`, primary key `['dock_id']`. Every dock falls inside exactly one zone (0 outside).
- Reading the types back (`types_tour.sql`): `capacity.docks`, `JSON_VALUE(source_extra, '$.locked')` gives the
  STRING `'false'`, `BOOL(source_extra.temporary)` gives `False`, `RANGE_END` is NULL for a dock in service,
  `RANGE_CONTAINS(in_service, DATE '2022-06-15')` TRUE; dock 191 is `POINT(-0.153520935 51.50311799)`.
- `0.1 + 0.2 = 0.3` is FALSE in FLOAT64 and TRUE in NUMERIC; `INTERVAL 1420 SECOND` comes back as 23 min 40 s;
  `JSON '{"gears": 7}'.gears` has `TYPEOF` JSON (convert it before arithmetic).
- **A primary key that is not enforced lets a duplicate in:** an INSERT of a second dock 14 succeeded (801 rows, 800
  ids), and a join of June 2022 trips to docks then counted dock 14's 5,646 trips twice (1,240,549 instead of
  1,234,903).
- **A foreign key that is not enforced changes answers:** June 2022 has 1,268,701 trips, of which 33,798 start at a
  station id that is not in `docks`. The inner join `trips JOIN docks` using only trip columns returned 1,234,903
  trips and 12,167 bikes without a foreign key, and **1,268,701 trips and 12,168 bikes after `ALTER TABLE ... ADD
  CONSTRAINT ... FOREIGN KEY ... NOT ENFORCED`**: the optimiser trusted the key and dropped the join, so the trips
  with no dock came back. Bytes (19.4 MiB processed) and stage count (1) were the same before and after; slot-ms
  medians 587 and 499. `INFORMATION_SCHEMA.TABLE_CONSTRAINTS` lists both with `enforced = NO`.
- **Flat against nested GPS points** (797 generated e-bikes and scooters, two 30-minute rides each, a point every
  10 s): `positions_flat` 286,920 rows, 18.8 MiB logical; `rides_nested` 1,594 rows (one per ride, `points` an ARRAY
  of 180 STRUCTs), **11.0 MiB logical**. Ride length (`ST_MAKELINE`, `ST_LENGTH`) and lowest battery, three runs
  each: flat processed 12.3 MiB, billed 13 MiB, slot-ms median 3,914, 3 stages; nested processed 8.8 MiB, billed
  10 MiB, slot-ms median 2,348, 1 stage. Same answer (longest ride 7.43 km). In a trial run the two answers differed
  only in the order of a tie (two rides of 7.32 km): the queries now break ties by `ride_id`.
- Docks as points, zones as polygons (`zones_geo.sql`, `ST_CONTAINS`, `ST_AREA`) with June 2022 rides: the busiest
  zone z-08 Ivybridge, 4.1 km2, 27 docks, 70,193 rides; billed 30 MiB (three tables referenced, 10 MiB each at
  least). Docks within 400 m of dock 191 (`ST_DWITHIN`, `ST_DISTANCE`): five, the nearest 133 m.
- Whole lab: 31 query jobs billed 447 MiB, one load job billed 0.

Exact errors: none in the recorded run.

## Chapter 12: modelling Northlight

What ran (`labs/ch12/run.sh`, recorded 2026-12-18, ended 02:27 UTC): the 2022 trips of the real history modelled as
a star (`dims.sql`, `fact_trips.sql`), one big table (`obt.sql`) and a nested model (`nested.sql`, one row per start
zone and day with its trips inside); the same question on each (`q_star.sql`, `q_obt.sql`, `q_nested.sql`), three
runs, cache off; trip length (`q_distance.sql`); a type 2 dimension for docks (`scd2.sql`, `q_scd2.sql`); fares valid
for a date range (`fares.sql`, `q_fares.sql`).

**Found in the data: the history changes its station keys on 12 September 2022.** Month by month, trips whose
`start_station_id` is not in `northlight.stations`: August 2022 34,288 of 1,249,038 (ids 1 to 850); September
311,213 of 609,978 (ids up to 3,000,061); October to December 2022 and January 2023 **all of them** (ids 959 to
3,000,061). The first trip with a new-style id starts 2022-09-12 05:02 UTC. The station **names** stayed: in October
2022, 815,687 of 835,240 trips (97.7%) match a station by name. The lab builds a key map (`key_map.sql`): of the
source ids seen in 2022, 1,566 match by name, 9 by old id only, 32 not at all; after the map 148,622 of 11,027,519
trips in 2022 still have no dock or zone. Any chapter that joins history after 2022-09-11 to stations or zones needs
this map (or loses those trips silently with an inner join).

Measured:
- Build (bytes billed): dimensions 30 MiB (a three-statement script, 10 MiB minimum each), key map 864 MiB, fact
  503 MiB, one big table 669 MiB, nested 1.07 GiB (it reads the one big table).
- Sizes: `fact_trips` 11,027,519 rows, 9 columns, 752.5 MiB logical; `trips_obt` the same rows, 18 columns,
  **1.86 GiB**; `zone_days_nested` 10,642 rows, 6 columns, 724.7 MiB; dimensions 800, 30 and 365 rows.
- **Trips per start zone per hour, December 2022**, three runs each, cache off:

  | Model | Processed | Billed | Slot-ms (median) | Query text |
  |---|---|---|---|---|
  | star (fact plus two dimensions) | 9.6 MiB | 30 MiB | 287 | 8 lines, 2 joins |
  | one big table | 11.1 MiB | 12 MiB | 219 | 6 lines, 0 joins |
  | nested | 3.2 MiB | 10 MiB | 183 | 6 lines, 0 joins |

  Same answer from all three: Westerley at 17:00, 2,852 trips. All three ran in one stage, about 0.2 s. The star
  bills the most here only because each of its three tables is billed at least 10 MiB.
- Trip length on weekday mornings 7 to 9, December 2022 (`ST_DISTANCE` between the docks' points, stored in the one
  big table): busiest start zone Quarry Hill, 4,194 trips, median 1,939 m, 13.7 minutes on average.
- Type 2 dimension (invented changes on 2022-07-01: dock 14 grows from 45 to 60 docking points, dock 191 moves about
  150 m east): one MERGE closed the old rows (`valid_to` 2022-06-30, `is_current` FALSE), one INSERT added the new
  ones. Joined on `start_day BETWEEN valid_from AND valid_to`: dock 14 had 5,646 trips in June on 45 points (4.2 a
  point a day) and 5,165 in July on 60 points (2.9). The four-statement script billed 60 MiB.
- Fares in a `RANGE<DATE>` (invented: 165 pence a 30 minutes until 31 August 2022, then 175) joined with
  `RANGE_CONTAINS(r.valid, f.start_day)`: August 1,249,038 trips at 165, September 609,978 at 175.
- Whole lab: 23 query jobs billed 3.52 GiB, 0.26 slot-hours.

Exact errors: none in the recorded run. A first trial without the key map reported 2,393,274 trips of 2022 with no
zone and an empty answer for the December distance query.

## Chapter 13: partitioning and clustering

What ran (`labs/ch13/run.sh`, recorded 2026-12-18, ended 02:36 UTC): 2021 from the real history (10,821,289
trips, ids still the old numbering) with each trip's start zone, as `trips_plain`, `trips_by_day` (`PARTITION BY
DATE(start_date)`) and `trips_by_day_zone` (plus `CLUSTER BY start_zone_id, start_station_id`); pruning measured
three runs each, cache off; filters written four ways; `require_partition_filter`; ingestion-time, integer-range and
monthly partitions; the limits; one dock over the year on every layout.

Measured:
- Each CTAS billed 578 MiB; all three tables 639.8 MiB logical. A first trial joined every trip to its zone with
  `ST_CONTAINS` and used **4,648,612 slot-ms (1.3 slot-hours) for one CTAS**; working out the 800 docks' zones once
  (`dock_zone.sql`) and joining on the id brought it to 121,343 slot-ms. Same bytes, same bill on demand.
- `trips_by_day_zone`: 365 partitions of 6,195 to 56,194 rows, **1.8 MiB on average**; `northlight.trips_history`
  has 2,916 daily partitions.
- **One zone, one week (`q_zone_week.sql`):** `trips_plain` processed 227.0 MiB (billed 228 MiB, slot-ms median
  1,810); `trips_by_day` 6.7 MiB (billed the 10 MiB minimum, 94); `trips_by_day_zone` 6.4 MiB (10 MiB, 96). Dry
  run estimates: 227.0, 6.7 and 6.7 MiB: the dry run counts partition pruning but not clustering. Same answer
  (busiest hour 18:00, 1,487 trips).
- The same week written four ways on `trips_by_day_zone` (TIMESTAMP range, `DATE(start_date) BETWEEN`,
  `FORMAT_TIMESTAMP('%F', start_date) BETWEEN`, a bound from a scalar subquery): **all four pruned**, 4.1 MiB
  processed, dry run 4.3 MiB, answer 13,056. A function on the partitioning column did not stop pruning here.
- `require_partition_filter = TRUE`: no filter on `start_date` is refused (below); `start_date >= TIMESTAMP
  '2021-12-01'` ran (9.2 MiB); **`start_date IS NOT NULL` was accepted** and read 142 MiB: the option checks that a
  filter names the column, not that it prunes much.
- Ingestion-time table (`PARTITION BY _PARTITIONDATE`): an INSERT with a column list lands in today's partition
  (2026-12-18, 2 rows); naming `_PARTITIONTIME` in the INSERT put a row in 2026-12-01.
- Integer range, `RANGE_BUCKET(start_station_id, GENERATE_ARRAY(0, 1000, 50))`: 17 partitions (663,261 to 818,704
  rows each in the first six).
- **One dock (191) over the whole year (`q_one_dock_year.sql`):** `trips_plain` 165.1 MiB (slot-ms 794);
  `trips_by_day` 165.1 MiB (10,122); `trips_by_day_zone` 165.0 MiB (10,548); `trips_by_month` (monthly partitions,
  same clustering) 164.5 MiB (360); **`trips_by_dock_range` 12.5 MiB (55)**. Clustering saved almost nothing: daily
  partitions of 1.8 MiB are too small for the clustered blocks to be skipped, and 365 small partitions cost about
  13 times the slot time of no layout. With the first clustering column in the filter too (`start_zone_id =
  'z-12'`): daily 222.6 MiB (more, the extra column is read and nothing is skipped), monthly **111.1 MiB**.
- The other way round, one zone and one week: monthly 8.8 MiB (slot-ms 34); dock range 227.0 MiB (1,733): a table
  partitioned by dock cannot prune on dates.
- A small table clustered by dock (296,403 rows, 17.5 MiB): one dock processed 2.3 MiB, billed 10 MiB.
- Clustering added to `trips_by_day` afterwards through `tables.update` (`clustering_fields`): accepted.
- Whole lab (recorded run): 66 query jobs billed 8.23 GiB, 0.29 slot-hours.

Exact errors:
- No partition filter: `Cannot query over table 'your-project-id.nl_scratch_ch13.trips_by_day_zone' without a
  filter over column(s) 'start_date' that can be used for partition elimination`.
- INSERT without a column list into an ingestion-time table: `Omitting INSERT target column list is unsupported for
  ingestion-time partitioned table ...`.
- Hourly partitions for a year: `Too many partitions produced by query, allowed 4000, query produces at least 8759
  partitions`.
- 20,000 integer buckets: `The number of possible partitions for range partitioning is 20000, exceeding the limit of
  10000.`
- (Trial) a `{layout}` placeholder inside a SQL comment was filled with a two-line layout and broke the statement:
  `Syntax error: Unexpected keyword CLUSTER at [3:1]`. Placeholders stay out of comments.

## Chapter 14: modern GoogleSQL

What ran (`labs/ch14/run.sh`, recorded 2026-12-18, ended 02:47 UTC, after one trial run): the five busiest docks of
June 2022 in classic SQL (`classic.sql`) and pipe syntax (`pipe.sql`); reusing a column alias; a bike's previous trip
with `LAG` (`bike_moves.sql`) and `QUALIFY` (`last_trip_qualify.sql`); a SQL UDF, a table-valued function, a
JavaScript UDF, a Python UDF, a procedure with `MERGE` (`routines.sql`) called from a script with a loop and an
exception handler (`script.sql`); multi-statement transactions.

Measured:
- **Classic and pipe give the same answer and the same cost:** both processed 29.0 MiB, billed 30 MiB, one stage,
  slot-ms medians 478 and 377 (three runs). Dock 191 (z-12) was busiest: 11,527 trips, 38.6 minutes on average.
- **Reusing an alias in the same SELECT list is refused** in classic SQL (below). In pipe syntax `|> EXTEND duration /
  60 AS minutes |> EXTEND ROUND(minutes * 2, 1) AS doubled` works: each step can use the columns the step before
  made.
- `LAG` over each bike's June 2022 trips: 1,256,533 trips had a previous trip; **47,976 (3.8%) started at a
  different dock from where the bike last ended** (moved by a van, a repair or a gap in the data); median idle time
  between rides 74 minutes. Billed 49 MiB in the trial run (the recorded run hit the result cache: billed 0).
- `QUALIFY ROW_NUMBER() OVER (PARTITION BY bike_id ORDER BY end_date DESC) = 1` gives each bike's last trip without
  a subquery (39 MiB in the trial run). Trips that start in June can end in July: the last ended 2022-07-05 18:33.
- SQL UDF `fare_pence` (invented fare): 1,700 s gives 165, 1,900 s gives 330, a member 0. Table function
  `trips_from_dock(191, '2022-06-01', '2022-06-30')`: 11,527 trips, 5,699 bikes, billed 28 MiB.
- **JavaScript and Python UDFs** gave the same headings on three trips (91, 288, 236). The Python UDF's `CREATE
  FUNCTION` took **124.4 s** the first time (trial run) and 2.4 s in the recorded run; the query that called both
  UDFs on three rows took 21.4 s (trial) and 14.9 s (recorded), billed 20 MiB. Python UDFs ran in `EU` with
  `runtime_version = 'python-3.11'` and no connection. The Python UDF's own compute charge was not read from billing.
- The script (a `WHILE` loop over 7 days calling the `MERGE` procedure, then a deliberate `ERROR()` caught by
  `EXCEPTION WHEN ERROR`): 10 child jobs (MERGE and SELECT), billed 140 MiB (each child at least 10 MiB), about 16 s.
  First run changed 5,508 rows; **the second run changed 0** (the MERGE only updates rows whose count differs). The
  handler read `@@error.message`: `Query error: a deliberate failure inside the script at [11:3]`.
- Transactions on the daily counts: transaction 1 (DELETE of 20 rows with fewer than 10 trips, UPDATE, COMMIT)
  left 2022-06-01 with 768 rows and 37,647 trips (was 788 and 37,780); transaction 2 (DELETE of 2022-06-02, then an
  error, `ROLLBACK TRANSACTION` in the handler) left 2022-06-02 untouched at 788 rows and 44,864 trips. A TEMP table
  inside a transaction is accepted; `CREATE TABLE` is refused (below).
- Whole lab: 25 query jobs billed 568 MiB (recorded run; 666 MiB in the trial).

Exact errors:
- Alias reuse: `Unrecognized name: minutes at [1:34]`.
- DDL in a transaction: `Query error: DDL statements are not supported in a transaction, except for those creating
  or droping temporary tables or temporary functions. at [2:7]` (the spelling "droping" is BigQuery's).

## Chapter 15: reading a query plan

What ran (`labs/ch15/run.sh`, recorded 2026-12-18, ended 02:49 UTC, after trial runs; creates nothing): the busiest
routes of 2021 (`busiest_pairs.sql`) read stage by stage from `job.query_plan`, then one change
(`busiest_pairs_v2.sql`); skew made on purpose (`skew.sql`); self-joins (`explode_count.sql`, `explode.sql`,
`explode_fixed.sql`); a window with no `PARTITION BY` (`global_order.sql`); what jobs report about optimisations;
short queries with `JOB_CREATION_OPTIONAL`.

Measured:
- `busiest_pairs.sql` (trips 2021 joined twice to stations): processed 330.3 MiB, 40,197 slot-ms, 0.4 s, 7 stages.
  The plan: two `Input` stages read the 800 stations, two `Build` stages make the join tables, **`S05: Join+` reads
  10,824,409 records, writes 7,248,000, uses 34,885 of 39,453 slot-ms and shuffles 615.4 MiB**, `S06: Sort+` and
  `S07: Output` finish. Busiest route: Aquatic Centre to Podium, Queen Elizabeth Olympic Park, 4,249 trips.
- **One change** (aggregate on the two dock ids first, then join the names of the three routes left): same answer,
  same 330.3 MiB, slot-ms median **23,394 against 38,868** (three runs each), shuffle 314.4 MiB against 615.6 MiB,
  8 stages against 7. Bytes billed did not change; slot time fell by 40%: on demand the bill is the same, on
  editions it is not.
- **Skew** (`ROW_NUMBER()` over June to August 2021): partitioned by dock, longest partition 32,571 rows, 2,849
  slot-ms, 0.9 s, 1 stage; with docks 1 to 300 forced into one partition, longest partition 1,425,524 rows, 10,456
  slot-ms, 1.8 s, 3 stages, and the `Sort+` stage's **compute max 1,181 ms against an average of 25 ms (47 times)**.
  No spill at this size.
- **Self-joins** on the dock alone, 1 to 7 June 2022 (131,236,921 pairs from 264,623 trips): when only `COUNT(*)` is
  asked, BigQuery did not build the pairs (156 slot-ms, one stage); asking for each pair's gap built them (3,337
  slot-ms, compute max 2,184 ms); counting per dock first gave the same two numbers in 71 slot-ms. All billed the
  10 MiB minimum: **a join that explodes costs slots, not bytes**.
- **A window with no `PARTITION BY`** over 2022 (11,027,519 rows): 9 stages, 51,054 slot-ms, 3.6 s; the
  `Repartition` stage ran on **1 parallel input** with compute max 4,558 ms. The same rows numbered per dock: 3
  stages, 25,305 slot-ms, 0.3 s.
- History-based optimisations: three runs of the same query each reported only `queryInfo.optimizationDetails =
  {'optimizations': [{'enhanced_vectorization': 'applied'}]}` (also in `INFORMATION_SCHEMA.JOBS_BY_USER.query_info`);
  no history-based optimisation was reported in this project in three runs. Whether the project has them turned on was not checked.
  Live check 2026-12-18 04:51 UTC (`labs/ch15/verify_live.sh`): ten more runs, cache off, each billed 331.0 MiB and
  each reported only `enhanced_vectorization`; still no history-based entry after 13 runs of the same text.
- Short queries: with `Client(default_job_creation_mode="JOB_CREATION_OPTIONAL")`, `query_and_wait` returned the
  answer with `job_id` None and a `query_id`; round trip from the laptop median 0.14 s against 0.30 s with a job.
  Corrected 2026-12-18 after a live check: such queries **do** appear in `INFORMATION_SCHEMA.JOBS_BY_USER`, with the
  query id as `job_id`, `job_creation_reason.code` NULL, the lab's label and 10 MiB billed each. The recorded run's
  last step had printed a fixed note saying the opposite; re-reading JOBS_BY_USER for that run (02:48:36 to 02:49:26
  UTC) showed that 3 of its 24 labelled jobs were these queries. `jobs()` now prints that count, and run.out.txt
  carries the measured 3 in place of the old note.
- Whole lab: 24 query jobs billed 3.77 GiB, 0.12 slot-hours (the three queries run without a job included).

Exact errors: none.

## Chapter 16: pre-computed and accelerated

What ran (`labs/ch16/run.sh`, recorded 2026-12-18, ended 03:42 UTC, after trial runs): a week of synthetic dock
readings every 5 minutes (797 docks, 1,606,752 rows, 79.7 MiB) in `nl_scratch_ch16.dock_status`, partitioned by day
and clustered by dock; an incremental materialized view of hourly availability (`dock_hourly_mv.sql`) asked through
the base table (`q_hourly.sql`) and directly (`q_hourly_mv.sql`); new rows, a manual refresh, `max_staleness`, a
definition that cannot be incremental; a search index over 2 million app log lines (`app_logs.sql`); BI Engine, 1 GiB
in `EU` for about 5 minutes with preferred tables; the result cache.

Measured:
- **The view:** `CREATE MATERIALIZED VIEW` returned in 0.2 s and the first automatic refresh was seen after 16 s:
  133,896 rows, 6.1 MiB, from 1,606,752 readings.
- **Smart tuning did not happen here.** `q_hourly.sql` on the base table processed 32.5 MiB (billed 33 MiB) in each of
  three runs, and the job statistics carried no `materializedViewStatistics` at all ("no materialized view
  considered"). The same with `FOR SYSTEM_TIME AS OF CURRENT_TIMESTAMP()`, and, in a trial run, a query with exactly
  the view's grouping (36.8 MiB): no rewrite either. The same question asked of the view itself processed 5.1 MiB
  (billed the 10 MiB minimum), reported `dock_hourly: chosen=True` and gave the same answer (hour 15, 10.73 bikes on
  average, 63 empty readings at the five central docks). The book should show the direct query as the dependable
  saving and smart tuning as something to check in the job statistics, not assume.
- **New rows and refresh:** after one more day (229,536 readings) the base-table query read 37.8 MiB and gave the same
  answer as before. `CALL BQ.REFRESH_MATERIALIZED_VIEW` processed 5,508,864 bytes, **billed 20 MiB**, 14,405 slot-ms,
  2.9 s.
- **`max_staleness = INTERVAL 4 HOUR`:** after one more hour of readings (9,564), counting through the view gave
  1,836,288 before and after, while the base table held 1,845,852: the view answered from its last refresh (2.3 MiB
  processed).
- **A window function in an incremental view is refused:**
  `Incremental materialized views do not support analytic functions or WITH OFFSET.`
  The same definition was accepted with `allow_non_incremental_definition = TRUE` and `max_staleness`.
- **Search index:** `app_logs` (2,000,000 rows, 153.1 MiB, made in SQL; `GENERATE_ARRAY(1, 2000000)` alone was refused
  for producing too many elements, so two arrays are crossed). `CREATE SEARCH INDEX ... (ALL COLUMNS)` returned in
  0.1 s; **after 310 s the index was `TEMPORARILY DISABLED`, coverage 0%, all 2,000,000 rows unindexed, size 0**, and
  every query reported `indexUsageMode UNUSED` with reason **`BASE_TABLE_TOO_SMALL`**. A rider id with a hyphen as a
  bare search token is refused: `Search query parser error: error at position 1: token recognition error at: '-'`;
  in backticks it works. `SEARCH` over the whole row read 153.1 MiB, `SEARCH(rider_id, ...)` and `rider_id = ...`
  read 19.1 MiB, `LIKE` on the message 83.5 MiB; all found 167 rows (the `LIKE` one row). The index is for tables far
  larger than this one; at Northlight's size a column filter does the same job.
- **BI Engine** (`biReservation` PATCH in `EU`, 1 GiB, preferred tables only, so no other query in the project is
  affected): with only `dock_status` preferred, no run was accelerated in 2 minutes; some jobs reported
  `BI_ENGINE_DISABLED`, **`TABLE_EXCLUDED: Tables were not part of preferred_tables list:
  <project>.nl_scratch_ch16.dock_hourly`**, so BI Engine looked at the materialized view even though the job showed no
  view statistics. With `dock_hourly` added to the preferred tables, runs were accelerated about 60 to 100 s later:
  **`biEngineMode FULL`, `accelerationMode FULL_INPUT`, billed 0** (processed still shown as 49.3 MiB). Acceleration
  was not steady: in the recorded run 2 of the last 4 runs were accelerated, in a trial run 5 of the last 6; the
  others had no BI Engine statistics and billed 50 MiB. Set back to 0 after 5.2 minutes (about USD 0.0043 at USD
  0.0499 per GiB-hour).
- **Result cache:** the same text again was a cache hit (billed 0, 0 slot-ms); adding `CURRENT_TIMESTAMP()` was not
  cached; after an `INSERT` into the table the same text was not cached (billed 10 MiB). The `CURRENT_TIMESTAMP()` run
  billed 0 in the recorded run, seconds after BI Engine was set to 0, and 10 MiB in a run where BI Engine had never
  been on.
- This run: 3 load jobs (free) and 67 query jobs, **1.50 GiB billed**, 0.01 slot-hours. All ch16 runs together: 4.94
  GiB billed (free tier) and BI Engine for about 14 minutes in all (0.8, 3.1, 5.2 and 5.2), about USD 0.012.

## Chapter 17: editions, slots and reservations

What ran (`labs/ch17/run.sh`, recorded 2026-12-18 01:41 to 01:51 UTC after three trial runs): three heavy queries
on the real history (`labs/ch17/workload/`: per-bike idle gaps with `LAG`, busiest station pairs per year with
`QUALIFY`, a 28-day rolling average per station) run on demand, then again in an Enterprise reservation in `EU`
(baseline 0, autoscale max 50, `ignoreIdleSlots` false) assigned to the project for `QUERY`; then the assignment and
the reservation are deleted and BigQuery's own record of the reservation read back. All by the reservations REST API
(`bigqueryreservation.googleapis.com/v1`), cache off, labels `model=ondemand|enterprise|probe`.

Measured (recorded run):
- On demand, the same 6.21 GiB billed both ways: q1 1.87 GiB, 605,655 slot-ms, **1.9 s**; q2 3.10 GiB, 1,284,416
  slot-ms, **5.4 s**; q3 1.24 GiB, 294,668 slot-ms, **0.6 s**. Peak **1,180 slots in one second**
  (`JOBS_TIMELINE_BY_USER`). USD 0.038 at USD 6.25/TiB, or 0 inside the free 1 TiB.
- In the reservation: q1 417,062 slot-ms, **7.6 s**; q2 1,689,469 slot-ms, **33.5 s**; q3 146,354 slot-ms, **3.2 s**;
  average slots 45 to 55, **peak 50**. Same answers. The workload took 47 s of wall time against 8 s on demand.
  Slot-ms used: 2,252,885 (0.626 slot-hours, USD 0.041 if only the used slots were billed).
- **Billed slots, from `RESERVATIONS_TIMELINE` (`UNNEST(per_second_details)`, `autoscale_current_slots`)**: 4 minute
  rows, 50 slots from the first query until about a minute after the last; **6,550 autoscaled slot-seconds = 1.819
  slot-hours = USD 0.120, 2.9 times the slot time the queries used**. The previous run measured 6,650 slot-seconds
  (USD 0.122, 2.25 times). The view had the rows about 1 minute after the reservation was deleted; the column
  `autoscale.max_slots` is NULL in the minute rows while slots are held and 50 in the idle row.
- **The reservations API never reports `autoscale.currentSlots`** for a baseline-0 reservation: 53 reads every 2 s,
  during and 70 s after the workload, each returned only `{'maxSlots': '50'}`. Watch the autoscaler in
  `RESERVATIONS_TIMELINE`, not the API.
- **An assignment takes over a minute to apply, and not all at once.** Assignment `ACTIVE` 2.7 s after the reservation
  request; probe queries (every 15 s) ran on demand until **66 s** (67 s and 81 s in other runs); the probe after
  that, at 71 s, ran **on demand again**; three probes in a row ran in the reservation by 88 s. In the run before the
  recorded one, the first heavy query, started right after the first probe that used the reservation, **ran on
  demand** (1,068,947 slot-ms, 609 average slots) while the next two ran in the reservation. The lab now waits for
  three probes in a row and repeats a workload query that ran on demand (leaving it out of the comparison).
- **Deleting the reservation refuses queries for a while**: 1 s after the assignment and reservation were deleted
  a query failed with `Cannot run query: project does not have the reservation in the data region or no slots are
  configured`; it ran on demand again at **+22 s** (73 s in the previous run). Anything else running in the project
  in that window fails: delete assignments when nothing is running, or move the project to another reservation
  first.
- Whole recorded run: 29 labelled query jobs, 12.53 GiB billed or counted, 1.24 slot-hours.

Failed in the trial runs, exact:
- `PARTITION BY expression references column start_date which is neither grouped nor aggregated at [6:60]`: a
  window function over a `GROUP BY` must partition by grouped columns; q2 now groups in a CTE and filters with
  `QUALIFY`.
- `TypeError` in the lab's own state file helper after step 5 of the run before the recorded one (fixed); the trap
  still deleted the assignment and the reservation.

Surprises:
- With baseline 0 and max 50, a short burst bills a full minute or more of 50 slots: at this size the reservation
  cost about 3 times the slot time used, and the same queries ran 4 to 6 times slower than on demand (where the
  project got up to 1,180 slots for free inside the 1 TiB tier).

## Chapter 22: Apache Beam and Dataflow

What ran (`labs/ch22/run.sh`, recorded 2026-12-18 01:05 to 01:35 UTC after four trial runs): a Python Beam
streaming pipeline on Dataflow (europe-west4) reads dock status from a Pub/Sub subscription, adds each dock's zone
(a side lookup of 797 docks in 30 zones), writes every reading to BigQuery (`EU`) through the Storage Write API and,
in 1-minute fixed windows, writes per-zone counts to a second table. The laptop publishes every dock every 5 s for
20 minutes; then the job is drained, the cost read from the job metrics, and everything deleted and listed.

Setup that worked:
- Beam **2.78.0** (`requirements-beam.txt`, its own venv `.venv-beam`; the labs' venv is not touched). The Storage
  Write API sink in the Python SDK is a cross-language transform: submitting the job starts a Java expansion service
  on your machine, so a JDK is needed (Java 21 here, `BQP_JAVA_HOME` in `.env`). Submitting took **106 s** (download
  of the expansion service jar the first time, staging of the SDK).
- Worker: one `e2-standard-2`, autoscaling off (`autoscaling_algorithm=NONE`, `max_num_workers=1`), 30 GB disk,
  Streaming Engine on, **no public IP** (`use_public_ips=False`) on a lab subnet `nl-ch22-subnet` 10.22.0.0/24 with
  Private Google Access, firewall `nl-ch22-allow-internal` (tcp 12345-12346 between workers only).
- Service account `nl-ch22-dataflow`: **one project role, `roles/dataflow.worker`**; `WRITER` on the lab dataset
  only; `pubsub.subscriber` + `pubsub.viewer` on the one subscription; `storage.objectAdmin` on the scratch bucket.
  Creating it and the grants was allowed. The project grant failed once right after creation (`Service account ...
  does not exist.`, propagation; retried).
- The job is built with the laptop's gcloud token (`google.auth.default` replaced by the labs' credentials), never
  Application Default Credentials. The workers use the service account.

Measured (recorded run, job `nl-ch22-dock-zones-1797555916`):
- PENDING to RUNNING in 13 s after submission was accepted; the first rows reached BigQuery about 3 minutes after
  publishing began (worker start-up), then kept pace: **freshness (now minus newest reading in BigQuery), sampled
  each minute: median 6 s, worst 16 s**.
- **191,280 messages published (160 a second), 191,280 rows in BigQuery, all distinct**, 30 zones, 0 without a zone.
  The sink ran `use_at_least_once=True` (the cheaper Write API default stream): no duplicates showed up in this run,
  but the chapter must say at-least-once may repeat a row.
- Pub/Sub publish time to the pipeline's ParDo: **median 1.7 s**, p90 70 s, p99 175 s (the tail is the backlog
  built up while the worker started). A full minute carried 9,564 rows (159 rows a second).
- Windows: **630 zone-minute rows over 21 windows**, all 191,280 readings counted; a window was written **11.5 s
  (median) to 165 s (p99) after it ended** (the watermark from Pub/Sub publish times).
- Drain: requested 01:30:55, `JOB_STATE_DRAINING` after 1 s, **`JOB_STATE_DRAINED` after 125 s**.
- Job metrics: the job lived 24 minutes; 0.734 vCPU-hours, 2.94 GB-hours of memory, 11.0 GB-hours of disk, **0.077
  Streaming Engine compute units** (`TotalSeCuUsage`), 0.093 GB of streaming data. At list prices: workers USD 0.069
  + Streaming Engine USD 0.007 = **USD 0.076 for the recorded job** (about USD 0.19 an hour for this one-worker
  stream). `TotalDcuUsage` was 0 (that metric is for Dataflow Prime).

Failed in the trial runs, exact (each fixed in the recorded code):
- Run 1: `timestamp_attribute` on `ReadFromPubSub` makes Dataflow create a second "watermark tracking" subscription:
  `Creating watermark tracking pubsub subscription projects/P/subscriptions/nl-ch22-dock-status-df__df_internal... to
  topic projects/P/topics/nl-ch22-dock-status failed with error: User not authorized to perform this action.` The
  worker account would need `pubsub.subscriptions.create` on the project (or the topic) for that. The lab keeps the
  least privilege and drops `timestamp_attribute`: the Pub/Sub publish time is the event time (the reading time is
  still a column). Good material for the chapter's event-time section.
- Run 2: `No module named 'dock_zones'` on the worker: the pipeline's own module is not on the worker. Fixed with
  `cloudpickle.register_pickle_by_value(dock_zones)` (the alternative is `--setup_file` or a custom container).
- Run 3: `'DatetimeWithNanoseconds' object has no attribute 'to_utc_datetime' [while running 'Add zone-ptransform-73']`:
  the Write API sink wants Beam `Timestamp` objects for `TIMESTAMP` fields, not Python datetimes. Fixed; tested on the
  DirectRunner first.
- Run 4: after about 15 minutes the laptop's publisher got `401 Request had invalid authentication credentials ...
  [reason: "ACCESS_TOKEN_TYPE_UNSUPPORTED"`: gcloud had handed back a cached token that expired soon, and the labs
  assumed 45 minutes. Fixed in `northlight/clients.py` (see "All labs").
- Each trial job was cancelled (REST `requestedState: JOB_STATE_CANCELLED`) and the trap's teardown ran and listed
  clean.

Surprises:
- The Storage Write API from Python Beam needs Java on the machine that submits the job.
- With least privilege, `timestamp_attribute` does not work: the chapter should explain the hidden subscription.

## Chapter 27: data quality, lineage and the catalog

What ran (`labs/ch27/run.sh`, recorded 2026-12-17 23:58 to 2026-12-18 00:04 UTC, after two broken trial runs): the
Knowledge Catalog service agent given read access to three tables; two data quality scans and one data profile
scan created in europe-west4 (the tables are in the `EU` multi-region; scans are regional, so a region inside it);
a three-step CTAS chain; the scans run and their results read; lineage read through the Data Lineage API; a
catalog search; then the scans, grants and scratch dataset deleted. APIs `dataplex` and `datalineage` were already
enabled in the project; nothing was enabled for the lab.

Measured:
- **The service agent did not exist.** The first grant failed: `IAM setPolicy failed for Table
  ...northlight_landing.dock_status: Service account SERVICE_ACCOUNT[gcp-sa-dataplex] does not exist.` A project
  that never ran a scan has no Knowledge Catalog service agent yet; the lab now calls Service Usage
  `generateServiceIdentity` for `dataplex.googleapis.com` first. Even then, the grant on the second table was
  refused once with the same message (propagation) and worked 10 s later. The grants are table-level `BigQuery
  Data Viewer` on `dock_status`, `trips_history` and `stations` (the last because a SQL rule joins to it).
- **Scan creation** took 11 to 13 s each (a long-running operation).
- **Scan 1, `northlight_landing.dock_status`** (row filter `ts >= TIMESTAMP '2026-12-01'`): job SUCCEEDED, 9,564
  rows, **overall failed, score 80**; COMPLETENESS 100, VALIDITY 75 (failed). Rules: `dock_id` not null, passed;
  `bikes_available` at least 0, passed; `status` in (`in_service`, `out_of_service`), passed; the SQL assertion "a
  dock cannot hold more bikes than it has stands" (a join of `${data()}` to `northlight.stations`), passed (no
  rows); **the rule that fails on purpose** ("every reading has at least one bike", a row condition with threshold
  1.0): **9,417 of 9,564 passed, pass ratio 0.9846, failed**. The result carries a `failingRowsQuery`; the lab ran it
  (10 MiB billed): for example dock 94 at 23:27:47 with 0 bikes, 0 e-bikes, 28 empty stands.
- **Scan 2, `northlight.trips_history`** (row filter June 2022): 1,268,701 rows, **passed, score 100** on all five
  rules (`rental_id` unique; `end_station_id` not null; `duration` at least 0; `end_date >= start_date`; `bike_id`
  not null at a 99% threshold). The real history is clean for that month on these rules.
- A scan job takes about **30 s of run time** (start to end) but about **2 minutes from the `run` call** (queueing
  before it starts); the lab polls every 20 s.
- **Profile scan of `northlight.stations`**: SUCCEEDED (5 s of run time, 22 s from the call), 800 rows, 13 fields:
  for example `docks_count` average 26.33, max 64, top values 24 (77 stations), 18 (58), 21 (55); `removal_date` null
  ratio 0.99625. A minimum of 0 is not in the API's JSON (zero values are left out), so `docks_count` shows no min.
- **CTAS chain** (June 2022, then trips per dock per day, then the ten busiest docks; one script): 118 MiB billed,
  6.0 s. Busiest: 191 Hyde Park Corner (11,527 trips), 303 Albert Gate (6,880), 307 Black Lion Gate (6,178).
- **Lineage** (Data Lineage API, location `eu`, `searchLinks` by fully qualified name `bigquery:PROJECT.dataset.table`):
  **first visible 216 s after the CTAS chain** in the trial run; the full chain upstream of `ch27_busiest_docks`:
  `ch27_station_day` and `northlight.stations` -> `ch27_busiest_docks`; `ch27_trips_2022_06` -> `ch27_station_day`;
  `northlight.trips_history` -> `ch27_trips_2022_06`. Downstream of `trips_history` the API also found the
  chapter 8 table `nl_scratch_ch08.trips_monthly`, deleted hours earlier: **lineage outlives the tables**. The
  process behind a link is named `Query`, origin `BIGQUERY`, with attributes `bigquery_job_id` and
  `bigquery_parent_job_id`, and one run COMPLETED. Note for the chapter: in the recorded run the links were already
  there (2 s), because the trial run had made tables with the same names; the run shown is the trial's (23:46 UTC).
- **Catalog search** (`searchEntries`, location `global`, query `dock_status`): 1 result, entry type
  `bigquery-table`, `bigquery:your-project-id.northlight_landing.dock_status`.
- Our own query jobs: 6, 256 MiB billed (free tier). The scans' work is not in our `JOBS` view: it is billed as
  Knowledge Catalog premium processing in DCU-hours.

Surprises and exact errors:
- **Dataplex API quota:** the second trial run polled long-running operations every 3 s and was stopped by `429
  Quota exceeded for quota metric 'API requests without their own specific quota config' and limit 'API requests
  without their own specific quota config per minute per user per region' of service 'dataplex.googleapis.com'`.
  The clean-up then failed on the same quota and left one scan and three grants behind (removed by the next run).
  The lab now backs off on 429 and polls every 10 to 20 s. Worth a "What can go wrong" box.
- `GET .../locations/europe-west4/operations` returned `500 INTERNAL` once; not needed by the lab.
- Price (Cloud Billing Catalog, 2026-12-17): Dataplex premium processing in europe-west4 USD 0.098 per DCU-hour
  (data quality and profile scans), standard processing USD 0.066. The API does not report the DCUs a scan used;
  see docs/spend.md for the estimate and the billing export.

## Chapter 31: generative AI and vector search in SQL

What ran (`labs/ch31/run.sh`, recorded 2026-12-17 23:58 to 2026-12-18 00:02 UTC): 300 rows of generated rider
feedback (`northlight_landing.feedback`, a fixed sample by `FARM_FINGERPRINT`); a Cloud resource connection
`nl-ch31-ai` in `EU` whose service account got `Vertex AI User` on the project and `Storage Object Viewer` on the raw
bucket (both removed at the end); six synthetic damage photos in the raw bucket; AI.GENERATE, a remote model with
ML.GENERATE_TEXT, AI.CLASSIFY, AI.IF with AI.SCORE, AI.AGG; a remote embedding model with ML.GENERATE_EMBEDDING,
AI.EMBED and VECTOR_SEARCH; a vector index; photos as ObjectRef values. Endpoint `gemini-3.5-flash-lite` (the
documented default for AI.GENERATE, named explicitly) and `text-embedding-005`. No API was enabled (aiplatform was
already on).

Measured:
- The sample: 300 rows, 228 distinct texts (the generator uses templates), 160 rated 1 or 2, 16,621 characters.
- **AI.GENERATE with `output_schema => 'topic STRING, sentiment STRING, vehicle_id INT64'`** on 300 rows: **all 300
  answered, 0 failed, 2.2 s** (22.3 slot-seconds), model version `gemini-3.5-flash-lite`; tokens from
  `full_response`: **prompt 44,559, output 9,382, thinking 0**. Topics: praise/positive 56, dock/negative 41,
  other/negative 31, brakes/negative 31, chain/negative 29, payment/positive 28, payment/negative 28, tyres/neutral
  22. **Vehicle id: 134 of the 134 texts that name a vehicle got the right id back.** Texts with no vehicle came
  back with `vehicle_id = 0`, not NULL (the schema allowed NULL): check before trusting a zero. Once the model
  answered a topic outside the list ("motor"): the output schema fixes the type, not the allowed values.
- **Remote model + ML.GENERATE_TEXT** (`CREATE MODEL ... REMOTE WITH CONNECTION ... OPTIONS (ENDPOINT =
  'gemini-3.5-flash-lite')`, temperature 0.2, 80 output tokens) on 5 low-rated rows: polite replies, 3.2 s. Two of
  the five replies **promised refunds** ("I have just initiated a refund") that nobody made: a reason to keep a
  person in the loop for anything sent to riders.
- **AI.CLASSIFY** into nine fixed topics: 300 rows in 2.0 s; agreed with AI.GENERATE on **258 of 300**. Biggest
  difference: AI.CLASSIFY put 25 rows in "battery or motor", AI.GENERATE 5 (it said "other" or "motor" for "scooter
  cut out"); "No bikes at Tower Wharf ... at 8 in the morning" was "other" for AI.CLASSIFY, "dock" for AI.GENERATE.
- **AI.IF as a WHERE filter, AI.SCORE in the SELECT** ("could make the vehicle unsafe"; urgency 1 to 10): **kept 134
  of 300**, from 5 comment templates; urgency 1.0 to 10.0; the five most urgent were all "Scooter ... cut out in the
  middle of the road" at 10.0. This was the slow step: **116 s, 1,917 slot-seconds**.
- **AI.AGG** per channel over the rows rated 1 or 2 (app 120, web 40): one three-bullet summary per channel in 1.2 s
  (brakes, chains and scooters cutting out; charged twice; full or empty docks).
- **Embeddings:** remote model `text-embedding-005` and ML.GENERATE_EMBEDDING (`RETRIEVAL_DOCUMENT`): 300 of 300
  rows, **768 dimensions**, 8.6 s. **VECTOR_SEARCH** with the question embedded by **AI.EMBED** (`RETRIEVAL_QUERY`),
  cosine, top 5: "the brakes do not work properly" found five "The brakes on bike ... felt weak going downhill"
  (distance 0.3126 to 0.3159); "I was charged twice" found five "The app charged me twice" (0.3042 to 0.3111). 10 MiB
  billed each.
- **Vector index on 300 rows: refused.** `CREATE VECTOR INDEX ... OPTIONS (index_type = 'IVF', distance_type =
  'COSINE')`: `BadRequest: Total rows 300 is smaller than min allowed 5000 for CREATE VECTOR INDEX query with the IVF
  index type. Please use VECTOR_SEARCH table-valued function directly to perform the similarity search.`
- **Photos as ObjectRef** (`OBJ.MAKE_REF(uri, connection)` inside AI.GENERATE, output schema `brake_cable_cut BOOL,
  tyre_flat BOOL, other_damage STRING`), six PNGs drawn by the lab (640 x 420, 49 KiB in all; file names say what
  was drawn): 3.5 s, 0 bytes billed; tokens prompt 7,338, output 203. Answers: intact bike, no damage (right);
  chain off: "chain is broken and hanging" (right); no saddle: "Missing saddle" (right); cable cut and flat tyre:
  cable cut true, tyre flat false (half right); cable cut alone: false (wrong); flat front tyre alone: false
  (wrong). **Two of the four drawn faults on the cable and tyre were missed.** The drawings are crude on purpose; the
  chapter should say the result is about a lab drawing, and that real photos need a test set before anyone trusts a
  yes or no.
- Whole lab: 26 query jobs, about 270 MiB billed (the 10 MiB minimum per query; free tier); 2,000 slot-seconds,
  nearly all in AI.IF with AI.SCORE.
- **Launch stages** (BigQuery release notes and reference pages, read 2026-12-17): AI.GENERATE **GA** (18 November
  2025: "This function is generally available (GA)"; AI.EMBED and AI.SIMILARITY were Preview in the same note);
  field descriptions in an output schema for AI.GENERATE and AI.GENERATE_TABLE GA 12 February 2026; ML.GENERATE_TEXT and ML.GENERATE_EMBEDDING GA, with
  AI.GENERATE_TEXT and AI.GENERATE_EMBEDDING named their newer, preferred forms (18 November 2025); AI.IF, AI.SCORE,
  AI.CLASSIFY **GA** on 13 April 2026 (Preview from 27 October 2025); AI.AGG **GA** 13 October 2026; AI.EMBED and
  AI.SIMILARITY GA (23 March 2026); ObjectRef values passed straight to AI functions GA (12 June 2026); OBJ.LIST GA
  (30 September 2026); **AI indexes for AI.SEARCH: Preview** (19 November 2026); "optimized mode" for AI.IF and
  AI.CLASSIFY GA (17 November 2026); Google Drive ObjectRefs Preview with allowlisting (1 December 2026). The
  reference pages carry no Preview banner on AI.GENERATE, AI.CLASSIFY, AI.IF, AI.SCORE, AI.AGG, AI.EMBED.
- The AI.GENERATE page: with no endpoint, "BigQuery ML selects a recent stable version of Gemini"; "The default
  endpoint is gemini-3.5-flash-lite"; with no connection, the query uses your own credentials (end-user
  credentials, since 22 January 2026 for AI.IF, AI.SCORE and AI.CLASSIFY too).
- Prices (Cloud Billing Catalog, 2026-12-17): Gemini 3.5 Flash Lite regional text input USD 0.33 per million tokens,
  output USD 2.75 per million (global endpoint 0.30 and 2.50); image input 0.33 per million; embeddings for text
  USD 0.025 per million characters.

Surprises and exact errors:
- The first trial run failed on its very first query: `400 Cannot run query: project does not have the reservation
  in the data region or no slots are configured`. Another lab (chapter 17) had assigned the whole project's QUERY
  jobs to its baseline-0 reservation at that moment. A project-level QUERY assignment moves **every** query of the
  project, including other people's, onto that reservation: the chapter 17 and 24 text should say so. The four
  paid labs here then waited for "no QUERY assignment in EU" before starting.
- AI.CLASSIFY, AI.IF, AI.SCORE and AI.AGG return no token counts; docs/spend.md estimates them from the characters.

## Chapter 23: Spark and BigQuery

What ran (`labs/ch23/run.sh`, recorded 2026-12-18 00:27 to 00:39 UTC, after two failed runs and one debug run, all
torn down): a VPC network, subnet and firewall rule for serverless Spark; a scratch dataset, a lab bucket and the
service account `nl-ch23-spark` with the least it needs; one serverless batch (Managed Service for Apache Spark,
formerly Dataproc, runtime 2.3, europe-west4) reading the whole real history through the Spark BigQuery connector
and writing one row per bike back; the same aggregation in SQL; a Spark connection in `EU` and a Spark stored
procedure; then everything deleted. API enabled for this lab: `dataproc.googleapis.com` (2026-12-17 23:40 UTC; it
was off). It was left enabled because the chapter 10 lab runs serverless Spark in the same project at the same time;
disable it when both are done.

Measured:
- **The project had no VPC network at all**; serverless Spark needs a subnet in the batch's region with Private
  Google Access and a firewall rule that lets the driver and executors talk. Network, subnet `10.23.0.0/24` and rule:
  37 to 43 s to create. After a batch, the subnet stays "in use" for a while: the first clean-up's subnet delete
  failed silently and left the network ("is already being used by ... subnetworks/nl-ch23-ew4"); deleting it by
  hand a few minutes later worked, and the lab now retries (gone after 12 to 45 s).
- Service account grants: `roles/dataproc.worker`, `roles/bigquery.jobUser`, `roles/bigquery.readSessionUser` on the
  project; `BigQuery Data Viewer` on `northlight.trips_history` only; `WRITER` on the scratch dataset only; `Storage
  Object Admin` on the lab bucket only. The staging bucket was named, so no `dataproc-*` bucket was made (listed: 0).
- **The batch** (driver and executors at the defaults, `spark.dynamicAllocation.maxExecutors=2`): Spark 3.5.3,
  runtime 2.3.46. **83,434,866 trips read in 12.7 s through 79 read streams** (four columns only:
  `bike_id, duration, start_date, end_station_id`; the connector pushed `bike_id IS NOT NULL` down as a read-session
  filter); **31,929 bikes aggregated in 36.9 s**; **written back with the direct method (Storage Write API) in 3.7
  s; the job itself 57.4 s**. The batch was PENDING 69 s and RUNNING 78 s; **161 s from submit to finish** on the
  wall clock. The debug run took 13.4 s to read, 39.3 s to aggregate and **122.4 s to write the same 31,929 rows**:
  after the `groupBy` the data sat in 200 shuffle partitions, so the connector opened 200 write streams. With
  `coalesce(4)` the write took 3.7 s. Worth a "What can go wrong" box.
- Most ridden bikes in the real history: bike 12816 (6,451 trips, 3,309.7 hours, 2015-01-04 to 2023-01-15), 12581
  (7,514 trips, 3,227.2 hours), 12904, 452, 4617. In BigQuery: 31,929 bikes, 83,434,851 trips (15 have no bike id),
  30,307,029 ride hours, median 800.1 hours a bike.
- **The same aggregation in SQL**: 1.24 GiB billed, **0.6 s**, 505 slot-seconds, same answer (31,929 bikes, top
  3,309.7 hours). For a GROUP BY on BigQuery data, SQL wins; the chapter's "when Spark" table should say so.
- `runtimeInfo.approximateUsage` of the batch was empty when read straight after it ended (no `milliDcuSeconds`), so
  the DCU figure in docs/spend.md is estimated from the running time.
- **Spark stored procedure in `EU`**: a Spark connection in `eu` was accepted (service account
  `SERVICE_ACCOUNT[gcp-sa-bigquery-consp]`); granted Job User and Read Session User on the project, Data Viewer on
  `northlight_landing.vehicle_positions`, WRITER on the scratch dataset; `CREATE PROCEDURE ... WITH CONNECTION ...
  OPTIONS (engine = 'SPARK', runtime_version = '2.3') LANGUAGE PYTHON AS R"""..."""` in 0.6 s; **`CALL
  battery_health()` took 244 s** (607,133 slot-ms in the debug run, 697,318 in the recording: billed at the Enterprise
  pay-as-you-go rate whatever the project's pricing model). Result from 200 vehicles' positions: e-bikes lose 7.2% of
  battery an hour on average (11 over 10% an hour), scooters 6.0% (10 flagged). The docs page does not list the
  supported locations; `EU` worked.
- Whole lab: 8 query jobs by the user, 1.24 GiB billed (the SQL comparison), the procedure's slot time as above.

Surprises and exact errors:
- **Grants to a new service account were not seen by BigQuery after 60 s.** First run (a brand-new account): the batch
  failed in the connector's `count()` (the error text was not captured). Second run (the account deleted and made
  again under the same name): `BigQueryException: Access Denied: Table your-project-id:northlight.trips_history:
  Permission bigquery.tables.get denied on table your-project-id:northlight.trips_history (or it may not exist).` A
  debug batch about 4 minutes after the grants, same account, worked. The lab now waits 60 s, and on a permission
  error waits 180 s and submits once more (the recording did not need it). Worth a "What can go wrong" box: grant,
  wait a few minutes, and do not recreate a service account under the same name in a hurry.
- In the lab's first version, `gcloud dataproc batches submit` printed the Java stack trace but the lab filtered out
  the line with the message; the lab now keeps lines with `"message"`, `denied` and `Caused by`.

## Chapter 24: real-time analytics

What ran (`labs/ch24/run.sh`, recorded 2026-12-18 00:26:51 to 00:44:08 UTC, after four failed runs, each torn
down): a scratch table for dock status, a Pub/Sub topic and pull subscription, the service account `nl-ch24-cq`; an
Enterprise reservation `nl-ch24-cq` in `EU`, **baseline 0, autoscale max 50**, with a **CONTINUOUS** assignment for
the project; a continuous query (`labs/ch24/empty_dock_alerts.sql`: `EXPORT DATA ... format = 'CLOUD_PUBSUB'` over
`APPENDS(TABLE ..., CURRENT_TIMESTAMP() - INTERVAL 1 MINUTE)`, every in-service reading with at most one bike becomes
a message, the dock id also as an attribute) run as the service account; the chapter 6 generator writing a reading
of every dock (797) every 5 s through the Storage Write API default stream; a streaming-pull subscriber timing each
alert; then the query cancelled and everything deleted. No API enabled (bigqueryreservation and pubsub were on).

Measured (this settles the spike's open item 4):
- **A baseline-0 autoscaling reservation admits a continuous query.** Reservation and assignment created in 3 to 5 s
  (assignment `ACTIVE`). Submitted 6 s later the query was refused (below); once accepted, it was **RUNNING 10 s
  after submit**, and the **first alert arrived 38 s after the submit** (26 s after the first row of the run).
- **Latency, row written to alert received** (both times from the laptop clock; 4,249 alerts): **median 3.9 s, p90
  6.5 s**, min 0.3 s, max 89.4 s (the start-up). Row written to Pub/Sub publish time: median 4.0 s, p90 6.4 s.
  **Steady state** (from 2 minutes after the first alert, 3,450 alerts): **median 3.5 s, p90 5.9 s**.
- **Exactly once, nothing lost:** the table held 121,144 rows inside the query's window, 4,249 of them met the
  alert condition, and **4,249 alerts arrived, 4,249 distinct** (dock, reading). (The generator's own count, 4,308,
  included readings written before the window during the refusals.)
- One message: body JSON `{dock_id, ts, bikes_available, ebikes_available, empty_docks, alert}`, attributes
  `{'kind': 'empty-dock', 'dock_id': '686'}` from the `_ATTRIBUTES` JSON column.
- Run: 122,738 rows in 12.4 minutes; the query ran 13.7 minutes; cancel took 22 s and the job ended `stopped`: "Job
  execution was cancelled: User requested cancellation".
- **Slots:** the job's own slot time was 0.760 slot-hours, **an average of 3.3 slots**, but the reservation's
  autoscaler held **50 slots every minute from 00:29 to 00:43** (`INFORMATION_SCHEMA.RESERVATIONS_TIMELINE`, read in
  `region-eu`: it worked, unlike `TABLE_STORAGE`; read straight after the run it had only 10 of the minutes, the rest
  appeared later). Billed is what the autoscaler holds: about 15 minutes x 50 slots = 12.5 slot-hours = **about
  USD 0.83** at USD 0.066 a slot-hour. A continuous query keeps its slots for as long as it runs, so a smaller
  `max_slots` is the cost lever; at this load 50 is far more than it needed. (Release notes: fluid scaling, per-second
  billing with no minimum for autoscaling reservations, GA 3 June 2026.)
- 8 ordinary query jobs by the user, 40 MiB billed. The Write API is free up to 2 TiB a month; Pub/Sub moved about
  4,300 small messages (inside the free 10 GiB).

Surprises and exact errors (one per failed run):
1. **The service account must be known to Pub/Sub first:** the topic grant right after creating the account failed
   with `InvalidArgument: 400 Service account SERVICE_ACCOUNT[...] does not exist.` The lab now retries.
2. **Publisher is not enough.** With `roles/pubsub.publisher` on the topic, the query ran for 1.6 minutes and then
   ended: `accessDenied ... Access Denied: BigQuery BigQuery: <SERVICE_ACCOUNT[...]> used to submit the job does not
   have permission to access the topic; failed to get topic schema`. Adding `roles/pubsub.viewer` on the topic
   (`pubsub.topics.get`) fixed it. A user account cannot run a continuous query that exports to Pub/Sub (docs), so
   the query is submitted with `connectionProperties` `service_account` = the account; the user needs
   `iam.serviceAccounts.actAs` on it (the project owner has it).
3. **A new CONTINUOUS assignment is not seen at once:** submitted 6 s after the assignment was ACTIVE: `invalid:
   Continuous queries require the project to have a CONTINUOUS assignment to a reservation. No such reservation was
   found in region EU.` In the recording it was refused three times (00:28:20, 00:28:51, 00:29:22) and accepted at
   00:29:52, **about 1.5 minutes after the assignment**. The lab submits, looks after 10 s and tries again.
4. **The Write API and a re-made table name (chapter 6 again):** the run after a failed one, with the table dropped
   and made again under the same name, failed on the first append: `Unknown: There was a problem opening the
   stream.` The table name now carries the run's timestamp.
5. In one failed run the first append to a table made a minute earlier took about 90 s; the lab now writes one
   reading of every dock (and waits for it) before it submits the query.
- Every failed run's clean-up deleted the reservation, assignment, topic, subscription, account and dataset (listed
  empty each time). A continuous query that never ran on slots costs nothing: the timeline shows 0 slots for the
  failed attempts.

## Chapter 18: storage cost and the data lifecycle

What ran (`labs/ch18/run.sh`, recorded 2026-12-18 02:09:10 to 02:35:54 UTC after one trial run at 01:58 that stopped
when the script was edited under it): storage numbers for every Northlight table from `tables.get`; a dataset's
billing model switched and switched back; the region-level storage views tried as the owner and as a service account
(`nl-ch18-meta`, BigQuery Metadata Viewer and Job User on the project, used by impersonation), then turned on;
time travel on a June 2022 copy (1,268,701 rows); partition, table and dataset expiry; a snapshot of the whole real
history and a clone. Scratch datasets `nl_scratch_ch18` and `nl_scratch_ch18_logical`, deleted at the end.

Measured:
- **Northlight's 13 tables, `tables.get`:** 9.60 GiB logical, **1.08 GiB physical, 8.9 to 1**; `trips_history` 9.57 GiB
  against 1.07 GiB (9.0 to 1). Nothing is long-term yet. A month under logical billing: USD 0.192 before the free
  10 GiB (96% of it used); under physical billing USD 0.048 (11% used); both USD 0 inside the free tier. Small
  tables compress badly or not at all (`vans` 0.1, `weather` 0.2, `zones` 0.6 to 1: fixed overhead); `dock_status`
  compresses 25.9 to 1.
- `trips_history` was last modified 2026-12-18 00:37 UTC (a metadata change by another lab), so its partitions turn
  long-term no earlier than 2027-03-18; its physical price then halves (USD 0.0469 to 0.0235 a month).
- **Switching back within 14 days is refused:** LOGICAL to PHYSICAL ran (0.9 s); PHYSICAL back to LOGICAL:
  `Change of storage billing model is not allowed since the previous switch happened less than 336 hours ago.`
- **Storage views, the cause found.** As the owner, `region-eu.INFORMATION_SCHEMA.TABLE_STORAGE` and
  `TABLE_STORAGE_BY_PROJECT` are refused with the misleading `Access Denied: Table your-project-id:region-eu.INFORMATION_SCHEMA.TABLE_STORAGE:
  User does not have permission to query table ..., or perhaps it does not exist.` The same query as a service
  account with Metadata Viewer gives the real reason: `INFORMATION_SCHEMA.TABLE_STORAGE hasn't been enabled for
  project your-project-id. Consider using one of the following SQL statements to enable data collection: ALTER
  PROJECT `your-project-id` SET OPTIONS (`region-eu.enable_info_schema_storage` = TRUE)`. The lab ran that
  statement (5.1 s; `INFORMATION_SCHEMA.PROJECT_OPTIONS` showed no storage option before). For the next 619 s (polled
  every 20 s) the owner was still refused, now with `User does not have the required permissions
  ('bigquery.tables.get', 'bigquery.tables.list' permission(s) at the pro...` (the lab cut the message at 200
  characters). Chapter 19 tries again later and as a service account. **The project option stays on** (it is the
  project setting the chapter teaches; it costs nothing measured here).
- Dataset-level `INFORMATION_SCHEMA.PARTITIONS` works (10 MiB billed, the minimum): 2,916 partitions, all `ACTIVE`.
- **Time travel:** CTAS of June 2022 149.0 MiB billed; DELETE of station 191 removed 11,527 rows (149.0 MiB billed:
  a DML statement on a clustered table still read every partition of the month); UPDATE of one day 46,829 rows (10
  MiB). `FOR SYSTEM_TIME AS OF` the noted time returned 1,268,701 rows, **0 bytes billed**; restoring with CTAS
  `... FOR SYSTEM_TIME AS OF` took 2.4 s (149.0 MiB billed).
- Edges, exact: reading the public `cycle_stations` 8 days ago: `Invalid time travel timestamp 1796869345431 for
  table bigquery-public-data:london_bicycles.cycle_stations@1796869345431. Cannot read before 1796955745478` (7 days
  exactly). Before a table existed, in the trial run: `Invalid time travel timestamp ... Cannot read before
  <creation time>`; in the recorded run the scratch dataset itself had been deleted and recreated, so the error was
  `Not found: Dataset your-project-id:nl_scratch_ch18 was not found in location EU`.
- `max_time_travel_hours = 48` accepted (39.0 s in the recorded run, 0.6 s in the trial); `36` refused: `Invalid
  max_time_travel_hours: The provided value "36" is outside the allowed range. Please use a value between "48" and
  "168", in multiples of 24.`
- **Partition expiry acts at once for queries:** 120 daily partitions (12,000 rows); 2 s after `partition_expiration_days
  = 90` the table showed 91 days, 9,100 rows, first day 2026-09-19, and `INFORMATION_SCHEMA.PARTITIONS` listed 91
  partitions. Same 63 s later. Northlight's `dock_status` and `vehicle_positions` carry 90 days (chapter 6).
- Table expiry set to an hour; `default_table_expiration_days = 1` on the dataset applies only to tables made after
  it (24 hours after creation); an existing table kept `expires None`.
- **A snapshot of all 83,434,866 rows took 45.0 s** (44.3 s in the job, 47.1 s in the trial), 0 bytes billed. A clone
  of the June table took 1.0 s. DELETE on the snapshot: `Table your-project-id:nl_scratch_ch18.trips_history_snap is a
  snapshot, and snapshots are immutable.`
- **Physical sizes arrive late:** right after the step, every new table showed no physical size; 10 minutes later
  (polled every minute): the snapshot reports 1.07 GiB physical in `tables.get` (the full base, although nothing in the
  base had changed: the docs say a snapshot is billed only for data no longer in its base; the API figure is not
  the bill); the clone with 264,623 rows deleted reports 30.1 MiB physical and 16.8 MiB of time travel; the June
  table after DELETE and UPDATE 32.0 MiB physical plus 16.1 MiB time travel. The spike saw physical sizes appear
  after about 20 minutes.
- Lab total: 676 MiB billed (free tier).

## Chapter 20: transformations with Dataform and dbt

What ran (`labs/ch20/run.sh`, recorded 2026-12-18 02:32:31 to 02:38:11 UTC): the same project written twice, in
`elt/dataform` (Dataform core 3.0.0) and `elt/dbt` (dbt Core 1.12.8, dbt-bigquery 1.12.5, run locally): a staging table
of docks with their zone (`ST_CONTAINS`), a staging view of trips (no rider id), three marts (trips per zone per hour,
incremental by hour; bike utilisation; dock balance) and the same tests. Dataform ran in a repository in
europe-west4 with no git remote, as its own service account (Job User, WRITER on its two datasets, READER on the
sources); dbt ran as the person with the gcloud token (`method: oauth-secrets`). Both wrote to `EU`.

Measured (recorded run):
- **Dataform first run (full refresh, up to 2026-12-13): 22 s**, every action SUCCEEDED but the one assertion that
  fails on purpose (`every_trip_priced`: "Query error: Assertion failed, expected zero rows. at [22:7]"); the
  invocation is reported FAILED. **dbt `build --full-refresh`: 25 s wall, 14.06 s inside dbt, exit 0, PASS=20 WARN=1**
  (the same rule as a test with `severity: warn`: "Got 79393 results, configured to warn if != 0"). 79,393 members'
  classic bike trips under 30 minutes cost 0: by design, so the rule is wrong, not the data.
- **Parity: all four tables EQUAL row for row (fingerprints)**: stg_docks 800, trips_per_zone_hour 8,475,
  bike_utilisation 63,666, dock_balance 10,338. After one more day (up to 2026-12-14) by incremental runs: 800, 9,145,
  68,964, 11,133, still EQUAL.
- **Incremental MERGE into trips_per_zone_hour: both tools processed 0.7 MiB and billed 30.0 MiB** (the 10 MiB per
  table minimum), Dataform 8.1 slot-s, dbt 9.3 slot-s.
- Both put the same description, day partitioning on `hour` and clustering on `zone_id` on the table. Dataform keeps
  each assertion as a view in its assertion dataset (9 views; the failing one returns 79,393 rows); dbt keeps nothing
  in BigQuery (`store_failures: false`), its results are in `target/run_results.json`.
- **Jobs: Dataform's runner 145 jobs (32 failed), 920 MiB billed, 157 slot-s; dbt and the lab 61 jobs (0 failed), 690
  MiB billed, 73 slot-s; total 1.57 GiB billed** (USD 0.0096 at list price, 0 inside the free tier). Dataform itself
  is free.
- **28 of Dataform's failed jobs are harmless**: "Access Denied: Project ...: User does not have
  bigquery.datasets.create permission" (SCRIPT jobs). Dataform tries to create the target datasets on every run; the
  runner was given WRITER on existing datasets, not the project-level create. The actions still succeed. Worth a
  "What can go wrong": they show up in any failed-jobs alert.
- Trial findings: a workspace called `main` is refused: "Workspace name must not be the same as the remote default
  branch name" (renamed `dev`). The Dataform service agent needs Token Creator on the runner account (strict act-as),
  and the grant takes a minute or two to apply (the lab waits 120 s). dbt prints colour codes into a recorded file
  unless run with `--no-use-colors`.

## Chapter 25: identity and access

What ran (`labs/ch25/run.sh`, recorded 2026-12-18 02:19:57 to 02:24:50 UTC after one trial run that differed only in
how principals were printed): three service accounts stand in for the fares team (`nl-ch25-fares`), the operations
team (`nl-ch25-ops`) and the council's analyst (`nl-ch25-council`), each with BigQuery Job User on the project; you
get Token Creator on each account for the run and the lab queries as each one by impersonation
(`gcloud auth print-access-token --impersonate-service-account`). Two scratch datasets: `nl_scratch_ch25_core`
(Northlight's 150,858 generated trips with a start zone, and the payments) and `nl_scratch_ch25_share` (views and a
table function). Everything deleted at the end; no IAM binding naming `nl-ch25` left.

Measured:
- IAM takes time: the first `SELECT 1` as a new account ran **56 s** after the grants (the lab already waited 60 s
  before trying; 6 s in the trial). Dataset access entries and table IAM worked on the first try after that.
- **Job User alone runs jobs and reads nothing:** `SELECT 1` OK; reading a table: `Access Denied: Table
  your-project-id:nl_scratch_ch25_core.trips: User does not have permission to query table
  your-project-id:nl_scratch_ch25_core.trips, or perhaps it does not exist.` (the same text for every refusal below).
- **Dataset role:** READER on `core` for ops: both tables readable (150,858 trips; payments 19,751,450 pence).
- **Table role:** Data Viewer on `core.payments` only, for fares: payments readable (captured 19,329,570 pence);
  trips refused; even the dataset's `INFORMATION_SCHEMA.TABLES` refused (`Access Denied: Table
  your-project-id:nl_scratch_ch25_core.INFORMATION_SCHEMA.TABLES: ...`).
- **Authorised view:** council with READER on `share` only: the view is refused (the error names the underlying
  `core.trips`, not the view) until the view is authorised on `core`; then OK (busiest zone z-24, 6,829 trips), while
  `core.trips` directly stays refused. **`CREATE OR REPLACE VIEW` keeps the authorisation:** the replaced view (one
  column more, `COUNT(DISTINCT rider_id)`) still ran for the council (150,590).
- **Authorised dataset** (`share` on `core`, target type VIEWS): a second, never authorised view was refused before
  and ran after (420 rows), with no per-view entry.
- **Authorised routine:** with the dataset authorisation removed, the council calling the table function
  `share.zone_trips(DATE '2026-12-10')` was refused (the error again names `core.trips`); after authorising the routine
  on `core`: OK (z-28, 616 trips).
- The access list of `core` at the end shows the special groups, you as OWNER (masked), the ops account as READER, and
  the `view` and `routine` entries.
- **IAM deny policy: REFUSED for the project owner.** `POST iam.googleapis.com/v2/policies/cloudresourcemanager.googleapis.com%2Fprojects%2F.../denypolicies`:
  `HTTP 403 Permission iam.googleapis.com/denypolicies.create denied on resource
  cloudresourcemanager.googleapis.com/projects/your-project-id` (`IAM_PERMISSION_DENIED`). The owner role does not
  include Deny Admin (`roles/iam.denyAdmin`); the lab did not grant it (no work-around). The chapter shows the policy
  JSON the lab sent (`labs/ch25/access.py`, `deny`) and quotes the refusal. Delete also answered 403.
- Jobs by principal (labels `lab=ch25`): council 8 jobs (4 refused), fares 4 (3 refused), ops 4 (1 refused), you 6;
  100 MiB billed in all (free tier; each refused query bills nothing, each small one the 10 MiB minimum).
- Not run (no organisation in this project): VPC Service Controls; CMEK was not run either (concept section).

## Chapter 28: sharing and clean rooms

What ran (`labs/ch28/run.sh`, recorded 2026-12-18 02:39:51 to 02:41:58 UTC): a zone-by-day table of 2022 trips shared
through BigQuery sharing (Analytics Hub): an exchange in `eu`, a listing, a subscription that makes a linked dataset
(the council's side simulated in the same project, as in the spike). Then a data clean room in **europe-west4** (the
spike proved an `EU` clean room delivers no data) over a zone-level June 2022 table copied from `EU`, a view with an
aggregation threshold of 50 distinct bikes, the council's queries, and a query template.

Measured (recorded run):
- The shared table: 7,566 rows (zones, never docks), 169 MiB billed to build. Exchange, listing and subscription:
  **linked dataset ready 2.9 s after subscribe**; type `LINKED`, `numBytes` 166,452, physical bytes not reported.
- Read only: a DELETE and a CREATE TABLE in the linked dataset are refused: "... is a linked dataset. Linked datasets
  are read-only". **A row added to the source was visible to the council 1.0 s later** (no copy, no refresh).
- Clean room data: `zone_trips_2022_06`, 1,201,907 rows, 41.3 MiB, built in `EU` (49 MiB billed); **cross-location
  copy `EU` to europe-west4: 43.6 s** (a copy job, run in `EU`, free).
- The clean room's exchange read back with `singleSelectedResourceSharingRestriction` and
  `singleLinkedDatasetPerCleanroom` true; the listing with `restrictDirectTableAccess` true. **Subscribing to the
  listing alone is refused**: HTTP 400 "Subscribe listing under a data clean room exchange is not supported" (reason
  `ANALYTICS_HUB_SHARING_ENVIRONMENT_NOT_SUPPORTED`); subscribing to the clean room as a whole works, the linked view
  was there 2 s later.
- The council's queries: zone to zone flows 776 groups (the biggest z-29 to z-29, 21,300 trips); flows by the hour
  5,766 groups; **3 am flows 0 groups** (530 zone pairs at 3 am in the base table, none with 50 bikes). The owner's
  check on the base table: 18,486 zone pair by hour groups, 5,766 with at least 50 distinct bikes, the same number
  the council got.
- Refused, exact: `SELECT *`: "You must use SELECT WITH AGGREGATION_THRESHOLD for this query because a privacy policy
  has been set by a data owner."; a plain GROUP BY: "You must use SELECT WITH AGGREGATION_THRESHOLD or GROUP BY privacy
  unit column because a privacy policy has been set by a data owner."; grouping by the bike: "You cannot GROUP BY
  privacy unit column when using SELECT WITH AGGREGATION_THRESHOLD."
- **Query template: created (DRAFTED), submitted (PENDING), then approve returned HTTP 404 "Requested entity was not
  found."** The template stays PENDING and no routine appears in either dataset. Trial findings on the way: the
  template's body must be `flows_from_zone(from_zone STRING) AS (...)`, not a `CREATE TABLE FUNCTION` ("Query
  template routine name should be same as the template name."), and `primaryContact` must be the signed-in user
  ("Primary contact must be the same as the authenticated user's email."). Approval by the same person who submitted
  may be the cause (the API may expect a second party); not confirmed. Display names reject `:` and `,` ("Display
  Name must contain only unicode letters, numbers, underscores, dashes, ampersands and spaces").
- Jobs: EU 7 queries (2 refused) 238 MiB billed, europe-west4 9 queries (3 refused) 164 MiB, one copy; **402 MiB
  billed, USD 0.0024 at list price**, 0 inside the free tier. Sharing and clean rooms cost nothing themselves.

## Chapter 29: resilience and recovery

What ran (`labs/ch29/run.sh`, recorded 2026-12-18 02:28:00 to 02:35:53 UTC, first run): a same-location copy of the
whole real history into `nl_scratch_ch29` with a row count and a June 2022 checksum (`BIT_XOR(FARM_FINGERPRINT(...))`)
and a "nightly" snapshot; the drill (the table dropped, brought back two ways, timed and checked); a dataset dropped and
undropped; copies from `EU` to a europe-west4 dataset; cross-region replication of a small `EU` dataset to
europe-west4 with a read there and a promotion. Managed disaster recovery (Enterprise Plus, failover reservations)
was not run: concept only, as planned.

Measured:
- Copy job of all 83,434,866 rows inside `EU`: **55.4 s**, 0 bytes billed. Fingerprint: 30 MiB billed. Snapshot: 46.2 s.
- **The drill:** the copy was dropped at 02:30:01; the report query then failed `Not found: Table
  your-project-id:nl_scratch_ch29.trips_history was not found in location EU`. **Way 1, a copy job from
  `trips_history@<milliseconds 2 s before the drop>`** (time travel on a dropped table): **67.0 s**, same row count and
  checksum; **71.6 s from the drop to a checked table**. **Way 2, `CREATE TABLE ... CLONE` the nightly snapshot:
  45.6 s**, same count and checksum. Both copies are free; each check billed 30 MiB.
- A decorator from an hour before the (re-made) table existed: `Invalid time travel timestamp 1797557389831 for table
  your-project-id:nl_scratch_ch29.trips_history@1797557389831. Cannot read before 1797560933467` (the earliest time is
  the moment way 1 re-created the table, not the original table's creation).
- **`UNDROP SCHEMA`:** a dataset with one table deleted with its contents, then back in 3.5 s with its table (30
  zones). On a dataset that exists: `Conflict: Already Exists: Dataset your-project-id:nl_scratch_ch29_dropped`.
  **Surprise: an undropped dataset cannot be deleted for 7 days.** Clean-up: `Dataset nl_scratch_ch29_dropped has been
  undeleted at 2026-12-18T02:32:11Z, which is within the undelete cool down period of 604800 seconds. So this dataset
  cannot be deleted.` Its one table was deleted by hand at about 02:38 and a description and a 1-hour default table
  expiry set; **the empty dataset stays until 2026-12-25 02:32 UTC** (in the spend ledger). The lab now skips this
  step on a second run within the week and deletes the tables in its clean-up.
- **Copy `EU` to europe-west4** (June 2022, 1,268,701 rows, 148.2 MiB logical; copy job runs in `EU`): 40.8, 32.3 and
  44.9 s (median **40.8 s**; the spike's 9.5 MB copy took 49 s, so the time is mostly fixed overhead). A join across
  the two locations: `Not found: Dataset your-project-id:nl_scratch_ch29_ew4 was not found in location EU`.
- **Cross-region dataset replication works from the `EU` multi-region to europe-west4:** `ALTER SCHEMA ... ADD REPLICA
  `europe-west4` OPTIONS (location = 'europe-west4')` 1.9 s; `INFORMATION_SCHEMA.SCHEMATA_REPLICAS` showed the replica
  `creation_complete` **49 s** later (149 MiB table). A query with location europe-west4 read the replica (1,268,701
  rows, job location europe-west4). A write there: `The dataset replica of the cross region dataset
  'your-project-id:nl_scratch_ch29_rep' in region 'europe-west4' is read-only because it's not the primary replica.`
  **Promotion** (`ALTER SCHEMA ... SET OPTIONS (primary_replica = 'europe-west4')`, run in europe-west4): accepted in
  1.7 s, primary switched **18 s** later; then a write in europe-west4 ran. Clean-up: dropping the replica from `EU`
  (now the secondary) was refused (`... in region 'EU' is read-only because it's not the primary replica.`); dropping
  `eu` from europe-west4 worked, then the dataset was deleted.
- Lab total: 458 MiB billed in `EU`, 0 in europe-west4 (free tier). Replica storage for about 5 minutes and the
  replication of about 20 MiB physical: estimate below USD 0.001.

## Chapter 30: BigQuery ML in one chapter

What ran (`labs/ch30/run.sh`, recorded 2026-12-18 02:36:33 to 02:37:47 UTC): trips per zone per hour from the real
history, every hour present (zeros filled), 30 zones, Monday 2022-05-02 to Tuesday 2022-06-28 (41,760 points, 0.9
MiB); training on the 8 weeks to Sunday 26 June (40,320 points), held out Monday 27 and Tuesday 28 June 2022 (48
hours). An `ARIMA_PLUS` model (`time_series_id_col = 'zone_id'`, `data_frequency = 'HOURLY'`, `holiday_region = 'GB'`,
horizon 48), `ML.ARIMA_EVALUATE`, `ML.FORECAST`, `ML.EVALUATE`; `AI.FORECAST` (TimesFM) on the same history; both
scored against the real 48 hours; `ML.DETECT_ANOMALIES` and `AI.DETECT_ANOMALIES`. Scratch dataset `nl_scratch_ch30`.

**A trap in the real data, found by the trial run (02:33):** the first window (8 weeks to Sunday 2023-01-08) gave 30
zones of zeros: every model "forecast" 0 with MAE 0.00. From mid-September 2022 the history uses **new station ids**
that `cycle_stations` does not have (station 959 "Milroy Walk, South Bank", for example). Trips whose
`start_station_id` is in `northlight.stations`, by month: 2022-08 1,214,750 of 1,249,038; 2022-09 298,765 of 609,978;
2022-10 to 2023-01: **0**. `start_station_logical_terminal` is NULL in those rows and no `terminal_name` matches
either. Any chapter that joins the history to stations or zones must stay before September 2022 (chapter 28 uses
June 2022, this chapter May and June 2022). Worth a "What can go wrong" in chapters 5 and 12 too.

Measured (recorded run):
- Series: 2,283,319 trips, 36 MiB billed. **`CREATE MODEL` (30 series): 11.0 MiB billed, 6.6 s** (8 s wall).
  `ML.ARIMA_EVALUATE`: every zone shown got ARIMA(1,1,1), no drift, seasonality `DAILY` only (no weekly period from 8
  weeks of hours), no holiday effect; AIC about 9,500 to 10,500.
- `ML.FORECAST` 1,440 rows (10 MiB billed). `ML.EVALUATE` against the 48 real hours, first zone (z-00): MAE 14.25, RMSE
  18.70, MAPE 115.96, sMAPE 71.98, MASE 1.17.
- **`AI.FORECAST`: 1,440 rows in 9 s, 10 MiB billed, 20,425 slot-ms; no model to train or store.**
- **Scored on all 30 zones and 48 hours (78,862 real trips): ARIMA_PLUS MAE 21.87 trips an hour, RMSE 32.98, 75% of
  real values inside its 90% interval, total forecast 85,822; TimesFM MAE 10.41, RMSE 17.09, 91% inside, total
  82,285.** TimesFM halved the error here.
- 8 am on Monday 27 June 2022, the five busiest zones (real, ARIMA_PLUS, TimesFM): z-16 206, 90.4, 137.7; z-24 173,
  87.3, 179.6; z-20 167, 78.6, 159.4; z-17 166, 43.3, 106.6; z-10 163, 87.5, 153.0. ARIMA_PLUS under-forecast every
  morning peak by about half.
- `ML.DETECT_ANOMALIES` (probability 0.99) flagged 1,320 of 40,320 training zone-hours; `AI.DETECT_ANOMALIES`
  (threshold 0.95) flagged 81 of the 1,440 held-out zone-hours. Its output columns: `zone_id, time_series_timestamp,
  time_series_data, is_anomaly, lower_bound, upper_bound, anomaly_probability, ai_detect_anomalies_status`.
- Lab total: 187 MiB billed (CREATE_MODEL 11 MiB, the rest queries; most are the 10 MiB minimum). BigQuery ML pricing
  for CREATE MODEL and AI.FORECAST on demand was not looked up here: the jobs show only bytes billed (the outline's
  "ML pricing UNCONFIRMED" stays open); the billing export will show any separate SKU.

## Chapter 33: Northlight end to end

What ran (`labs/ch33/run.sh`, recorded 2026-12-18 02:48 to 02:49:25 UTC): one generated trip followed through what the
earlier labs keep (the base datasets and the raw bucket): a pay-as-you-go e-bike unlocked at 8 am on the last generated
day, 2026-12-14, whose dock is in the dock status stream and got a van that day. Then a bad day and the runbook checks.
Scratch dataset `nl_scratch_ch33`.

Measured (recorded run):
- **The trip: rental 201303334, e-bike 304696, rider r-007540, unlocked 08:06:53 UTC at dock 54 (Golden Lane,
  Barbican), zone z-23 Yarrow Green; returned 08:18:54 at dock 256 (Houghton Street, Strand), zone z-17; 721 s, 360
  pence.**
- The payment: the partner's file `payments_20261214.csv`, 541,786 bytes; its row `p-201303334`, 360 GBP by card,
  captured 08:19:00: reconciled with the trip's price. One partition read (10 MiB billed, the minimum).
- The dock: 12 readings in the stream (written by the chapter 6 lab on 2026-12-17, not on the trip's day), fewest
  bikes 6, no reading that would raise the empty-dock alert; zone z-23: 27 docks streamed, 10 readings at one bike or
  none.
- The van: job `j-20261214-0075`, van v-10 (depot z-01) brought 14 bikes to dock 54 from dock 203, 07:34 to 07:42 UTC,
  half an hour before the trip.
- The council: 25 destination zones from z-23 that day in the owner's view, **none with 50 distinct bikes** (busiest
  z-24 46 trips); the trip's own flow z-23 to z-17 had 18 bikes and would be held back by the clean room's threshold.
  One zone on one day is below the threshold; the council's view only works over a month (chapter 28).
- The zone's morning: 06:00 7, 07:00 27, 08:00 44, 09:00 18, 10:00 16 trips.
- Bad day: a runaway `SELECT *` over the history (dry run 9.57 GiB) refused by `maximum_bytes_billed` 1 GiB: "Query
  exceeded limit for bytes billed: 1073741824. 10276044800 or higher required." (the client raised it as
  `InternalServerError`, reason `bytesBilledLimitExceeded`). A nightly MERGE broken by a renamed column failed with
  "Unrecognized name: amount_pence at [2:38]", was found by the runbook's query on `JOBS_BY_USER`, fixed and rerun (1
  row merged). A dropped table brought back by a time travel copy in 2.4 s.
- **Trial finding: the first time travel copy brought back an empty table.** The lab took "before the drop" from the
  laptop's clock, a few seconds behind BigQuery's, so the snapshot was from before the MERGE. Taking the moment from the
  MERGE job's own end time fixed it. Worth a "What can go wrong" in chapter 29.
- Runbook: freshness (dock_status 2026-12-17 23:27, payments_raw 2026-12-14, trips 2026-12-14 23:59); **the whole
  project's last 24 hours: 2,131 jobs, 262 failed, 236.86 GiB billed, biggest single query 9.57 GiB; the month so far
  237.13 GiB = 0.232 TiB of the free 1 TiB (USD 1.45 at list price without the free tier)**; storage 1.08 GiB physical
  in BigQuery, 1.81 GiB in the raw bucket (USD 0.036 a month); no reservations or assignments in `EU`, no running jobs.
  These whole-project figures include every lab run that day.
- The lab: 19 jobs (2 failed on purpose), 100.0 MiB billed (USD 0.0006 at list price, 0 inside the free tier), as
  `run.out.txt` step 9 prints (an earlier note said 300 MiB; the recording wins). Several
  repeat queries in the recorded run were cache hits (0 bytes).

## Chapter 26: row and column security

What ran (`labs/ch26/run.sh`, recorded 2026-12-18 03:13:15 to 03:19:52 UTC after three runs that stopped on lab bugs):
Northlight's 150,858 generated trips (with a start zone) and 72,920 payments in `nl_scratch_ch26`; three service
accounts (`nl-ch26-fares`, `nl-ch26-ops`, `nl-ch26-zone`) with Job User and READER on the dataset, queried by
impersonation; row access policies; a policy tag taxonomy `nl-ch26-northlight` in `eu` with `payment_detail` and
`rider_identity`; Fine-Grained Reader; two data masking policies; the encryption functions. The lab turns the Data
Catalog API on for the run and off again at the end. All on demand: the edition rules for reservations (row and
column security not in Standard) were not run.

Measured (recorded run):
- **The first row access policy hides every row from everyone it does not name, the owner included.** With only
  `zone_manager` (`start_zone IN ('z-24', 'z-28')`, granted to the zone account): zone 13,585 trips in 2 zones; ops
  0; you (project owner) 0. After `operations_all` (`FILTER USING (TRUE)` for ops and fares): ops 150,858 in 30 zones;
  you still 0. A query for a zone it does not manage gives the zone manager 0 rows, not an error.
- `INFORMATION_SCHEMA.ROW_ACCESS_POLICIES` has no grantee column (`Unrecognized name: grantee_list`) and the
  `rowAccessPolicies` API did not return grantees either. **Surprise: the view listed each policy four times**, one
  row per earlier run of the lab: the dataset was deleted and re-made with the same name between runs, and the
  policies of the deleted tables were still listed (3 rows each in the run before, 4 in the recorded one).
- **Policy tags:** once the columns are tagged, a query that touches one is refused for everyone without a role on
  the tag, the owner included: `Access Denied: BigQuery BigQuery: User has neither fine-grained reader nor masked get
  permission to get data protected by policy tag "nl-ch26-northlight : payment_detail" on column
  ...nl_scratch_ch26.payments.amount_pence`. `SELECT * EXCEPT` the tagged columns works, and so does `COUNT(*)`
  (72,920).
- **Fine-Grained Reader** on `payment_detail` for fares: the sum by status worked at once (captured 19,329,570 pence,
  failed 257,600, refunded 164,280); `rider_id` (the other tag) still refused.
- **Masking for ops:** `SHA256` on `rider_identity` and `DEFAULT_MASKING_VALUE` on `payment_detail`, Masked Reader
  for ops on both. **The masked values reached ops after 94 s of retries** (82 s in the run before): the rider id as a
  base64 SHA-256, `amount_pence` 0, `method` and `partner_ref` ''. Hashes still count and join: 11,953 distinct riders
  masked or not. `SUM(amount_pence)` under the default mask: 0, silently. Fares, with no role on `rider_identity`, is
  still refused for a row that includes `rider_id`.
- **Encryption functions:** two keysets made in SQL (`KEYS.NEW_KEYSET`); `DETERMINISTIC_ENCRYPT` gives each rider one
  key that decrypts back (11,953 riders, 11,953 distinct keys: counts and joins still work); `AEAD.ENCRYPT` of a
  16-character `partner_ref` gives 49 bytes and a different ciphertext each time.
- `DLP_DETERMINISTIC_ENCRYPT` (format-preserving, needs a Cloud KMS key) was not run with a real key (no KMS key made).
  With a made-up key path in location `eu` the query was refused before any key was read: `Incompatible CryptoKey
  location. Resource location: europe, Key location: eu`, so the key ring must be in the `europe` multi-region for
  `EU` data.
- Jobs: fares 5 (3 refused), ops 17 (9 refused), zone 4, you 14 (2 refused); 150 MiB billed in all, USD 0 inside the
  free tier.
- Trial findings: a second `CREATE OR REPLACE ROW ACCESS POLICY` job comes back with no byte counts (the client's
  `total_bytes_processed` is `None`), and `keys` cannot be a column alias read from a Python row (it is the row's own
  method).

## Chapter 19: watching the money

What ran (`labs/ch19/run.sh`, recorded 2026-12-18 03:26:12 to 03:29:40 UTC, after the other labs of the day, so the
month's figures include them): the month from `region-eu.INFORMATION_SCHEMA.JOBS_BY_PROJECT` by job type, by the
`lab` label and by principal, the five biggest queries, slots by the hour from `JOBS_TIMELINE_BY_PROJECT`, labels on a
job and through `@@query_label`, the brakes (dry run, `maximum_bytes_billed`, the custom quota), the region-level
storage view, the budget, the billing export, a Cloud Monitoring alert policy (made and deleted) and the monthly bill.
The project is shared with other work: the lab prints only this book's labels and lab accounts by name and sums the
rest.

Measured (recorded run):
- **Month to date (17 and 18 December): 2,566 query jobs (325 failed), 244.07 GiB billed, 24.99 slot-hours; 73 load,
  12 copy and 7 extract jobs billed nothing.** 244.08 GiB = 0.238 TiB, 23.8% of the free 1 TiB: USD 1.49 at list
  price, USD 0 after the free tier.
- By label: chapter 17 (the reservation lab) 51.87 GiB, chapter 4 48.43 GiB (`SELECT *` with `LIMIT` on purpose),
  chapter 9 30.28 GiB; unlabelled or other 26.25 GiB in 875 jobs. A person ran 2,071 jobs and 236.90 GiB; the biggest
  lab account was `nl-ch09-analyst` (3.73 GiB). Four jobs had no job type (5 MiB).
- The five biggest queries of the labs: a chapter 8 validation query 6.21 GiB (1,413 slot-s), three chapter 4
  `SELECT * ... LIMIT 10` on the history at 5.34 to 5.48 GiB each, a chapter 10 Iceberg `INSERT` 4.35 GiB.
- Slots: the busiest hour 02:00 on 18 December, 9.96 slot-hours; **peak 3,287 slots in one second (02:06:15 UTC), all
  on demand.**
- **Labels:** job labels (`team=fares`, `purpose=reconciliation`) on the job; with `SET @@query_label =
  'lab:ch19,team:operations,purpose:rebalancing'` the script job itself has **no labels** and each child statement
  carries them, so a cost query by label must read child jobs, not the script. (Both repeat queries were cache hits in
  the recorded run: 0 bytes billed.)
- **Brakes:** a dry run of `SELECT *` over the history: 10,275,732,558 bytes (9.57 GiB, USD 0.0584 at list price),
  free. With `maximum_bytes_billed` 1 GiB: `Query exceeded limit for bytes billed: 1073741824. 10276044800 or higher
  required.` (reason `bytesBilledLimitExceeded`; the Python client raises it as `InternalServerError`); the refused job
  is in JOBS with bytes billed NULL. Custom quota (Service Usage API): query usage per day per project effective
  **200 TiB** (209,715,200 MiB), per user unlimited, no override set.
- **Storage view, second attempt:** the project option `enable_info_schema_storage` reads `true` (set in chapter 18
  at about 02:14). As the owner `TABLE_STORAGE` is still refused (`User does not have the required permissions
  ('bigquery.tables.get', 'bigquery.tables.list' permission(s) at t...`); **as a service account with Metadata Viewer
  and Job User on the project it answers at once, but with no rows for `northlight` or `northlight_landing`**: the
  whole view held 78 rows in 26 datasets, newest change 03:18. It seems to list only tables whose storage changed
  after the option was turned on; Northlight's base tables, not written since, are missing. The chapters should keep
  `tables.get` (and the dataset-level view) for storage figures.
- **Budget** `northlight-labs`: 5 GBP for this project, all credits included, thresholds 50%, 90%, 100% and 100%
  forecast, e-mails only (no Pub/Sub topic).
- **Billing export:** newest row exported 2026-12-17 23:49 UTC for usage up to 21:00 UTC, so about 3 hours behind and
  none of 18 December yet. BigQuery lines in `europe` this month: Analysis 0.000 TiB, USD 0; Active Logical Storage
  0.047 GiB-month, USD 0.
- **Cloud Monitoring:** `bigquery.googleapis.com/query/scanned_bytes_billed` returned **0 points** for the last 6
  hours, although 9.96 slot-hours ran in that window; not explained (it may report only some kinds of query). An
  alert policy over 50 GiB an hour was created and deleted; the first try was refused: `Request was missing field
  alert_policy.documentation.mime_type: non-empty content requires non-empty MIME type and vice versa.`
- **The monthly bill:** queries 244 GiB in 18 days (USD 1.49 at list price, 0 inside the free tier); storage 1.08 GiB
  physical (USD 0.048 a month before the free 10 GiB; 9.60 GiB, USD 0.192, under logical billing); the raw bucket
  1.81 GiB, USD 0.036 a month. Steady bill at Northlight's lab size: about USD 0.04 a month.
- The lab: 18 jobs labelled ch19, 211 MiB billed (USD 0.0013 at list price).

## Chapter 21: scheduling and orchestration

What ran (`labs/ch21/run.sh`, recorded 2026-12-18 03:46:04 to 03:52:29 UTC, the fifth run; the trials are below): one
runner account `nl-ch21-runner` (Job User, WRITER on the lab's datasets, READER on the sources) and three ways to run
Northlight's nightly work, each run once now, read back and deleted: a scheduled query (Data Transfer Service, `EU`)
run as the runner; a Dataform release configuration and workflow configuration (the chapter 20 project, repository in
europe-west4); a Workflows workflow in europe-west4 that compiles and runs the Dataform project and then builds the
morning rebalancing plan with one BigQuery job, started by a Cloud Scheduler job at 05:00 London time. Not run:
BigQuery pipelines and scheduled notebooks (console only) and Managed Service for Apache Airflow (cost; the outline's
optional run).

Measured (recorded run):
- **Scheduled query** (`CREATE TABLE IF NOT EXISTS` plus a `MERGE` of trips and revenue per day), schedule `every day
  04:30` (UTC), created with `serviceAccountName` = the runner: read back with its next run at 03:49, three minutes
  after creation, not 04:30 (a new config runs soon after it is made). A manual run (`startManualTransferRuns`):
  **SUCCEEDED 76 s after the request**; `daily_trips` had 14 days, 150,858 trips. Through REST the manual run first
  answered HTTP 404 seconds after the config was made; the Python client (as in chapter 5) worked. A transfer config
  body with `labels` is refused: `Unknown name "labels" at 'transfer_config'`.
- **Dataform's own scheduler:** a release configuration with a `cronSchedule` is refused in a repository with strict
  act-as checks: `Automatic release is not supported in first-party repositories that enabled strictActAsChecks.`
  Without the schedule it is accepted, but compiling it failed until the workspace was committed and pushed (`The git
  reference 'main' could not be resolved. This could mean it does not exist in your repository.`: a repository with no
  git remote has no `main` until then); after commit and push: compiled with 0 errors and set as the release's
  compilation. The workflow configuration (run the release at 04:30 London time as the runner) was accepted and read
  back. So with strict act-as, the release must be compiled by something else (Workflows, a CI job), and only the
  invocation is scheduled by Dataform.
- **Workflows:** deployed ACTIVE in 3 s. **Cloud Scheduler** job `0 5 * * *` Europe/London (next run 05:00Z, GMT in
  December), OAuth token as the runner. Forced to run now (`jobs.run`): the execution SUCCEEDED, started 03:51:10, 33
  s after `jobs.run`, **23.7 s inside the workflow** (compile, invoke, poll every 10 s, morning plan). The Dataform
  invocation reports FAILED because of the assertion that fails on purpose (chapter 20); the workflow carries on and
  builds the plan: **20 docks short of bikes on 2026-12-14** (first z-00 dock 607, net -37).
- Runner jobs: 77 in all; 15 of 30 SCRIPT jobs failed with the harmless dataset-create refusal (chapter 20), 1 ASSERT
  failed on purpose; 530 MiB billed. Workflows (5,000 internal steps a month free), Cloud Scheduler (3 jobs a month
  free per billing account), Data Transfer Service and Dataform: no charge beyond the BigQuery jobs.
- **Trial findings:** (1) the first Workflows execution failed at once: `{"message":"IAM permission denied for service
  account SERVICE_ACCOUNT[...]. ","tags":["AuthError"]}`; it worked after the Workflows service agent got Token Creator
  on the runner account. (2) In one run (03:29), `jobs.run` answered HTTP 200 and **no execution started within 10
  minutes**; the next run worked in 33 s. The lab now polls 5 minutes, prints what the scheduler job reports, forces it
  once more and then starts the execution directly. (3) A shared project IAM policy can clash under concurrent edits
  (`... ETag ... did not match the current policy's ETag`): the lab retries the binding. (4) The first run turned the Workflows API on and its exit
  could not turn it off again: `gcloud services disable workflows.googleapis.com` is refused with reason
  `COMMON_SU_SERVICE_HAS_DEPENDENT_SERVICES` (`workflowexecutions.googleapis.com` depends on it), so the later runs
  found it on. It was turned off by hand with `--force` at about 03:58, and `run.sh` now passes `--force`.

## Open questions

1. The sandbox's `billingNotEnabled` refusal (chapter 3) was not shown live: it needs a second project without a
   billing account. Run it in a throwaway project, or quote the documentation.
2. `bq` CLI commands in the chapter text were not run on the recording machine (its `bq` is broken): run them
   once in Cloud Shell before print.
3. Chapters 18 and 19: `region-eu.INFORMATION_SCHEMA.TABLE_STORAGE` needs the project option `region-eu.enable_info_schema_storage` = TRUE (chapter 18 set it; it stays on). Even then the project owner is refused while a service account with Metadata Viewer and Job User reads it, and 70 minutes later it held no rows for Northlight's base tables (chapter 19). The chapters use `tables.get` (the owner was also refused in the spike and
   chapter 4). Try again in a few days.
4. Chapter 5: DONE 2026-12-18. The Data Transfer Service ran from Cloud Storage as a service account (Job User on
   the project, `WRITER` on the dataset, Object Viewer on the bucket): `labs/ch05/run_transfer.sh`.
5. Chapter 8: the interactive translation API (`v2alpha translateQuery`) returned `FailedPrecondition`. Try the
   console's interactive translator once, or drop the API from the chapter and show batch translation only.
6. Chapter 8: is `start_date` in the public data true UTC or London wall-clock time? Check TfL's published CSVs
   against the BigQuery rows for one BST day.
7. The Marketplace listing's own licence text for `london_bicycles` (needs a signed-in console); TfL's terms are
   confirmed (spike).

## Live checks after proofreading, chapters 1 to 16 (2026-12-18)

- **ch03** (`labs/ch03/verify_live.sh`, Cloud Shell): `bq --location=EU query --use_legacy_sql=false --dry_run` on
  `cycle_hire`: BigQuery CLI 2.1.42, "Query successfully validated ... will process 10275732558 bytes of data."
- **ch05/ch01** (`labs/ch05/verify_live.sh`): `london_bicycles` has an empty description and no licence text in its
  metadata; the Marketplace listing needs a signed-in console and was not read.
- **ch08** (`labs/ch08/verify_live.sh`): an interactive translation job (workflow with a `Teradata2BigQuery_Translation`
  task, SQL as a literal, `targetReturnLiterals`) COMPLETED in 3 s and returned `SELECT ... LIMIT 3` with
  RelationNotFound and MissingMetadataError report lines. `translateQuery` (v2alpha) answers HTTP 400
  `FAILED_PRECONDITION` "Precondition check failed." in both `eu` and `us`; the REST reference lists no such method.
- **ch10** (`labs/ch10/verify_gc.sh`, `verify_catalog.sh`): a refused first INSERT (7 s after the bucket grant) left
  196 data files, 1.52 GiB; after the retry 405 files, 3.15 GiB (day 0, 05:07 UTC; watched for 8 days). A catalog
  without a primary location has replica europe-west4 and is listed on the europe-west4 endpoint; `nl_ch10_lake`
  (replica EU) only on the global one. With `'gcp.biglake.bigquery-dml.enabled' = 'true'` in the Spark CREATE TABLE,
  BigQuery's INSERT was accepted (72,001 rows).
- **ch14** (`labs/ch14/verify_live.sh`): reusable column aliases took about 90 s to apply after `ALTER PROJECT` (three
  refusals, then accepted) and some seconds to go after `= NULL`. The Python UDF query's `external_service_costs`:
  `MANAGED_ROUTINE_EXECUTION`, 1,000 slot-ms, `SERVICES_SKU`. The billing export had no `MANAGED_ROUTINE_*` row yet
  (last usage hour exported 01:00 UTC); re-read after 2026-12-19 12:00 UTC with `py labs/ch14/verify_live.py billing`.
- **ch16** (`labs/ch16/verify_live.sh`, `verify_smart_tuning.sh`): no materialized view was considered for any base
  table query, the view unpartitioned or not, on demand, and not even for the materialized-views-use page's own
  example; JOBS gives no reason. SEARCH as an account with only Job User: "User does not have permission to query
  table"; with Data Viewer on the table, 167 rows. Straight after BI Engine was set to 0, the CURRENT_TIMESTAMP() query
  billed 10 MiB with BI Engine DISABLED, NO_RESERVATION (the recorded 0 did not recur).

## Live checks after proofreading, chapters 17 to 33 (2026-12-18)

Scripts in `labs/verify/` (one module per chapter, run with `bash labs/verify/run.sh <module> <step> ...`; each
docstring says what it makes, costs and deletes), outputs next to them.

- **ch18** (`ch18_storage.py`): `tables.get` has no fail-safe field (`num*` keys listed). `labs/ch18/storage.py` now
  reads fail-safe bytes from `TABLE_STORAGE` and prints n/a when the view refuses, so step 2's fail-safe column is no
  longer a silent 0; `run.out.txt` predates the fix. As the owner with `roles/bigquery.metadataViewer`, TABLE_STORAGE
  answered at once but listed only `northlight.vans`; without the role, ten refusals in five minutes. The role was
  granted again at 2026-12-18 04:53:21 UTC and **stays until the day-1 re-run**, on or after 2026-12-19 04:53 UTC:
  `bash labs/verify/run.sh ch18_storage read models revoke 2>&1 | tee labs/verify/ch18_storage_day1.out.txt`
  (`revoke` removes the grant).
- **ch19** (`ch19_money.py`): script parents are 226 jobs, 3.24 GiB and 1.05 slot-hours of the month to the recorded
  run; `labs/ch19/money.py` month() now prints them and the month without them. `query/scanned_bytes_billed` had points
  for only three of the eleven hours when read at 04:56 UTC; `query/statement_scanned_bytes_billed` showed a known
  query's minute 124 s after it ended. Re-read the hourly metric after 2026-12-18 10:30 UTC:
  `bash labs/verify/run.sh ch19_money metric`.
- **ch20** (`ch20_merge.py`): each incremental MERGE lists three `referenced_tables`.
- **ch21** (`ch21_dataform.py`): with Token Creator only, a workflow configuration's scheduled runs fail "ERROR code 7:
  The caller does not have permission to act as service account" and make no invocation (seen only in
  `recentScheduledExecutionRecords`); with Service Account User they run. `labs/ch21/orchestrate.py` now grants it. A
  repository linked to a git remote accepts a release schedule. Managed Airflow DCUs not measured (cost).
- **ch22** (`ch22_template.py`): the Pub/Sub to BigQuery flex template wrote 60 of 60 JSON readings; 4 minutes, 258
  vCPU-seconds.
- **ch24** (`ch24_reservations.py`): max 20 and baseline 20 refused; two continuous queries shared one 50-slot
  reservation (never above 50), 400 slot-minutes, USD 0.44. RESERVATIONS_TIMELINE had only half the minutes when read
  straight after; read it again half an hour later.
- **ch25** (`ch25_access.py`): WRITER on the view's dataset alone cannot replace an authorised view; Deny Admin is
  refused on a project. `labs/ch25/access.py` cleanup now retries the jobUser removal (an ETag clash once left a
  deleted account's binding, removed by hand).
- **ch26** (`ch26_security.py`): ROW_ACCESS_POLICIES keeps rows of deleted tables; FPE with a KMS-wrapped keyset and
  the DLP functions round-trip; in a Standard reservation every query on a table with row policies or column tags
  fails (InternalServerError), while AEAD, deterministic and FPE encryption run.
- **ch28** (`ch28_cleanrooms.py`): an `EU` clean room accepts `secureDcrEnabled: false` (omitted, it reads back true);
  the query template API flow reaches APPROVED once the routine is authorised and listed with restricted egress.
  `labs/ch28/sharing.py` now sends the field.
- **ch23** (`ch23_usage.py`): a batch's `approximateUsage` is empty for about a minute after it ends, then shows
  (0.237 DCU-hours for the chapter's batch).
- **ch19 metric** re-read at 07:40 UTC (`ch19_money_metric_reread.out.txt`): hours more than about six hours old now
  match JOBS; later hours still have no point.
- **Billing export and Catalog** (`billing_reads.py`, read 07:40 UTC, export to 03:00 UTC): lineage 3.91 DCU-hours
  (GBP 0.35) for the whole project from 2026-12-17 22:00; data quality 0.032 and profile 0.016 DCU-hours; the
  chapter 23 hour of batches 1.52 DCU-hours; no cross-region row yet for the chapter 29 copies (Catalog rate within
  Europe USD 0.02 a GiB); no BigQuery ML SKU in the Catalog and only "Analysis" in the chapter 30 hour.

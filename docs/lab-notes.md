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
  (`northlight/clients.py`), refreshed every 45 minutes, so they never pick up Application Default Credentials by
  surprise. The `bq` command-line tool is not used in the recorded runs (it is broken on the machine that recorded
  them); every step is Python or gcloud. The chapter text can still show `bq` commands, but they were NOT run here:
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
  with its own grants. **Not run here:** creating the service account and a project-level `bigquery.jobUser` grant
  was blocked by this session's safety rules, so the transfer run itself is an open question.
- ORC files written on Windows need a time zone database (`tzdata` in requirements.txt): pyarrow's ORC writer
  otherwise stops with "Time zone file /usr/share/zoneinfo/GMT does not exist".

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

## Chapter 7: change data capture (NOT run: paid session)

Not built or run in this session, as agreed: Datastream needs a source database. What the paid session will need,
from the outline and the spike:
- **Free part first (can run any time, no paid resource):** upserts and deletes through the Storage Write API into a
  table with a primary key (`PRIMARY KEY (membership_id) NOT ENFORCED`) and `max_staleness` (for example `INTERVAL
  15 MINUTE`), using the `_CHANGE_TYPE` pseudo-column (`UPSERT`, `DELETE`); then what CDC tables refuse (for example
  DML while changes are pending, a table without a primary key, the default stream type requirements) and `APPENDS`
  and `CHANGES` table functions. The data is ready: `northlight/gen.py` `membership_changes(day)` returns the day's
  inserts, updates and deletes, and the memberships snapshots are loaded (chapter 5).
- **Paid part:** a Cloud SQL for PostgreSQL instance in europe-west4 (smallest shared-core tier), flag
  `cloudsql.logical_decoding=on`, a replication user, a publication and a logical replication slot, the memberships
  and rentals tables filled from the generator; a Datastream source connection profile (IP allowlist or private
  connectivity) and a BigQuery destination profile (the spike created one in europe-west4 in 2.5 minutes); a stream
  in europe-west4 writing to a new `EU` dataset `northlight_cdc` (the spike's validate-only stream PASSED every
  BigQuery check for `EU`); then inserts, updates and deletes in PostgreSQL and the time until they show in BigQuery.
- APIs to enable for that session and disable after: `datastream.googleapis.com`, `sqladmin.googleapis.com` (check
  whether already enabled first). Estimate from the outline: about GBP 1 for about 2 hours. Tear down: stream, both
  profiles, Cloud SQL instance, the dataset, then disable the APIs.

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

## Open questions

1. The sandbox's `billingNotEnabled` refusal (chapter 3) was not shown live: it needs a second project without a
   billing account. Run it in a throwaway project, or quote the documentation.
2. `bq` CLI commands in the chapter text were not run on the recording machine (its `bq` is broken): run them
   once in Cloud Shell before print.
3. Chapters 18 and 19: `region-eu.INFORMATION_SCHEMA.TABLE_STORAGE` is refused for the project owner (spike and
   chapter 4, same day). Try again on another day or in another project; otherwise the chapters use `tables.get`.
4. Chapter 5: a Data Transfer Service run from Cloud Storage was not run. It needs a service account (create it,
   grant `bigquery.jobUser` on the project, `WRITER` on the dataset, `storage.objectViewer` on the bucket) or a
   console session. Run it once with the author's approval, or in the console, and record the run.
5. Chapter 8: the interactive translation API (`v2alpha translateQuery`) returned `FailedPrecondition`. Try the
   console's interactive translator once, or drop the API from the chapter and show batch translation only.
6. Chapter 8: is `start_date` in the public data true UTC or London wall-clock time? Check TfL's published CSVs
   against the BigQuery rows for one BST day.
7. Chapter 7: the free Write API CDC part can be run before the paid session (see chapter 7 above).
8. The Marketplace listing's own licence text for `london_bicycles` (needs a signed-in console); TfL's terms are
   confirmed (spike).

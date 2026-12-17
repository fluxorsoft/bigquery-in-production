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

## Open questions

1. The sandbox's `billingNotEnabled` refusal (chapter 3) was not shown live: it needs a second project without a
   billing account. Run it in a throwaway project, or quote the documentation.
2. `bq` CLI commands in the chapter text were not run on the recording machine (its `bq` is broken): run them
   once in Cloud Shell before print.
3. The Marketplace listing's own licence text for `london_bicycles` (needs a signed-in console); TfL's terms are
   confirmed (spike).

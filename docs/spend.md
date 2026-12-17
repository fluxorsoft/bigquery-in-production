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

**Running total (estimate): USD 0 billed so far; the kept base costs about USD 0.04 a month.**

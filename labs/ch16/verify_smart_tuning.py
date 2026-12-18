"""Chapter 16, live check after proofreading: is any base-table query rewritten to a materialized view in this
project? Google's own smart tuning example (materialized-views-use page): a store_sales table, the page's view, and
the two queries the page marks "Yes", each asked of the base table three times with the cache off.
(python labs/ch16/verify_smart_tuning.py run | teardown). Free (a few MiB), deletes its dataset."""
import json
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import run, size

P = config.PROJECT
DS = "nl_scratch_ch16"
T = f"{P}.{DS}.store_sales"


def _stats(job):
    q = job._properties.get("statistics", {}).get("query", {})
    return json.dumps(q.get("materializedViewStatistics") or "none")


def run_check():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    c.create_dataset(ds, exists_ok=True)
    run(c, f"""CREATE OR REPLACE TABLE `{T}` AS
        SELECT MOD(x, 50) AS store_id, MOD(x, 13) AS customer_id, IF(MOD(x, 3) = 0, NULL, MOD(x, 7)) AS promo_id,
               TIMESTAMP_ADD(TIMESTAMP '2020-06-01', INTERVAL MOD(x * 7919, 900 * 24) HOUR) AS sold_datetime,
               ROUND(MOD(x, 997) / 10, 2) AS net_profit, ROUND(MOD(x, 991) / 5, 2) AS net_paid
        FROM UNNEST(GENERATE_ARRAY(1, 2000)) AS a, UNNEST(GENERATE_ARRAY(0, 999)) AS b,
             UNNEST([a * 1000 + b]) AS x""", "store_sales: 2 million generated rows")
    run(c, f"""CREATE MATERIALIZED VIEW `{P}.{DS}.store_profit_mv` AS
        SELECT store_id, CAST(sold_datetime AS DATE) AS sold_date, SUM(net_profit) AS sum_profit
        FROM `{T}`
        WHERE CAST(sold_datetime AS DATE) >= '2021-01-01' AND promo_id IS NOT NULL
        GROUP BY 1, 2""", "the page's materialized view")
    t0 = time.time()
    while time.time() - t0 < 600:
        _, rows = run(c, f"""SELECT last_refresh_time FROM `{P}.{DS}.INFORMATION_SCHEMA.MATERIALIZED_VIEWS`
            WHERE table_name = 'store_profit_mv'""")
        if rows and rows[0].last_refresh_time:
            break
        time.sleep(15)
    print(f"  first refresh seen after {time.time() - t0:.0f} s")
    for label, q in (("page's 'Yes' query 1", f"""SELECT SUM(net_profit) AS sum_profit FROM `{T}`
                        WHERE CAST(sold_datetime AS DATE) >= '2021-01-01' AND promo_id IS NOT NULL"""),
                     ("page's 'Yes' query 2", f"""SELECT SUM(net_profit) AS sum_profit FROM `{T}`
                        WHERE CAST(sold_datetime AS DATE) >= '2022-01-01' AND promo_id IS NOT NULL"""),
                     ("page's 'No' query (reads net_paid)", f"""SELECT SUM(net_paid) AS sum_paid FROM `{T}`
                        WHERE CAST(sold_datetime AS DATE) >= '2021-01-01' AND promo_id IS NOT NULL""")):
        for i in range(3):
            dry = c.query(q, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
            job = c.query(q, job_config=bigquery.QueryJobConfig(use_query_cache=False, labels={"lab": "ch16"}))
            list(job.result())
            print(f"{label}, run {i + 1}: dry run would process {size(dry.total_bytes_processed)}; processed"
                  f" {size(job.total_bytes_processed)}, billed {size(job.total_bytes_billed)};"
                  f" materializedViewStatistics {_stats(job)}")
    print(f"the view itself: {size(c.get_table(f'{P}.{DS}.store_profit_mv').num_bytes)};"
          f" the base table {size(c.get_table(T).num_bytes)}")


def teardown():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"deleted {DS}; datasets named {DS}*: {[d.dataset_id for d in c.list_datasets() if d.dataset_id.startswith(DS)]}")


if __name__ == "__main__":
    {"run": run_check, "teardown": teardown}[sys.argv[1]]()

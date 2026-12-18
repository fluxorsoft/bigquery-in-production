"""Chapter 14, live checks after proofreading (python labs/ch14/verify_live.py <step>).

aliases: switch reusable column aliases on for the project in region-eu, rerun the classic alias query of step 2,
         then set the option back to NULL (free).
udf:     recreate the Python UDF of step 4 in a scratch dataset, call it on the same three trips, read the query's
         external_service_costs from INFORMATION_SCHEMA.JOBS, and the Python UDF rows (build and execution) from the
         billing export.
teardown: delete the scratch dataset and show the option is back to its default.
"""
import os
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, run

P = config.PROJECT
DS = "nl_scratch_ch14"
CORE = config.CORE
ALIAS_Q = f"""SELECT duration / 60 AS minutes, minutes * 2 AS doubled FROM `{P}.{CORE}.trips_history`
      WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-06-02' LIMIT 1"""


def _option(c):
    _, rows = run(c, f"""SELECT option_name, option_value FROM `region-eu`.INFORMATION_SCHEMA.PROJECT_OPTIONS
        WHERE option_name = 'reusable_column_aliases_mode'""")
    return {r.option_name: r.option_value for r in rows} or "not set"


def _try(c, sql, label, **cfg):
    try:
        return run(c, sql, label, **cfg)
    except exceptions.GoogleAPICallError as e:
        print(f"{label}: REFUSED {err(e)[:300]}")
        return None, None


def aliases():
    c = clients.bq()
    print(f"project option before: {_option(c)}")
    _try(c, ALIAS_Q, "classic alias query, option off", use_query_cache=False)
    run(c, f"""ALTER PROJECT `{P}` SET OPTIONS (`region-eu.reusable_column_aliases_mode` = "on")""",
        "ALTER PROJECT ... SET OPTIONS (`region-eu.reusable_column_aliases_mode` = \"on\")")
    print(f"project option after ALTER: {_option(c)}")
    try:
        # a project option can take a short while to reach every query; try for up to 10 minutes
        for i in range(21):
            job, rows = _try(c, ALIAS_Q, f"classic alias query, option on, try {i + 1}", use_query_cache=False)
            if rows is not None:
                print(f"  {dict(rows[0])}")
                break
            time.sleep(30)
    finally:
        run(c, f"""ALTER PROJECT `{P}` SET OPTIONS (`region-eu.reusable_column_aliases_mode` = NULL)""",
            "ALTER PROJECT ... SET OPTIONS (`region-eu.reusable_column_aliases_mode` = NULL)")
        print(f"project option after reset: {_option(c)}")
    _try(c, ALIAS_Q, "classic alias query, option reset", use_query_cache=False)


def udf():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    c.create_dataset(ds, exists_ok=True)
    t0 = time.time()
    run(c, f"""CREATE OR REPLACE FUNCTION `{P}.{DS}.heading_py`(dx FLOAT64, dy FLOAT64) RETURNS FLOAT64
      LANGUAGE python OPTIONS (entry_point = 'heading', runtime_version = 'python-3.11')
      AS r'''
import math
def heading(dx, dy):
    return (math.degrees(math.atan2(dx, dy)) + 360) % 360
'''""", "Python UDF (new dataset, so a new function)")
    print(f"  CREATE took {time.time() - t0:.1f} s on the clock")
    q = f"""SELECT h.rental_id,
        ROUND(`{P}.{DS}.heading_py`(e.longitude - s.longitude, e.latitude - s.latitude)) AS py_heading
      FROM `{P}.{CORE}.trips_history` AS h
      JOIN `{P}.{CORE}.stations` AS s ON s.id = h.start_station_id
      JOIN `{P}.{CORE}.stations` AS e ON e.id = h.end_station_id
      WHERE h.start_date >= TIMESTAMP '2022-06-01 08:00:00' AND h.start_date < TIMESTAMP '2022-06-01 08:01:00'
      ORDER BY h.rental_id LIMIT 3"""
    ids = []
    for n in (1, 2):
        job, rows = run(c, q, f"Python UDF on three trips, run {n}")
        ids.append(job.job_id)
        for r in rows:
            print(f"  trip {r.rental_id}: heading {r.py_heading}")
    time.sleep(20)
    job = c.query(f"""SELECT job_id, total_bytes_billed, total_slot_ms, TO_JSON_STRING(external_service_costs) AS esc
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS
        WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
          AND job_id IN UNNEST(@ids) ORDER BY creation_time""",
                  job_config=bigquery.QueryJobConfig(query_parameters=[
                      bigquery.ArrayQueryParameter("ids", "STRING", ids)]))
    for i, r in enumerate(job.result(), 1):
        print(f"JOBS, run {i}: total_bytes_billed={r.total_bytes_billed:,} total_slot_ms={r.total_slot_ms:,}")
        print(f"  external_service_costs={r.esc}")


def billing():
    """The Python UDF rows in the billing export (they arrive hours after the use)."""
    c = clients.bq()
    tables = [t.table_id for t in c.list_tables(f"{P}.billing_export") if t.table_id.startswith("gcp_billing_export_v1")]
    t = f"`{P}.billing_export.{tables[0]}`"
    job = c.query(f"""SELECT DATE(usage_start_time) AS day, sku.description AS sku,
          (SELECT value FROM UNNEST(labels) WHERE key = 'goog-bq-feature-type') AS feature,
          ROUND(SUM(usage.amount_in_pricing_units), 6) AS units, ANY_VALUE(usage.pricing_unit) AS unit,
          ROUND(SUM(cost), 6) AS cost, ANY_VALUE(currency) AS currency
        FROM {t}
        WHERE project.id = @p AND usage_start_time >= '2026-12-17'
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'goog-bq-feature-type'
                      AND value LIKE 'MANAGED_ROUTINE%')
        GROUP BY day, sku, feature ORDER BY day, feature""",
                  job_config=bigquery.QueryJobConfig(query_parameters=[
                      bigquery.ScalarQueryParameter("p", "STRING", P)], labels={"lab": "ch14"}))
    rows = list(job.result())
    print(f"billing export rows labelled goog-bq-feature-type = MANAGED_ROUTINE_*: {len(rows)}")
    for r in rows:
        print(f"  {r.day} {r.feature:26} {r.sku}: {r.units} {r.unit}, cost {r.cost} {r.currency}")
    job = c.query(f"""SELECT MAX(export_time) AS last_export FROM {t} WHERE project.id = @p""",
                  job_config=bigquery.QueryJobConfig(query_parameters=[
                      bigquery.ScalarQueryParameter("p", "STRING", P)], labels={"lab": "ch14"}))
    print(f"latest export_time for the project: {list(job.result())[0].last_export:%Y-%m-%d %H:%M} UTC")


def teardown():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"deleted {DS}; datasets named nl_scratch_ch14*: "
          f"{[d.dataset_id for d in c.list_datasets() if d.dataset_id.startswith('nl_scratch_ch14')]}")
    print(f"project option now: {_option(c)}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

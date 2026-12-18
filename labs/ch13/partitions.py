"""Chapter 13, partitioning and clustering: the steps run.sh calls one by one (python partitions.py <step>).

2021 from the real history in three layouts (none, partitioned by day, partitioned and clustered by start zone and
dock); pruning measured with bytes before and after; filters that keep or lose pruning; dry run against the real
bill; require_partition_filter; ingestion-time and integer-range partitions; the partition limits; and when
clustering beats partitioning.
"""
import os
import statistics
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, run, size, sql_file

P = config.PROJECT
HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.environ.get("BQP_LAB_START", "0")
DS = "nl_scratch_ch13"
CORE = config.CORE
LAYOUTS = {
    "trips_plain": "",
    "trips_by_day": "PARTITION BY DATE(start_date)",
    "trips_by_day_zone": "PARTITION BY DATE(start_date)\nCLUSTER BY start_zone_id, start_station_id",
}


def _t(name):
    return f"{P}.{DS}.{name}"


def _sql(f, **kw):
    return sql_file(os.path.join(HERE, f), scratch=DS, core=CORE, **kw)


def _try(c, sql, label, **cfg):
    try:
        return run(c, sql, label, **cfg)
    except exceptions.GoogleAPICallError as e:
        print(f"{label}: REFUSED {err(e)[:300]}")
        return None, None


def _median(c, sql, label, n=3):
    rs, rows = [], None
    for _ in range(n):
        job = c.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False, labels={"lab": "ch13"}))
        rows = list(job.result())
        rs.append((job.total_bytes_processed, job.total_bytes_billed, job.slot_millis or 0,
                   (job.ended - job.started).total_seconds()))
    print(f"  {label:42} processed {size(rs[0][0]):>10}  billed {size(rs[0][1]):>10}  slot_ms median"
          f" {statistics.median(x[2] for x in rs):>8,.0f}  elapsed median {statistics.median(x[3] for x in rs):.1f} s")
    return rows, rs[0]


def _dry(c, sql):
    job = c.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    return job.total_bytes_processed


def dataset():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    c.create_dataset(ds, exists_ok=True)
    print(f"scratch dataset {DS} in {config.BQ_LOCATION}")


def build():
    c = clients.bq()
    run(c, _sql("dock_zone.sql"), "dock_zone.sql: each dock's zone, once")
    for name, layout in LAYOUTS.items():
        run(c, _sql("trips_2021.sql", name=name, layout=layout), f"CTAS {name} ({layout.replace(chr(10), ', ') or 'no layout'})")
    for name in LAYOUTS:
        t = c.get_table(_t(name))
        print(f"  {name:18} {t.num_rows:,} rows, {size(t.num_bytes)}, partitioning"
              f" {t.time_partitioning.type_ if t.time_partitioning else None}, clustering {t.clustering_fields}")
    _, rows = run(c, f"""SELECT COUNT(*) AS partitions, MIN(total_rows) AS min_rows, MAX(total_rows) AS max_rows,
        ROUND(AVG(total_logical_bytes) / 1048576, 1) AS avg_mib
      FROM `{P}.{DS}.INFORMATION_SCHEMA.PARTITIONS` WHERE table_name = 'trips_by_day_zone'""",
                  "INFORMATION_SCHEMA.PARTITIONS")
    r = rows[0]
    print(f"  trips_by_day_zone: {r.partitions} partitions, {r.min_rows:,} to {r.max_rows:,} rows each,"
          f" {r.avg_mib} MiB on average")
    _, rows = run(c, f"""SELECT COUNT(*) AS partitions FROM `{P}.{CORE}.INFORMATION_SCHEMA.PARTITIONS`
      WHERE table_name = 'trips_history'""")
    print(f"  northlight.trips_history: {rows[0].partitions:,} daily partitions (2015 to 2023)")


def pruning():
    c = clients.bq()
    print("one zone, one week (q_zone_week.sql), 3 runs each, cache off:")
    ans = []
    for name in LAYOUTS:
        sql = _sql("q_zone_week.sql", name=name)
        rows, first = _median(c, sql, name)
        print(f"  {'':42} dry run estimate {size(_dry(c, sql))}")
        ans.append([tuple(r.values()) for r in rows])
    print(f"  same answer from all three: {all(a == ans[0] for a in ans)}; busiest hour {ans[0][0][0]}:00,"
          f" {ans[0][0][1]:,} trips")
    print("the same week on trips_by_day_zone, written four ways:")
    base = f"SELECT COUNT(*) AS trips FROM `{_t('trips_by_day_zone')}` WHERE start_zone_id = 'z-13' AND "
    for label, where in (
            ("TIMESTAMP range on start_date", "start_date >= TIMESTAMP '2021-06-07' AND start_date < TIMESTAMP '2021-06-14'"),
            ("DATE(start_date) BETWEEN", "DATE(start_date) BETWEEN '2021-06-07' AND '2021-06-13'"),
            ("FORMAT_TIMESTAMP(...) BETWEEN", "FORMAT_TIMESTAMP('%F', start_date) BETWEEN '2021-06-07' AND '2021-06-13'"),
            ("range from a subquery", "start_date >= (SELECT TIMESTAMP '2021-06-07') AND start_date < TIMESTAMP '2021-06-14'")):
        rows, _ = _median(c, base + where, label, n=1)
        print(f"  {'':42} dry run {size(_dry(c, base + where))}, answer {rows[0].trips:,}")


def require_filter():
    c = clients.bq()
    run(c, f"ALTER TABLE `{_t('trips_by_day_zone')}` SET OPTIONS (require_partition_filter = TRUE)",
        "ALTER TABLE ... require_partition_filter = TRUE")
    _try(c, f"SELECT COUNT(*) FROM `{_t('trips_by_day_zone')}` WHERE start_zone_id = 'z-13'", "no filter on start_date")
    _try(c, f"""SELECT COUNT(*) AS n FROM `{_t('trips_by_day_zone')}`
      WHERE start_zone_id = 'z-13' AND start_date >= TIMESTAMP '2021-12-01'""", "with a filter on start_date")
    _try(c, f"""SELECT COUNT(*) AS n FROM `{_t('trips_by_day_zone')}`
      WHERE start_zone_id = 'z-13' AND start_date IS NOT NULL""", "a filter that names start_date but prunes nothing")
    run(c, f"ALTER TABLE `{_t('trips_by_day_zone')}` SET OPTIONS (require_partition_filter = FALSE)")


def other_partitions():
    c = clients.bq()
    # ingestion time
    run(c, f"""CREATE OR REPLACE TABLE `{_t('dock_readings_ingest')}` (dock_id INT64, bikes INT64)
      PARTITION BY _PARTITIONDATE""", "CREATE TABLE ... PARTITION BY _PARTITIONDATE (ingestion time)")
    _try(c, f"INSERT INTO `{_t('dock_readings_ingest')}` VALUES (14, 12), (191, 3)", "INSERT without a column list")
    run(c, f"INSERT INTO `{_t('dock_readings_ingest')}` (dock_id, bikes) VALUES (14, 12), (191, 3)",
        "INSERT with a column list (lands in today's partition)")
    run(c, f"""INSERT INTO `{_t('dock_readings_ingest')}` (_PARTITIONTIME, dock_id, bikes)
      VALUES (TIMESTAMP '2026-12-01', 14, 30)""", "INSERT naming _PARTITIONTIME (a past day)")
    _, rows = run(c, f"""SELECT _PARTITIONDATE AS day, COUNT(*) AS n FROM `{_t('dock_readings_ingest')}`
      GROUP BY day ORDER BY day""")
    print("  " + ", ".join(f"{r.day}: {r.n} rows" for r in rows))
    # integer range: one partition per 50 dock ids
    run(c, f"""CREATE OR REPLACE TABLE `{_t('trips_by_dock_range')}`
      PARTITION BY RANGE_BUCKET(start_station_id, GENERATE_ARRAY(0, 1000, 50))
      AS SELECT * FROM `{_t('trips_by_day')}`""", "CTAS ... PARTITION BY RANGE_BUCKET(start_station_id, 0 to 1000 by 50)")
    _, rows = run(c, f"""SELECT partition_id, total_rows FROM `{P}.{DS}.INFORMATION_SCHEMA.PARTITIONS`
      WHERE table_name = 'trips_by_dock_range' ORDER BY partition_id""")
    print(f"  {len(rows)} partitions: " + ", ".join(f"{r.partition_id}={r.total_rows:,}" for r in rows[:6]) + ", ...")
    # the limits
    _try(c, f"""CREATE OR REPLACE TABLE `{_t('trips_by_hour')}` PARTITION BY TIMESTAMP_TRUNC(start_date, HOUR)
      AS SELECT * FROM `{_t('trips_by_day')}`""", "CTAS one partition per hour of 2021 (8,760)")
    _try(c, f"""CREATE OR REPLACE TABLE `{_t('trips_by_rental')}`
      PARTITION BY RANGE_BUCKET(rental_id, GENERATE_ARRAY(0, 200000000, 10000))
      AS SELECT * FROM `{_t('trips_by_day')}` WHERE FALSE""", "an integer range with 20,000 buckets")
    run(c, f"""CREATE OR REPLACE TABLE `{_t('trips_by_month')}` PARTITION BY TIMESTAMP_TRUNC(start_date, MONTH)
      CLUSTER BY start_zone_id, start_station_id AS SELECT * FROM `{_t('trips_by_day')}`""",
        "CTAS monthly partitions, clustered")


def cluster_vs_partition():
    c = clients.bq()
    print("one dock, the whole year (q_one_dock_year.sql), 3 runs each, cache off:")
    for name in ("trips_plain", "trips_by_day", "trips_by_day_zone", "trips_by_dock_range", "trips_by_month"):
        _median(c, _sql("q_one_dock_year.sql", name=name), name)
    zone = run(c, f"SELECT zone_id FROM `{_t('dock_zone')}` WHERE dock_id = 191")[1][0].zone_id
    print(f"one dock, the whole year, the filter naming its zone too (start_zone_id = '{zone}', the first"
          f" clustering column):")
    for name in ("trips_by_day_zone", "trips_by_month"):
        _median(c, _sql("q_one_dock_year.sql", name=name).replace(
            "WHERE start_station_id = 191", f"WHERE start_zone_id = '{zone}' AND start_station_id = 191"), name)
    print("one zone, one week again, on the monthly and dock-range layouts:")
    for name in ("trips_by_month", "trips_by_dock_range"):
        _median(c, _sql("q_zone_week.sql", name=name), name)
    # clustering on a small table
    run(c, f"""CREATE OR REPLACE TABLE `{_t('june_small')}` CLUSTER BY start_station_id AS
      SELECT * FROM `{_t('trips_plain')}` WHERE start_date >= TIMESTAMP '2021-06-01' AND start_date < TIMESTAMP '2021-06-08'""")
    t = c.get_table(_t("june_small"))
    print(f"a small clustered table ({t.num_rows:,} rows, {size(t.num_bytes)}):")
    _median(c, f"SELECT COUNT(*) FROM `{_t('june_small')}` WHERE start_station_id = 191", "june_small, one dock")
    # change the clustering of an existing table
    tb = c.get_table(_t("trips_by_day"))
    tb.clustering_fields = ["start_zone_id"]
    c.update_table(tb, ["clustering_fields"])
    print(f"clustering added to trips_by_day afterwards: {c.get_table(_t('trips_by_day')).clustering_fields}"
          f" (it applies to data written from now on; BigQuery re-clusters in the background, free)")


def jobs():
    c = clients.bq()
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)}) AND parent_job_id IS NULL
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch13')
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs, billed {r.billed or 0:,} bytes ({size(r.billed or 0)}),"
              f" slot time {(r.slot_ms or 0) / 3600000:.2f} slot-hours")


def teardown():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted")
    print(f"datasets named {DS}*: {[x.dataset_id for x in c.list_datasets() if x.dataset_id.startswith(DS)]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

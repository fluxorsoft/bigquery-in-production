"""Chapter 11, tables, types and nested data: the steps run.sh calls one by one (python types_nested.py <step>).

A scratch dataset with a default table expiry; Northlight's docks as one table with GEOGRAPHY, RANGE, STRUCT and
JSON; a view; primary and foreign keys that are not enforced (what that allows, and the join the optimiser drops);
GPS points flat and nested (one row per ride with its points inside); docks as points and zones as polygons.
"""
import datetime as dt
import os
import statistics
import sys
import time

from google.api_core import exceptions
from google.cloud import bigquery

from northlight import clients, config, gen
from northlight.clients import err, run, size, sql_file

P = config.PROJECT
HERE = os.path.dirname(os.path.abspath(__file__))
RUN = os.environ.get("BQP_LAB_START", "0")
DS = "nl_scratch_ch11"
CORE = config.CORE


def _t(name):
    return f"{P}.{DS}.{name}"


def _sql(name, **kw):
    return sql_file(os.path.join(HERE, name), scratch=DS, **kw)


def _try(c, sql, label, **cfg):
    try:
        return run(c, sql, label, **cfg)
    except exceptions.GoogleAPICallError as e:
        print(f"{label}: REFUSED {err(e)[:300]}")
        return None, None


def _median(c, sql, label, n=3):
    rs, rows = [], None
    for _ in range(n):
        job = c.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False, labels={"lab": "ch11"}))
        rows = list(job.result())
        rs.append((job.total_bytes_billed, job.total_bytes_processed, job.slot_millis or 0,
                   (job.ended - job.started).total_seconds(), len(job.query_plan)))
    print(f"  {label:28} processed {size(rs[0][1]):>9} billed {size(rs[0][0]):>9}  slot_ms "
          f"{' / '.join(f'{x[2]:,}' for x in rs)} (median {statistics.median(x[2] for x in rs):,.0f})"
          f"  elapsed median {statistics.median(x[3] for x in rs):.1f} s  stages {rs[0][4]}")
    return rows


def dataset():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    ds.default_table_expiration_ms = 24 * 3600 * 1000
    ds.description = "Chapter 11 scratch: deleted at the end of the lab"
    d = c.create_dataset(ds, exists_ok=True)
    print(f"dataset {DS}: location {d.location}, storage billing {d.storage_billing_model},"
          f" default table expiry {d.default_table_expiration_ms // 3600000} h, labels {d.labels}")


def docks():
    c = clients.bq()
    run(c, _sql("docks.sql", core=CORE), "CREATE TABLE docks (GEOGRAPHY, RANGE, STRUCT, JSON, PRIMARY KEY)")
    t = c.get_table(_t("docks"))
    print(f"docks: {t.num_rows} rows; columns and types:")
    for f in t.schema:
        sub = f"<{', '.join(f'{x.name} {x.field_type}' for x in f.fields)}>" if f.fields else ""
        rng = f"<{f.range_element_type.element_type}>" if getattr(f, "range_element_type", None) else ""
        print(f"  {f.name:13} {f.field_type}{sub}{rng} {f.mode}")
    print(f"  table constraints: primary key {t.table_constraints.primary_key.columns}")
    _, rows = run(c, _sql("types_tour.sql"), "types_tour.sql")
    for r in rows:
        print(f"  {dict(r)}")
    _, rows = run(c, """SELECT 0.1 + 0.2 = 0.3 AS float_equal, NUMERIC '0.1' + NUMERIC '0.2' = NUMERIC '0.3' AS numeric_equal,
        INTERVAL 1420 SECOND AS ride, EXTRACT(MINUTE FROM INTERVAL 1420 SECOND) AS minutes_part,
        JSON '{"brake": "ok", "gears": 7}'.gears AS json_field, TYPEOF(JSON '{"gears": 7}'.gears) AS its_type""",
                  "money and time types")
    print(f"  {dict(rows[0])}")
    _, rows = run(c, f"""SELECT COUNT(*) AS docks, COUNTIF(RANGE_END(in_service) IS NULL) AS in_service_now,
        COUNTIF(zone_id IS NULL) AS outside_every_zone FROM `{_t('docks')}`""")
    print(f"  {dict(rows[0])}")


def view():
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE VIEW `{_t('docks_in_service')}`
      OPTIONS (description = 'Docks still in service, without the raw source fields') AS
      SELECT dock_id, name, zone_id, location, capacity.docks AS docks
      FROM `{_t('docks')}` WHERE RANGE_END(in_service) IS NULL""", "CREATE VIEW docks_in_service")
    job, rows = run(c, f"SELECT COUNT(*) AS n FROM `{_t('docks_in_service')}`", "SELECT from the view")
    print(f"  {rows[0].n} docks in service; a view stores no rows: the query reads docks")


def keys():
    c = clients.bq()
    run(c, f"""CREATE OR REPLACE TABLE `{_t('trips_june')}` PARTITION BY DATE(start_date) AS
      SELECT rental_id, bike_id, duration, start_date, start_station_id, end_station_id
      FROM `{P}.{CORE}.trips_history`
      WHERE start_date >= TIMESTAMP '2022-06-01' AND start_date < TIMESTAMP '2022-07-01'""",
        "trips_june: June 2022 from the real history")
    # a primary key that is not enforced accepts a duplicate
    run(c, f"""INSERT INTO `{_t('docks')}` (dock_id, name, zone_id, loaded_at)
      SELECT dock_id, name, zone_id, CURRENT_TIMESTAMP() FROM `{_t('docks')}` WHERE dock_id = 14""",
        "INSERT a second row for dock 14")
    _, rows = run(c, f"SELECT COUNT(*) AS n, COUNT(DISTINCT dock_id) AS ids FROM `{_t('docks')}`")
    print(f"  docks: {rows[0].n} rows, {rows[0].ids} distinct ids: the NOT ENFORCED primary key let it in")
    q = f"""SELECT COUNT(*) AS trips FROM `{_t('trips_june')}` AS t
      JOIN `{_t('docks')}` AS d ON t.start_station_id = d.dock_id"""
    _, rows = run(c, q, "trips joined to docks, with the duplicate", use_query_cache=False)
    print(f"  {rows[0].trips:,} trips (a duplicate dock doubles its trips in a join)")
    run(c, f"""DELETE FROM `{_t('docks')}` WHERE dock_id = 14 AND in_service IS NULL""", "DELETE the duplicate")
    _, rows = run(c, f"""SELECT COUNTIF(d.dock_id IS NULL) AS no_dock, COUNT(*) AS trips
      FROM `{_t('trips_june')}` AS t LEFT JOIN `{_t('docks')}` AS d ON t.start_station_id = d.dock_id""")
    print(f"  June 2022: {rows[0].trips:,} trips; {rows[0].no_dock:,} start at a station id that is not in docks")
    # the same join before and after a foreign key
    print("the inner join, only trip columns used, before and after a NOT ENFORCED foreign key:")
    q = f"""SELECT COUNT(*) AS trips, COUNT(DISTINCT t.bike_id) AS bikes FROM `{_t('trips_june')}` AS t
      JOIN `{_t('docks')}` AS d ON t.start_station_id = d.dock_id"""
    before = _median(c, q, "no foreign key")
    run(c, f"""ALTER TABLE `{_t('trips_june')}` ADD CONSTRAINT fk_start_dock
      FOREIGN KEY (start_station_id) REFERENCES `{_t('docks')}`(dock_id) NOT ENFORCED""", "ALTER TABLE ADD FOREIGN KEY")
    after = _median(c, q, "foreign key declared")
    print(f"  answer before: {before[0].trips:,} trips, {before[0].bikes:,} bikes;"
          f" after: {after[0].trips:,} trips, {after[0].bikes:,} bikes")
    _, rows = run(c, f"""SELECT table_name, constraint_name, constraint_type, enforced
      FROM `{P}.{DS}.INFORMATION_SCHEMA.TABLE_CONSTRAINTS` ORDER BY table_name""")
    for r in rows:
        print(f"  {r.table_name}: {r.constraint_name} {r.constraint_type} enforced={r.enforced}")


def nested():
    c = clients.bq()
    rows = c.query(f"SELECT id, name, latitude, longitude, docks_count, removal_date FROM `{P}.{CORE}.stations`",
                   job_config=bigquery.QueryJobConfig(labels={"lab": "ch11"})).result()
    sts = gen.active_stations(dict(r) for r in rows)
    out = []
    t0 = time.time()
    for start in (dt.datetime(2026, 12, 14, 8, 0, tzinfo=gen.UTC), dt.datetime(2026, 12, 14, 17, 30, tzinfo=gen.UTC)):
        for p in gen.positions(start, ticks=180, n_vehicles=1000, every_s=10, stations=sts):
            p["ride_id"] = f"{p['vehicle_id']}-{start:%H%M}"
            p["ts"] = p["ts"].isoformat()
            out.append(p)
    vs = {p["vehicle_id"] for p in out}
    print(f"generated {len(out):,} GPS points: {len(vs):,} e-bikes and scooters (one per active dock), two 30-minute"
          f" rides each, a point every 10 s ({time.time() - t0:.0f} s)")
    schema = [bigquery.SchemaField("ride_id", "STRING"), bigquery.SchemaField("vehicle_id", "INT64"),
              bigquery.SchemaField("vehicle_type", "STRING"), bigquery.SchemaField("ts", "TIMESTAMP"),
              bigquery.SchemaField("lat", "FLOAT64"), bigquery.SchemaField("lon", "FLOAT64"),
              bigquery.SchemaField("speed_kmh", "FLOAT64"), bigquery.SchemaField("battery_pct", "INT64")]
    job = c.load_table_from_json(out, _t("positions_flat"), job_config=bigquery.LoadJobConfig(
        schema=schema, write_disposition="WRITE_TRUNCATE", clustering_fields=["vehicle_id"], labels={"lab": "ch11"}))
    job.result()
    print(f"positions_flat: {job.output_rows:,} rows loaded (load jobs are free)")
    run(c, _sql("rides_nested.sql"), "rides_nested.sql: CREATE TABLE ... ARRAY_AGG(STRUCT(...))")
    for name in ("positions_flat", "rides_nested"):
        t = c.get_table(_t(name))
        print(f"  {name:15} {t.num_rows:>8,} rows  {size(t.num_bytes):>9} logical")
    t = c.get_table(_t("rides_nested"))
    pts = next(f for f in t.schema if f.name == "points")
    print(f"  rides_nested.points: {pts.field_type} {pts.mode} of <{', '.join(f'{x.name} {x.field_type}' for x in pts.fields)}>")
    print("ride length (ST_MAKELINE, ST_LENGTH) and lowest battery, three runs each, cache off:")
    a = _median(c, _sql("ride_length_flat.sql"), "flat: GROUP BY ride_id")
    b = _median(c, _sql("ride_length_nested.sql"), "nested: UNNEST(points)")
    print(f"  flat answer:   {[tuple(r.values()) for r in a]}")
    print(f"  nested answer: {[tuple(r.values()) for r in b]}")
    _, rows = run(c, f"""SELECT ride_id, ARRAY_LENGTH(points) AS n_points, points[OFFSET(0)].ts AS first_ts,
        points[ORDINAL(ARRAY_LENGTH(points))].battery_pct AS last_battery
      FROM `{_t('rides_nested')}` ORDER BY ride_id LIMIT 2""", "reading inside the array: OFFSET and ORDINAL")
    for r in rows:
        print(f"  {dict(r)}")


def geography():
    c = clients.bq()
    _, rows = run(c, _sql("zones_geo.sql", core=CORE), "zones_geo.sql: ST_CONTAINS, ST_AREA")
    for r in rows:
        print(f"  {r.zone_id} {r.name:22} {r.km2:>6} km2  {r.docks:>3} docks  {r.rides_june_2022:>7,} rides"
              f"  busiest: {r.busiest_dock}")
    _, rows = run(c, f"""SELECT b.dock_id, b.name, ROUND(ST_DISTANCE(a.location, b.location)) AS metres
      FROM `{_t('docks')}` AS a JOIN `{_t('docks')}` AS b
        ON ST_DWITHIN(a.location, b.location, 400) AND a.dock_id != b.dock_id
      WHERE a.dock_id = 191 ORDER BY metres""", "docks within 400 m of dock 191 (ST_DWITHIN, ST_DISTANCE)")
    for r in rows:
        print(f"  {r.dock_id:>4} {r.name:45} {r.metres:>5.0f} m")


def jobs():
    c = clients.bq()
    _, rows = run(c, f"""SELECT job_type, COUNT(*) AS jobs, SUM(total_bytes_billed) AS billed,
          SUM(total_slot_ms) AS slot_ms FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER
        WHERE creation_time >= TIMESTAMP_SECONDS({int(RUN)})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) WHERE key = 'lab' AND value = 'ch11')
        GROUP BY job_type ORDER BY job_type""")
    for r in rows:
        print(f"  {r.job_type}: {r.jobs} jobs, billed {r.billed or 0:,} bytes ({size(r.billed or 0)}),"
              f" slot time {(r.slot_ms or 0) / 3600000:.2f} slot-hours")


def teardown():
    clients.bq().delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted")
    print(f"datasets named {DS}*: {[x.dataset_id for x in clients.bq().list_datasets() if x.dataset_id.startswith(DS)]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()

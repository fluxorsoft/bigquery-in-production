"""The fleet team's Spark job (chapter 10): vehicle telemetry from Northlight's generator, written as an Apache
Iceberg table through the Lakehouse runtime catalog's Iceberg REST endpoint. Runs as a serverless Spark batch; the
catalog is configured in the batch properties as `lake` (see open_tables.py, step spark)."""
import datetime as dt
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from northlight import gen

start = dt.datetime.fromisoformat(sys.argv[1])          # the first reading, e.g. 2026-12-17T08:00:00+00:00
spark = SparkSession.builder.appName("northlight-fleet-telemetry").getOrCreate()
print("spark", spark.version)

SCHEMA = T.StructType([
    T.StructField("vehicle_id", T.LongType(), False), T.StructField("vehicle_type", T.StringType()),
    T.StructField("ts", T.TimestampType(), False), T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()), T.StructField("speed_kmh", T.DoubleType()),
    T.StructField("battery_pct", T.LongType())])


def batch(at, ticks):
    rows = [(e["vehicle_id"], e["vehicle_type"], e["ts"], e["lat"], e["lon"], e["speed_kmh"], e["battery_pct"])
            for e in gen.positions(at, ticks=ticks, n_vehicles=200, every_s=10)]
    return spark.createDataFrame(rows, SCHEMA)


spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.fleet")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.fleet.telemetry (
    vehicle_id BIGINT NOT NULL, vehicle_type STRING, ts TIMESTAMP NOT NULL, lat DOUBLE, lon DOUBLE,
    speed_kmh DOUBLE, battery_pct BIGINT)
  USING iceberg PARTITIONED BY (days(ts))
  TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')""")
print("namespaces:", [r[0] for r in spark.sql("SHOW NAMESPACES IN lake").collect()])

t0 = time.time()
df = batch(start, 180)                         # 30 minutes of readings, every 10 s, 200 vehicles
df.writeTo("lake.fleet.telemetry").append()
print(f"append 1: {df.count()} rows in {time.time() - t0:.1f} s")
t0 = time.time()
df2 = batch(start + dt.timedelta(minutes=30), 180)
df2.writeTo("lake.fleet.telemetry").append()
print(f"append 2: {df2.count()} rows in {time.time() - t0:.1f} s")

print("rows in the table:", spark.table("lake.fleet.telemetry").count())
for r in spark.sql("SELECT snapshot_id, operation, summary['added-records'] AS added, summary['total-records'] AS total"
                   " FROM lake.fleet.telemetry.snapshots ORDER BY committed_at").collect():
    print(f"snapshot {r.snapshot_id}: {r.operation}, added {r.added}, total {r.total}")
for r in spark.sql("SELECT file_path, record_count, file_size_in_bytes FROM lake.fleet.telemetry.files").collect():
    print(f"data file {r.file_path.split('/')[-1][:60]}: {r.record_count} rows, {r.file_size_in_bytes} bytes")
for r in spark.sql("SELECT vehicle_type, COUNT(*) AS n, ROUND(AVG(speed_kmh), 1) AS kmh, MIN(battery_pct) AS low"
                   " FROM lake.fleet.telemetry GROUP BY vehicle_type ORDER BY vehicle_type").collect():
    print(f"spark reads back: {r.vehicle_type} {r.n} readings, {r.kmh} km/h on average, lowest battery {r.low}%")
spark.stop()

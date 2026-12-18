"""Chapter 23: a PySpark job for Managed Service for Apache Spark (serverless). It reads the real trip history
through the Spark BigQuery connector (the Storage Read API), works out how hard each bike has been ridden, and
writes one row per bike back to BigQuery with the direct write method (the Storage Write API, no bucket).

Arguments: PROJECT OUTPUT_TABLE (dataset.table)
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F

project, out_table = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.appName("northlight-ch23-bike-wear").getOrCreate()
print(f"Spark {spark.version}", flush=True)

t0 = time.time()
trips = (spark.read.format("bigquery")
         .option("table", f"{project}.northlight.trips_history")
         .load()
         .select("bike_id", "duration", "start_date", "end_station_id"))   # only these columns are read
n = trips.count()
print(f"read {n:,} trips through the Storage Read API in {time.time() - t0:.1f} s;"
      f" {trips.rdd.getNumPartitions()} read streams", flush=True)

t1 = time.time()
wear = (trips.where(F.col("bike_id").isNotNull())
        .groupBy("bike_id")
        .agg(F.count("*").alias("trips"),
             F.round(F.sum("duration") / 3600, 1).alias("ride_hours"),
             F.min("start_date").alias("first_trip"),
             F.max("start_date").alias("last_trip"),
             F.sum(F.when(F.col("end_station_id").isNull(), 1).otherwise(0)).alias("trips_without_end_dock"))
        .withColumn("hours_per_active_day",
                    F.round(F.col("ride_hours") / F.greatest(F.datediff("last_trip", "first_trip"), F.lit(1)), 3))
        .cache())
bikes = wear.count()
print(f"aggregated {bikes:,} bikes in {time.time() - t1:.1f} s", flush=True)
for r in wear.orderBy(F.desc("ride_hours")).limit(5).collect():
    print(f"  bike {r.bike_id}: {r.trips:,} trips, {r.ride_hours:,} hours, {r.first_trip:%Y-%m-%d} to"
          f" {r.last_trip:%Y-%m-%d}", flush=True)

t2 = time.time()
# After the groupBy the data sits in 200 shuffle partitions; written as it is, that is 200 write streams for 32,000
# rows (the first run took 122 s to write). Four partitions are plenty for a table this size.
(wear.coalesce(4).write.format("bigquery")
 .option("writeMethod", "direct")
 .mode("overwrite")
 .save(f"{project}.{out_table}"))
print(f"wrote {bikes:,} rows to {out_table} (direct write) in {time.time() - t2:.1f} s;"
      f" whole job {time.time() - t0:.1f} s", flush=True)
spark.stop()

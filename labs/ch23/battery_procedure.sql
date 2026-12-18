-- Chapter 23: a Spark stored procedure. The PySpark code lives in BigQuery and runs on serverless Spark when you
-- CALL it. Battery health from the vehicles' position telemetry: how fast each e-bike or scooter loses charge.
CREATE OR REPLACE PROCEDURE `{project}.{scratch}.battery_health`()
WITH CONNECTION `{connection}`
OPTIONS (engine = 'SPARK', runtime_version = '{runtime}')
LANGUAGE PYTHON AS R"""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("northlight-ch23-battery-health").getOrCreate()
pos = (spark.read.format("bigquery")
       .option("table", "{project}.{landing}.vehicle_positions").load())
health = (pos.groupBy("vehicle_id", "vehicle_type")
          .agg(F.count("*").alias("readings"),
               F.max("battery_pct").alias("battery_first"),
               F.min("battery_pct").alias("battery_last"),
               ((F.max(F.unix_timestamp("ts")) - F.min(F.unix_timestamp("ts"))) / 60).alias("minutes"))
          .withColumn("pct_per_hour",
                      F.round((F.col("battery_first") - F.col("battery_last")) * 60 / F.greatest(F.col("minutes"), F.lit(1)), 2))
          .withColumn("needs_check", F.col("pct_per_hour") > 10))
(health.write.format("bigquery").option("writeMethod", "direct").mode("overwrite")
 .save("{project}.{scratch}.ch23_battery_health"))
print("vehicles:", health.count())
""";

"""Bài tập module 6 (yellow 11/2025)."""
import glob
import os

from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[4]").appName("hw6")
         .config("spark.driver.memory", "2g").config("spark.ui.showConsoleProgress", "false").config("spark.sql.shuffle.partitions", 8).getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.parquet("/data/raw/tlc/yellow_tripdata_2025-11.parquet")

print("Q1 phiên bản:", spark.version)
out = "/data/spark/yellow_2025_11"
df.repartition(4).write.mode("overwrite").parquet(out)
sizes = [os.path.getsize(f) / 2**20 for f in glob.glob(out + "/*.parquet")]
print(f"Q2 cỡ trung bình 1 file: {sum(sizes)/len(sizes):.1f} MB ({len(sizes)} file)")
print("Q3 chuyến ngày 15/11:", df.filter(F.to_date("tpep_pickup_datetime") == "2025-11-15").count())
hours = (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 3600
print("Q4 chuyến dài nhất (giờ):", round(df.agg(F.max(hours)).first()[0], 1))
print("Q5 Spark UI: cổng 4040")
zones = spark.read.csv("/data/raw/taxi_zone_lookup.csv", header=True)
df.join(F.broadcast(zones), df.PULocationID == zones.LocationID).groupBy("Zone").count().orderBy("count", "Zone").show(5, False)

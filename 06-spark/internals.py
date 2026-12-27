"""Phần đáng tiền của module Spark: shuffle, broadcast join, skew. Đọc plan thay vì học API.

Thêm `--ui` để giữ session, mở http://localhost:4040 xem DAG/stage.
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[4]").appName("internals")
         .config("spark.driver.memory", "2g").config("spark.sql.shuffle.partitions", 8)
         .config("spark.ui.showConsoleProgress", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
trips = spark.read.parquet("/data/raw/yellow_2024/*.parquet").select("PULocationID", "total_amount")  # chỉ cột cần
zones = spark.read.csv("/data/raw/taxi_zone_lookup.csv", header=True, inferSchema=True)


def plan(df, *keep):
    text = df._jdf.queryExecution().executedPlan().toString()
    for line in text.splitlines():
        if any(k in line for k in keep):
            print("   ", line.strip()[:130])


def timed(label, df):
    t = time.time()
    df.write.format("noop").mode("overwrite").save()  # chạy hết job mà không tốn công ghi
    print(f"  {label}: {time.time()-t:.1f}s")


print("\n1) LAZY: transformation không chạy gì, action mới chạy")
t = time.time(); f = trips.filter("total_amount > 100").select("PULocationID"); print(f"  filter+select: {time.time()-t:.3f}s")
t = time.time(); f.count(); print(f"  count()      : {time.time()-t:.1f}s")

print("\n2) GROUP BY = partial agg trên từng partition -> shuffle (Exchange) -> final agg")
g = trips.groupBy("PULocationID").agg(F.sum("total_amount"))
plan(g, "HashAggregate", "Exchange")

print("\n3) JOIN: cùng kết quả, hai chiến lược")
on = trips.PULocationID == zones.LocationID
bj = trips.join(F.broadcast(zones), on)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
smj = trips.join(zones.hint("merge"), on)
print("  broadcast:"); plan(bj, "Join", "Exchange")
print("  sort-merge:"); plan(smj, "Join", "Exchange", "Sort ")
timed("broadcast join  (không shuffle bảng lớn)", bj)
timed("sort-merge join (shuffle + sort cả hai) ", smj)

print("\n4) SKEW: vài key chiếm phần lớn dữ liệu -> 1 task chạy mãi không xong")
total = trips.count()
for r in trips.groupBy("PULocationID").count().orderBy(F.desc("count")).limit(5).collect():
    print(f"  zone {r[0]}: {r[1]/total:.1%}")

if "--ui" in sys.argv:
    input("Mở http://localhost:4040, Enter để thoát...")

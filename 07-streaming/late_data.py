"""Streaming mất bao nhiêu dữ liệu so với batch? So tổng trong Postgres (Flink ghi) với parquet gốc."""
import duckdb
import psycopg

SRC = "'/data/raw/tlc/green_tripdata_2025-10.parquet'"
con = duckdb.connect()
total, tips = con.execute(f"SELECT count(*), sum(tip_amount) FROM {SRC}").fetchone()
late, = con.execute(f"""SELECT count(*) FROM (SELECT lpep_pickup_datetime AS ts,
        max(lpep_pickup_datetime) OVER (ORDER BY file_row_number ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS seen
        FROM read_parquet({SRC}, file_row_number=true)) WHERE ts < seen - INTERVAL 5 SECOND""").fetchone()
with psycopg.connect("postgresql://root:root@postgres:5432/ny_taxi") as pg:
    s_trips, = pg.execute("SELECT sum(num_trips) FROM pickups_5min").fetchone()
    s_tips, = pg.execute("SELECT sum(total_tips) FROM tips_hourly").fetchone()
print(f"message đến trễ hơn watermark (> 5s) : {late:,} / {total:,}")
print(f"số chuyến  batch {total:>9,}   stream {int(s_trips):>9,}   thiếu {1 - int(s_trips)/total:.1%}")
print(f"tổng tip   batch {tips:>9,.0f}   stream {s_tips:>9,.0f}   thiếu {1 - s_tips/tips:.1%}")
print("batch, cửa sổ 5 phút đông nhất:", con.execute(f"""SELECT PULocationID, count(*) n, time_bucket(INTERVAL 5 MINUTE, lpep_pickup_datetime) w
      FROM {SRC} GROUP BY 1, 3 ORDER BY 2 DESC LIMIT 1""").fetchone())
print("batch, giờ nhiều tip nhất     :", con.execute(f"""SELECT date_trunc('hour', lpep_pickup_datetime), round(sum(tip_amount), 2)
      FROM {SRC} GROUP BY 1 ORDER BY 2 DESC LIMIT 1""").fetchone())

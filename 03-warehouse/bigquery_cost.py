"""Bài tập module 3, không cần GCP.

BigQuery on-demand tính tiền theo byte LOGIC của các cột bị quét: số dòng × kích thước kiểu
(INT64/FLOAT64/TIMESTAMP = 8 byte), sau khi đã cắt partition. Nên con số "estimated bytes" tính tay được.
"""
import duckdb

con = duckdb.connect()
con.execute("CREATE VIEW t AS SELECT * FROM '/data/raw/yellow_2024/*.parquet'")
MB = 2**20
q = lambda s: con.execute(s).fetchone()[0]

rows = q("SELECT count(*) FROM t")
in_range = q("""SELECT count(*) FROM t
                WHERE tpep_dropoff_datetime >= '2024-03-01' AND tpep_dropoff_datetime < '2024-03-16'""")
print(f"Q1 số dòng                        : {rows:,}")
print(f"Q2 DISTINCT PULocationID          : external 0 MB (không ước lượng được) / native {rows*8/MB:.2f} MB")
print(f"Q3 thêm DOLocationID              : {rows*16/MB:.2f} MB, gấp đôi vì là columnar")
print(f"Q4 fare_amount = 0                : {q('SELECT count(*) FROM t WHERE fare_amount = 0'):,}")
print(f"Q6 VendorID + dropoff, 01-15/03   : không partition {rows*16/MB:.2f} MB / partition theo ngày {in_range*16/MB:.2f} MB")
print("Q9 count(*)                       : 0 B, đọc từ metadata")

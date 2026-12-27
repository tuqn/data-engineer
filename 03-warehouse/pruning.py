"""Vì sao partition + cluster làm query rẻ: xem tận mắt trên Parquet bằng DuckDB."""
import re
import shutil
from pathlib import Path

import duckdb

OUT = Path("/data/warehouse")
con = duckdb.connect(config={"memory_limit": "3GB", "temp_directory": "/data/tmp"})
SRC = "'/data/raw/yellow_2024/*.parquet'"

if not (OUT / "clustered").exists():
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True)
    con.execute(f"COPY (SELECT * FROM {SRC}) TO '{OUT}/flat.parquet'")
    # PARTITION BY ngày trả khách + CLUSTER BY VendorID: mỗi ngày một thư mục, bên trong đã sort
    con.execute(f"""COPY (SELECT *, tpep_dropoff_datetime::date AS d FROM {SRC}
                          WHERE tpep_dropoff_datetime >= '2024-01-01' AND tpep_dropoff_datetime < '2024-07-01'
                          ORDER BY d, VendorID)
                    TO '{OUT}/clustered' (FORMAT parquet, PARTITION_BY (d))""")

print("== Dung lượng từng cột trong Parquet (columnar: chỉ trả tiền cột mình đọc)")
con.sql(f"""SELECT path_in_schema AS col, round(sum(total_compressed_size)/1e6, 1) AS mb
            FROM parquet_metadata('{OUT}/flat.parquet') GROUP BY 1 ORDER BY 2 DESC LIMIT 6""").show()

QUERIES = {
    "flat (1 file)": f"SELECT DISTINCT VendorID FROM '{OUT}/flat.parquet' "
                     "WHERE tpep_dropoff_datetime >= '2024-03-01' AND tpep_dropoff_datetime < '2024-03-16'",
    "partition theo ngày": f"SELECT DISTINCT VendorID FROM read_parquet('{OUT}/clustered/*/*.parquet', hive_partitioning=true) "
                           "WHERE d BETWEEN DATE '2024-03-01' AND DATE '2024-03-15'",
}
for name, sql in QUERIES.items():
    plan = con.execute("EXPLAIN ANALYZE " + sql).fetchone()[1]
    files = re.search(r"(?:Scanning|Total) Files[^\d]*([\d/]+)", plan)
    ms = min(con.execute("EXPLAIN ANALYZE " + sql).fetchone()[1].split("Total Time: ")[1].split("s")[0] for _ in range(3))
    print(f"{name:22} file đọc: {files.group(1) if files else '1':8} thời gian: {ms}s")
print("\nMuốn xem plan đầy đủ: thêm EXPLAIN ANALYZE trước query trong python hoặc duckdb CLI.")

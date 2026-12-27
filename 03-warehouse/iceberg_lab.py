"""Lakehouse trong 60 dòng: Iceberg = file Parquet + metadata + 1 con trỏ atomic nằm ở catalog."""
import shutil

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.types import StringType

ROOT = "/data/iceberg"
shutil.rmtree(ROOT, ignore_errors=True)
__import__("os").makedirs(ROOT)
catalog = SqlCatalog("local", uri=f"sqlite:///{ROOT}/catalog.db", warehouse=f"file://{ROOT}")
catalog.create_namespace("taxi")

cols = ["VendorID", "tpep_pickup_datetime", "PULocationID", "total_amount"]
jan, feb = (pq.read_table(f"/data/raw/yellow_2024/2024-0{m}.parquet", columns=cols).slice(0, 100_000) for m in (1, 2))
count = lambda **kw: catalog.load_table("taxi.trips").scan(**kw).to_arrow().num_rows

t = catalog.create_table("taxi.trips", schema=jan.schema)
t.append(jan)
v1 = t.current_snapshot().snapshot_id
t.append(feb)
print(f"1. Sau 2 lần append: {count():,} dòng, {len(t.snapshots())} snapshot")

t.delete("total_amount < 0")
print(f"2. DELETE trên data lake: còn {count():,} dòng")
print(f"3. Time travel về snapshot đầu: {count(snapshot_id=v1):,} dòng")

with t.update_schema() as u:
    u.add_column("source", StringType())
print(f"4. Schema evolution (không ghi lại file nào): {t.schema().column_names}")

a, b = catalog.load_table("taxi.trips"), catalog.load_table("taxi.trips")
fill = lambda tbl: tbl.append_column("source", pa.array(["demo"] * len(tbl)))
a.append(fill(jan.slice(0, 10)))
try:
    b.append(fill(jan.slice(0, 10)))  # b vẫn cầm metadata cũ
    print("5. Hai writer: thư viện tự refresh và retry, cả hai commit đều thành công")
except CommitFailedException as e:
    print(f"5. Hai writer: người đến sau bị từ chối (optimistic concurrency) -> {str(e)[:90]}")

print("6. Lịch sử commit:")
for s in catalog.load_table("taxi.trips").snapshots():
    print("  ", s.snapshot_id, s.summary.operation.value, "tổng dòng:", s.summary["total-records"])

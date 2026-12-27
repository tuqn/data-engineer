"""Tái hiện lỗi mất dữ liệu âm thầm của điều kiện incremental trong khoá học, và cách sửa.

Nạp green theo thứ tự 2019-01, 2019-02, rồi chạy lại 2019-02 (giả lập retry).
"""
import duckdb

con = duckdb.connect()
MONTHS = ["2019-01", "2019-02", "2019-02"]
SRC = "SELECT lpep_pickup_datetime::timestamp AS pickup_at, '{m}' AS batch FROM read_parquet('/data/raw/green/green_tripdata_{m}.parquet')"
count = lambda t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]

for t in ("theo_max", "theo_lo"):
    con.execute(f"CREATE TABLE {t} (pickup_at timestamp, batch text)")

for m in MONTHS:
    src = SRC.format(m=m)
    # Cách của khoá học: high-water mark lấy từ chính dữ liệu nghiệp vụ
    con.execute(f"INSERT INTO theo_max SELECT * FROM ({src}) WHERE pickup_at > coalesce((SELECT max(pickup_at) FROM theo_max), '1900-01-01')")
    # Cách an toàn: lô nào nạp lại lô đó, không tin vào timestamp do nguồn ghi
    con.execute("BEGIN")
    con.execute("DELETE FROM theo_lo WHERE batch = ?", [m])
    con.execute(f"INSERT INTO theo_lo {src}")
    con.execute("COMMIT")
    print(f"sau lô {m}: theo max = {count('theo_max'):>9,}   theo lô = {count('theo_lo'):>9,}")

print("max(pickup_at) sau tháng 1:", con.execute("SELECT max(pickup_at) FROM theo_lo WHERE batch = '2019-01'").fetchone()[0])

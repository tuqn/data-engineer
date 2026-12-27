"""Tải dữ liệu khoá học về /data/raw (chạy lại an toàn: file nào có rồi thì bỏ qua).

  python lab/fetch.py core   # đủ để học, khoảng 600MB
  python lab/fetch.py full   # thêm yellow 2019-2021 + fhv 2019, chỉ cần khi muốn tự kiểm đáp án Q3 bài dbt/Kestra
"""
import gzip, os, shutil, sys, tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb, requests

RAW = Path("/data/raw")
TLC = "https://d37ci6vzurychx.cloudfront.net"
DTC = "https://github.com/DataTalksClub/nyc-tlc-data/releases/download"


def download(url: str, dest: Path):
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with requests.get(url, stream=True, timeout=60) as r:
        r.raise_for_status()
        with open(tmp, "wb") as f:
            shutil.copyfileobj(r.raw, f, 1 << 20)
    os.replace(tmp, dest)  # rename là atomic: không bao giờ để lại file dở dang mang tên thật


def plain(url: str, dest: Path):
    if not dest.exists():
        download(url, dest)
    return f"{dest.name}: {dest.stat().st_size/1e6:.1f}MB"


def csv_to_parquet(kind: str, ym: str, columns: str = "*"):
    source = kind.removesuffix("_slim")
    name = f"{source}_tripdata_{ym}"
    dest = RAW / kind / f"{name}.parquet"
    if dest.exists():
        return f"{name}: có rồi"
    with tempfile.TemporaryDirectory(dir="/data") as d:
        gz = Path(d) / f"{name}.csv.gz"
        download(f"{DTC}/{source}/{name}.csv.gz", gz)
        size = ""
        if ym == "2020-12":  # Q1 bài Kestra hỏi kích thước sau giải nén
            with gzip.open(gz) as f:
                n = sum(len(b) for b in iter(lambda: f.read(1 << 22), b""))
            size = f", giải nén {n/2**20:.1f} MiB"
        dest.parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(config={"threads": 2, "memory_limit": "1GB", "temp_directory": d})
        # all_varchar: tầng raw giữ nguyên bản, ép kiểu là việc của tầng staging
        con.execute(f"COPY (SELECT {columns} FROM read_csv('{gz}', all_varchar=true, header=true)) "
                    f"TO '{dest}.part' (FORMAT parquet, COMPRESSION zstd)")
        rows = con.execute(f"SELECT count(*) FROM read_parquet('{dest}.part')").fetchone()[0]
        os.replace(f"{dest}.part", dest)
    return f"{name}: {rows:,} dòng{size}"


def months(*years):
    return [f"{y}-{m:02d}" for y in years for m in range(1, 13)]


def main(tier: str):
    jobs = [(plain, f"{DTC}/misc/taxi_zone_lookup.csv", RAW / "taxi_zone_lookup.csv")]
    for f in ["green_tripdata_2025-10", "green_tripdata_2025-11", "yellow_tripdata_2025-11"]:
        jobs.append((plain, f"{TLC}/trip-data/{f}.parquet", RAW / "tlc" / f"{f}.parquet"))
    for m in months(2024)[:6]:
        jobs.append((plain, f"{TLC}/trip-data/yellow_tripdata_{m}.parquet", RAW / "yellow_2024" / f"{m}.parquet"))
    jobs += [(csv_to_parquet, "green", m) for m in months(2019, 2020)]
    jobs.append((csv_to_parquet, "yellow", "2019-01"))
    if tier == "full":
        slim = "VendorID, tpep_pickup_datetime, PULocationID"
        jobs += [(csv_to_parquet, "yellow_slim", m, slim) for m in months(2019, 2020) + ["2021-03"]]
        jobs += [(csv_to_parquet, "fhv", m) for m in months(2019)]
    with ThreadPoolExecutor(4) as ex:
        for r in ex.map(lambda j: j[0](*j[1:]), jobs):
            print(r, flush=True)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "core")

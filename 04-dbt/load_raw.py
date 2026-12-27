"""Khai báo tầng raw cho dbt: view trỏ thẳng vào Parquet, không copy dữ liệu."""
import glob

import duckdb

con = duckdb.connect("/data/taxi_rides_ny.duckdb")
con.execute("CREATE SCHEMA IF NOT EXISTS prod")
for kind in ["green", "yellow", "fhv"]:
    if glob.glob(f"/data/raw/{kind}/*.parquet"):
        con.execute(f"CREATE OR REPLACE VIEW prod.{kind}_tripdata AS "
                    f"SELECT * FROM read_parquet('/data/raw/{kind}/*.parquet', union_by_name=true, filename=true)")
        print(kind, f"{con.execute(f'SELECT count(*) FROM prod.{kind}_tripdata').fetchone()[0]:,}")

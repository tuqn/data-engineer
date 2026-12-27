"""Các đáp án cần bộ dữ liệu `full`: Kestra Q1/Q3/Q4/Q5 và dbt Q3/Q6."""
import duckdb

con = duckdb.connect(config={"memory_limit": "2500MB", "temp_directory": "/data/tmp"})
q = lambda s: con.execute(s).fetchone()[0]
R = "/data/raw"
print("Kestra Q3 yellow 2020     :", f"{q(f'SELECT count(*) FROM read_parquet({chr(39)}{R}/yellow_slim/*2020-*.parquet{chr(39)})'):,}")
print("Kestra Q4 green 2020      :", f"{q(f'SELECT count(*) FROM read_parquet({chr(39)}{R}/green/*2020-*.parquet{chr(39)})'):,}")
print("Kestra Q5 yellow 2021-03  :", f"{q(f'SELECT count(*) FROM read_parquet({chr(39)}{R}/yellow_slim/*2021-03.parquet{chr(39)})'):,}")
# fct_monthly_zone_revenue có grain (zone, tháng, loại xe). Dedup không làm mất nhóm nào (luôn giữ 1 dòng/nhóm),
# nên số dòng của mart = số nhóm phân biệt, khỏi phải build 110 triệu dòng.
print("dbt Q3 số dòng mart       :", f"""{q(f'''
    WITH trips AS (
      SELECT 'Yellow' s, tpep_pickup_datetime::timestamp ts, PULocationID::int loc FROM read_parquet(['{R}/yellow_slim/*2019-*.parquet', '{R}/yellow_slim/*2020-*.parquet']) WHERE VendorID IS NOT NULL
      UNION ALL
      SELECT 'Green', lpep_pickup_datetime::timestamp, PULocationID::int FROM read_parquet('{R}/green/*.parquet') WHERE VendorID IS NOT NULL)
    SELECT count(*) FROM (SELECT DISTINCT s, date_trunc('month', ts), coalesce(z.Zone, 'Unknown Zone')
                          FROM trips LEFT JOIN '{R}/taxi_zone_lookup.csv' z ON z.LocationID = loc)'''):,}""")
print("dbt Q6 stg_fhv_tripdata   :", f"{q(f'SELECT count(*) FROM read_parquet({chr(39)}{R}/fhv/*.parquet{chr(39)}, union_by_name=true) WHERE dispatching_base_num IS NOT NULL'):,}")

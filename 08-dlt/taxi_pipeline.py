"""Workshop dlt: REST API phân trang -> DuckDB, schema tự suy ra.

  python 08-dlt/taxi_pipeline.py          # API thật của khoá học
  python 08-dlt/taxi_pipeline.py --mock   # API giả chạy local, xem mock_api.py
"""
import subprocess
import sys
import time

import dlt
from dlt.sources.rest_api import rest_api_source

BASE = "https://us-central1-dlthub-analytics.cloudfunctions.net/"
if "--mock" in sys.argv:
    server = subprocess.Popen([sys.executable, __file__.replace("taxi_pipeline", "mock_api")])
    import atexit; atexit.register(server.kill)
    time.sleep(3)
    BASE = "http://127.0.0.1:9999/"

source = rest_api_source({
    "client": {"base_url": BASE},
    "resources": [{
        "name": "trips",
        "endpoint": {
            "path": "data_engineering_zoomcamp_api",
            "paginator": {"type": "page_number", "base_page": 1, "page_param": "page",
                          "total_path": None, "stop_after_empty_page": True},
        },
        "write_disposition": "replace",
    }],
})
pipeline = dlt.pipeline("taxi_pipeline", destination=dlt.destinations.duckdb("/data/dlt_taxi.duckdb"), dataset_name="taxi")
print(pipeline.run(source))

with pipeline.sql_client() as c:
    print("Schema dlt suy ra:", [x[0] for x in c.execute_sql(
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'trips' AND table_schema = 'taxi'")])
    print("Q1 khoảng ngày  :", c.execute_sql("SELECT min(trip_pickup_date_time), max(trip_pickup_date_time), count(*) FROM trips")[0])
    print("Q2 trả bằng thẻ :", c.execute_sql("SELECT round(100.0 * avg((payment_type ILIKE 'credit')::int), 2) FROM trips")[0])
    print("Q3 tổng tip     :", c.execute_sql("SELECT round(sum(tip_amt), 2) FROM trips")[0])

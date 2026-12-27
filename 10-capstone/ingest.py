"""Extract + Load: động đất toàn cầu từ USGS (API công khai) -> tầng raw. Chạy lại tháng nào cũng an toàn (merge theo id).

  python ingest.py 2026-01 2026-11
"""
import sys

import dlt
import pandas as pd
import requests

API = "https://earthquake.usgs.gov/fdsnws/event/1/query"


@dlt.resource(name="earthquakes", primary_key="id", write_disposition="merge")
def earthquakes(first: str, last: str):
    for month in pd.period_range(first, last, freq="M"):
        r = requests.get(API, timeout=60, params={
            "format": "geojson", "minmagnitude": 4.5, "limit": 20000,
            "starttime": month.start_time.date(), "endtime": (month + 1).start_time.date()})
        r.raise_for_status()
        for f in r.json()["features"]:
            lon, lat, depth = f["geometry"]["coordinates"]
            p = f["properties"]
            yield {"id": f["id"], "time_ms": p["time"], "updated_ms": p["updated"], "place": p["place"],
                   "mag": float(p["mag"]), "tsunami": p["tsunami"], "lon": float(lon), "lat": float(lat),
                   "depth_km": None if depth is None else float(depth)}


if __name__ == "__main__":
    pipeline = dlt.pipeline("quakes", destination=dlt.destinations.duckdb("/data/quakes.duckdb"), dataset_name="raw")
    print(pipeline.run(earthquakes(*sys.argv[1:3])))

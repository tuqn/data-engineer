"""@bruin
name: ingestion.trips
type: python
image: python:3.12
connection: duckdb-default

materialization:
  type: table
  strategy: append

columns:
  - name: pickup_datetime
    type: timestamp
    description: Lúc bật đồng hồ
@bruin"""

import io
import json
import os

import pandas as pd
import requests

URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/{}_tripdata_{}.parquet"


def materialize():
    start, end = os.environ["BRUIN_START_DATE"], os.environ["BRUIN_END_DATE"]
    kinds = json.loads(os.environ.get("BRUIN_VARS", "{}")).get("taxi_types", ["green"])
    frames = []
    for kind in kinds:
        for month in pd.period_range(start, end, freq="M"):
            r = requests.get(URL.format(kind, month), timeout=60)
            r.raise_for_status()
            df = pd.read_parquet(io.BytesIO(r.content)).rename(columns=lambda c: c.lower().replace("lpep_", "").replace("tpep_", ""))
            df = df[["pickup_datetime", "dropoff_datetime", "pulocationid", "dolocationid", "payment_type", "fare_amount"]]
            frames.append(df.assign(taxi_type=kind))
    return pd.concat(frames, ignore_index=True)

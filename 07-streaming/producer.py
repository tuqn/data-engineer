"""Đẩy green taxi 10/2025 vào topic green-trips. Chạy lại = tạo lại topic, để số liệu không bị nhân đôi.

  --sorted: gửi theo đúng thứ tự thời gian đón. File gốc KHÔNG sắp thứ tự nên Flink coi phần lớn là dữ liệu trễ.
"""
import json
import sys
import time

import pandas as pd
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import UnknownTopicOrPartitionError

BROKER, TOPIC = "redpanda:29092", "green-trips"
COLS = ["lpep_pickup_datetime", "lpep_dropoff_datetime", "PULocationID", "DOLocationID",
        "passenger_count", "trip_distance", "tip_amount", "total_amount"]

admin = KafkaAdminClient(bootstrap_servers=BROKER)
try:
    admin.delete_topics([TOPIC]); time.sleep(2)
except UnknownTopicOrPartitionError:
    pass
admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)])

df = pd.read_parquet("/data/raw/tlc/green_tripdata_2025-10.parquet", columns=COLS)
if "--sorted" in sys.argv:
    df = df.sort_values(COLS[0])
for c in COLS[:2]:
    df[c] = df[c].dt.strftime("%Y-%m-%d %H:%M:%S")
df["passenger_count"] = df["passenger_count"].fillna(0).astype(int)

producer = KafkaProducer(bootstrap_servers=BROKER, value_serializer=lambda v: json.dumps(v).encode())
t0 = time.time()
for row in df.to_dict("records"):
    producer.send(TOPIC, row)
producer.flush()
print(f"Q2: gửi {len(df):,} message trong {time.time()-t0:.1f}s")

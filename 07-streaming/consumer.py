"""Q3: đọc lại từ đầu topic, đếm chuyến > 5. Consumer group mới nên auto_offset_reset có tác dụng."""
import json
import uuid

from kafka import KafkaConsumer

consumer = KafkaConsumer("green-trips", bootstrap_servers="redpanda:29092", group_id=f"hw-{uuid.uuid4()}",
                         auto_offset_reset="earliest", consumer_timeout_ms=5000)
total = far = 0
for m in consumer:
    total += 1
    far += json.loads(m.value)["trip_distance"] > 5
print(f"Q3: {far:,} / {total:,} chuyến có trip_distance > 5")

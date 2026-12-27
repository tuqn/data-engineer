"""Ba job Flink của bài tập module 7: flink run -py /opt/jobs/green_job.py tumbling|session|tips"""
import sys

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

JOBS = {
    "tumbling": ("pickups_5min", "window_start TIMESTAMP(3), pulocationid INT, num_trips BIGINT, PRIMARY KEY (window_start, pulocationid) NOT ENFORCED", """
        SELECT window_start, PULocationID, COUNT(*)
        FROM TABLE(TUMBLE(TABLE trips, DESCRIPTOR(ts), INTERVAL '5' MINUTE))
        GROUP BY window_start, window_end, PULocationID"""),
    "session": ("pickup_sessions", "window_start TIMESTAMP(3), window_end TIMESTAMP(3), pulocationid INT, num_trips BIGINT, PRIMARY KEY (window_start, pulocationid) NOT ENFORCED", """
        SELECT window_start, window_end, PULocationID, COUNT(*)
        FROM TABLE(SESSION(TABLE trips PARTITION BY PULocationID, DESCRIPTOR(ts), INTERVAL '5' MINUTE))
        GROUP BY window_start, window_end, PULocationID"""),
    "tips": ("tips_hourly", "window_start TIMESTAMP(3), total_tips DOUBLE, PRIMARY KEY (window_start) NOT ENFORCED", """
        SELECT window_start, SUM(tip_amount)
        FROM TABLE(TUMBLE(TABLE trips, DESCRIPTOR(ts), INTERVAL '1' HOUR))
        GROUP BY window_start, window_end"""),
}
sink, columns, query = JOBS[sys.argv[1]]

env = StreamExecutionEnvironment.get_execution_environment()
env.enable_checkpointing(10_000)
env.set_parallelism(1)  # topic có 1 partition; subtask rảnh sẽ giữ watermark đứng yên
t_env = StreamTableEnvironment.create(env)
t_env.get_config().set("pipeline.name", f"green-{sys.argv[1]}")

t_env.execute_sql("""
    CREATE TABLE trips (
        lpep_pickup_datetime VARCHAR, PULocationID INT, trip_distance DOUBLE, tip_amount DOUBLE,
        ts AS TO_TIMESTAMP(lpep_pickup_datetime, 'yyyy-MM-dd HH:mm:ss'),
        WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
    ) WITH ('connector' = 'kafka', 'topic' = 'green-trips', 'properties.bootstrap.servers' = 'redpanda:29092',
            'scan.startup.mode' = 'earliest-offset', 'format' = 'json')""")
t_env.execute_sql(f"""
    CREATE TABLE {sink} ({columns}) WITH (
        'connector' = 'jdbc', 'url' = 'jdbc:postgresql://postgres:5432/ny_taxi', 'table-name' = '{sink}',
        'username' = 'root', 'password' = 'root', 'driver' = 'org.postgresql.Driver')""")
t_env.execute_sql(f"INSERT INTO {sink} {query}")

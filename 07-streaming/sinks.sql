-- PRIMARY KEY là bắt buộc: JDBC sink của Flink nhờ nó để UPSERT, nên job restart từ checkpoint ghi lại cũng không nhân đôi.
DROP TABLE IF EXISTS pickups_5min, pickup_sessions, tips_hourly;
CREATE TABLE pickups_5min    (window_start timestamp, pulocationid int, num_trips bigint, PRIMARY KEY (window_start, pulocationid));
CREATE TABLE pickup_sessions (window_start timestamp, window_end timestamp, pulocationid int, num_trips bigint, PRIMARY KEY (window_start, pulocationid));
CREATE TABLE tips_hourly     (window_start timestamp PRIMARY KEY, total_tips double precision);

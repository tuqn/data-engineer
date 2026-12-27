CREATE TABLE IF NOT EXISTS zones (locationid int PRIMARY KEY, borough text, zone text, service_zone text);
TRUNCATE zones;
\copy zones FROM '/data/raw/taxi_zone_lookup.csv' CSV HEADER

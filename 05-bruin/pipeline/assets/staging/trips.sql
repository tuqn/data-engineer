/* @bruin
name: staging.trips
type: duckdb.sql

depends:
  - ingestion.trips
  - ingestion.payment_lookup

materialization:
  type: table
  strategy: time_interval
  incremental_key: pickup_datetime
  time_granularity: timestamp

columns:
  - name: pickup_datetime
    type: timestamp
    checks:
      - name: not_null

custom_checks:
  - name: co_du_lieu
    query: SELECT count(*) > 0 FROM staging.trips
    value: 1
@bruin */

-- Tầng ingestion là append nên chạy lại sẽ có dòng trùng; QUALIFY ở đây dọn chúng.
SELECT t.pickup_datetime, t.dropoff_datetime, t.pulocationid, t.dolocationid,
       t.fare_amount, t.taxi_type, p.payment_type_name
FROM ingestion.trips t
LEFT JOIN ingestion.payment_lookup p ON t.payment_type = p.payment_type_id
WHERE t.pickup_datetime >= '{{ start_datetime }}'
  AND t.pickup_datetime <= '{{ end_datetime }}'
QUALIFY row_number() OVER (
  PARTITION BY t.pickup_datetime, t.dropoff_datetime, t.pulocationid, t.dolocationid, t.fare_amount, t.taxi_type
  ORDER BY t.payment_type) = 1

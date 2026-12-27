-- Bài tập Q6. Dữ liệu FHV chỉ có khi đã chạy `fetch.py full`, nên mặc định tắt:
--   dbt build -s stg_fhv_tripdata --target prod --vars 'with_fhv: true'
{{ config(enabled=var('with_fhv', false)) }}

select
    dispatching_base_num,
    cast(pickup_datetime as timestamp) as pickup_datetime,
    cast("dropOff_datetime" as timestamp) as dropoff_datetime,
    cast(nullif("PUlocationID", '') as integer) as pickup_location_id,
    cast(nullif("DOlocationID", '') as integer) as dropoff_location_id,
    "SR_Flag" as sr_flag
from {{ source('raw', 'fhv_tripdata') }}
where dispatching_base_num is not null

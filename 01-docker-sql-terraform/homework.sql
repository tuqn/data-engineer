-- Bài tập module 1. Chạy: docker compose exec postgres psql -U root -d ny_taxi -f /work/01-docker-sql-terraform/homework.sql

\echo Q3: chuyến <= 1 dặm trong 11/2025
SELECT count(*) FROM green_trips
WHERE lpep_pickup_datetime >= '2025-11-01' AND lpep_pickup_datetime < '2025-12-01'
  AND trip_distance <= 1;

\echo Q4: ngày có chuyến dài nhất (bỏ lỗi >= 100 dặm)
SELECT lpep_pickup_datetime::date AS day, max(trip_distance) AS longest
FROM green_trips WHERE trip_distance < 100
GROUP BY 1 ORDER BY 2 DESC LIMIT 1;

\echo Q5: zone đón có tổng total_amount lớn nhất ngày 18/11
SELECT z.zone, round(sum(t.total_amount)::numeric, 2) AS revenue
FROM green_trips t JOIN zones z ON z.locationid = t.pulocationid
WHERE t.lpep_pickup_datetime::date = '2025-11-18'
GROUP BY 1 ORDER BY 2 DESC LIMIT 1;

\echo Q6: đón ở East Harlem North, zone trả nào có tip lớn nhất
SELECT dz.zone, t.tip_amount
FROM green_trips t
JOIN zones pz ON pz.locationid = t.pulocationid
JOIN zones dz ON dz.locationid = t.dolocationid
WHERE pz.zone = 'East Harlem North'
  AND t.lpep_pickup_datetime >= '2025-11-01' AND t.lpep_pickup_datetime < '2025-12-01'
ORDER BY t.tip_amount DESC LIMIT 1;

\echo Window function: top 3 zone doanh thu mỗi ngày (2 ngày đầu tháng)
WITH daily AS (
  SELECT lpep_pickup_datetime::date AS day, z.zone, sum(total_amount) AS revenue
  FROM green_trips t JOIN zones z ON z.locationid = t.pulocationid
  WHERE lpep_pickup_datetime >= '2025-11-01' AND lpep_pickup_datetime < '2025-11-03'
  GROUP BY 1, 2
)
SELECT * FROM (
  SELECT *, rank() OVER (PARTITION BY day ORDER BY revenue DESC) AS rk FROM daily
) x WHERE rk <= 3 ORDER BY day, rk;

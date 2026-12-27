\echo Q4: zone đông nhất trong một cửa sổ 5 phút
SELECT pulocationid, num_trips, window_start FROM pickups_5min ORDER BY num_trips DESC LIMIT 3;
\echo Q5: session dài nhất
SELECT pulocationid, num_trips, window_start, window_end FROM pickup_sessions ORDER BY num_trips DESC LIMIT 3;
\echo Q6: giờ có tổng tip cao nhất
SELECT window_start, round(total_tips::numeric, 2) AS tips FROM tips_hourly ORDER BY total_tips DESC LIMIT 3;

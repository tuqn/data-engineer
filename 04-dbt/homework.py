"""Trả lời bài tập module 4, sau khi `dbt build --target prod`."""
import duckdb

con = duckdb.connect("/data/taxi_rides_ny.duckdb", read_only=True)
con.execute("SET search_path = 'prod'")
print("Q4 zone Green doanh thu cao nhất 2020:", con.execute("""
    SELECT pickup_zone, sum(revenue_monthly_total_amount) FROM fct_monthly_zone_revenue
    WHERE service_type = 'Green' AND year(revenue_month) = 2020 GROUP BY 1 ORDER BY 2 DESC LIMIT 1""").fetchone())
print("Q5 số chuyến Green 10/2019:", con.execute("""
    SELECT sum(total_monthly_trips) FROM fct_monthly_zone_revenue
    WHERE service_type = 'Green' AND revenue_month = DATE '2019-10-01'""").fetchone()[0])
print("\nBẫy incremental: fct_trips chỉ nạp dòng có pickup_datetime > max hiện có. Max hiện có là:")
print(con.execute("SELECT service_type, max(pickup_datetime) FROM fct_trips GROUP BY 1").fetchall())
print("Dữ liệu thật của 2019-2020, vậy mọi chuyến 2021 nạp thêm sẽ bị bỏ qua mà không có lỗi nào.")

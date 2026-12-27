import duckdb
import streamlit as st

st.set_page_config(page_title="Động đất toàn cầu", layout="wide")


def query(sql):
    with duckdb.connect("/data/quakes.duckdb", read_only=True) as con:  # mở rồi đóng ngay để không khoá file khi dbt ghi
        return con.execute(sql).df()


s = query("SELECT min(occurred_at) lo, max(occurred_at) hi, count(*) n, max(magnitude) top FROM fct_earthquakes").iloc[0]
st.title("Động đất toàn cầu, độ lớn từ 4.5")
st.caption(f"Nguồn: USGS. {s.n:,} trận từ {s.lo:%d/%m/%Y} đến {s.hi:%d/%m/%Y}, mạnh nhất {s.top}.")

left, right = st.columns(2)
with left:
    st.subheader("Số trận mỗi tuần")
    st.line_chart(query("SELECT date_trunc('week', day) AS tuan, sum(quakes)::int AS so_tran FROM mart_daily GROUP BY 1 ORDER BY 1"),
                  x="tuan", y="so_tran", x_label="Tuần", y_label="Số trận")
with right:
    st.subheader("10 khu vực nhiều động đất nhất")
    st.bar_chart(query("SELECT region, count(*)::int AS so_tran FROM fct_earthquakes GROUP BY 1 ORDER BY 2 DESC LIMIT 10"),
                 x="region", y="so_tran", x_label="Khu vực", y_label="Số trận", horizontal=True, sort="-so_tran")

"""API thật của workshop đang trả 500 (kiểm ngày 26/12/2026) nên dùng bản giả này: 10 trang × 1000 dòng, trang 11 rỗng."""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

import duckdb

ROWS = duckdb.connect().execute("""
    SELECT strftime(tpep_pickup_datetime, '%Y-%m-%d %H:%M:%S') AS "Trip_Pickup_DateTime",
           CASE payment_type WHEN 1 THEN 'Credit' ELSE 'CASH' END AS "Payment_Type",
           tip_amount AS "Tip_Amt", total_amount AS "Total_Amt"
    FROM '/data/raw/yellow_2024/2024-01.parquet' LIMIT 10000""").df().to_dict("records")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        page = int(parse_qs(urlparse(self.path).query).get("page", ["1"])[0])
        body = json.dumps(ROWS[(page - 1) * 1000 : page * 1000]).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    HTTPServer(("127.0.0.1", 9999), Handler).serve_forever()

# Đóng gói DUY NHẤT job ingest (không phải cả hộp đồ nghề). Build từ thư mục gốc:
#   docker build -f 09-ship/Dockerfile -t taxi-ingest .
FROM python:3.12-slim
RUN pip install --no-cache-dir click==8.* "psycopg[binary]==3.*" pyarrow
RUN useradd -m app
COPY 01-docker-sql-terraform/ingest.py /app/ingest.py
USER app
ENTRYPOINT ["python", "/app/ingest.py"]

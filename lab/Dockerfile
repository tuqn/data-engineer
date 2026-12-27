# Hộp đồ nghề duy nhất cho cả khoá: Python + Java (cho Spark) + dbt + DuckDB + dlt + Bruin
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless curl git procps \
 && rm -rf /var/lib/apt/lists/*
ENV UV_SYSTEM_PYTHON=1 UV_NO_CACHE=1 PYTHONUNBUFFERED=1 PATH="/root/.local/bin:$PATH"
COPY requirements.* /tmp/
RUN if [ -f /tmp/requirements.lock ]; then uv pip install -r /tmp/requirements.lock; else uv pip install -r /tmp/requirements.in; fi
# Bruin CLI (module 5), đúng lệnh cài trong khoá học
RUN curl -LsSf https://getbruin.com/install/cli | sh
WORKDIR /work
CMD ["sleep", "infinity"]

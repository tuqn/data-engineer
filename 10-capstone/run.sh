#!/bin/sh
# Chạy cả pipeline: sh 10-capstone/run.sh 2026-01 2026-11
set -e
cd "$(dirname "$0")"
python ingest.py "$1" "$2"
dbt build --project-dir dbt --profiles-dir dbt --target-path /data/dbt/target-quakes

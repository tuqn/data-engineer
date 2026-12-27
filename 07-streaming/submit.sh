#!/bin/sh
# Nộp cả ba job: docker compose exec jobmanager sh /work/07-streaming/submit.sh
for j in tumbling session tips; do flink run -d -py /opt/jobs/green_job.py $j 2>&1 | grep -E "JobID|rror|xception"; done

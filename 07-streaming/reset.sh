#!/bin/sh
# Huỷ mọi job đang chạy: docker compose exec jobmanager sh /work/07-streaming/reset.sh
flink list -r 2>/dev/null | grep -oE '[0-9a-f]{32}' | while read -r id; do flink cancel "$id" </dev/null 2>&1 | tail -1; done

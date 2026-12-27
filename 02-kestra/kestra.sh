#!/bin/sh
# Điều khiển Kestra bằng API (UI làm được y hệt tại http://localhost:18080, admin@kestra.io / Admin1234!)
#   sh 02-kestra/kestra.sh deploy
#   sh 02-kestra/kestra.sh backfill green 2020-01-01 2021-07-31
#   sh 02-kestra/kestra.sh status
K=${KESTRA_URL:-http://localhost:18080}/api/v1/main
# In ra HTTP code; né "-o /dev/null" vì curl của Windows không hiểu đường dẫn đó
code() { api -w "\\n%{http_code}" "$@" | tail -1; }
api() { curl -sS -u 'admin@kestra.io:Admin1234!' "$@"; }
case "$1" in
deploy)
  for f in "$(dirname "$0")"/flows/*.yaml; do
    id=$(sed -n 's/^id: //p' "$f" | tr -d '\r')
    code=$(code -X POST "$K/flows" -H 'Content-Type: application/x-yaml' --data-binary "@$f")
    [ "$code" = 422 ] && code=$(code -X PUT "$K/flows/zoomcamp/$id" -H 'Content-Type: application/x-yaml' --data-binary "@$f")
    echo "$id -> $code"
  done ;;
backfill)
  api -X PUT "$K/triggers" -H 'Content-Type: application/json' -d "{
    \"namespace\": \"zoomcamp\", \"flowId\": \"05_postgres_taxi_scheduled\", \"triggerId\": \"$2_schedule\",
    \"backfill\": {\"start\": \"$3T00:00:00Z\", \"end\": \"$4T00:00:00Z\", \"inputs\": {\"taxi\": \"$2\"}, \"labels\": [{\"key\": \"backfill\", \"value\": \"true\"}]}}" ;;
run)
  echo "$2 -> $(code -X POST "$K/executions/zoomcamp/$2" -H 'Content-Type: multipart/form-data; boundary=x' --data-binary '--x--')" ;;
status)
  for st in RUNNING SUCCESS FAILED; do
    echo "$st: $(api "$K/executions/search?namespace=zoomcamp&state=$st&size=1" | grep -oE '"total":[0-9]+' | tail -1 | cut -d: -f2)"
  done ;;
*) sed -n 2,5p "$0" ;;
esac

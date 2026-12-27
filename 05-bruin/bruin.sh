#!/bin/sh
# Bruin bắt buộc chạy trong git repo. Script copy project sang /data/bruin-run (đã git init) rồi chạy ở đó,
# để không tạo .git lồng trong thư mục học. Dùng y như lệnh bruin: sh 05-bruin/bruin.sh validate pipeline
set -e
mkdir -p /data/bruin-run && cd /data/bruin-run
[ -d .git ] || git init -q
rm -rf pipeline && cp -r /work/05-bruin/pipeline /work/05-bruin/.bruin.yml .
find pipeline -type f -exec chmod 644 {} +   # file từ bind mount Windows luôn là 777, Bruin không chịu
exec bruin "$@"

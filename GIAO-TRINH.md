# Data Engineering Zoomcamp trong 6 tiếng, bản cho senior SWE

Khoá gốc dài 10 đến 12 tuần, riêng playlist đã gần 18 giờ video. Bạn không cần xem hết, vì khoảng một nửa là thứ bạn đã biết: Docker, SQL cơ bản, Git, cài đặt môi trường. Giáo trình này chỉ dạy **phần chênh lệch** giữa làm backend và làm data.

Code của mọi module đã viết sẵn và chạy được trên máy này. Mỗi khối học theo đúng một vòng: **đọc ý chính → chạy → tự làm hỏng → trả lời câu hỏi**. Đừng gõ lại code.

Muốn đọc riêng phần lý thuyết, có hình minh hoạ: [Lý thuyết Data Engineering](LY-THUYET.html).

## Lịch 6 tiếng

| Giờ | Khối | Mang về được gì |
|---|---|---|
| 0:00 – 0:20 | [0. Mô hình tư duy](#0-mô-hình-tư-duy-20-phút) | Bản đồ khái niệm backend → data |
| 0:20 – 1:10 | [1. Ingest, SQL, Terraform](#1-ingest-sql-terraform-50-phút) | Nạp dữ liệu chạy lại được |
| 1:10 – 1:50 | [2. Orchestration](#2-orchestration-với-kestra-40-phút) | Schedule, backfill |
| 1:50 – 2:35 | [3. Warehouse và lakehouse](#3-warehouse-và-lakehouse-45-phút) | Ước lượng chi phí query bằng tay |
| *nghỉ 10 phút* | | |
| 2:45 – 3:40 | [4. dbt](#4-dbt-55-phút) | Mô hình hoá, test, incremental |
| 3:40 – 4:00 | [5. dlt và Bruin](#5-dlt-và-bruin-20-phút) | Khi nào dùng công cụ trọn gói |
| *nghỉ 10 phút* | | |
| 4:10 – 4:50 | [6. Spark](#6-spark-40-phút) | Đọc plan, shuffle, join |
| 4:50 – 5:30 | [7. Streaming](#7-streaming-với-kafka-và-flink-40-phút) | Watermark, dữ liệu trễ |
| 5:30 – 6:00 | [8. Đóng gói và capstone](#8-đóng-gói-và-capstone-30-phút) | Pipeline đầu-cuối có dashboard |

Hụt giờ thì bỏ theo thứ tự: khối 5, Terraform, Iceberg. **Đừng bỏ** khối 3, 4 và phần dữ liệu trễ của khối 7.

## Khởi động

Mở Docker Desktop, đứng ở `C:\DE`:

```powershell
docker compose up -d
```

```powershell
docker compose exec lab bash
```

Lệnh thứ hai đưa bạn vào **shell lab**, có sẵn Python, Java, dbt, Spark, DuckDB. Từ đây, khối lệnh ghi `bash` là chạy trong shell lab, ghi `powershell` là chạy ở terminal Windows.

Dữ liệu đã tải sẵn trong volume `/data`. Nếu lỡ xoá: `python lab/fetch.py core`.

> Máy bạn có 16GB RAM và ổ C: còn ít chỗ. Mỗi lúc chỉ bật **một** stack nặng (Kestra hoặc Flink), và tắt bớt Chrome.

---

## 0. Mô hình tư duy (20 phút)

```
nguồn (API, file, Kafka)
   │  EXTRACT + LOAD   dlt, script Python, Kestra      ← khối 1, 2, 5, 7
   ▼
RAW       giữ nguyên bản, chỉ thêm hoặc ghi đè theo lô
   │  TRANSFORM        dbt (SQL), Spark (khi quá lớn)  ← khối 4, 6
   ▼
STAGING   ép kiểu, đổi tên, lọc rác       1 model = 1 bảng nguồn
   ▼
MARTS     fact + dimension + bảng tổng hợp → dashboard, ML
```

Bạn đã biết gần hết, chỉ là tên khác:

| Backend | Data | Khác ở đâu |
|---|---|---|
| Idempotent API | Idempotent load | Đơn vị idempotent là **một lô** (ngày, tháng), không phải một request |
| Index | Partition + cluster | Không tìm dòng nhanh hơn, mà **bỏ qua cả khối file** |
| Chuẩn hoá 3NF | Star schema | Cố ý lặp dữ liệu, vì đọc nhiều hơn ghi hàng nghìn lần |
| Migration + unit test | dbt model + data test | Code đúng vẫn sai nếu **dữ liệu** sai, nên phải test dữ liệu |
| Cron, CI | Orchestrator | Thêm khái niệm **data interval**: chạy hôm nay cho dữ liệu của tháng trước |
| WAL, commit | Iceberg snapshot | Cùng ý tưởng, áp lên file trong object storage |
| Queue consumer | Stream processor | Có state và **thời gian của sự kiện**, không phải giờ nhận được |

Ba câu hỏi để soi mọi pipeline. Trả lời được là bạn đã nghĩ như data engineer:

1. **Chạy lại thì sao?** Có nhân đôi, có mất dòng không?
2. **Dữ liệu đến trễ hoặc sai thì sao?** Có ai biết không, hay job vẫn báo xanh?
3. **Quét bao nhiêu byte?** Đó chính là tiền.

### Bài khởi động

*Pipeline nạp doanh thu theo ngày bị chết giữa chừng và được chạy lại. Thiết kế thế nào để không nhân đôi và không mất dữ liệu?* Tự trả lời trước khi mở.

<details><summary>Chữa bài</summary>

"Xoá và nạp lại theo lô" là đúng ý cốt lõi, nhưng mới được nửa câu. Còn cần:

1. **Chung một transaction.** Chết sau `DELETE` mà trước khi `INSERT` xong thì mất luôn dữ liệu cũ.
2. **Chặn hai lần chạy chồng nhau.** Scheduler tưởng job đã chết nên retry, trong khi job cũ vẫn chạy. Transaction không tự cứu bạn; khối 1 sẽ cho thấy.
3. **Lô là tham số, không phải `now()`.** Job ngày 5 chết, ngày 7 chạy lại thì vẫn phải nạp ngày 5.
4. **Dữ liệu đến muộn và nguồn rỗng.** Hoàn tiền sau 3 ngày làm sai doanh thu ngày cũ, nên thường nạp lại vài ngày gần nhất. Nguồn trả 0 dòng thì job xoá sạch lô mà vẫn báo xanh, nên phải kiểm số dòng trước khi commit.

**Câu trả lời đầy đủ:** nhận ngày làm tham số, khoá theo lô, xoá và nạp trong một transaction, kiểm số dòng rồi mới commit, và nạp lại N ngày gần nhất.
</details>

---

## 1. Ingest, SQL, Terraform (50 phút)

**Ý chính.** Khoá học nạp bằng `pandas.to_sql`. Đoạn đó dạy được Docker nhưng không nên mang đi làm. Đọc [ingest.py](01-docker-sql-terraform/ingest.py), khoảng 60 dòng, chú ý hai điểm: `COPY` thay cho `INSERT`, và `DELETE` lô cũ cùng `COPY` lô mới trong **một transaction**.

**Chạy hai lần liên tiếp:**

```bash
python 01-docker-sql-terraform/ingest.py --file /data/raw/tlc/green_tripdata_2025-11.parquet --table green_trips --partition 2025-11
```

Lần đầu trên máy trống: `xoá 0, nạp 46,912`. Các lần sau: `xoá 46,912, nạp 46,912`. Đó là idempotent theo lô.

### Tự gây lỗi: hai lần chạy chồng nhau (20 phút)

`ingest.py` có một lỗi thật, chừa lại cho bạn sửa. Lệnh này nạp cùng một lô hai lần **cùng lúc**:

```powershell
docker compose exec lab bash -c 'for i in 1 2; do python 01-docker-sql-terraform/ingest.py --file /data/raw/tlc/green_tripdata_2025-11.parquet --table green_trips --partition 2025-11 & done; wait'
```

```powershell
docker compose exec postgres psql -U root -d ny_taxi -c 'select count(*) from green_trips'
```

Bạn sẽ thấy 93.824 dòng thay vì 46.912. Hãy sửa `ingest.py` bằng `pg_advisory_xact_lock`, loại khoá tự nhả khi transaction kết thúc. Bí thì mở từng gợi ý, theo thứ tự:

<details><summary>Gợi ý 1: nhìn lại bằng chứng</summary>

```text
xoá 46,912 dòng cũ, nạp 46,912 dòng     ← A
xoá 0 dòng cũ, nạp 46,912 dòng          ← B
```

B xoá 0 dòng, dù lúc B kết thúc thì bảng rõ ràng có dữ liệu của lô đó. B đã nhìn thấy bảng ở thời điểm nào?
</details>

<details><summary>Gợi ý 2: snapshot</summary>

Postgres mặc định là `READ COMMITTED`: mỗi *câu lệnh* chụp một snapshot **lúc nó bắt đầu**, không phải lúc nó chạy xong.

```text
A: DELETE ── COPY ─────────── COMMIT
B:     DELETE bắt đầu ...chờ A... chạy tiếp ── COPY ── COMMIT
```

- Snapshot của `DELETE` bên B có chứa dòng mới của A không?
- Các dòng cũ mà B định xoá thì đã bị ai xoá rồi?
</details>

<details><summary>Gợi ý 3: thứ tự</summary>

Bạn cần `DELETE` của B chụp snapshot **sau khi** A commit. Vậy B phải dừng chờ ở đâu: *trong* `DELETE`, hay ở *một câu lệnh khác*? Thử đặt khoá ngay sau `DELETE` rồi vẽ lại dòng thời gian.
</details>

<details><summary>Gợi ý 4: khoá theo cái gì</summary>

Tưởng tượng bạn backfill 12 tháng, chạy 4 tháng song song vào cùng một bảng:

- Khoá theo tên bảng thì 4 job đó chạy thế nào?
- Tháng 1 và tháng 2 có xoá dòng của nhau không, tức là có cần chờ nhau không?
</details>

<details><summary>Gợi ý 5: viết code</summary>

- `pg_advisory_xact_lock` nhận **số**, còn thứ bạn muốn khoá là **chuỗi**. Tra hàm `hashtext()`.
- Truyền giá trị bằng tham số `%s`, đừng nối chuỗi.
- Chỉ cần một lệnh `cur.execute(...)`, nằm trong khối `with` có sẵn.
</details>

**Tự kiểm tra:** chạy lại lệnh nạp đồng thời. Đúng thì **cả hai** dòng output đều báo xoá khác 0 và `count(*)` ra 46.912. Bảng đang bị nhân đôi cũng không sao, lần chạy đúng đầu tiên sẽ tự dọn. Tôi đã thử cách này và ra đúng số đó, nên đáp án để bạn tự tìm rồi gửi tôi chữa.

### SQL và Terraform

**Bài tập SQL của khoá**, đọc [homework.sql](01-docker-sql-terraform/homework.sql) rồi chạy:

```powershell
docker compose exec postgres psql -U root -d ny_taxi -f /work/01-docker-sql-terraform/load_zones.sql
```

```powershell
docker compose exec postgres psql -U root -d ny_taxi -f /work/01-docker-sql-terraform/homework.sql
```

Câu cuối dùng `rank() OVER (PARTITION BY ...)`. Window function là cú pháp SQL duy nhất bạn **phải** thạo để làm data: dùng cho top-N theo nhóm, khử trùng, so với kỳ trước.

**Terraform (10 phút).** Đọc [main.tf](01-docker-sql-terraform/terraform/main.tf). Chạy với GCS giả lập nên không cần tài khoản:

```powershell
docker compose --profile cloud run --rm terraform init
```

```powershell
docker compose --profile cloud up -d gcs
```

```powershell
docker compose --profile cloud run --rm terraform apply
```

Chạy `apply` lần nữa sẽ thấy luôn đòi sửa 1 tài nguyên. Đó là **drift**: GCS giả không lưu `lifecycle_rule`, nên thực tế không bao giờ khớp khai báo. Dọn dẹp:

```powershell
docker compose --profile cloud run --rm terraform destroy
```

**Tự làm hỏng.** Trong `ingest.py`, xoá dòng `DELETE FROM`, rồi chạy `pytest 09-ship -q`. Test nào đỏ, vì sao? Sửa lại như cũ.

<details><summary>Câu hỏi kiểm tra</summary>

0. *Xoá `DELETE` thì test nào đỏ?* → Hai test: chạy lại bị nhân đôi (6 thay vì 3) và backfill chồng lên lô cũ (10 thay vì 7).
1. *Container pgAdmin nối tới Postgres khai báo `ports: "5433:5432"` bằng địa chỉ nào?* → `db:5432`. Trong mạng compose dùng tên service và cổng nội bộ; 5433 chỉ dành cho máy host.
2. *Vì sao `DELETE` và `COPY` phải chung transaction?* → Nếu `COPY` lỗi giữa chừng, dữ liệu cũ vẫn còn. Test `test_failure_keeps_old_data` kiểm đúng điều này.
3. *Khi nào `delete + insert` theo lô tốt hơn `MERGE` theo khoá?* → Khi nguồn không có khoá tin cậy, hoặc khi dòng có thể biến mất khỏi nguồn. `MERGE` không xoá dòng đã biến mất.
</details>

---

## 2. Orchestration với Kestra (40 phút)

**Ý chính.** Orchestrator không phải cron có giao diện. Giá trị của nó là **tham số hoá theo khoảng dữ liệu**: flow không hỏi "bây giờ là mấy giờ" mà hỏi "tôi đang xử lý tháng nào". Nhờ vậy backfill chỉ là chạy lại cùng đoạn code với ngày khác.

```powershell
docker compose --profile kestra up -d kestra
```

Chờ khoảng 30 giây rồi vào shell lab:

```bash
sh 02-kestra/kestra.sh deploy
sh 02-kestra/kestra.sh backfill green 2021-01-01 2021-07-31
sh 02-kestra/kestra.sh status
```

Mở http://localhost:18080 (`admin@kestra.io` / `Admin1234!`), vào **Executions**, bấm một execution, xem tab **Gantt** và **Outputs**.

Đọc [05_postgres_taxi_scheduled.yaml](02-kestra/flows/05_postgres_taxi_scheduled.yaml), chỉ cần ba chỗ:

- `trigger.date | date('yyyy-MM')`: tên file suy từ **ngày của lịch**, không phải `now()`.
- Bảng staging → `md5(...)` làm khoá → `MERGE`: idempotent bằng khoá tổng hợp.
- `concurrency.limit: 1`: các lần chạy dùng chung bảng staging nên không được song song.

**Tự làm hỏng.** Chạy lại đúng lệnh backfill. Tôi đã thử: tháng 1/2021 vẫn đúng 76.518 dòng. Sau đó đổi `trigger.date` thành `now()` trong đầu và tự trả lời: backfill 7 tháng sẽ ra gì?

Xong thì tắt để trả RAM:

```powershell
docker compose --profile kestra stop kestra
```

<details><summary>Câu hỏi kiểm tra</summary>

1. *Dùng `now()` thì backfill ra gì?* → Cả 7 lần đều tải cùng một file tháng hiện tại. Đây là lỗi kinh điển.
2. *Khoá `md5` của khoá học có rủi ro gì?* → Hai chuyến khác nhau trùng cả 7 cột sẽ bị coi là một, và nối chuỗi không có dấu phân cách nên `1|23` và `12|3` ra cùng hash.
3. *Đặt lịch theo giờ New York thế nào?* → `timezone: America/New_York`. Không dùng `EST` hay `UTC-5` vì bỏ qua giờ mùa hè.
4. *ETL khác ELT ra sao?* → ELT nạp thô trước rồi biến đổi trong warehouse. Muốn sửa logic thì chạy lại SQL, không phải lấy lại dữ liệu từ nguồn.

Airflow là cái bạn dễ gặp nhất khi đi làm. Ánh xạ: flow = DAG, task = operator, `trigger.date` = `data_interval_start`, backfill = backfill.
</details>

---

## 3. Warehouse và lakehouse (45 phút)

**Ý chính.** Warehouse lưu **theo cột** và tính tiền theo byte quét. Từ đó suy ra mọi best practice: không `SELECT *`, partition theo cột hay lọc, cluster theo cột lọc hoặc nhóm tiếp theo.

```bash
python 03-warehouse/bigquery_cost.py
```

Script này trả lời bài tập BigQuery **mà không cần BigQuery**, chỉ bằng phép nhân `số dòng × 8 byte × số cột`:

| Query | Byte quét |
|---|---|
| 1 cột INT64 trên 20.332.093 dòng | 155,12 MB |
| 2 cột | 310,24 MB |
| 2 cột, partition theo ngày, lọc 15 ngày | 26,84 MB |

`LIMIT 10` **không** giảm chi phí: BigQuery vẫn quét trọn các cột đó.

```bash
python 03-warehouse/pruning.py
```

Kết quả tôi đo: bảng partition chỉ mở **15 trên 182 file**. Đó là partition pruning, và cũng là thứ duy nhất bạn cần nhìn trong query plan của warehouse.

**Lakehouse (15 phút).** Data lake là một đống Parquet, rẻ nhưng không có transaction. Iceberg thêm lớp metadata để có ACID ngay trên đống file đó:

```bash
python 03-warehouse/iceberg_lab.py
```

Đọc [iceberg_lab.py](03-warehouse/iceberg_lab.py) song song với output. Với backend, bước 5 đáng xem nhất: hai writer cùng commit, người đến sau bị từ chối rồi tự retry. Đây là optimistic locking, giống `UPDATE ... WHERE version = ?`, với catalog giữ vai trò `compare-and-swap`.

**Tự làm hỏng.** Trong `pruning.py`, thay `d BETWEEN ...` bằng điều kiện trên `tpep_dropoff_datetime`. Số file đọc thay đổi từ 15 thành bao nhiêu?

<details><summary>Câu hỏi kiểm tra</summary>

1. *Sao query lọc theo `tpep_dropoff_datetime` mở cả 182 file, không prune được dù cùng ý nghĩa với `d`?* → Engine chỉ cắt thư mục theo đúng cột partition. Lọc nhầm cột là trả tiền quét cả bảng mà kết quả vẫn đúng, nên không ai để ý.
2. *Khi nào không nên partition?* → Bảng nhỏ (dưới khoảng 1GB), hoặc cột có quá nhiều giá trị. BigQuery giới hạn số partition mỗi bảng, và nhiều file nhỏ làm mọi thứ chậm đi.
3. *Partition khác cluster?* → Partition cắt cứng, biết trước chi phí. Cluster chỉ sắp xếp bên trong, tiết kiệm thật nhưng ước lượng trước không thấy.
4. *Vì sao `count(*)` tốn 0 byte?* → Số dòng có sẵn trong metadata.
</details>

---

## 4. dbt (55 phút)

**Ý chính.** dbt không chạy dữ liệu, nó **biên dịch** Jinja + SQL rồi gửi cho warehouse. Bạn chỉ viết `SELECT`; dbt lo `CREATE TABLE`, thứ tự chạy (suy từ `ref()`), test và tài liệu. Hãy coi nó là build system cho SQL.

Trong shell lab:

```bash
python 04-dbt/load_raw.py
cd 04-dbt/taxi_rides_ny
dbt deps
dbt build --target prod
```

Mất khoảng 3 đến 4 phút cho 14,3 triệu chuyến, `PASS=43`. Trong lúc chờ, đọc theo dòng chảy:

1. [sources.yml](04-dbt/taxi_rides_ny/models/staging/sources.yml): khai báo bảng raw, là ranh giới giữa EL và T.
2. [stg_green_tripdata.sql](04-dbt/taxi_rides_ny/models/staging/stg_green_tripdata.sql): chỉ ép kiểu, đổi tên, lọc null. Không có nghiệp vụ.
3. [int_trips.sql](04-dbt/taxi_rides_ny/models/intermediate/int_trips.sql): `QUALIFY row_number() = 1` là mẫu khử trùng chuẩn.
4. [fct_trips.sql](04-dbt/taxi_rides_ny/models/marts/fct_trips.sql): fact table, incremental. **Có lỗi, xem dưới.**
5. [schema.yml](04-dbt/taxi_rides_ny/models/marts/schema.yml): data test và contract (khoá kiểu cột, như interface).

Xem SQL thật sau biên dịch, đây là cách debug dbt nhanh nhất:

```bash
dbt compile -s fct_trips --target prod
```

### Lỗi thật trong code khoá học

```bash
cd /work
python 04-dbt/homework.py
python 04-dbt/incremental_trap.py
```

`fct_trips` chỉ nạp dòng có `pickup_datetime > max(pickup_datetime)`. Nhưng dữ liệu taxi có chuyến ghi năm **2088**, nên từ lần chạy thứ hai nó nạp **0 dòng, vẫn báo thành công**. Ngay cả khi không có dòng rác, demo cho thấy lô tháng 2 mất 22.878 chuyến, chỉ vì file tháng 1 lẫn vài chuyến của ngày 1/2.

Bài học: **đừng lấy timestamp do nguồn ghi làm mốc incremental.** Dùng lô nạp, hoặc thời điểm nạp do chính bạn ghi.

**Tự làm (15 phút, bài quan trọng nhất hôm nay).** Sửa `fct_trips` cho hết lỗi. Gợi ý: đưa cột `filename` (raw đã có sẵn) đi qua từng tầng làm mã lô, rồi dùng `incremental_strategy='delete+insert'` với `unique_key` là mã lô đó. Nhớ khai báo cột mới trong contract ở `schema.yml`. Làm xong gọi tôi review.

Tôi đã thử cả hai bản với hai tháng dữ liệu: bản của khoá **pass đủ 43 test mà `fct_trips` thiếu 22.700 chuyến** so với `int_trips`; bản sửa thì khớp. Test xanh không có nghĩa là đủ dữ liệu. Lời giải tham khảo: [loi-giai.patch](04-dbt/loi-giai.patch), áp dụng trong shell lab:

```bash
cd /work/04-dbt && git apply loi-giai.patch
cd taxi_rides_ny && dbt build --target prod --full-refresh
```

<details><summary>Câu hỏi kiểm tra</summary>

1. *`dbt run -s int_trips_unioned` build những gì?* → Chỉ đúng model đó. `+model` thêm upstream, `model+` thêm downstream.
2. *Nguồn xuất hiện `payment_type = 6`, ngoài `accepted_values`?* → `dbt test` fail, exit code khác 0. Dữ liệu xấu phải làm pipeline dừng.
3. *View, table, incremental chọn thế nào?* → Mặc định view. Chậm khi đọc thì table. Chỉ dùng incremental khi build lại toàn bộ quá lâu, vì nó thêm đúng loại lỗi vừa thấy.
4. *Grain của `fct_monthly_zone_revenue`?* → Một dòng cho mỗi zone, tháng, loại xe. Luôn nói được grain trước khi viết model.
</details>

---

## 5. dlt và Bruin (20 phút)

**dlt** là thư viện cho phần EL: tự phân trang, suy schema, xử lý schema đổi, incremental. Dùng thay cho việc tự viết client API.

```bash
cd /work
python 08-dlt/taxi_pipeline.py --mock
```

API thật của workshop đang trả 500 khi tôi kiểm (26/12/2026), nên `--mock` chạy một API giả ở local. Đọc [taxi_pipeline.py](08-dlt/taxi_pipeline.py): toàn bộ client là một dict cấu hình.

**Bruin** gộp ingest + transform + test + lineage vào một CLI, tức là dlt + dbt + orchestrator thu nhỏ:

```bash
sh 05-bruin/bruin.sh validate pipeline
sh 05-bruin/bruin.sh run --start-date 2025-10-01 --end-date 2025-10-31 pipeline
```

Chạy lần nữa rồi đếm. Kết quả của tôi: raw **nhân đôi** (49.416 → 98.832) vì strategy là `append`, còn staging **đứng yên** ở 47.615 nhờ `time_interval` + khử trùng. Đây là mẫu "raw chỉ ghi thêm, dọn ở staging". Xem [staging/trips.sql](05-bruin/pipeline/assets/staging/trips.sql).

**Chọn gì?** Đội đã có Airflow + dbt thì không cần Bruin. Đội 1 đến 2 người bắt đầu từ số 0 thì đáng thử.

---

## 6. Spark (40 phút)

**Ý chính.** Dữ liệu dưới vài trăm GB thì DuckDB hoặc BigQuery thường đủ. Spark đáng dùng khi dữ liệu vượt một máy, hoặc logic không viết được bằng SQL. Học Spark là học **shuffle**: chuyển dữ liệu giữa các máy, thứ đắt nhất trong hệ phân tán.

```bash
python 06-spark/homework.py
python 06-spark/internals.py
```

Đọc output của [internals.py](06-spark/internals.py):

1. **Lazy**: `filter` không chạy gì, `count` mới chạy.
2. **Group by**: `partial_sum` → `Exchange` → `sum`. Giống combiner của MapReduce. Thấy `Exchange` trong plan nghĩa là có shuffle.
3. **Join**: broadcast 2,5 giây, sort-merge 7,9 giây, cùng kết quả trên 20 triệu dòng. Bảng nhỏ được gửi tới mọi executor nên bảng lớn đứng yên.
4. **Skew**: key nào chiếm quá nhiều dòng thì task giữ key đó chạy mãi. Dữ liệu này khá đều (lớn nhất 4,7%); dữ liệu thật hay có một key chiếm 50%.

Xem DAG trên Spark UI: chạy `python 06-spark/internals.py --ui`, mở http://localhost:4040, tab **SQL**, tìm `Exchange`.

**Tự làm hỏng.** Đổi `spark.sql.shuffle.partitions` từ 8 thành 2000 rồi chạy lại. Trên máy này sort-merge join chậm từ 7,9 lên 37,4 giây. Vì sao?

<details><summary>Câu hỏi kiểm tra</summary>

1. *Vì sao 2000 partition lại chậm?* → Mỗi partition là một task. 2000 task tí hon tốn chi phí lập lịch hơn là tính toán.
2. *`repartition` khác `coalesce`?* → `repartition` shuffle toàn bộ, chia đều. `coalesce` chỉ gộp, rẻ hơn nhưng có thể lệch.
3. *Một task chạy 1 giờ, 199 task kia xong trong 10 giây. Vì sao, xử lý thế nào?* → Skew. Broadcast nếu được, bật AQE skew join, hoặc salting key.
</details>

---

## 7. Streaming với Kafka và Flink (40 phút)

**Ý chính.** Phần khó của streaming không phải tốc độ mà là câu hỏi: **khi nào thì tính xong?** Sự kiện 8:04 có thể đến lúc 8:10. *Watermark* là lời tuyên bố "tôi tin đã nhận đủ mọi thứ trước thời điểm X"; watermark đi qua thì cửa sổ đóng, dữ liệu đến sau bị bỏ.

```powershell
docker compose --profile stream up -d redpanda jobmanager taskmanager
```

```powershell
docker compose exec postgres psql -U root -d ny_taxi -f /work/07-streaming/sinks.sql
```

```bash
python 07-streaming/producer.py
python 07-streaming/consumer.py
```

```powershell
docker compose exec jobmanager sh /work/07-streaming/submit.sh
```

Xem job ở http://localhost:18081, chờ khoảng 30 giây rồi:

```powershell
docker compose exec postgres psql -U root -d ny_taxi -f /work/07-streaming/results.sql
```

Đọc [green_job.py](07-streaming/jobs/green_job.py): Flink SQL là SQL cộng thêm dòng `WATERMARK` và hàm cửa sổ `TUMBLE`, `SESSION`.

### Điều khoá học không nói

```bash
python 07-streaming/late_data.py
```

| Lần chạy | Batch | Stream | Thiếu |
|---|---|---|---|
| Lần 1 | 49.416 | 35.806 | 27,5% |
| Lần 2, cùng dữ liệu | 49.416 | 39.526 | 20,0% |
| Lần 3, cùng dữ liệu | 49.416 | 34.188 | 30,8% |
| Gửi đúng thứ tự (`--sorted`) | 49.416 | 49.415 | 1 chuyến |

Bài mẫu của khoá **mất 20 đến 31% dữ liệu và mỗi lần chạy ra một số khác**. File nguồn không sắp theo thời gian, nên 48.948 trên 49.416 message đến trễ quá 5 giây. Số bị loại lại phụ thuộc lúc Flink phát watermark theo đồng hồ máy. Bài trắc nghiệm vẫn chọn đúng đáp án nên không ai để ý.

Tự kiểm chứng: huỷ job cũ, tạo lại bảng (`sinks.sql`), gửi lại bằng `--sorted`, nộp lại job.

```powershell
docker compose exec jobmanager sh /work/07-streaming/reset.sh
```

Ở lần cuối vẫn thiếu 1 chuyến: cửa sổ cuối cùng không bao giờ đóng, vì không còn sự kiện nào đẩy watermark lên.

Tắt stack khi xong:

```powershell
docker compose --profile stream stop redpanda jobmanager taskmanager
```

<details><summary>Câu hỏi kiểm tra</summary>

1. *Tăng watermark từ 5 giây lên 1 giờ thì được gì, mất gì?* → Ít mất dữ liệu hơn, đổi lại kết quả ra trễ 1 giờ và Flink giữ nhiều state hơn.
2. *Vì sao bảng đích cần `PRIMARY KEY`?* → Sau khi khôi phục từ checkpoint, Flink có thể ghi lại. Có khoá thì là upsert, không nhân đôi. "Exactly-once" ngoài đời = at-least-once + sink idempotent.
3. *Topic 1 partition mà parallelism 3 thì sao?* → Subtask rảnh không phát watermark, watermark chung đứng yên, cửa sổ không bao giờ đóng.
4. *Khi nào không nên dùng streaming?* → Khi người dùng xem dashboard mỗi sáng. Batch 5 đến 15 phút một lần rẻ và dễ vận hành hơn nhiều.
</details>

---

## 8. Đóng gói và capstone (30 phút)

**Đóng gói.** [Dockerfile](09-ship/Dockerfile) chỉ chứa job ingest. [test_ingest.py](09-ship/test_ingest.py) kiểm ba tính chất: chạy lại không nhân đôi, lô này không đụng lô kia, lỗi giữa chừng không mất dữ liệu cũ. [ci.yml](.github/workflows/ci.yml) chạy test đó trên mỗi pull request.

```bash
pytest 09-ship -q
```

**Capstone.** Pipeline đầu-cuối với dữ liệu động đất của USGS, gói gọn mọi thứ đã học:

```bash
sh 10-capstone/run.sh 2026-01 2026-11
streamlit run 10-capstone/dashboard.py --server.address 0.0.0.0
```

Mở http://localhost:8501. Đọc theo thứ tự [ingest.py](10-capstone/ingest.py) (dlt, merge theo `id`) → [fct_earthquakes.sql](10-capstone/dbt/models/fct_earthquakes.sql) → [mart_daily.sql](10-capstone/dbt/models/mart_daily.sql) → [dashboard.py](10-capstone/dashboard.py).

**Bài tốt nghiệp.** Không nhìn tài liệu, trả lời ba câu ở khối 0 cho capstone này. Rồi vẽ kiến trúc cho hệ thống bạn đang làm: đơn hàng từ Postgres → warehouse → dashboard doanh thu hằng ngày.

---

## Đáp án bài tập cohort 2026

Bài tập để tự học, nên hãy thử trước khi mở.

<details><summary>Mở đáp án</summary>

| Module | Đáp án | Kiểm chứng |
|---|---|---|
| 1. Docker, SQL | Q1 xem bằng `docker run --rm python:3.13 pip --version`, Q2 `db:5432` (hoặc `postgres:5432`), Q3 8.007, Q4 2025-11-14, Q5 East Harlem North, Q6 Yorkville West, Q7 `init`, `apply -auto-approve`, `destroy` | Q3–Q6 đã chạy; Q1 chưa chạy |
| 2. Kestra | Q1 128,3 MiB, Q2 `green_tripdata_2020-04.csv`, Q3 24.648.499, Q4 1.734.051, Q5 1.925.152, Q6 `America/New_York` | Q1, Q3–Q5 đã chạy |
| 3. BigQuery | Q1 20.332.093, Q2 0 MB và 155,12 MB, Q3 columnar, Q4 8.333, Q5 partition dropoff + cluster VendorID, Q6 310,24 và 26,84 MB, Q7 GCP Bucket, Q8 False, Q9 0 byte | Q1, Q4 đã chạy; Q2, Q6 tính theo công thức |
| 4. dbt | Q1 chỉ `int_trips_unioned`, Q2 fail, Q3 12.184, Q4 East Harlem North, Q5 384.624, Q6 43.244.693 | Q3–Q6 đã chạy; Q3 tính số nhóm trực tiếp, không build đủ 2 năm yellow |
| 5. Bruin | Q1 `.bruin.yml` + `pipeline/` có `pipeline.yml` và `assets/`, Q2 `time_interval`, Q3 `--var 'taxi_types=["yellow"]'`, Q4 `--downstream`, Q5 `not_null`, Q6 `bruin lineage`, Q7 `--full-refresh` | Theo tài liệu khoá; Q2, Q5, Q7 có dùng trong lab |
| 6. Spark | Q2 25MB, Q3 162.604, Q4 90,6 giờ, Q5 cổng 4040, Q6 Governor's Island (đồng hạng với Arden Heights) | Đã chạy; Q1 ra 4.3.0 vì bản mới hơn |
| 7. Streaming | Q1 v25.3.9, Q2 10 giây, Q3 8.506, Q4 zone 74, Q5 81, Q6 2025-10-16 18:00 | Đã chạy. Gửi đúng thứ tự thì Q5 ra 82 |
| dlt | Chưa có đáp án | API của khoá đang hỏng |

Muốn tự kiểm lại Kestra Q1, Q3–Q5 và dbt Q3, Q6: `python lab/fetch.py full` (tải thêm khoảng 2–3GB), rồi `python lab/verify_full.py`.
</details>

## Phần chưa làm được ở local

Những mục này cần tài khoản cloud hoặc API key của bạn, nên tôi **chưa chạy**:

| Mục | Cần biết gì |
|---|---|
| BigQuery thật | Đặt `use_emulator = false` trong Terraform. SQL gần như giống DuckDB, thêm `PARTITION BY`, `CLUSTER BY` khi tạo bảng |
| BigQuery ML | `CREATE MODEL ... AS SELECT`. Huấn luyện mô hình cơ bản bằng SQL. Biết là có, tra khi cần |
| Dataproc | Spark do Google quản lý. Code giữ nguyên, đổi đường dẫn thành `gs://` và nộp bằng `gcloud dataproc jobs submit` |
| dbt Cloud, Bruin Cloud | Bản hosted: thêm lịch chạy, CI, giao diện. Khái niệm không đổi |
| Looker Studio, Metabase | BI kéo thả trên bảng mart. Capstone dùng Streamlit thay thế |
| Kestra AI Copilot, RAG | Cần API key Gemini. Sinh YAML flow từ mô tả |

## Nếu vẫn muốn xem video

Chỉ 7 video này đáng thời gian của bạn, tổng khoảng 65 phút, xem ở tốc độ 1.75x:

- [Partition và clustering](https://www.youtube.com/watch?v=-CqXf7vhhDs) (8 phút), [BigQuery internals](https://www.youtube.com/watch?v=eduHi1inM4s) (6 phút)
- [Analytics engineering basics](https://www.youtube.com/watch?v=uF76d5EmdtU) (7 phút)
- [Scheduling và backfill](https://www.youtube.com/watch?v=1pu_C_oOAMA) (5 phút)
- [Anatomy of a Spark cluster](https://www.youtube.com/watch?v=68CipcZt7ZA) (8 phút), [GroupBy](https://www.youtube.com/watch?v=9qrDsY_2COo) (15 phút), [Joins](https://www.youtube.com/watch?v=lu7TrqAWuH4) (17 phút)

## Chứng chỉ

Chỉ cấp cho người học theo cohort trực tiếp và nộp dự án cuối khoá. Cohort 2027 bắt đầu ngày 18/01/2027. Dự án không được dùng dữ liệu taxi, và phải là bài của chính bạn: hãy lấy capstone làm mẫu cấu trúc, chọn dataset khác và tự viết.

Lưu ý: nhánh `main` của repo đang viết lại cho 2027, phần lớn bài mới chỉ có khung. Nội dung đầy đủ nằm ở [cohorts/2026](https://github.com/DataTalksClub/data-engineering-zoomcamp/tree/main/cohorts/2026).

## Dọn dẹp khi học xong

Xoá container và toàn bộ dữ liệu lab (không đụng các project Docker khác của bạn):

```powershell
docker compose --profile kestra --profile stream --profile cloud down -v
```

Trả lại khoảng 10GB image:

```powershell
docker rmi de-lab de-pyflink taxi-ingest kestra/kestra:v1.1 redpandadata/redpanda:v25.3.9 fsouza/fake-gcs-server hashicorp/terraform:1.13
```

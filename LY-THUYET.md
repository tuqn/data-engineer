# Lý thuyết Data Engineering cho senior SWE

Trang này chỉ có lý thuyết: khái niệm, vì sao nó tồn tại, và chỗ hay sai. Phần chạy lab nằm ở [giáo trình 6 tiếng](GIAO-TRINH.html). Con số nào ghi "đo trong lab" là số thật trên máy của bạn.

Ít thời gian thì đọc chương 2, 3, 6, 7 trước. Bốn chương này đáng giá nhất khi phỏng vấn.

## 1. Bức tranh lớn (6 phút)

Data engineering là đưa dữ liệu từ nơi nó **sinh ra** tới nơi nó được **dùng để quyết định**, sao cho đúng, đủ, kịp lúc và không quá tốn tiền.

<figure><svg viewBox="0 0 760 150" role="img" aria-label="Dòng dữ liệu: nguồn, raw, staging, marts, người dùng">
<rect class="b" x="4" y="40" width="120" height="62" rx="8"/><text x="64" y="67" class="m">Nguồn</text><text x="64" y="87" class="m s">API, DB, Kafka</text>
<rect class="b" x="164" y="40" width="120" height="62" rx="8"/><text x="224" y="67" class="m">Raw</text><text x="224" y="87" class="m s">giữ nguyên bản</text>
<rect class="b" x="324" y="40" width="120" height="62" rx="8"/><text x="384" y="67" class="m">Staging</text><text x="384" y="87" class="m s">ép kiểu, lọc rác</text>
<rect class="a" x="484" y="40" width="120" height="62" rx="8"/><text x="544" y="67" class="m">Marts</text><text x="544" y="87" class="m s">fact, dimension</text>
<rect class="b" x="644" y="40" width="112" height="62" rx="8"/><text x="700" y="67" class="m">Người dùng</text><text x="700" y="87" class="m s">BI, ML, app</text>
<path class="l" d="M124 71H158" marker-end="url(#ar)"/><path class="l" d="M284 71H318" marker-end="url(#ar)"/><path class="l" d="M444 71H478" marker-end="url(#ar)"/><path class="l" d="M604 71H638" marker-end="url(#ar)"/><text x="144" y="28" class="m s">Extract + Load</text><text x="464" y="28" class="m s">Transform</text><text x="380" y="136" class="m s">Orchestration và kiểm tra chất lượng chạy xuyên suốt</text>
<defs><marker id="ar" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="8" markerHeight="8" orient="auto"><path class="h" d="M0 0L8 4L0 8z"/></marker></defs></svg><figcaption>Mỗi tầng có một nhiệm vụ. Sai logic ở marts thì tính lại từ raw, không phải xin lại dữ liệu từ nguồn.</figcaption></figure>

**OLTP và OLAP.** Cùng là database nhưng tối ưu cho hai việc ngược nhau:

| | OLTP (Postgres, MySQL) | OLAP (BigQuery, Snowflake, DuckDB) |
|---|---|---|
| Câu hỏi điển hình | Đơn 123 đang ở trạng thái nào? | Doanh thu theo vùng trong 2 năm? |
| Mỗi query đọc | Vài dòng, mọi cột | Hàng triệu dòng, vài cột |
| Lưu theo | Dòng | Cột |
| Tăng tốc bằng | Index | Bỏ qua khối dữ liệu không cần |
| Thiết kế bảng | Chuẩn hoá, tránh lặp | Cố ý lặp để đỡ join |

Đừng chạy báo cáo nặng trên database của app: nó đọc cả bảng, đẩy cache ra ngoài và làm chậm người dùng thật.

**ETL và ELT.** ETL biến đổi trước rồi mới nạp. ELT nạp thô trước rồi biến đổi ngay trong warehouse. Ngày nay ELT phổ biến vì lưu trữ rẻ, và vì còn giữ bản thô nên sửa logic chỉ cần chạy lại SQL. ETL vẫn cần khi phải che dữ liệu cá nhân *trước* khi lưu.

**Batch và streaming.** Batch xử lý từng lô theo lịch, streaming xử lý liên tục. Hỏi trước: *nếu số liệu chậm 15 phút thì ai bị thiệt?* Không ai thì dùng batch, vì nó rẻ hơn, dễ chạy lại và dễ debug hơn nhiều.

**Lake, warehouse, lakehouse.** Lake là file trên object storage: rẻ, chứa gì cũng được, nhưng không có transaction. Warehouse là database phân tích: nhanh, có quản trị, dữ liệu thường nằm trong định dạng riêng. Lakehouse thêm một lớp metadata lên file của lake để có transaction (chương 5).

<details><summary>Tự kiểm tra</summary>

1. *Vì sao nên giữ tầng raw dù tốn chỗ?* → Để chạy lại khi logic sai. Nguồn thường không giữ lịch sử, mất là mất hẳn.
2. *Sếp muốn "real-time dashboard". Hỏi lại gì?* → Ai nhìn nó, và họ hành động khác đi thế nào nếu số liệu trễ 15 phút. Thường câu trả lời là batch dày hơn.
</details>

## 2. Nạp dữ liệu đáng tin (9 phút)

Đây là chỗ tư duy backend giúp bạn nhiều nhất, và cũng là phần bị hỏi nhiều.

**Ba cách lấy dữ liệu từ nguồn:**

| Cách | Hoạt động | Hợp khi | Điểm yếu |
|---|---|---|---|
| Full load | Lấy lại toàn bộ | Bảng nhỏ | Tốn dần theo kích thước |
| Incremental theo mốc | Lấy dòng có `updated_at` lớn hơn mốc đã lưu | Bảng lớn, có cột cập nhật tin cậy | Không thấy dòng bị xoá; sót nếu `updated_at` không được cập nhật |
| CDC | Đọc log của database (WAL, binlog) | Cần cả xoá, cần gần real-time | Vận hành phức tạp hơn |

**Idempotent** nghĩa là chạy một lần hay năm lần đều ra cùng kết quả. Mọi pipeline đều sẽ phải chạy lại, nên đây là yêu cầu bắt buộc. Hai mẫu chính:

- **Xoá và nạp lại theo lô.** Đơn vị là ngày hoặc tháng. Đơn giản, xử lý được cả dòng đã biến mất khỏi nguồn.
- **Merge (upsert) theo khoá.** Hợp khi dòng cũ có thể đổi và khoá đáng tin. Không tự xoá dòng đã mất ở nguồn.

`INSERT` đơn thuần thì không idempotent. Nếu tầng raw chỉ ghi thêm, bước sau phải khử trùng.

**Bốn điều kiện để "xoá và nạp lại" thật sự an toàn:**

1. Xoá và nạp trong một transaction, để lỗi giữa chừng không làm mất dữ liệu cũ.
2. Hai lần chạy cùng một lô không được chồng nhau. Transaction không tự lo việc này.
3. Lô là tham số truyền vào, không lấy từ `now()`.
4. Kiểm số dòng trước khi commit. Nguồn trả rỗng mà vẫn báo xanh là lỗi tệ nhất.

**Đừng tin timestamp của nguồn.** Dữ liệu taxi trong lab có chuyến ghi năm 2088. Lấy `max(pickup_datetime)` làm mốc thì từ đó không nạp thêm được dòng nào, mà job vẫn báo thành công. Mốc nên là thứ bạn kiểm soát: tên file, mã lô, hoặc thời điểm nạp do bạn ghi.

**Dữ liệu đến trễ.** Đơn ngày 5 có thể được hoàn tiền ngày 8. Cách thường dùng là mỗi lần chạy đều tính lại N ngày gần nhất, với N chọn từ độ trễ thực tế đo được.

**Đảm bảo giao nhận:**

- *At-most-once*: có thể mất, không trùng.
- *At-least-once*: không mất, có thể trùng. Đây là mặc định thực tế.
- *Exactly-once*: ngoài đời thường là at-least-once cộng với đích ghi idempotent.

**Schema thay đổi.** Nguồn thêm cột thì thường vô hại. Đổi kiểu hoặc đổi ý nghĩa cột mới nguy hiểm, nhất là khi kiểu giữ nguyên mà đơn vị đổi từ đồng sang nghìn đồng. Kiểm schema lúc nạp, và thống nhất *data contract* với đội sở hữu nguồn.

<details><summary>Tự kiểm tra</summary>

1. *Incremental theo `updated_at` bỏ sót những gì?* → Dòng bị xoá cứng, dòng được sửa mà không cập nhật `updated_at`, và transaction commit muộn có `updated_at` nhỏ hơn mốc đã lưu.
2. *Vì sao job xanh chưa đủ?* → Job chỉ cho biết code không ném lỗi. Trong lab, bản dbt của khoá pass đủ 43 test mà vẫn thiếu 22.700 chuyến.
</details>

## 3. Lưu trữ theo cột (8 phút)

<figure><svg viewBox="0 0 760 210" role="img" aria-label="So sánh lưu theo dòng và lưu theo cột">
<text x="170" y="22" class="m">Lưu theo dòng</text><text x="580" y="22" class="m">Lưu theo cột</text>
<g><rect class="b" x="20" y="38" width="70" height="30"/><rect class="b" x="90" y="38" width="80" height="30"/><rect class="a" x="170" y="38" width="70" height="30"/><rect class="b" x="240" y="38" width="80" height="30"/><rect class="b" x="20" y="74" width="70" height="30"/><rect class="b" x="90" y="74" width="80" height="30"/><rect class="a" x="170" y="74" width="70" height="30"/><rect class="b" x="240" y="74" width="80" height="30"/><rect class="b" x="20" y="110" width="70" height="30"/><rect class="b" x="90" y="110" width="80" height="30"/><rect class="a" x="170" y="110" width="70" height="30"/><rect class="b" x="240" y="110" width="80" height="30"/></g>
<g class="s"><text x="55" y="58" class="m">id 1</text><text x="130" y="58" class="m">An</text><text x="205" y="58" class="m">500</text><text x="280" y="58" class="m">Hà Nội</text><text x="55" y="94" class="m">id 2</text><text x="130" y="94" class="m">Bình</text><text x="205" y="94" class="m">300</text><text x="280" y="94" class="m">Huế</text><text x="55" y="130" class="m">id 3</text><text x="130" y="130" class="m">Chi</text><text x="205" y="130" class="m">200</text><text x="280" y="130" class="m">Hà Nội</text></g>
<g><rect class="b" x="430" y="38" width="66" height="102"/><rect class="b" x="508" y="38" width="66" height="102"/><rect class="a" x="586" y="38" width="66" height="102"/><rect class="b" x="664" y="38" width="76" height="102"/></g>
<g class="s"><text x="463" y="62" class="m">1</text><text x="463" y="93" class="m">2</text><text x="463" y="124" class="m">3</text><text x="541" y="62" class="m">An</text><text x="541" y="93" class="m">Bình</text><text x="541" y="124" class="m">Chi</text><text x="619" y="62" class="m">500</text><text x="619" y="93" class="m">300</text><text x="619" y="124" class="m">200</text><text x="702" y="62" class="m">Hà Nội</text><text x="702" y="93" class="m">Huế</text><text x="702" y="124" class="m">Hà Nội</text></g>
<text x="170" y="172" class="m s">SUM(amount) phải đi qua mọi dòng, đọc cả</text><text x="170" y="191" class="m s">những cột không dùng</text><text x="580" y="172" class="m s">SUM(amount) chỉ đọc đúng một khối liền nhau</text></svg><figcaption>Phần tô màu là dữ liệu query thật sự cần.</figcaption></figure>

Lưu theo cột có hai lợi ích: chỉ đọc cột cần dùng, và nén tốt hơn vì các giá trị cùng loại nằm cạnh nhau. Đổi lại, sửa một dòng rất đắt. Vì vậy trong data người ta ghi đè cả khối thay vì `UPDATE` từng dòng.

**Parquet** là định dạng file theo cột phổ biến nhất. Bên trong một file:

- **Row group**: file được cắt ngang thành các nhóm dòng.
- **Column chunk**: trong mỗi nhóm, từng cột nằm riêng và được nén riêng.
- **Footer**: chứa schema và min/max của từng cột trong từng row group.

Nhờ min/max, engine biết trước nhóm nào chắc chắn không có dữ liệu cần tìm và bỏ qua. Điều này chỉ hiệu quả khi dữ liệu **được sắp xếp** theo cột hay lọc. Dữ liệu xáo trộn thì nhóm nào cũng có min/max rộng, không bỏ được gì.

**Partition và cluster:**

| | Partition | Cluster (sort) |
|---|---|---|
| Là gì | Tách hẳn thành thư mục hoặc phân vùng | Sắp xếp bên trong |
| Chọn cột | Cột hay lọc, ít giá trị, thường là ngày | Cột lọc hoặc join tiếp theo, nhiều giá trị cũng được |
| Biết trước chi phí | Có | Không chính xác |
| Lạm dụng thì | Quá nhiều file nhỏ | Tốn công sắp xếp lại |

Đo trong lab: query lọc 15 ngày trên bảng partition theo ngày chỉ mở **15 trên 182 file**. Nhưng nếu lọc bằng cột thời gian gốc thay vì cột partition, nó mở cả 182 file. Kết quả vẫn đúng nên không ai để ý, chỉ có hoá đơn tăng.

**Bẫy file nhỏ.** Mỗi file tốn chi phí mở, đọc footer, lập lịch. Hàng trăm nghìn file vài KB chậm hơn nhiều so với vài trăm file 128MB đến 1GB có cùng dữ liệu. Cách chữa là *compaction*: định kỳ gộp file nhỏ.

<details><summary>Tự kiểm tra</summary>

1. *Có nên partition theo `user_id` với 10 triệu người dùng?* → Không, sẽ tạo hàng triệu partition tí hon. Partition theo ngày, cluster theo `user_id`.
2. *Vì sao CSV không hợp làm tầng raw lâu dài?* → Không có kiểu dữ liệu, không nén theo cột, không bỏ qua được khối nào, và dễ vỡ vì dấu phẩy hay xuống dòng trong nội dung.
</details>

## 4. Data warehouse và chi phí (6 phút)

Warehouse hiện đại **tách lưu trữ khỏi tính toán**. Dữ liệu nằm trên storage phân tán, còn máy tính chỉ được cấp khi có query. Nhờ vậy hai phần co giãn độc lập, và nhiều đội đọc chung một bảng mà không giành CPU của nhau.

Với BigQuery, query được chia thành cây: gốc nhận query, các nút lá đọc dữ liệu song song, nút giữa gộp kết quả dần lên. Đơn vị tính toán gọi là *slot*.

**Hai cách tính tiền thường gặp:**

- *Theo byte quét* (BigQuery on-demand): query càng đọc nhiều cột và nhiều partition càng đắt.
- *Theo thời gian máy chạy* (Snowflake, Databricks, BigQuery theo slot): máy bật càng lâu, càng to thì càng đắt.

Với kiểu tính theo byte, bạn ước lượng được bằng tay: `số dòng × kích thước kiểu × số cột`. Bảng 20.332.093 dòng, đọc một cột số nguyên 8 byte là **155,12 MB**, hai cột là 310,24 MB.

**Quy tắc suy ra trực tiếp từ đó:**

- Không `SELECT *`. Chỉ liệt kê cột cần.
- Luôn lọc theo cột partition.
- `LIMIT 10` không làm rẻ hơn trên bảng thường, vì các cột vẫn bị quét.
- Bảng tổng hợp dùng lại nhiều thì lưu ra thành bảng, đừng để mỗi dashboard tự tính lại.

**External table** là bảng chỉ có định nghĩa, dữ liệu vẫn nằm ở file ngoài. Tiện để nạp hoặc xem nhanh, nhưng chậm hơn và engine biết ít thông tin hơn để tối ưu. **Materialized view** là kết quả tính sẵn mà hệ thống tự cập nhật, đổi lại bị giới hạn loại query.

<details><summary>Tự kiểm tra</summary>

1. *Một dashboard tự làm mới mỗi phút, quét 50GB mỗi lần. Sửa gì trước?* → Tính sẵn một bảng tổng hợp nhỏ cho dashboard đọc, rồi mới bàn tới tần suất làm mới.
2. *Vì sao `count(*)` thường miễn phí trên BigQuery?* → Số dòng có sẵn trong metadata, không cần quét cột nào.
</details>

## 5. Lakehouse và Iceberg (6 phút)

Vấn đề của một thư mục Parquet: người đọc có thể thấy một nửa số file đang ghi, hai người ghi có thể đè nhau, và muốn xoá một dòng phải tự viết lại file. Iceberg (cũng như Delta Lake, Hudi) giải quyết bằng **metadata**.

<figure><svg viewBox="0 0 760 236" role="img" aria-label="Cây metadata của Iceberg">
<rect class="a" x="290" y="6" width="180" height="40" rx="8"/><text x="380" y="31" class="m">Catalog: con trỏ</text>
<rect class="b" x="130" y="76" width="200" height="40" rx="8"/><text x="230" y="101" class="m">Snapshot 1 (cũ)</text><rect class="a" x="430" y="76" width="200" height="40" rx="8"/><text x="530" y="101" class="m">Snapshot 2 (hiện tại)</text>
<rect class="b" x="60" y="184" width="140" height="40" rx="8"/><text x="130" y="209" class="m s">file-a.parquet</text><rect class="b" x="310" y="184" width="140" height="40" rx="8"/><text x="380" y="209" class="m s">file-b.parquet</text><rect class="b" x="560" y="184" width="140" height="40" rx="8"/><text x="630" y="209" class="m s">file-c.parquet</text>
<path class="l" d="M400 46L500 72" marker-end="url(#ar)"/><path class="l" d="M210 116L140 180" marker-end="url(#ar)"/><path class="l" d="M250 116L360 180" marker-end="url(#ar)"/><path class="l" d="M510 116L400 180" marker-end="url(#ar)"/><path class="l" d="M550 116L620 180" marker-end="url(#ar)"/><text x="60" y="152" class="s">danh sách file</text></svg><figcaption>Hai snapshot dùng chung file-b. Commit chỉ là chuyển con trỏ ở catalog.</figcaption></figure>

Mỗi lần ghi tạo ra file dữ liệu mới và một *snapshot* mới liệt kê các file thuộc về bảng. Bước cuối cùng là chuyển con trỏ trong **catalog** sang snapshot mới, một thao tác nguyên tử. Từ thiết kế đó suy ra mọi tính năng:

- **ACID**: người đọc chỉ thấy snapshot cũ hoặc mới, không bao giờ thấy trạng thái dở dang.
- **Hai người cùng ghi**: người đến sau thấy con trỏ đã đổi, bị từ chối rồi thử lại. Đây là optimistic locking quen thuộc.
- **Time travel**: đọc lại snapshot cũ, vì file cũ vẫn còn đó.
- **Schema evolution**: thêm hoặc đổi tên cột chỉ sửa metadata, không ghi lại dữ liệu.

Cái giá là phải bảo trì: dọn snapshot cũ và gộp file nhỏ. Không dọn thì "đã xoá" vẫn còn trên đĩa, một vấn đề thật khi phải xoá dữ liệu cá nhân theo yêu cầu.

Xem code chạy thật: [iceberg_lab.py](03-warehouse/iceberg_lab.py).

<details><summary>Tự kiểm tra</summary>

1. *Vì sao cần catalog, để con trỏ trong một file có được không?* → Cần một nơi đổi con trỏ kiểu so sánh rồi thay (compare-and-swap) để hai người ghi không đè nhau. Catalog đảm nhận việc đó, và còn giúp nhiều engine cùng tìm thấy bảng.
2. *Xoá một dòng trong Iceberg thì chuyện gì xảy ra?* → Hoặc ghi lại file chứa dòng đó (copy-on-write), hoặc ghi thêm file đánh dấu xoá (merge-on-read). Cách đầu ghi chậm đọc nhanh, cách sau ngược lại.
</details>

## 6. SQL phân tích (15 phút)

Muốn chạy thử, mở psql rồi dán lần lượt từng khối. Các bảng ở đây là bảng tạm, thoát ra là mất.

```powershell
docker compose exec postgres psql -U root -d ny_taxi
```

```sql run
create temp table events (user_id text, ts timestamp);
insert into events values
  ('An',   '2026-01-01 09:00'), ('An',   '2026-01-01 09:10'),
  ('An',   '2026-01-01 09:10'), ('An',   '2026-01-01 14:00'),
  ('An',   '2026-01-02 08:00'), ('An',   '2026-01-03 08:00'),
  ('Bình', '2026-01-01 10:00'), ('Bình', '2026-01-03 10:00');
```

### Thứ tự thực thi

Bạn viết `SELECT` đầu tiên, nhưng database nghĩ theo thứ tự khác:

`FROM / JOIN` → `WHERE` → `GROUP BY` → `HAVING` → **window** → `SELECT` → `DISTINCT` → `ORDER BY` → `LIMIT`

Hệ quả hay gặp nhất: window chạy sau `WHERE`, nên không thể viết `WHERE row_number() ... = 1`. Phải bọc thành subquery. BigQuery, Snowflake và DuckDB có `QUALIFY` để viết gọn; Postgres thì không.

### Window function

Tính trên một nhóm dòng mà không gộp dòng lại:

```text
hàm() OVER (PARTITION BY nhóm  ORDER BY thứ tự  ROWS BETWEEN ... AND ...)
```

| Hàm | Dùng để |
|---|---|
| `row_number()` | Đánh số không trùng, để khử trùng hoặc lấy dòng mới nhất |
| `rank()`, `dense_rank()` | Xếp hạng có đồng hạng. `rank` nhảy số (1, 1, 3), `dense_rank` thì không (1, 1, 2) |
| `lag()`, `lead()` | Giá trị của dòng trước, dòng sau |
| `sum() over`, `avg() over` | Cộng dồn, trung bình trượt |

**Bẫy khung mặc định.** Có `ORDER BY` mà không ghi `ROWS`, SQL dùng `RANGE`: mọi dòng có cùng giá trị sắp xếp được cộng cùng lúc.

```sql run
select user_id, ts,
       count(*) over (partition by user_id order by ts) as mac_dinh,
       count(*) over (partition by user_id order by ts
                      rows between unbounded preceding and current row) as theo_dong
from events where user_id = 'An' order by ts, theo_dong;
```

Hai dòng 09:10 cùng ra 3 ở cột đầu, còn cột sau ra 2 rồi 3.

### Bốn mẫu phải thuộc

**Mẫu 1: khử trùng, hoặc lấy bản ghi mới nhất.**

```sql run
select user_id, ts from (
  select *, row_number() over (partition by user_id, ts order by ts) as rn
  from events
) x where rn = 1 order by user_id, ts;
```

Muốn lấy lần gần nhất của mỗi người: `partition by user_id order by ts desc`. Top N mỗi nhóm cũng là mẫu này với `rn <= N`.

**Mẫu 2: sessionization.** Đánh dấu chỗ bắt đầu, rồi cộng dồn thành mã phiên.

```sql run
with danh_dau as (
  select *, case when ts - lag(ts) over (partition by user_id order by ts)
                      <= interval '30 minutes' then 0 else 1 end as phien_moi
  from events
)
select user_id, ts,
       sum(phien_moi) over (partition by user_id order by ts) as phien
from danh_dau order by user_id, ts;
```

Dòng đầu tiên có `lag` là `NULL`, phép so sánh ra `NULL`, rơi vào `else 1`. Đúng ý, nhưng phải biết vì sao nó đúng.

**Mẫu 3: chuỗi liên tiếp (gaps and islands).** Ngày trừ số thứ tự ra một hằng số chừng nào các ngày còn liền nhau.

```sql run
with ngay as (select distinct user_id, ts::date as d from events),
nhom as (
  select *, d - (row_number() over (partition by user_id order by d))::int as dao
  from ngay
)
select user_id, min(d) as tu, max(d) as den, count(*) as so_ngay_lien_tiep
from nhom group by user_id, dao order by so_ngay_lien_tiep desc, user_id, tu;
```

An có chuỗi 3 ngày, Bình có hai chuỗi 1 ngày.

**Mẫu 4: retention theo cohort.** Tìm ngày đầu tiên của mỗi người, rồi đếm ai quay lại sau N ngày.

```sql run
with dau as (select user_id, min(ts::date) as ngay_dau from events group by user_id)
select d.ngay_dau, e.ts::date - d.ngay_dau as sau_n_ngay,
       count(distinct e.user_id) as con_lai
from dau d join events e using (user_id)
group by 1, 2 order by 1, 2;
```

### Ba bẫy làm sai số mà không báo lỗi

**Join nhân dòng (fan-out).** Join bảng một với bảng nhiều rồi cộng cột của bảng một:

```sql run
create temp table orders (order_id int, ship int);
create temp table items (order_id int, sku text);
insert into orders values (101, 30);
insert into items values (101, 'áo'), (101, 'quần'), (101, 'mũ');

select sum(o.ship) as sai from orders o join items i using (order_id);
select sum(ship) as dung from orders;
```

Kết quả là 90 và 30. Cách phòng: trước mỗi join, nói rõ grain của từng bên. Hai bảng "nhiều" thì gộp về cùng grain trước rồi mới join. `SUM(DISTINCT ...)` không phải cách chữa, vì hai đơn cùng phí ship sẽ bị tính một lần.

**`NOT IN` gặp `NULL`.** Chỉ một `NULL` trong danh sách là kết quả rỗng hoàn toàn. Dùng `NOT EXISTS`.

```sql run
select count(*) as not_in from events where user_id not in ('Bình', null);
select count(*) as khac_binh from events where user_id <> 'Bình';
```

**`LEFT JOIN` bị biến thành `INNER JOIN`.** Đặt điều kiện của bảng bên phải trong `WHERE` sẽ loại hết dòng không khớp. Điều kiện đó phải nằm trong `ON`.

Nhớ thêm: `count(cot)` bỏ qua `NULL`, `count(*)` thì không. `avg` cũng bỏ qua `NULL`, nên trung bình của (10, NULL) là 10, không phải 5.

<details><summary>Cách làm một câu SQL phỏng vấn</summary>

1. Nhắc lại đề và hỏi về trùng lặp, `NULL`, múi giờ.
2. Nói grain của kết quả: "mỗi dòng là một người dùng, một ngày".
3. Viết từng CTE, mỗi CTE nói được grain của nó.
4. Tự kiểm bằng một ví dụ 3 đến 5 dòng.
5. Nêu trường hợp biên: người chỉ có một sự kiện, ngày không có dữ liệu.
</details>

## 7. Mô hình hoá dữ liệu (12 phút)

Mục tiêu: người khác viết được query đúng mà không cần hỏi bạn.

### Bốn bước thiết kế

1. **Chọn quy trình nghiệp vụ**: đặt hàng, giao hàng, thanh toán. Mỗi quy trình thường là một fact.
2. **Chốt grain**: một dòng là gì? Ưu tiên mức chi tiết nhất có thể, vì từ chi tiết luôn gộp lên được, ngược lại thì không.
3. **Chọn dimension**: ai, cái gì, ở đâu, khi nào.
4. **Chọn số đo**: những con số đúng với grain đó.

<figure><svg viewBox="0 0 760 250" role="img" aria-label="Star schema: fact ở giữa, bốn dimension xung quanh">
<path class="l" d="M200 55L290 100M560 55L470 100M200 195L290 150M560 195L470 150"/>
<rect class="a" x="290" y="70" width="180" height="110" rx="8"/><text x="380" y="95" class="m">fct_order_items</text><text x="380" y="118" class="m s">khoá tới 4 dimension</text><text x="380" y="138" class="m s">quantity, amount</text><text x="380" y="164" class="m s">1 dòng = 1 sản phẩm / đơn</text>
<rect class="b" x="20" y="24" width="180" height="62" rx="8"/><text x="110" y="50" class="m">dim_customer</text><text x="110" y="71" class="m s">tên, thành phố, hạng</text>
<rect class="b" x="560" y="24" width="180" height="62" rx="8"/><text x="650" y="50" class="m">dim_product</text><text x="650" y="71" class="m s">tên, ngành hàng</text>
<rect class="b" x="20" y="164" width="180" height="62" rx="8"/><text x="110" y="190" class="m">dim_date</text><text x="110" y="211" class="m s">ngày, tuần, ngày lễ</text>
<rect class="b" x="560" y="164" width="180" height="62" rx="8"/><text x="650" y="190" class="m">dim_store</text><text x="650" y="211" class="m s">cửa hàng, vùng</text></svg><figcaption>Star schema: một fact, các dimension nối thẳng vào, mỗi câu hỏi chỉ cần một tầng join.</figcaption></figure>

### Ba loại fact

| Loại | Một dòng là | Ví dụ |
|---|---|---|
| Transaction | Một sự việc, không sửa về sau | Một sản phẩm được bán |
| Periodic snapshot | Trạng thái cuối mỗi kỳ | Tồn kho cuối ngày của từng mặt hàng |
| Accumulating snapshot | Một quy trình, cập nhật dần qua từng mốc | Đơn hàng: đặt, đóng gói, giao, nhận |

**Số đo cộng được tới đâu?** Doanh thu cộng được theo mọi chiều. Tồn kho cộng được theo cửa hàng nhưng **không** cộng được theo ngày. Tỷ lệ thì không cộng được theo chiều nào: hãy lưu tử số và mẫu số, chia ở bước cuối.

### Khi dimension thay đổi: SCD

An chuyển từ Hà Nội vào Đà Nẵng tháng 3. Doanh thu tháng 2 của An tính cho đâu?

- **Type 0**: không bao giờ đổi, như ngày sinh.
- **Type 1**: ghi đè. Đơn giản, nhưng lịch sử bị viết lại và báo cáo cũ tự đổi số.
- **Type 2**: thêm dòng mới, giữ dòng cũ với khoảng hiệu lực.

```sql run
create temp table dim_customer (customer_key int, customer_id text, city text, valid_from date, valid_to date);
insert into dim_customer values
  (1, 'An', 'Hà Nội',  '2025-01-01', '2026-03-01'),
  (2, 'An', 'Đà Nẵng', '2026-03-01', '9999-12-31');
create temp table sales (customer_id text, order_date date, amount int);
insert into sales values ('An', '2026-02-10', 500), ('An', '2026-04-05', 300);

select c.city, sum(s.amount) as doanh_thu
from sales s
join dim_customer c
  on  c.customer_id = s.customer_id
  and s.order_date >= c.valid_from
  and s.order_date <  c.valid_to
group by c.city order by doanh_thu desc;
```

Ra Hà Nội 500, Đà Nẵng 300. Dùng khoảng **nửa mở** (`>=` và `<`) để một ngày không bao giờ khớp hai dòng.

`customer_id` giờ xuất hiện nhiều lần nên không còn là khoá. Vì vậy cần **surrogate key** (`customer_key`) do warehouse tự tạo. Cách phổ biến là tra khoá này lúc nạp fact rồi lưu luôn vào fact, để người dùng chỉ cần join bằng một cột.

Không phải cột nào cũng cần Type 2. Hỏi nghiệp vụ: *có ai cần biết giá trị tại thời điểm đó không?*

### Các lựa chọn khác

- **Snowflake schema**: dimension tách nhỏ tiếp thành nhiều bảng. Ít lặp hơn nhưng nhiều join hơn, thường không đáng.
- **One Big Table**: gộp hết vào một bảng rộng. Dễ dùng và nhanh trên kho cột, nhưng khó sửa khi dimension đổi. Thường dựng *từ* star schema làm lớp cuối.
- **Conformed dimension**: nhiều fact dùng chung một `dim_customer`. Nhờ đó số liệu của các đội so được với nhau.
- **Medallion (bronze, silver, gold)**: cách gọi khác của raw, staging, marts. Nó nói về *tầng*, không thay thế việc mô hình hoá.

<details><summary>Tự kiểm tra</summary>

1. *Vì sao không trộn tổng đơn hàng và từng sản phẩm trong một fact?* → Hai grain khác nhau trong một bảng, `SUM` sẽ đếm trùng. Tách hai fact, hoặc phân bổ số cấp đơn xuống từng sản phẩm theo quy tắc rõ ràng.
2. *Fact có dòng không tìm thấy khách hàng thì sao?* → Đừng bỏ dòng. Trỏ tới một dòng "Không rõ" trong dimension để tổng doanh thu vẫn đúng, và cảnh báo để điều tra.
3. *Vì sao cần `dim_date` khi đã có hàm ngày tháng?* → Để có ngày lễ, năm tài chính, và để hiện được cả những ngày không có đơn nào.
</details>

## 8. dbt và analytics engineering (7 phút)

dbt đưa cách làm phần mềm vào SQL: version control, module, test, tài liệu, môi trường dev và prod. Bạn chỉ viết `SELECT`, dbt biên dịch rồi gửi cho warehouse chạy.

- **`source()`** khai báo bảng thô, ranh giới với phần nạp dữ liệu.
- **`ref()`** trỏ tới model khác. Từ các `ref` này dbt dựng DAG và biết thứ tự chạy.
- **Jinja macro** là hàm sinh ra SQL lúc biên dịch.

**Chọn materialization:**

| Kiểu | Là gì | Dùng khi |
|---|---|---|
| View | Chỉ lưu câu query | Mặc định, model nhẹ |
| Table | Dựng lại toàn bộ mỗi lần | Được đọc nhiều, dựng đủ nhanh |
| Incremental | Chỉ xử lý phần mới | Dựng lại toàn bộ quá lâu |
| Ephemeral | Nhúng vào model khác như CTE | Bước trung gian nhỏ |

Incremental là tối ưu, không phải mặc định. Nó thêm trạng thái, và trạng thái thêm lỗi: điều kiện lọc sai thì mất dữ liệu trong im lặng. Hãy có cách dựng lại toàn bộ (`--full-refresh`) và định kỳ so số dòng với tầng trước.

**Hai loại test:**

- **Data test** kiểm *dữ liệu* sau khi chạy: `unique`, `not_null`, `accepted_values`, `relationships`.
- **Unit test** kiểm *logic* với đầu vào giả, chạy trước khi đụng dữ liệu thật.

Còn thiếu một loại hay bị quên: test **độ đầy đủ**, tức so số dòng hoặc tổng tiền giữa hai tầng. Bốn test có sẵn ở trên hầu như không phát hiện được dòng bị thiếu, vì chúng chỉ nhìn những dòng đang có.

**Contract** khoá tên và kiểu cột của model, giống interface. **Freshness** cảnh báo khi nguồn ngừng cập nhật. **Snapshot** tự tạo bảng SCD Type 2 từ một bảng nguồn hay bị ghi đè.

<details><summary>Tự kiểm tra</summary>

1. *Staging khác marts thế nào?* → Staging bám theo nguồn: một model cho một bảng, chỉ dọn dẹp. Marts bám theo nghiệp vụ, là nơi đặt logic.
2. *Vì sao snapshot phải chạy đều?* → Nó chỉ thấy trạng thái lúc chạy. Chạy mỗi ngày mà dữ liệu đổi hai lần trong ngày thì mất lần đầu.
</details>

## 9. Orchestration (6 phút)

Cron chỉ biết bắt đầu đúng giờ. Orchestrator còn biết **phụ thuộc, trạng thái và dữ liệu của kỳ nào**.

- **DAG**: các task nối nhau thành đồ thị không vòng. Task lỗi thì các task sau dừng.
- **Khoảng dữ liệu**: mỗi lần chạy gắn với một khoảng, ví dụ cả ngày 5. Code nhận khoảng này làm tham số.
- **Backfill**: chạy lại nhiều khoảng trong quá khứ. Chỉ làm được khi task idempotent và không dùng `now()`.
- **Retry**: cho lỗi tạm thời như mất mạng. Lỗi logic thì retry vô ích, và task không idempotent thì retry gây hại.
- **Sensor hoặc trigger**: chờ một điều kiện, như file xuất hiện, thay vì đoán giờ.
- **Giới hạn song song**: để backfill 365 ngày không đánh sập database nguồn.

**Orchestrator nên điều phối, không nên tính toán.** Đẩy việc nặng cho warehouse hoặc Spark. Xử lý file 10GB ngay trong worker của Airflow là lỗi thiết kế thường gặp.

**Từ Kestra sang Airflow:** flow là DAG, task là operator, trigger là schedule. Điểm dễ nhầm: với lịch hằng ngày kiểu truyền thống của Airflow 2, lần chạy *của* ngày 5 bắt đầu khi ngày 5 **kết thúc**. Airflow 3 đổi hành vi mặc định này, nên hãy kiểm phiên bản đội bạn đang dùng.

<details><summary>Tự kiểm tra</summary>

1. *Job 2h sáng hôm nay hỏng, 9h mới sửa xong. Chạy lại cần chắc điều gì?* → Nó xử lý đúng khoảng dữ liệu của lần hỏng, không phải "từ 2h đến 9h"; và kết quả nửa vời của lần trước bị ghi đè.
2. *Task A ghi file, task B đọc. Vì sao không truyền dữ liệu qua orchestrator?* → Nó lưu metadata trong database riêng, chỉ hợp với giá trị nhỏ. Truyền đường dẫn, không truyền nội dung.
</details>

## 10. Spark và xử lý phân tán (9 phút)

Spark chia dữ liệu thành **partition** và cho nhiều máy cùng xử lý. **Driver** lập kế hoạch, **executor** làm việc. Một action sinh ra **job**, job chia thành **stage** tại mỗi lần shuffle, stage gồm nhiều **task**, mỗi task xử lý một partition.

**Lazy.** Transformation (`filter`, `select`, `join`) chỉ ghi vào kế hoạch. Action (`count`, `write`) mới chạy. Nhờ đợi, Spark thấy toàn bộ kế hoạch để tối ưu, ví dụ đẩy phép lọc xuống tận lúc đọc file.

<figure><svg viewBox="0 0 760 226" role="img" aria-label="Shuffle: dữ liệu từ mỗi partition được gửi tới partition theo khoá">
<text x="110" y="20" class="m">Trước shuffle</text><text x="380" y="20" class="m">Truyền qua mạng</text><text x="650" y="20" class="m">Sau shuffle</text>
<rect class="b" x="20" y="36" width="180" height="46" rx="8"/><text x="110" y="64" class="m s">A A B</text><rect class="b" x="20" y="96" width="180" height="46" rx="8"/><text x="110" y="124" class="m s">B C A</text><rect class="b" x="20" y="156" width="180" height="46" rx="8"/><text x="110" y="184" class="m s">C B A</text>
<rect class="a" x="560" y="36" width="180" height="46" rx="8"/><text x="650" y="64" class="m s">A A A A</text><rect class="a" x="560" y="96" width="180" height="46" rx="8"/><text x="650" y="124" class="m s">B B B</text><rect class="a" x="560" y="156" width="180" height="46" rx="8"/><text x="650" y="184" class="m s">C C</text>
<path class="l" d="M200 54L554 54" marker-end="url(#ar)"/><path class="l" d="M200 64L554 112" marker-end="url(#ar)"/><path class="l" d="M200 112L554 62" marker-end="url(#ar)"/><path class="l" d="M200 119L554 119" marker-end="url(#ar)"/><path class="l" d="M200 126L554 172" marker-end="url(#ar)"/><path class="l" d="M200 172L554 70" marker-end="url(#ar)"/><path class="l" d="M200 180L554 128" marker-end="url(#ar)"/><path class="l" d="M200 187L554 187" marker-end="url(#ar)"/></svg><figcaption>GROUP BY và JOIN cần các dòng cùng khoá về cùng một nơi.</figcaption></figure>

**Shuffle** là khi dữ liệu phải đổi chỗ giữa các máy: ghi ra đĩa, truyền qua mạng, đọc lại. Đây gần như luôn là phần đắt nhất.

- *Narrow* (`filter`, `select`): mỗi partition tự xử lý, không shuffle.
- *Wide* (`groupBy`, `join`, `distinct`, `orderBy`): phải shuffle.

Với `groupBy`, Spark cộng trước trong từng partition rồi mới shuffle phần đã gộp, nên lượng truyền đi nhỏ hơn nhiều.

**Hai cách join chính:**

| | Broadcast join | Sort-merge join |
|---|---|---|
| Cách làm | Gửi bảng nhỏ tới mọi executor | Shuffle và sắp xếp cả hai bảng |
| Hợp khi | Một bảng đủ nhỏ để nằm trong RAM | Cả hai đều lớn |
| Đo trong lab | 2,5 giây | 7,9 giây |

**Skew.** Một khoá chiếm phần lớn dữ liệu, nên một task chạy mãi trong khi các task khác đã xong. Nhận biết: 199/200 task xong ngay, task cuối chạy cả giờ. Xử lý theo thứ tự: lọc khoá vô nghĩa (thường là `NULL`), broadcast nếu được, để AQE tự chia partition lệch, cuối cùng mới *salting* (gắn thêm số ngẫu nhiên vào khoá để chia nhỏ).

**Số partition.** Quá ít thì mỗi task quá nặng, tràn ra đĩa hoặc hết RAM. Quá nhiều thì tốn công lập lịch: trong lab, tăng từ 8 lên 2000 làm sort-merge join chậm từ 7,9 lên 37,4 giây. `repartition` shuffle để chia đều, `coalesce` chỉ gộp bớt nên rẻ hơn.

**Khi nào cần Spark?** Khi dữ liệu vượt sức một máy, hoặc logic khó viết bằng SQL. Nhiều việc vài chục GB chạy tốt trên DuckDB hoặc warehouse.

<details><summary>Tự kiểm tra</summary>

1. *Job Spark chậm, bạn xem gì trước?* → Spark UI: stage nào lâu nhất, thời gian task có lệch nhau không (skew), lượng shuffle, có spill ra đĩa không.
2. *Vì sao tránh Python UDF?* → Dữ liệu phải chuyển qua lại giữa JVM và Python, và bộ tối ưu không nhìn được bên trong hàm. Ưu tiên hàm có sẵn, rồi tới pandas UDF.
3. *`collect()` nguy hiểm ở đâu?* → Kéo toàn bộ dữ liệu về driver, dễ hết RAM.
</details>

## 11. Streaming (10 phút)

### Kafka

- **Topic** chia thành **partition**. Mỗi partition là một log chỉ ghi thêm, mỗi message có **offset**.
- Thứ tự chỉ được đảm bảo **trong một partition**. Muốn sự kiện của một đơn hàng đúng thứ tự thì dùng mã đơn làm key, vì cùng key vào cùng partition.
- **Consumer group** chia nhau các partition. Số consumer nhiều hơn số partition thì phần dư ngồi không.
- Đọc xong message không mất. Mỗi group tự nhớ offset, nên nhiều hệ thống đọc cùng topic và có thể đọc lại từ đầu trong thời hạn lưu.
- Lưu offset **sau** khi xử lý là at-least-once. Lưu **trước** là at-most-once.

### Thời gian là phần khó nhất

*Event time* là lúc việc xảy ra, *processing time* là lúc hệ thống nhận được. Báo cáo cần event time, nhưng dữ liệu đến trễ và sai thứ tự. Vậy khi nào thì chốt được kết quả của khung 8:00 đến 8:05?

<figure><svg viewBox="0 0 760 190" role="img" aria-label="Watermark đóng cửa sổ, sự kiện trễ bị loại">
<rect class="a" x="60" y="40" width="300" height="70" rx="4"/><text x="210" y="30" class="m s">cửa sổ 8:00 – 8:05 (theo giờ sự kiện)</text>
<circle class="d" cx="110" cy="75" r="8"/><circle class="d" cx="190" cy="75" r="8"/><circle class="d" cx="290" cy="75" r="8"/><circle class="d" cx="430" cy="75" r="8"/><text x="430" y="54" class="m s">8:06</text>
<path class="w" d="M490 34V126"/><text x="490" y="24" class="m s">watermark qua 8:05, đóng cửa sổ</text>
<circle class="x" cx="610" cy="75" r="8"/><text x="610" y="54" class="m s">8:04 đến trễ</text><text x="610" y="104" class="m s">bị bỏ</text>
<path class="l" d="M30 140H730" marker-end="url(#ar)"/><text x="380" y="168" class="m s">thứ tự hệ thống nhận được</text></svg><figcaption>Watermark là lời tuyên bố: tôi tin mọi sự kiện trước thời điểm này đã đến.</figcaption></figure>

**Watermark** thường bằng thời gian sự kiện lớn nhất đã thấy, trừ đi một khoảng chờ. Chờ lâu thì đủ hơn nhưng trễ hơn và tốn bộ nhớ hơn. Không có con số đúng, chỉ có con số hợp với nghiệp vụ.

Sự kiện trễ quá có ba cách xử lý: bỏ, cập nhật lại kết quả đã phát, hoặc đẩy sang luồng riêng để xử lý sau. Dù chọn cách nào, hãy **đếm số bị bỏ**. Trong lab, bài mẫu của khoá bỏ 20–31% dữ liệu mà không có dấu hiệu gì.

**Các loại cửa sổ:** *tumbling* (liền nhau, không chồng), *sliding* (chồng nhau, như 10 phút gần nhất tính lại mỗi phút), *session* (kết thúc khi im lặng đủ lâu).

### State và phục hồi

Đếm theo cửa sổ nghĩa là phải nhớ, gọi là **state**. Flink định kỳ chụp state cùng offset của Kafka thành **checkpoint**. Máy chết thì khôi phục từ checkpoint và đọc tiếp từ đúng offset đó.

Sau khi phục hồi, một số kết quả có thể được ghi lại lần nữa. Muốn đúng một lần ở đầu ra thì đích phải idempotent (upsert theo khoá) hoặc tham gia transaction với Flink.

<details><summary>Tự kiểm tra</summary>

1. *Vì sao một partition không có dữ liệu làm cả job đứng?* → Watermark chung lấy giá trị nhỏ nhất của các nguồn. Partition im lặng giữ nó đứng yên. Flink có cấu hình idle timeout để bỏ qua.
2. *Tăng số partition của topic có hại gì?* → Key bị phân bổ lại, nên sự kiện cũ và mới của cùng key nằm ở hai partition, mất thứ tự.
3. *Consumer lag tăng dần nghĩa là gì?* → Xử lý chậm hơn tốc độ dữ liệu vào. Đây là chỉ số đầu tiên cần theo dõi.
</details>

## 12. Chất lượng và vận hành (6 phút)

Khác biệt lớn nhất với backend: service hỏng thì trả lỗi 500, còn pipeline hỏng thường **vẫn trả ra số, chỉ là số sai**.

**Năm thứ cần theo dõi ở mỗi bảng quan trọng:**

| Chỉ số | Câu hỏi |
|---|---|
| Độ tươi | Lần cập nhật cuối là khi nào? |
| Số lượng | Số dòng hôm nay có bất thường so với mọi ngày? |
| Schema | Cột có đổi kiểu hay biến mất? |
| Phân bố | Tỷ lệ `NULL`, giá trị nhỏ nhất, lớn nhất có hợp lý? |
| Lineage | Bảng này hỏng thì báo cáo nào bị ảnh hưởng? |

**Dừng hay cảnh báo?** Sai ở khoá hoặc tiền thì dừng pipeline: số cũ tốt hơn số sai. Lệch nhẹ thì cảnh báo rồi chạy tiếp. Cảnh báo quá nhiều sẽ chẳng ai đọc.

**Ghi, kiểm, rồi mới công bố.** Ghi ra bảng tạm, chạy test, đạt thì mới đổi sang bảng chính. Người dùng không bao giờ thấy dữ liệu chưa kiểm. Đây là blue-green deployment cho dữ liệu.

**Xử lý sự cố dữ liệu:** chặn lan rộng, báo người dùng bảng nào đang sai và từ ngày nào, tìm gốc theo lineage, sửa, backfill, rồi thêm test để lần sau bắt được sớm.

**Những phần bạn đã quen:** hạ tầng bằng Terraform, đóng gói bằng Docker, CI cho mỗi pull request, secret không nằm trong code. Phần mới là quyền theo cột và dòng, và dữ liệu cá nhân: biết nó nằm ở đâu, che khi không cần, và xoá được thật khi có yêu cầu.

<details><summary>Tự kiểm tra</summary>

1. *Doanh thu hôm nay giảm 40%. Kiểm gì trước khi báo động kinh doanh?* → Độ tươi và số dòng của bảng nguồn, có thiếu lô nào không, join có mất dòng không. Phần lớn "sự cố kinh doanh" kiểu này cần loại trừ lỗi dữ liệu trước.
2. *Môi trường dev nên dùng dữ liệu gì?* → Một phần nhỏ dữ liệu thật đã che thông tin cá nhân. Dữ liệu giả hoàn toàn thường quá sạch nên giấu lỗi.
</details>

## 13. Khung trả lời câu hỏi thiết kế (7 phút)

Đề điển hình: *"Thiết kế pipeline từ đơn hàng tới dashboard doanh thu hằng ngày."* Đừng bắt đầu bằng tên công cụ.

1. **Làm rõ yêu cầu.** Ai dùng, chậm tối đa bao lâu, dữ liệu lớn cỡ nào, "doanh thu" có trừ hoàn tiền không, tính theo ngày đặt hay ngày giao, múi giờ nào.
2. **Vẽ luồng.** Nguồn → raw → staging → marts → dashboard. Nêu cách lấy dữ liệu và lý do.
3. **Chốt mô hình.** Grain của fact, các dimension, cột nào cần SCD Type 2.
4. **Nói về hỏng hóc.** Chạy lại, dữ liệu trễ, trùng, đổi schema. Đây là phần phân biệt senior.
5. **Chất lượng và vận hành.** Test gì, cảnh báo gì, ai trực.
6. **Chi phí và mở rộng.** Partition theo gì, gấp 10 lần dữ liệu thì phần nào gãy trước.
7. **Đánh đổi.** Nói rõ bạn đã không chọn gì và vì sao.

<details><summary>Một câu trả lời mẫu, rút gọn</summary>

"Dashboard xem buổi sáng nên tôi chọn batch hằng ngày. Dữ liệu lấy từ bản sao đọc của database bằng CDC, vì đơn hàng bị sửa và huỷ sau khi tạo. Raw chỉ ghi thêm, chia theo ngày nạp.

Fact có grain là một sản phẩm trong một đơn, cộng một fact riêng cho hoàn tiền. Khách hàng dùng SCD Type 2 cho cột vùng vì báo cáo chia theo vùng tại thời điểm mua.

Mỗi lần chạy nhận ngày làm tham số và tính lại 7 ngày gần nhất để bắt hoàn tiền muộn. Mỗi ngày là một lô ghi đè nguyên tử. Trước khi công bố, tôi so tổng tiền với hệ thống thanh toán, lệch quá 0,1% thì dừng.

Bảng partition theo ngày đơn, cluster theo vùng. Tôi không chọn streaming vì không ai hành động theo phút; nếu sau này cần cảnh báo gian lận thì thêm luồng riêng đọc cùng CDC."

Các con số 7 ngày và 0,1% là ví dụ. Khi phỏng vấn, hãy nói bạn sẽ đo độ trễ thực tế để chọn.
</details>

## Bảng tra nhanh thuật ngữ

| Thuật ngữ | Nghĩa ngắn gọn |
|---|---|
| Backfill | Chạy lại pipeline cho các kỳ trong quá khứ |
| CDC | Bắt thay đổi từ log của database |
| Compaction | Gộp nhiều file nhỏ thành file lớn |
| Data contract | Thoả thuận về schema và ý nghĩa giữa bên tạo và bên dùng dữ liệu |
| Data interval | Khoảng thời gian của dữ liệu mà một lần chạy phụ trách |
| Fan-out | Join làm nhân số dòng |
| Grain | Một dòng trong bảng đại diện cho cái gì |
| Idempotent | Chạy nhiều lần vẫn ra cùng kết quả |
| Lineage | Bảng này sinh ra từ đâu và ai dùng nó |
| Predicate pushdown | Đẩy điều kiện lọc xuống tận lúc đọc file |
| Pruning | Bỏ qua partition hoặc khối chắc chắn không cần |
| SCD | Cách xử lý khi thuộc tính của dimension thay đổi |
| Shuffle | Chuyển dữ liệu giữa các máy theo khoá |
| Skew | Dữ liệu dồn lệch vào vài khoá |
| Surrogate key | Khoá do warehouse tự tạo, không lấy từ nguồn |
| Watermark | Mốc mà hệ thống tin là đã nhận đủ dữ liệu trước đó |

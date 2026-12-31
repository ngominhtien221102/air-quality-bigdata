# Batch Layer – Air Quality & Weather

## 1. Luồng xử lý

```mermaid
flowchart TD
    A[OpenAQ / Open-Meteo historical data] --> B[Input inventory & bundle]
    B --> C[HDFS raw]
    L[Live readings from Kafka, saved by Speed] --> C
    C --> D[Spark AQ normalization]
    C --> E[Spark Weather normalization]
    D --> F[Partitioned AQ Parquet]
    E --> G[Partitioned Weather Parquet]
    F --> H[AQ-WX coverage validation]
    G --> H
    F --> I[Historical baseline]
    F --> J[Hourly aggregation]
    I --> K[PostgreSQL]
    J --> L[Elasticsearch]
```

AQ và Weather được chuẩn hóa timestamp UTC, kiểm tra chất lượng và khóa duy nhất. AQ giữ riêng định danh trạm theo nguồn; không gộp trạm theo tên thành phố. AQ-WX join hiện dùng để kiểm tra độ phủ và tính tương thích, chưa tạo bảng enriched chung.

## 2. Aggregation và tối ưu I/O

- **Historical baseline:** Spark nhóm PM2.5 theo `station_id, hour_of_day` (UTC), tính sample count, mean, sample standard deviation và approximate p95. Kết quả phục vụ Speed Layer phát hiện bất thường. Publication có kiểm tra scope, coverage và replay.
- **Hourly aggregation:** nhóm theo `source, station_id, hour UTC`, tính trung bình PM2.5/PM10 hợp lệ, chuyển PM2.5 thành US EPA AQI và tạo document theo schema contract. ID xác định theo station và giờ giúp replay không tạo document trùng.
- **Parquet:** lưu theo `country/year/month`, cho phép partition pruning theo phạm vi thời gian/quốc gia và column pruning theo các cột truy vấn.
- **Raw Input Routing:** bundle lập manifest và định tuyến raw theo country-month; routed mode chỉ đọc các file phù hợp thay vì đọc đệ quy toàn bộ raw. Benchmark so sánh legacy và routed, đồng thời kiểm tra tính tương đương đầu ra.

## 3. File map

Các file dưới đây nằm trong `spark/jobs/batch/`.

| File | Chức năng |
|---|---|
| `run.ps1` | Entry point PowerShell: demo, real scope, số core, repeat, compare, replay. |
| `launch.py` | Kiểm tra hạ tầng, chuẩn bị bundle/code, chạy Spark và thu evidence. |
| `pipeline.py` | Điều phối pipeline sandbox, kiểm tra AQ-WX, baseline, ES, replay và benchmark. |
| `publish_production.py`, `production.py` | Lập kế hoạch và publish production (mục 4). |
| `daily.py` | Chạy `publish_production.py` mỗi ngày trong container `batch-daily` (mục 4.1). |
| `recent.py` | Mỗi 15 phút thêm số đo live mới vào alias `aqi_batch_hourly`, không dùng Spark (mục 4.1). |
| `export_dataset.py` | Xuất Parquet đã làm sạch ra `dataset/` để đưa lên Git (mục 4.2). |
| `iceberg_sync.py` | Thử nghiệm: chép Parquet vào bảng Iceberg, catalog ở PostgreSQL (mục 4.3). |
| `webhdfs.py` | Liệt kê và đọc file raw trên HDFS qua HTTP. |
| `bundle.py` | Đóng gói raw theo scope, manifest, checksum và routing. |
| `job.py` | Chuẩn hóa AQ, reject, dedup, tổng hợp sensor và ghi Parquet. |
| `weather_core.py` | Logic chuẩn hóa và kiểm tra dữ liệu thời tiết. |
| `weather_job.py` | Spark weather job và ghi Parquet. |
| `baseline.py` | Tính thống kê PM2.5 lịch sử. |
| `baseline_scope.py` | Kiểm tra phạm vi và số mẫu baseline. |
| `publish_baseline.py` | Đề xuất scope, kiểm tra và export baseline. |
| `load_baseline.py` | Kiểm tra và nạp baseline vào PostgreSQL. |
| `baseline_preflight.sql` | Kiểm tra trạng thái PostgreSQL trước khi ghi. |
| `baseline_upsert.sql` | Upsert baseline có guard. |
| `hourly.py` | Spark hourly aggregation và quality checks. |
| `hourly_document.py` | Serialize document, tính AQI và ID ổn định. |
| `hourly_es.py` | Publish, kiểm tra readback và replay Elasticsearch. |
| `hourly_job.py` | Entry point hourly job. |
| `test.ps1` | Chạy integration test AQ. |
| `AGENTS.md` | Hướng dẫn và ràng buộc khi chỉnh sửa module. |

### Tests (`tests/batch/`)

| File / nhóm file | Chức năng |
|---|---|
| `test_transform.py`, `test_weather.py`, `test_hourly.py`, `test_hardening.py` | Unit tests cho transformation, validation và hardening. |
| `test_production.py` | Unit tests cho kế hoạch publish, dữ liệu live, đọc HDFS và lịch chạy hằng ngày. |
| `integration.py`, `download.py` | AQ integration và tải mẫu thực tế. |
| `weather.ps1`, `weather_spark.py` | Weather Spark integration. |
| `baseline.ps1`, `baseline_spark.py` | Kiểm thử tính baseline. |
| `baseline_pg.ps1`, `publication.ps1`, `publication.py`, `publication_pg.py` | Kiểm thử publication, PostgreSQL và các guard. |
| `hourly.ps1`, `hourly_integration.py`, `hourly_query.py` | Kiểm thử hourly, Elasticsearch và truy vấn. |
| `quarter.ps1`, `quarter.py`, `quarter_download.py` | Kiểm thử phạm vi quý và chuẩn bị mẫu. |
| `inventory.py` | Kiểm kê read-only dữ liệu HDFS/local. |
| `scopes/month.json`, `scopes/quarter.json`, `scopes/available.json` | Cấu hình phạm vi thử nghiệm. |

## 4. Publish production

Cần dữ liệu trong `data/` và đã chạy `python ingestion/upload_to_hdfs.py`.

```powershell
python spark/jobs/batch/publish_production.py                       # chỉ xem kế hoạch, không đổi gì
python spark/jobs/batch/publish_production.py --confirm-complete    # publish
```

| Bước | Đích | Kiểm tra trước khi thay bản cũ |
|---|---|---|
| AQ | `/data/parquet/aq` | Đủ hai nguồn, khóa duy nhất, số dòng không giảm |
| Weather | `/data/parquet/wx` | Đủ giờ cho mọi trạm; tháng chưa đủ thì bỏ qua |
| Baseline | `/data/parquet/baseline` (Speed đọc) | Số mẫu từng trạm, từng giờ khớp với số đếm độc lập từ `data/` |
| Hourly | alias `aqi_batch_hourly` (Kibana đọc) | Đủ document, rồi mới chuyển alias |

- `--periods 2024-12` chỉ publish tháng đó. `--cores 1` để chạy cùng Speed Layer trên Worker 2 cores (đặt `SPEED_CORES=1`).
- **RAM:** cần khoảng 1,8 GB trống. Thiếu thì lệnh dừng ngay và báo, vì hết RAM sẽ làm Kafka và Kibana ngừng trả lời.
- Tháng thiếu hẳn một nguồn sẽ bị chặn. Chỉ thêm `--allow-missing-source` khi nguồn đó thật sự không có dữ liệu.
- **Dữ liệu live:** kế hoạch gồm cả bản tin thật mà Speed lưu ở `/data/raw/live_aq/`. Giờ nào đã có trong dữ liệu tải về thì dùng số tải về. Tháng có dữ liệu live vẫn được publish khi chưa có OpenAQ, vì OpenAQ đến trễ. Thời tiết live chưa được làm sạch.
- `--only-changed` bỏ qua tháng có số dòng đã publish khớp với raw. Cách này chỉ so số dòng, nên khi tải lại dữ liệu để sửa giá trị thì chạy không có tùy chọn này.
- Lỗi giữa chừng: sửa rồi chạy lại. Phần đã publish vẫn dùng được. Log Spark ở `data/batch-logs/`.
- **Rollback:** bản Parquet cũ nằm ở `/data/batch/backup/`, `/data/batch/wx/backup/`, `/data/batch/baseline/backup/`. Elasticsearch giữ lại một phiên bản trước; đổi alias `aqi_batch_hourly` về phiên bản đó.
- **Giữ mọi phiên bản Elasticsearch** bằng `--keep-es-versions` khi chạy thủ công. Nếu có tệp `data/state/keep-es-versions` trên máy, cả lệnh thủ công và Batch Daily đều bật chế độ này. Khi đó cả index chưa hoàn thành cũng được giữ lại. Kiểm tra dung lượng và theo dõi số phiên bản. Các kiểm tra trước khi chuyển alias vẫn áp dụng.
- Lệnh này không ghi PostgreSQL. Nạp baseline vào PostgreSQL: xem [baseline](../../../docs/batch/baseline.md).

### 4.1. Chạy tự động mỗi ngày

```powershell
docker compose up -d batch-daily
docker compose logs -f batch-daily
```

- Chạy lúc 07:30 giờ Việt Nam. Đổi giờ bằng `BATCH_DAILY_AT=HH:MM` trong `.env`. Nếu lúc đó máy tắt thì chạy bù khoảng 3 phút sau khi bật lại.
- Đọc toàn bộ raw từ HDFS (không so với `data/`), chỉ publish tháng có dòng mới (`--only-changed`), rồi làm mới baseline và alias. Dùng 1 core, nên Worker 2 cores cần `SPEED_CORES=1` để chạy cùng Speed Layer.
- Tải thêm lịch sử thì chỉ cần chạy `python ingestion/upload_to_hdfs.py`, lần chạy sau sẽ tự publish. Tải lại một tháng đã có thì xóa file cũ của tháng đó trong `data/` và HDFS trước; với thời tiết, hai file lệch giá trị sẽ làm lần chạy dừng.
- Log Spark của mỗi lần chạy ở `data/batch-logs/`. Trên Linux, container chạy bằng UID 185 nên cần cấp quyền ghi thư mục này.
- Lỗi thì thử lại sau 10 phút và 30 phút, rồi đợi ngày hôm sau. [Giám sát](../../../docs/OPERATIONS.md) cảnh báo khi lần chạy cuối bị lỗi hoặc lần chạy tốt cuối đã quá 26 giờ.
- **Số đo mới trong ngày:** cùng container này chạy `recent.py` mỗi 15 phút. Nó đọc số đo live của 3 ngày gần nhất trong HDFS và chỉ thêm những giờ chưa có vào biểu đồ lịch sử. Parquet, baseline và giá trị đã có vẫn do lần chạy 07:30 cập nhật.

### 4.2. Xuất Parquet cho Git

```powershell
python spark/jobs/batch/export_dataset.py
```

Ghi `dataset/aq/YYYY-MM.parquet` và `dataset/wx/YYYY-MM.parquet` từ Parquet trong HDFS. Chỉ thay file của tháng có dữ liệu đổi, nên chạy lại không làm Git phình ra. Mặc định chỉ có Open-Meteo. `--openaq` xuất thêm `dataset/aq_openaq/`; giấy phép OpenAQ khác nhau theo từng nhà cung cấp, cần kiểm tra trước khi đưa lên repo công khai. Cách đọc: [dataset/README.md](../../../dataset/README.md).

### 4.3. Iceberg (thử nghiệm)

```powershell
python spark/jobs/batch/iceberg_sync.py                                  # chép những tháng có thay đổi
python spark/jobs/batch/iceberg_sync.py --history                        # xem các phiên bản
python spark/jobs/batch/iceberg_sync.py --rollback aq <snapshot_id>      # quay về phiên bản cũ
```

- Bảng `<catalog>.air.aq` và `<catalog>.air.wx` là bản sao của Parquet. Pipeline, dashboard và notebook vẫn đọc Parquet; Parquet là bản gốc.
- **Catalog** (phiên bản hiện tại của mỗi bảng) nằm ở PostgreSQL online, trong hai bảng `iceberg_tables` và `iceberg_namespace_properties` do Iceberg tự tạo. **Dữ liệu** nằm ở `/data/iceberg/<catalog>` trong HDFS của từng máy, nên máy khác thấy tên bảng nhưng không đọc được dữ liệu. Muốn dùng chung thì cần kho chung như S3.
- Mỗi máy đặt `ICEBERG_CATALOG` riêng trong `.env`: `lake_` và tên của bạn, chữ thường. Hai máy dùng cùng tên sẽ ghi đè con trỏ của nhau.
- Sau khi rollback, lần chép tiếp theo đưa bảng về đúng Parquet.
- Dùng Iceberg 1.10.2 vì từ bản 1.11 cần Java mới hơn Java 11 của image Spark.
- Checkpoint của Spark Streaming không đặt ở PostgreSQL được, vẫn ở HDFS.

## 5. Chạy demo và benchmark

Chạy từ thư mục gốc repo trên PowerShell. Cần Python, Docker CLI và các service HDFS, Spark, Elasticsearch đang hoạt động theo cấu hình chung. Spark cần còn đủ core; real scope cần dữ liệu local tương ứng. Không cần cài PySpark trên Windows.

```powershell
docker compose ps
powershell -ExecutionPolicy Bypass -File spark/jobs/batch/run.ps1 -Demo -Cores 2 -Replay
```

Benchmark trên dữ liệu thực tế đã có trong local cache (quý I/2024):

```powershell
powershell -ExecutionPolicy Bypass -File spark/jobs/batch/run.ps1 -Plan tests/batch/scopes/quarter.json -ConfirmSandboxScope -Cores 2 -Repeat 2 -Compare -Replay
```

`-ConfirmSandboxScope` chỉ dùng sau khi kiểm tra phạm vi input. `-Compare` chạy legacy và routed; `-Repeat 2` tạo hai lần chạy mỗi mode. `-Replay` kiểm tra khả năng chạy lại. Harness dùng sandbox riêng, PostgreSQL cô lập và index Elasticsearch thử nghiệm; không dùng để publish production. Index thử nghiệm được dọn sau khi chạy.

Unit tests:

```powershell
python -m unittest discover -s tests/batch -p 'test_*.py' -v
```

Evidence của integrated runner nằm tại `data/batch-runs/<run-id>/`: `manifest.json`, `results.json`, `status.json`, `stdout.log`, `stderr.log` và export baseline nếu chạy thành công. Dữ liệu và log runtime không cần commit lên Git.

## 6. Kết quả hiện tại (19/12/2026)

| Sandbox scenario | AQ rows | WX rows | AQ-WX coverage | Baseline eligible | ES documents |
|---|---:|---:|---:|---:|---:|
| Synthetic, 1 trạm / 1 tháng | 744 | 744 | 100% | 24 | 744 |
| Open-Meteo, 5 trạm / 1 tháng | 3,720 | 3,720 | 100% | 120 | 3,720 |
| Open-Meteo, 5 trạm / 3 tháng | 10,920 | 10,920 | 100% | 120 | 10,920 |

Các lần chạy thành công kiểm tra schema, khóa, coverage, publication và ES readback; replay được kiểm tra trong các run có bật tùy chọn tương ứng. Quarter benchmark (2 core, 2 lần/mode) ghi nhận trung bình legacy khoảng 22.46 s và routed 14.61 s, giảm khoảng 35% trong phép đo sơ bộ. Kết quả có thể chịu ảnh hưởng warm-up/cache và khác biệt instrumentation; chưa phải kết luận scalability hay mức tăng tốc production.

## 7. Tài liệu và evidence chi tiết

- [Kiến trúc và khôi phục](../../../docs/batch/architecture.md)
- [Giả định và giới hạn](../../../docs/batch/assumptions.md)
- [Chạy và kiểm thử](../../../docs/batch/execution.md)
- [AQ và baseline evidence](../../../docs/batch/evidence.md)
- [Baseline](../../../docs/batch/baseline.md)
- [Hourly và Elasticsearch](../../../docs/batch/hourly.md) · [Evidence](../../../docs/batch/hourly-evidence.md)
- [Weather](../../../docs/batch/weather.md) · [Evidence](../../../docs/batch/weather-evidence.md)
- [Quarter evidence](../../../docs/batch/quarter-evidence.md)
- [Inventory](../../../docs/batch/inventory.json)
- [Schema contract](../../../docs/SCHEMA_CONTRACT.md)

## 8. Next steps

- Integrated test đa nguồn OpenAQ + Open-Meteo và mở rộng scope; kết quả integrated hiện tại chưa chứng minh trường hợp này.
- Benchmark công bằng hơn, tăng workload và số lần lặp, đo input I/O và execution plan.
- Phối hợp Speed/Serving Layer kiểm tra contract, refresh baseline và dashboard end-to-end.
- Production: chỉ dùng `--confirm-complete` sau khi scope, quyền truy cập và quy trình rollback được phê duyệt độc lập. Không có transaction chung giữa HDFS, PostgreSQL và Elasticsearch.

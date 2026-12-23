# Batch Layer – Air Quality & Weather

## 1. Luồng xử lý

```mermaid
flowchart TD
    A[OpenAQ / Open-Meteo historical data] --> B[Input inventory & bundle]
    B --> C[HDFS raw]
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
- Tháng thiếu hẳn một nguồn sẽ bị chặn. Chỉ thêm `--allow-missing-source` khi nguồn đó thật sự không có dữ liệu.
- Lỗi giữa chừng: sửa rồi chạy lại. Phần đã publish vẫn dùng được. Log Spark ở `data/batch-logs/`.
- **Rollback:** bản Parquet cũ nằm ở `/data/batch/backup/`, `/data/batch/wx/backup/`, `/data/batch/baseline/backup/`. Elasticsearch giữ lại một phiên bản trước; đổi alias `aqi_batch_hourly` về phiên bản đó.
- Lệnh này không ghi PostgreSQL. Nạp baseline vào PostgreSQL: xem [baseline](../../../docs/batch/baseline.md).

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

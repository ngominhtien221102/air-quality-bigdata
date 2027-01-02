# Speed Layer – Realtime AQI & Alerts

## 1. Luồng hoạt động

```mermaid
flowchart LR
    A[Kafka raw.aq] --> B[Clean + lọc tin lỗi]
    A -->|tin thật| I[HDFS live_aq, live_wx]
    W[Kafka raw.wx] -->|tin thật| I
    B -->|ok| C[Cửa sổ 5 phút / trạm]
    B -->|sensor_fault| F[Cảnh báo SENSOR_FAULT]
    C --> D[Tính AQI]
    D --> E[So với baseline Batch]
    E --> G[ES aqi_rt_5m]
    E --> H[ES alerts + Kafka alerts]
    F --> H
```

1. **Đọc dữ liệu**: lấy bản tin từ Kafka topic `raw.aq`, gồm dữ liệu thật (`fetch_realtime_api.py`) và dữ liệu giả lập (`iot_simulator.py`).
2. **Clean + lọc tin lỗi**: chuẩn hoá các trường (`station_id`, `country` viết hoa, `event_time` → timestamp, bỏ AQI âm hoặc > 1000), rồi gắn nhãn `reason` cho từng bản tin:
   - `ok`: đi tiếp sang bước 3.
   - `sensor_fault` (PM2.5 ngoài 0–1000): tách sang luồng riêng để tạo cảnh báo `SENSOR_FAULT`.
   - Tin hỏng (JSON lỗi, thiếu trạm, sai thời gian, ngoài phạm vi quốc gia, sai toạ độ, không có số đo, thời gian ở tương lai): bỏ đi, chỉ đếm số lượng để theo dõi.
3. **Gom cửa sổ 5 phút theo trạm**: gom theo từng trạm, mỗi cửa sổ 5 phút (chờ tin đến trễ tối đa 10 phút với tin giả, 90 phút với tin thật), rồi tính trung bình, min, max PM2.5 và số bản tin.
4. **Tính AQI**: theo chuẩn US EPA, từ PM2.5 trung bình của cửa sổ. Nếu không có PM2.5 thì dùng trung bình AQI có sẵn từ nguồn.
5. **So với baseline của Batch**: lấy mức PM2.5 bình thường của trạm ở đúng giờ đó (UTC), tính z-score, rồi áp 3 luật cảnh báo (vượt ngưỡng, tăng đột biến, lỗi cảm biến).
6. **Ghi kết quả**: ghi chỉ số từng cửa sổ vào ES `aqi_rt_5m` và cảnh báo vào ES `alerts`. Chỉ cảnh báo mới hoặc vừa tăng mức độ mới được bắn vào Kafka `alerts`.
7. **Lưu dữ liệu live cho Batch**: mỗi 5 phút, query `speed_archive` chép bản tin thật của `raw.aq` và `raw.wx` vào HDFS `/data/raw/live_aq/`, `/data/raw/live_wx/` ([SCHEMA_CONTRACT mục 4.1](../../../docs/SCHEMA_CONTRACT.md)).

## 2. File code

Các file code nằm trong `spark/jobs/speed/`.

| File | Làm gì |
|---|---|
| [speed_layer.py](speed_layer.py) | Job chính, chạy cả 7 bước ở trên: đọc → lọc → gom → so baseline → ghi + cảnh báo, và lưu dữ liệu live |
| [rules.py](rules.py) | Tính AQI, z-score, 3 luật cảnh báo và soạn nội dung cảnh báo |
| [sinks.py](sinks.py) | Ghi kết quả ra Elasticsearch, Kafka và PostgreSQL (PostgreSQL tắt mặc định) |
| [run.sh](run.sh) | Lệnh khởi động job trên cụm Spark của docker compose |

### Tests (`tests/speed/`)

| File | Làm gì |
|---|---|
| [test_rules.py](../../../tests/speed/test_rules.py) | Unit test cho `rules.py` (AQI, z-score, các luật cảnh báo) |
| [pipeline_spark.py](../../../tests/speed/pipeline_spark.py) | Chạy thử bước lọc và gom cửa sổ trên Spark, không cần Kafka |
| [test_recovery.py](../../../tests/speed/test_recovery.py) | Unit test cho việc chờ Elasticsearch và chạy lại query lỗi |
| [late_fault_spark.py](../../../tests/speed/late_fault_spark.py) | Kiểm tra trên Spark: lỗi cảm biến thật đến trễ 1 giờ vẫn được giữ |
| [archive_spark.py](../../../tests/speed/archive_spark.py) | Kiểm tra bước lưu dữ liệu live trên Spark, không cần Kafka |
| [e2e.py](../../../tests/speed/e2e.py) | Gửi tin giả vào Kafka để kiểm tra cảnh báo trên job đang chạy (cảm biến kẹt số, tăng mức độ, tin đến trễ) |

## 3. Cách chạy

Chạy từ thư mục gốc repo. Trước tiên bật các service cần thiết (chỉ cần làm 1 lần):

```bash
docker compose up -d namenode datanode kafka kafka-init spark-ivy-init spark-master spark-worker elasticsearch es-init
```

**Chạy Speed Layer** (chạy nền, tự khởi động lại):

```bash
docker compose up -d speed-layer
docker compose logs -f speed-layer     # xem log
docker compose stop speed-layer        # dừng
```

| Sự cố | Speed xử lý |
|---|---|
| Elasticsearch tắt hoặc quá tải | Chờ và thử lại đến khi ES chạy lại. Tin mới nằm trong Kafka nên không mất |
| Một query dừng vì Kafka hoặc HDFS lỗi | [supervisor.py](supervisor.py) chạy lại query từ checkpoint sau 5–60 giây |
| Một query lỗi 8 lần liên tiếp, hoặc cả chương trình dừng | Docker khởi động lại container |

Đang sửa code thì chạy trong terminal bằng `spark/jobs/speed/run.sh` (không tự khởi động lại; script từ chối nếu service trên đang chạy).

**Gửi dữ liệu thật** (chạy nền, tự khởi động lại; hỏi API của 20 trạm Việt Nam 15 phút một lần. Open-Meteo chỉ có số mới mỗi giờ, nên mỗi trạm vẫn có 1 bản tin/giờ, và số mới được gửi đi chậm nhất khoảng 15 phút sau khi có)

```bash
docker compose up -d live-fetcher
docker compose logs -f live-fetcher
```

Tắt rồi bật lại thì nó đọc mốc trong `data/state/live_fetcher.json` và lấy bù các giờ bị thiếu (tối đa 7 ngày). Các giờ được gửi theo thứ tự cũ trước mới sau cho tất cả trạm, để Speed không coi là đến muộn. Những giờ đã qua mà vượt ngưỡng vẫn sinh cảnh báo.

> **Về 20 trạm:** danh sách nằm trong [ingestion/stations_catalog.py](../../../ingestion/stations_catalog.py), chia Bắc 7, Trung 6, Nam 7, có đủ các thành phố đề yêu cầu (Hà Nội, Hải Phòng, Bắc Ninh, Đà Nẵng, Huế, TP.HCM, Bình Dương, Cần Thơ).

**Gửi dữ liệu giả lập** (50 tin/giây, chạy liên tục, có cài sẵn tin ô nhiễm tăng vọt và tin cảm biến lỗi)

```bash
docker compose up -d simulator      # bật khi demo
docker compose stop simulator       # tắt
```

Hoặc chạy trong terminal để tự đổi tham số:

```bash
python ingestion/iot_simulator.py --rate 50 --max-events 0 --inject-spike --inject-fault
```

| Tham số | Nghĩa |
|---|---|
| `--rate 50` | Gửi 50 bản tin/giây (thực tế hơi ít hơn một chút vì mỗi lần gửi tốn thời gian) |
| `--max-events 0` | Chạy mãi, đến khi bấm Ctrl+C |
| `--inject-spike` | Cứ bản tin thứ 25 thì thay bằng tin ô nhiễm: trạm `VN-HN-001`, PM2.5 = 245 (AQI 340) |
| `--inject-fault` | Cứ bản tin thứ 40 thì thay bằng tin lỗi: trạm `VN-DN-001`, PM2.5 = −5 |

Các bản tin còn lại là dữ liệu cũ bắn lại: simulator lấy số đo Open-Meteo đã tải về (`data/openmeteo/aq`), đổi giờ thành giờ hiện tại rồi gửi đi, gắn `is_simulated = true`.

> **Vì sao cần simulator**
>
> - **Vấn đề của dữ liệu thật:** Open-Meteo chỉ có 1 số đo mỗi giờ (8:00, 9:00, 10:00…), nên mỗi trạm chỉ có 1 cửa sổ mỗi giờ (9:00–9:05), 11 cửa sổ 5 phút còn lại để trống.
> - **Simulator xử lý:** bắn tin liên tục, mỗi tin gắn đúng giờ lúc bắn (9:00:01, 9:00:02…), nên cửa sổ 5 phút nào cũng có dữ liệu.
> - **Đạt yêu cầu Velocity:** đề yêu cầu 50–200 tin/giây ([SCHEMA_CONTRACT.md](../../../docs/SCHEMA_CONTRACT.md)); `--rate 50` là mức thấp nhất, 1 cửa sổ 5 phút nhận khoảng 300 × 50 = 15.000 tin.
>
> Lưu ý: simulator phát lần lượt từng trạm (~43 giây/trạm, hết 20 trạm sau ~14 phút thì lặp lại), nên mỗi cửa sổ có dữ liệu của khoảng 7 trạm thôi.

Baseline mặc định đọc bản Batch publish tại `hdfs://namenode:9000/data/parquet/baseline/` (Speed chỉ đọc, tải lại mỗi 10 phút).
Khi Batch chưa publish, Speed vẫn chạy và chỉ bỏ qua `ZSCORE_SPIKE`. Có thể trỏ tạm sang bản khác bằng cách đặt `BASELINE_PATH=...` trong `.env`.
Nếu Batch đã nạp baseline vào PostgreSQL (bảng `station_baseline`), đặt `BASELINE_SOURCE=jdbc` trong `.env` để đọc từ đó.

Các cột baseline Speed cần từ Batch: xem mục 6.1.

## 4. Đầu ra cho dashboard

**Tách dữ liệu thật và demo:** lọc theo `is_simulated`. Giá trị `false` là dữ liệu thật lấy từ API (container `live-fetcher`), `true` là dữ liệu của simulator.

**Đuôi `_SIM` trong id** (Speed tự thêm, đề không yêu cầu): Do dữ liệu thật và giả có thể trùng trạm, trùng cửa sổ (ví dụ cả hai cùng có Hà Nội 13:00–13:05), nên nếu dùng chung công thức id của đề thì bản ghi sau sẽ ghi đè bản ghi trước trên ES. Vì vậy mọi cửa sổ và cảnh báo của dữ liệu giả đều thêm `_SIM` ở cuối id, còn dữ liệu thật giữ nguyên:

| | Dữ liệu thật | Dữ liệu giả |
|---|---|---|
| `aqi_rt_5m` | `VN-HN-001_2026-12-22T13:00:00Z` | `VN-HN-001_2026-12-22T13:00:00Z_SIM` |
| `alerts` | `VN-HN-001_20261222T130500Z_THRESHOLD_EXCEEDED` | `VN-HN-001_20261222T130500Z_THRESHOLD_EXCEEDED_SIM` |

Trên dashboard, dữ liệu thật mỗi trạm chỉ có 1 cửa sổ mỗi giờ, còn dữ liệu giả lập thì có liên tục (xem mục "Vì sao cần simulator" ở phần 3).

**Vì sao chạy 2 query riêng:** tin thật có thể đến chậm, còn tin giả lúc nào cũng mang giờ hiện tại. Nếu chạy chung, tin giả luôn mới hơn và làm tin thật bị loại vì quá cũ. Vì vậy tách 2 query: tin giả (`speed_aq_sim`) đến muộn nhất 10 phút, tin thật (`speed_aq_real`) đến muộn nhất 90 phút. Cảnh báo đo sai cũng tách như vậy: `speed_sensor_fault` cho tin giả (10 phút) và `speed_sensor_fault_real` cho tin thật (90 phút).

### 4.1. ES `aqi_rt_5m`

Mỗi bản ghi thể hiện thông tin của 1 trạm trong 1 cửa sổ 5 phút.

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| `station_id`, `country`, `city` | keyword | Trạm |
| `location` | geo_point | Toạ độ trạm, dùng vẽ bản đồ |
| `window_start`, `window_end` | date (UTC) | Khung 5 phút, dùng làm trục thời gian |
| `pm25`, `pm25_min`, `pm25_max` | double | PM2.5 trung bình, nhỏ nhất, lớn nhất trong cửa sổ (µg/m³) |
| `pm10` | double | PM10 trung bình |
| `aqi` | integer | AQI US EPA tính từ `pm25` (hoặc AQI nguồn báo về nếu thiếu pm25) |
| `aqi_level` | keyword | `GOOD`, `MODERATE`, `USG`, `UNHEALTHY`, `VERY_UNHEALTHY`, `HAZARDOUS`, dùng tô màu |
| `n_events` | integer | Số bản tin trong cửa sổ |
| `baseline_mean`, `baseline_std` | double | Mức PM2.5 bình thường của trạm ở giờ này (null nếu chưa đủ baseline) |
| `z_score` | double | Độ lệch so với mức bình thường |
| `last_event_time`, `updated_at` | date | Bản tin cuối cùng, lần ghi cuối |
| `is_simulated` | boolean | Dữ liệu demo hay thật |

### 4.2. ES `alerts` và Kafka `alerts`

Mỗi bản ghi thể hiện 1 cảnh báo của 1 trạm trong 1 cửa sổ 5 phút. Kafka topic `alerts` dùng key = `station_id`. ES lưu toàn bộ để dashboard hiển thị. Kafka chỉ nhận cảnh báo mới hoặc vừa tăng mức độ, dành cho bên cần nhận ngay.

**Cơ chế chỉ bắn cảnh báo mới vào Kafka:** cứ 30 giây Speed tính lại các cửa sổ đang mở, nên cùng một cảnh báo (cùng `alert_id` = trạm + cửa sổ + loại) có thể được sinh lại nhiều lần. Mỗi lần như vậy Speed tra `alert_id` trên ES `alerts`:

| Trên ES | Ví dụ | Ghi ES | Bắn Kafka |
|---|---|---|---|
| Chưa có `alert_id` này | Hà Nội 15:20–15:25 lần đầu vượt ngưỡng | Ghi mới | **Có** (cảnh báo mới) |
| Đã có, mức độ tăng | MEDIUM → CRITICAL | Ghi đè, giữ `detected_at` lần đầu | **Có** (vừa tăng mức) |
| Đã có, mức độ như cũ hoặc giảm | Vẫn MEDIUM | Ghi đè, giữ `detected_at` lần đầu | Không |

Nhờ vậy bên nhận Kafka không bị nhận trùng cùng một cảnh báo mỗi 30 giây.

Mỗi cửa sổ 5 phút của một trạm được kiểm tra với cả 3 luật, nên một cửa sổ có thể sinh nhiều cảnh báo.

| Luật (`alert_type`) | Ý nghĩa | Bật khi | Ví dụ | `severity` |
|---|---|---|---|---|
| `THRESHOLD_EXCEEDED` | Không khí có hại, so với ngưỡng cố định chung cho mọi trạm | AQI ≥ 151 **hoặc** PM2.5 trung bình ≥ 55.5 µg/m³ | PM2.5 = 82.4 → AQI 170 | Theo AQI: ≤ 200 MEDIUM, 201–300 HIGH, > 300 CRITICAL |
| `ZSCORE_SPIKE` | Tăng đột biến so với mức bình thường của chính trạm đó ở giờ đó (baseline Batch) | z = (PM2.5 − `baseline_mean`) / `baseline_std` > 3.<br>Chỉ xét khi baseline có ≥ 30 mẫu và `baseline_std` ≥ 1; nếu không thì bỏ qua luật này | Trạm thường 10 ± 3, nay 45 → z ≈ 11.7 | z ≥ 6 HIGH, còn lại MEDIUM; không thấp hơn mức theo AQI |
| `SENSOR_FAULT` | Nghi cảm biến hỏng | **Đo sai**: PM2.5 < 0 hoặc > 1000 (tin này không được tính vào trung bình cửa sổ).<br>**Kẹt số**: ≥ 5 bản tin trong cửa sổ cùng một giá trị PM2.5, và giá trị < 55.5 (cao hơn thì 2 luật trên báo).<br>**Kẹt số theo giờ** (chỉ dữ liệu thật): 8 giờ liên tiếp cùng một giá trị < 55.5 | PM2.5 = −5; 8 bản tin đều 20.0; hoặc 8 giờ liền đều 17.5 | Luôn MEDIUM |

Các ngưỡng là hằng số đặt ở đầu [rules.py](rules.py), nguồn gốc:

| Ngưỡng | Giá trị | Nguồn |
|---|---|---|
| Ngưỡng AQI / PM2.5 | AQI 151, PM2.5 55.5 µg/m³ | Chuẩn US EPA: AQI 151 là bắt đầu mức `UNHEALTHY`, ứng với PM2.5 55.5 |
| Bảng quy đổi PM2.5 → AQI | 0–9.0 → 0–50, …, 225.5–325.4 → 301–500 | Chuẩn US EPA từ 06/05/2024, giống hệt `ingestion/normalizer.py` |
| Z-score | > 3 | Đề (`SCHEMA_CONTRACT.md`) |
| Baseline đủ tin cậy | ≥ 30 mẫu, std ≥ 1 | Đề |
| PM2.5 hợp lệ | 0–1000 µg/m³ | Đề |
| Kẹt số | ≥ 5 bản tin, giá trị < 55.5 | Speed tự chọn (đề chỉ ghi "liên tục qua nhiều bản ghi"), cần nhóm xác nhận |
| Kẹt số theo giờ | 8 giờ liên tiếp, giá trị < 55.5 | Speed tự chọn: trong 489.276 số đo Open-Meteo 11/2024–12/2026, giá trị giống nhau dài nhất là 6 giờ. Thiếu một giờ thì không báo |
| Mức `severity` | AQI > 200 HIGH, > 300 CRITICAL; z ≥ 6 HIGH | Speed tự chọn (đề chỉ có ví dụ AQI 273 → HIGH) |

Các trường: `alert_id`, `station_id`, `country`, `city`, `location`, `window_start`, `window_end`, `detected_at`, `alert_type`, `severity`, `metric`, `observed_value`, `baseline_mean`, `baseline_std`, `z_score`, `aqi`, `is_simulated`, `message` (tiếng Việt, hiển thị được ngay).

Gợi ý biểu đồ: bản đồ `location` tô màu theo `aqi_level`; đường `aqi` theo `window_start` từng trạm; bảng cảnh báo mới nhất sắp theo `detected_at`; đếm cảnh báo theo `alert_type` hoặc `severity`.

## 5. Xem kết quả trên ES

Khi Speed đang chạy, mở các link dưới trên trình duyệt (cùng máy chạy docker compose). Trình duyệt sẽ hỏi đăng nhập:

- **User:** `elastic`
- **Mật khẩu:** `changeme` (mặc định của nhóm trong `.env.example`; nếu ai đã đổi `ELASTIC_PASSWORD` trong `.env` thì dùng giá trị đó)

ES chỉ mở cho `127.0.0.1`, nên chỉ máy chạy docker compose mới vào được.

| Nội dung | Link | Ghi chú |
|---|---|---|
| Số bản ghi của `aqi_rt_5m` và `alerts` | http://localhost:9200/_cat/indices/aqi_rt_5m,alerts?v&h=index,docs.count&s=index | `docs.count` = số bản ghi. `aqi_rt_5m`: mỗi trạm 1 bản ghi/cửa sổ 5 phút (giả: 12 bản ghi/giờ, thật: 1 bản ghi/giờ). `alerts`: 1 bản ghi/cảnh báo. Ghi đè cùng `_id` vẫn tính 1 |
| `aqi_rt_5m`: dữ liệu thật | http://localhost:9200/aqi_rt_5m/_search?q=is_simulated:false&size=5&sort=window_start:desc&pretty | 5 bản ghi thật mới nhất (thường cùng 1 giờ, 5 trạm khác nhau). Giờ lưu theo UTC: `15:00Z` = 22:00 giờ VN |
| `alerts`: mới nhất | http://localhost:9200/alerts/_search?size=5&sort=detected_at:desc&pretty | 5 cảnh báo mới nhất, mọi loại |
| `alerts`: `THRESHOLD_EXCEEDED` | http://localhost:9200/alerts/_search?q=alert_type:THRESHOLD_EXCEEDED&size=5&sort=detected_at:desc&pretty | Vượt ngưỡng AQI ≥ 151 / PM2.5 ≥ 55.5 |
| `alerts`: `ZSCORE_SPIKE` | http://localhost:9200/alerts/_search?q=alert_type:ZSCORE_SPIKE&size=5&sort=detected_at:desc&pretty | Tăng đột biến so với baseline (cần có baseline) |
| `alerts`: `SENSOR_FAULT` | http://localhost:9200/alerts/_search?q=alert_type:SENSOR_FAULT&size=5&sort=detected_at:desc&pretty | Cảm biến đo sai hoặc kẹt số |

Xem kết quả bắn cảnh báo vào Kafka `alerts` bằng lệnh sau (cần đợi một lúc để simulator bắn ra tin lỗi, cảnh báo mới hiện ra):

```bash
docker exec aq-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic alerts
```

## 6. Note

### 6.1. Speed cần gì từ Batch

Batch tính sẵn bảng baseline (HDFS `/data/parquet/baseline/` hoặc PostgreSQL `station_baseline`). Lệnh publish: `python spark/jobs/batch/publish_production.py --confirm-complete`. Speed cần đủ 5 cột sau (cả 5 nằm chung 1 bảng):

| Cột Batch | Speed dùng để |
|---|---|
| `station_id`, `hour_of_day` (0–23, UTC) | Tra đúng nhóm của trạm ở giờ của cửa sổ |
| `mean_pm25` | Mức PM2.5 bình thường → `baseline_mean`, tử số của z |
| `std_pm25` | Độ dao động → `baseline_std`, mẫu số của z; cần ≥ 1 |
| `sample_count` | Số mẫu lịch sử; cần ≥ 30 thì mới dùng z-score |

`p95_pm25` và `updated_at` Batch có ghi nhưng Speed không dùng.

### 6.2. Cho người dựng Kibana

Dashboard dựng sẵn "Chất lượng không khí" đã dùng dữ liệu này (xem README gốc, mục 7). Muốn tự dựng thêm:

1. Bật Kibana: `docker compose up -d kibana`, rồi vào http://localhost:5601 (đăng nhập `elastic` / `changeme`).
2. Tạo 2 data view:

| Data view | Index | Trường thời gian |
|---|---|---|
| AQI realtime | `aqi_rt_5m` | `window_start` |
| Alerts | `alerts` | `detected_at` |

Ý nghĩa từng trường và gợi ý biểu đồ xem ở mục 4.

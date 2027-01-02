# Hợp đồng Dữ liệu & Schema (Data Scope & Schema Contract)

> **Nguyên tắc nhóm:** Đây là tài liệu "hợp đồng" dùng chung cho cả 5 vai trò (A–E). Mọi thay đổi tên trường JSON, tên topic Kafka hoặc tên cột bảng phải thông báo cả nhóm và cập nhật tại đây trước khi sửa code.

---

## 1. Phạm vi dữ liệu & Mục tiêu 3V

* **Phạm vi địa lý (2 tầng):**
  * **Batch Layer (Volume — 5 đến 8 GB raw):** Kho lịch sử OpenAQ Archive (AWS S3) của cụm **Đông Nam Á (ASEAN)**: `VN`, `TH`, `ID`, `SG`, `PH`, `LA`. `MY` chỉ có Open-Meteo, vì chưa tìm được trạm OpenAQ đủ dữ liệu.
  * **Phân tích sâu & Speed Layer (Trọng tâm):** **Việt Nam** (3 miền Bắc – Trung – Nam: Hà Nội, Hải Phòng, Bắc Ninh, Đà Nẵng, Huế, TP.HCM, Bình Dương, Cần Thơ...).
* **Mục tiêu 3V:**
  * **Volume:** 5–8 GB dữ liệu lịch sử raw (~20–50 triệu bản ghi) lưu dạng Parquet trên HDFS.
  * **Variety:** CSV.gz lịch sử (OpenAQ S3) + JSON API thời gian thực (WAQI, OpenAQ v3) + Thời tiết (Open-Meteo) + Metadata trạm (`lat/lon`).
  * **Velocity:** IoT Replay Simulator phát lại dữ liệu thật của các trạm Việt Nam ở tốc độ **50–200 bản tin/giây** vào Kafka (kèm công tắc cài sẵn sự cố ô nhiễm & cảm biến kẹt số).

---

## 2. Quy ước chuẩn hoá chung

* **Thời gian (`event_time`, `window_start`, `window_end`):** Bắt buộc lưu theo chuẩn **UTC ISO-8601** (VD: `2026-12-13T08:00:00Z`). Tầng Kibana tự hiển thị theo múi giờ `Asia/Ho_Chi_Minh (UTC+7)`.
* **Đơn vị đo:**
  * `pm25`, `pm10`, `no2`, `o3`, `so2`: $\mu\text{g/m}^3$
  * `co`: $\text{mg/m}^3$
  * `temp_c`: °C | `humidity_pct`: % (0–100) | `wind_speed_ms`: m/s | `precip_mm`: mm
* **Chỉ số AQI & Phân mức cảnh báo (US EPA):**
  * `0–50`: `GOOD` (Xanh)
  * `51–100`: `MODERATE` (Vàng)
  * `101–150`: `USG` — Kém cho nhóm nhạy cảm (Cam)
  * `151–200`: `UNHEALTHY` — Xấu (Đỏ) → **Phát cảnh báo**
  * `201–300`: `VERY_UNHEALTHY` — Rất xấu (Tím) → **Phát cảnh báo**
  * `> 300`: `HAZARDOUS` — Nguy hại (Nâu đậm) → **Phát cảnh báo khẩn**
* **Bảng quy đổi PM2.5 → AQI:** bản US EPA có hiệu lực từ **06/05/2024**, áp dụng cho mọi dữ liệu kể cả năm cũ để so sánh được với nhau. Nồng độ được **cắt** (không làm tròn) còn 1 chữ số thập phân trước khi tra bảng:

  | PM2.5 (µg/m³) | 0–9.0 | 9.1–35.4 | 35.5–55.4 | 55.5–125.4 | 125.5–225.4 | 225.5–325.4 | > 325.4 |
  | --- | --- | --- | --- | --- | --- | --- | --- |
  | AQI | 0–50 | 51–100 | 101–150 | 151–200 | 201–300 | 301–500 | 500 |

  Code: `ingestion/normalizer.py` (Ingestion, Batch) và `spark/jobs/speed/rules.py` (Speed); unit test kiểm tra hai bảng giống nhau.

### 2.1. Quy tắc chuẩn hoá theo từng nguồn dữ liệu (Bắt buộc trước khi đẩy vào Kafka/Parquet)
* **WAQI / AQICN API:** Trả về chỉ số **AQI theo từng chất (`iaqi.pm25.v`)**, **KHÔNG phải nồng độ $\mu\text{g/m}^3$**. Adapter tuyệt đối không gán trực tiếp `iaqi.pm25.v = 120` thành `pm25 = 120 µg/m³`; phải giữ `raw_value`, `raw_unit = "us_epa_aqi"`, đặt `aqi = 120` và quy đổi ngược (hoặc để `pm25 = null` nếu không quy đổi).
* **OpenAQ (Archive S3 & v3 API):** Lưu dạng *long-format* (mỗi dòng 1 chất + `unit`). Adapter phải chuẩn hoá đơn vị (VD: `mg/m³` → `µg/m³` nhân `1000`), rồi **pivot** theo `(station_id, event_time)` thành 1 bản ghi JSON chuẩn.
* **Open-Meteo Weather API:** Tốc độ gió mặc định trả về theo **`km/h`** (trừ khi truyền `wind_speed_unit=ms`). Adapter bắt buộc đổi sang **`m/s`** bằng cách chia `3.6` (test kiểm chuẩn: `36 km/h` → `10.0 m/s`).

---

## 3. Hợp đồng Kafka Topics (A sản xuất → B, C tiêu thụ)

### 3.1. Topic `raw.aq` (3 partitions | Kafka Key = `station_id`)
```json
{
  "event_id": "vn-hn-001_1797148800",
  "station_id": "VN-HN-001",
  "country": "VN",
  "city": "Hanoi",
  "lat": 21.0285,
  "lon": 105.8542,
  "event_time": "2026-12-13T08:00:00Z",
  "pm25": 82.4,
  "pm10": 115.0,
  "no2": 34.2,
  "o3": 41.5,
  "so2": 12.1,
  "co": 0.9,
  "aqi": 170,
  "raw_value": 82.4,
  "raw_unit": "ug/m3",
  "source": "simulator",
  "is_simulated": true
}
```
*Ghi chú:* `event_id` dùng định dạng ổn định `{station_id}_{epoch_sec_utc}` (`1797148800` = `2026-12-13T08:00:00Z`). `source` nhận `"openaq_api"`, `"waqi_api"`, `"open_meteo"`, `"simulator"`. Các chất không có số đo được phép để `null` (nhưng `station_id`, `event_time` và ít nhất 1 trong `pm25` / `aqi` không được `null`).

### 3.2. Topic `raw.wx` (3 partitions | Kafka Key = `city`)
```json
{
  "city": "Hanoi",
  "country": "VN",
  "lat": 21.0285,
  "lon": 105.8542,
  "event_time": "2026-12-13T08:00:00Z",
  "temp_c": 19.5,
  "humidity_pct": 78.0,
  "wind_speed_ms": 2.1,
  "wind_dir_deg": 45,
  "precip_mm": 0.0,
  "source": "open_meteo"
}
```

### 3.3. Topic `alerts` (1 partition | Kafka Key = `station_id`)
Do **Speed Layer (C)** phát ra khi phát hiện bất thường:
```json
{
  "alert_id": "VN-HN-001_20261213T080500Z_ZSCORE_SPIKE",
  "station_id": "VN-HN-001",
  "country": "VN",
  "city": "Hanoi",
  "location": { "lat": 21.0285, "lon": 105.8542 },
  "window_start": "2026-12-13T08:00:00Z",
  "window_end": "2026-12-13T08:05:00Z",
  "detected_at": "2026-12-13T08:05:12Z",
  "alert_type": "ZSCORE_SPIKE",
  "severity": "HIGH",
  "metric": "pm25",
  "observed_value": 198.5,
  "baseline_mean": 52.3,
  "baseline_std": 18.4,
  "z_score": 7.95,
  "aqi": 273,
  "is_simulated": true,
  "message": "PM2.5 tang dot bien (z=7.95) tai tram VN-HN-001"
}
```
*Các giá trị chuẩn của `alert_type`:*
* `THRESHOLD_EXCEEDED`: Vượt ngưỡng cứng (`aqi >= 151` hoặc `pm25 >= 55.5`).
* `ZSCORE_SPIKE`: Tăng vọt so với baseline của trạm tại khung giờ đó (`z_score > 3.0`).
* `SENSOR_FAULT`: Cảm biến hỏng (`pm25 < 0`, `pm25 > 1000`, hoặc `stddev == 0` liên tục qua nhiều bản ghi: 5 bản tin trong một cửa sổ, hoặc 8 giờ liên tiếp với dữ liệu thật).

---

## 4. Hợp đồng HDFS Parquet (B quản lý → B, C, E sử dụng)

> **Lưu ý quan trọng:** Trong code Spark (cả Batch lẫn Structured Streaming), **luôn dùng đầy đủ URI `hdfs://namenode:9000/...`** (không viết đường dẫn tương đối như `/checkpoints/speed_aq/`) để tránh Spark ghi nhầm xuống filesystem cục bộ bên trong container.

| Đường dẫn HDFS (Full URI) | Phân vùng (Partition) | Mục đích |
| --- | --- | --- |
| `hdfs://namenode:9000/data/raw/openaq/` | Theo file `CSV.gz` gốc | Dữ liệu thô tải từ OpenAQ S3 |
| `hdfs://namenode:9000/data/raw/live_aq/` | `date=YYYY-MM-DD/` (ngày nhận, UTC) | Bản tin thật của `raw.aq` (mục 4.1) |
| `hdfs://namenode:9000/data/raw/live_wx/` | `date=YYYY-MM-DD/` (ngày nhận, UTC) | Bản tin thật của `raw.wx` (mục 4.1) |
| `hdfs://namenode:9000/data/parquet/aq/` | `country=XX/year=YYYY/month=MM/` | Master dataset đã làm sạch (dữ liệu tải về và live), dùng cho Batch 2.1 & ML 2.3 |
| `hdfs://namenode:9000/data/parquet/wx/` | `country=XX/year=YYYY/month=MM/` | Dữ liệu thời tiết lịch sử |
| `hdfs://namenode:9000/data/parquet/baseline/` | Không phân vùng (bảng nhỏ) | Bản sao bảng `station_baseline` trên HDFS |
| `hdfs://namenode:9000/data/iceberg/<catalog>/` | `country`, tháng của `event_time` | Thử nghiệm: bản sao Iceberg của `aq` và `wx`, catalog ở PostgreSQL. Không job nào đọc |
| `hdfs://namenode:9000/checkpoints/speed_aq/` | Tự động quản lý bởi Spark | Checkpoint cho Spark Structured Streaming |
| `hdfs://namenode:9000/data/forecast/` | `date=YYYY-MM-DD/HH.jsonl` (giờ phát hành, UTC) | Dự báo PM2.5 đúng như lúc phát hành, không sửa về sau. Mỗi dòng một document như index `aqi_forecast` |
| `hdfs://namenode:9000/models/pm25_forecast/` | Theo phiên bản model | `lgbm-<ngày>/`: model đang dự báo mỗi giờ, chép từ `models/` trong Git. Phiên bản khác: model Spark MLlib (GBT/RF) đã train |

### 4.1. Dữ liệu live (`live_aq`, `live_wx`)

* **Ai ghi, ai đọc:** Speed (C) chép từ Kafka vào HDFS mỗi 5 phút. Batch (B) đọc `live_aq`. `live_wx` mới chỉ được lưu, chưa có job nào làm sạch.
* **Nội dung:** mỗi dòng là nguyên một bản tin JSON như mục 3.1 hoặc 3.2. Bản tin giả lập (`is_simulated = true`) không được lưu vào đây.
* **Có thể trùng:** một số đo có thể nằm ở nhiều dòng, bên đọc phải khử trùng theo `(station_id, event_time)`.
* **Trong `/data/parquet/aq/`:** số đo live của Open-Meteo mang `source = open_meteo`, tên và kiểu cột không đổi. Giờ nào đã có trong dữ liệu tải về thì dùng số tải về. Tháng có dữ liệu live có thể chưa có OpenAQ và chưa đủ giờ, nên khi train ML cần chọn tháng.
* **WAQI:** bản tin `waqi_api` được lưu nhưng Batch bỏ qua, vì chỉ có AQI, không có nồng độ.

---

## 5. Hợp đồng PostgreSQL — cloud, dùng chung cả 5 người (hiện ở Railway)

Script khởi tạo đầy đủ nằm tại [sql/init_tables.sql](../sql/init_tables.sql), gồm 4 bảng:
1. **`stations`**: Metadata trạm đo (`station_id`, `station_name`, `country`, `city`, `region` [`NORTH`/`CENTRAL`/`SOUTH`/`ASEAN`], `lat`, `lon`, `source`, `is_active`).
2. **`station_baseline`**: Bảng chuẩn do **Batch (B)** tính và UPSERT định kỳ (`station_id`, `hour_of_day` [0–23], `mean_pm25`, `std_pm25`, `p95_pm25`, `sample_count`, `updated_at`) → **Speed (C)** đọc về để tính `z_score`.
3. **`alerts`**: Lưu lịch sử các cảnh báo đã phát sinh để truy vấn SQL và báo cáo.
   * **Quy tắc chuyển đổi toạ độ (Kafka → PostgreSQL vs Elasticsearch):**
     * Trong topic Kafka `alerts` và Elasticsearch `alerts`, toạ độ là object lồng nhau `location: {"lat": 21.0285, "lon": 105.8542}` để khớp kiểu `geo_point`.
     * Khi **Speed Layer (C)** ghi vào bảng `alerts` trên PostgreSQL ([sql/init_tables.sql](../sql/init_tables.sql)), phải **tách phẳng (flatten)** `location.lat` → cột `lat` (`DOUBLE PRECISION`) và `location.lon` → cột `lon` (`DOUBLE PRECISION`).
4. **`ingest_state`**: Lưu `last_fetched_at` của từng nguồn API để tránh kéo trùng khi chạy lại script.

---

## 6. Hợp đồng Elasticsearch Indices (B, C, E ghi → D vẽ Kibana)

> **Tự động cài sẵn Mapping `geo_point`:** Container `es-init` trong `docker-compose.yml` tự động đăng ký 4 Index Template (`aqi_batch_hourly_tpl`, `aqi_rt_5m_tpl`, `alerts_tpl`, `aqi_forecast_tpl`) trước khi Kibana khởi động, đảm bảo trường `location` luôn được map đúng kiểu **`geo_point`** và các trường thời gian map kiểu **`date`** ngay từ lần ghi đầu tiên.
>
> **Lưu ý nếu dùng lại volume `es_data` cũ:** Index template chỉ áp dụng cho index **tạo mới**. Nếu đã có index cũ tạo từ trước với `location` kiểu `object`, `es-init` sẽ in cảnh báo; khi đó kiểm tra bằng `GET /<index>/_mapping/field/location` và chỉ cần reindex sang index mới (hoặc xoá index test cũ) nếu `type` khác `geo_point`.

| Index Name | Ai ghi | Mục đích & Quy tắc chống trùng |
| --- | --- | --- |
| `aqi_batch_hourly` (alias) | **B (Batch)** | Trỏ tới bản mới nhất `aqi_batch_hourly_v<thời gian>_<mã>`; Batch ghi xong bản mới rồi mới chuyển alias. Thống kê lịch sử theo `(station_id, hour_ts)` cho chuỗi thời gian & Heatmap Giờ × Thứ. Trường `location` phải map kiểu **`geo_point`**. |
| `aqi_rt_5m` | **C (Speed)** | Trung bình cửa sổ 5 phút gần nhất cho đường Realtime & Bản đồ AQI hiện tại. Dùng `_id = "{station_id}_{window_start}"` để upsert an toàn. |
| `alerts` | **C (Speed)** | Danh sách cảnh báo mới nhất cho bảng Alerts trên Kibana. Dùng `_id = alert_id`. |
| `aqi_forecast` | **E (ML)** | Mọi dự báo PM2.5: mỗi trạm × mốc × giờ phát hành một document, `_id = forecast_id = "{station_id}_{issued_at}_h{horizon_h}"`. Khi giờ đích đã qua, chính document đó được điền thực tế (mục 6.1). |
| `aqi_forecast_latest` | **E (ML)** | Chỉ dự báo mới nhất, luôn 100 document (20 trạm × 5 mốc), `_id = "{station_id}_h{horizon_h}"`. Cùng các trường với `aqi_forecast`. |

**Quy tắc gộp Batch View & Realtime View trên Kibana** (dashboard "Chất lượng không khí", tạo bởi `kibana/build_dashboard.py`)**:**
* Biểu đồ chuỗi thời gian vẽ **2 lớp (layers)**: đường trung bình lịch sử lấy từ `aqi_batch_hourly`, đường hiện tại chồng lên từ `aqi_rt_5m`.
* Bản đồ trạm hiện tại lấy bản ghi mới nhất theo từng `station_id` từ `aqi_rt_5m` (fallback sang `aqi_batch_hourly` cho các trạm ASEAN chỉ có dữ liệu lịch sử).

### 6.1. Các trường của `aqi_forecast` và `aqi_forecast_latest`

Do `spark/jobs/ml/forecast_live.py` ghi mỗi giờ, cho 20 điểm Open-Meteo ở Việt Nam.

| Trường | Ý nghĩa |
| --- | --- |
| `station_id`, `station_name`, `country`, `city`, `region`, `source`, `location` | Như các index khác; `location` là `geo_point` |
| `issued_at`, `target_time` | Giờ phát hành và giờ được dự báo (UTC). Data view dùng `target_time` |
| `horizon_h`, `horizon` | Mốc: 1, 3, 6, 12, 24; dạng chữ `"+06 giờ"` để xếp đúng thứ tự trên biểu đồ |
| `pm25_now`, `pm25_pred` | PM2.5 lúc phát hành và PM2.5 dự báo (µg/m³) |
| `pm25_lo80`, `pm25_hi80`, `pm25_lo90`, `pm25_hi90` | Khoảng dự báo 80% và 90% |
| `p_usg`, `p_unhealthy` | Xác suất PM2.5 ≥ 35.5 và ≥ 55.5 |
| `alert_unhealthy` | `true` khi `p_unhealthy` tới ngưỡng cảnh báo của mốc đó. Đây là dự báo, không ghi vào index `alerts` |
| `aqi_pred`, `aqi_level_pred` | AQI và mức của `pm25_pred`, theo bảng ở mục 2 |
| `pm25_model`, `pm25_cams`, `cams_share` | Hai phần của `pm25_pred`: dự báo của riêng model, dự báo của chính CAMS cho giờ đích (lấy ở lúc phát hành), và CAMS chiếm bao nhiêu phần (0–1) |
| `pm25_actual` | Thực tế; `null` khi giờ đích chưa tới. Có thể còn đổi trong 24 giờ đầu |
| `abs_error`, `abs_error_model`, `abs_error_cams`, `abs_error_now`, `in_range80` | Sai số của `pm25_pred`, của riêng model, của riêng CAMS, của cách "giữ nguyên số hiện tại"; thực tế có nằm trong khoảng 80% không (0/1). Chỉ có sau giờ đích 24 giờ, khi số thực tế đã chốt |
| `is_replay` | `true`: dự báo được tính bù cho một giờ đã qua. Khi chấm điểm, chỉ dùng `false` |
| `model_version`, `model_name`, `is_simulated` | Phiên bản và loại model; `is_simulated` luôn `false` |

---

## 7. Quy tắc Replay, Dữ liệu đến trễ, Idempotency & Edge Cases

1. **Ranh giới dữ liệu thật vs giả lập (Replay namespace):** Mọi bản ghi sinh từ `iot_simulator.py` bắt buộc gắn `"is_simulated": true` (cả ở `raw.aq`, `alerts` trong Kafka/ES và bảng `alerts` trên PostgreSQL) để Dashboard và báo cáo có thể lọc tách biệt dữ liệu thật với dữ liệu demo.
2. **Idempotency & Chống trùng khi dừng giữa chừng:**
   * **HDFS Parquet:** Bật `spark.sql.sources.partitionOverwriteMode=dynamic`, ghi đè theo `(country, year, month)`.
   * **Spark Structured Streaming:** Mỗi query dùng một thư mục checkpoint riêng trên HDFS (`hdfs://namenode:9000/checkpoints/<query_name>/`) kèm `withWatermark`: 10 phút cho dữ liệu giả lập, 90 phút cho dữ liệu thật.
   * **Elasticsearch & PostgreSQL:** Luôn **UPSERT theo ID ổn định** (`_id = alert_id` hoặc `{station_id}_{window_start}`; PostgreSQL `ON CONFLICT DO UPDATE`).
   * **Cursor API (`ingest_state`):** Lưu theo khoá kép `(source_name, scope_key)` (VD: `("waqi_api", "VN-HN-001")`) và **chỉ cập nhật cursor sau khi ghi thành công vào Kafka/HDFS**.
3. **Lọc lỗi cảm biến & Guard cho Baseline / Z-score:**
   * **Bắt buộc lọc bản ghi lỗi cảm biến (`pm25 < 0` hoặc `pm25 > 1000`) trước khi** tính `station_baseline` (Batch) và trước khi tính trung bình cửa sổ ô nhiễm (Speed); các bản ghi lỗi chỉ đi vào nhánh cảnh báo `SENSOR_FAULT`.
   * Khi tính Z-score ở Speed Layer: **chỉ kích hoạt `ZSCORE_SPIKE`** nếu `sample_count >= 30` và `baseline_std >= 1.0` (tránh chia cho `0` hoặc báo giả khi trạm mới có quá ít mẫu lịch sử). Trạm chưa đủ baseline chỉ áp dụng luật ngưỡng cứng `THRESHOLD_EXCEEDED`.

# Hợp đồng Dữ liệu & Schema (Data Scope & Schema Contract)

> **Nguyên tắc nhóm:** Đây là tài liệu "hợp đồng" dùng chung cho cả 5 vai trò (A–E). Mọi thay đổi tên trường JSON, tên topic Kafka hoặc tên cột bảng phải thông báo cả nhóm và cập nhật tại đây trước khi sửa code.

---

## 1. Phạm vi dữ liệu & Mục tiêu 3V

* **Phạm vi địa lý (2 tầng):**
  * **Batch Layer (Volume — 5 đến 8 GB raw):** Kho lịch sử OpenAQ Archive (AWS S3) của cụm **Đông Nam Á (ASEAN)**: `VN`, `TH`, `ID`, `MY`, `SG`, `PH`.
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

---

## 3. Hợp đồng Kafka Topics (A sản xuất → B, C tiêu thụ)

### 3.1. Topic `raw.aq` (3 partitions | Kafka Key = `station_id`)
```json
{
  "event_id": "vn-hn-001_1734076800",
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
  "aqi": 165,
  "source": "simulator",
  "is_simulated": true
}
```
*Ghi chú:* `source` nhận các giá trị: `"openaq_api"`, `"waqi_api"`, `"open_meteo"`, `"simulator"`. Các chất không có số đo được phép để `null` (nhưng `station_id`, `event_time`, `pm25` không được `null`).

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
  "aqi": 248,
  "message": "PM2.5 tang dot bien (z=7.95) tai tram VN-HN-001"
}
```
*Các giá trị chuẩn của `alert_type`:*
* `THRESHOLD_EXCEEDED`: Vượt ngưỡng cứng (`aqi >= 151` hoặc `pm25 >= 55.5`).
* `ZSCORE_SPIKE`: Tăng vọt so với baseline của trạm tại khung giờ đó (`z_score > 3.0`).
* `SENSOR_FAULT`: Cảm biến hỏng (`pm25 < 0`, `pm25 > 1000`, hoặc `stddev == 0` liên tục qua nhiều bản ghi).

---

## 4. Hợp đồng HDFS Parquet (B quản lý → B, C, E sử dụng)

> **Lưu ý quan trọng:** Trong code Spark (cả Batch lẫn Structured Streaming), **luôn dùng đầy đủ URI `hdfs://namenode:9000/...`** (không viết đường dẫn tương đối như `/checkpoints/speed_aq/`) để tránh Spark ghi nhầm xuống filesystem cục bộ bên trong container.

| Đường dẫn HDFS (Full URI) | Phân vùng (Partition) | Mục đích |
| --- | --- | --- |
| `hdfs://namenode:9000/data/raw/openaq/` | Theo file `CSV.gz` gốc | Dữ liệu thô tải từ OpenAQ S3 |
| `hdfs://namenode:9000/data/parquet/aq/` | `country=XX/year=YYYY/month=MM/` | Master dataset đã làm sạch, dùng cho Batch 2.1 & ML 2.3 |
| `hdfs://namenode:9000/data/parquet/wx/` | `country=XX/year=YYYY/month=MM/` | Dữ liệu thời tiết lịch sử |
| `hdfs://namenode:9000/data/parquet/baseline/` | Không phân vùng (bảng nhỏ) | Bản sao bảng `station_baseline` trên HDFS |
| `hdfs://namenode:9000/checkpoints/speed_aq/` | Tự động quản lý bởi Spark | Checkpoint cho Spark Structured Streaming |
| `hdfs://namenode:9000/models/pm25_forecast/` | Theo phiên bản model | Model Spark MLlib (GBT/RF) đã train |

---

## 5. Hợp đồng PostgreSQL — Aiven Cloud (Dùng chung cả 5 người)

Script khởi tạo đầy đủ nằm tại [sql/init_tables.sql](../sql/init_tables.sql), gồm 4 bảng:
1. **`stations`**: Metadata trạm đo (`station_id`, `station_name`, `country`, `city`, `region` [`NORTH`/`CENTRAL`/`SOUTH`/`ASEAN`], `lat`, `lon`, `source`, `is_active`).
2. **`station_baseline`**: Bảng chuẩn do **Batch (B)** tính và UPSERT định kỳ (`station_id`, `hour_of_day` [0–23], `mean_pm25`, `std_pm25`, `p95_pm25`, `sample_count`, `updated_at`) → **Speed (C)** đọc về để tính `z_score`.
3. **`alerts`**: Lưu lịch sử các cảnh báo đã phát sinh để truy vấn SQL và báo cáo.
   * **Quy tắc chuyển đổi toạ độ (Kafka → PostgreSQL vs Elasticsearch):**
     * Trong topic Kafka `alerts` và Elasticsearch `alerts`, toạ độ là object lồng nhau `location: {"lat": 21.0285, "lon": 105.8542}` để khớp kiểu `geo_point`.
     * Khi **Speed Layer (C)** ghi vào bảng `alerts` trên PostgreSQL ([sql/init_tables.sql](../sql/init_tables.sql)), phải **tách phẳng (flatten)** `location.lat` → cột `lat` (`DOUBLE PRECISION`) và `location.lon` → cột `lon` (`DOUBLE PRECISION`).
4. **`ingest_state`**: Lưu `last_fetched_at` của từng nguồn API để tránh kéo trùng khi chạy lại script.

---

## 6. Hợp đồng Elasticsearch Indices (B, C ghi → D vẽ Kibana)

> **Tự động cài sẵn Mapping `geo_point`:** Container `es-init` trong `docker-compose.yml` tự động đăng ký 3 Index Template (`aqi_batch_hourly_tpl`, `aqi_rt_5m_tpl`, `alerts_tpl`) trước khi Kibana khởi động, đảm bảo trường `location` luôn được map đúng kiểu **`geo_point`** và các trường thời gian map kiểu **`date`** ngay từ lần ghi đầu tiên.
>
> **Lưu ý nếu dùng lại volume `es_data` cũ:** Index template chỉ áp dụng cho index **tạo mới**. Nếu đã có index cũ tạo từ trước với `location` kiểu `object`, `es-init` sẽ in cảnh báo; khi đó kiểm tra bằng `GET /<index>/_mapping/field/location` và chỉ cần reindex sang index mới (hoặc xoá index test cũ) nếu `type` khác `geo_point`.

| Index Name | Ai ghi | Mục đích & Quy tắc chống trùng |
| --- | --- | --- |
| `aqi_batch_hourly` | **B (Batch)** | Thống kê lịch sử theo `(station_id, hour_ts)` cho chuỗi thời gian & Heatmap Giờ × Thứ. Trường `location` phải map kiểu **`geo_point`**. |
| `aqi_rt_5m` | **C (Speed)** | Trung bình cửa sổ 5 phút gần nhất cho đường Realtime & Bản đồ AQI hiện tại. Dùng `_id = "{station_id}_{window_start}"` để upsert an toàn. |
| `alerts` | **C (Speed)** | Danh sách cảnh báo mới nhất cho bảng Alerts trên Kibana. Dùng `_id = alert_id`. |

**Quy tắc gộp Batch View & Realtime View trên Kibana:**
* Biểu đồ chuỗi thời gian vẽ **2 lớp (layers)**: đường trung bình lịch sử lấy từ `aqi_batch_hourly`, đường hiện tại chồng lên từ `aqi_rt_5m`.
* Bản đồ trạm hiện tại lấy bản ghi mới nhất theo từng `station_id` từ `aqi_rt_5m` (fallback sang `aqi_batch_hourly` cho các trạm ASEAN chỉ có dữ liệu lịch sử).

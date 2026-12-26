# Dữ liệu chất lượng không khí và thời tiết đã làm sạch

Số liệu theo giờ của 26 địa điểm, từ tháng 11/2024: 20 điểm ở 16 tỉnh, thành phố Việt Nam (Hà Nội và TP.HCM mỗi nơi 3 điểm), và Bangkok, Chiang Mai, Jakarta, Kuala Lumpur, Singapore, Manila. Mỗi tháng một file Parquet, dùng được ngay, không cần chạy pipeline.

| Thư mục | Nội dung |
|---|---|
| `aq/YYYY-MM.parquet` | Chất lượng không khí |
| `wx/YYYY-MM.parquet` | Thời tiết, chỉ có những tháng đủ mọi giờ |
| `model/` | Phần thêm cho model dự báo PM2.5, chỉ 20 điểm ở Việt Nam (xem dưới) |

Đây là số liệu mô hình của Open-Meteo, không phải số đo từ trạm quan trắc. File của tháng mới nhất chưa đủ cả tháng.

## Cách đọc

Chạy từ thư mục gốc repo.

```python
import pandas as pd
aq = pd.read_parquet("dataset/aq")
wx = pd.read_parquet("dataset/wx")
df = aq.merge(wx, on=["station_id", "event_time"], suffixes=("", "_wx"))
```

```sql
-- DuckDB
SELECT city, avg(pm25) FROM 'dataset/aq/*.parquet' GROUP BY city ORDER BY 2 DESC;
```

`pandas` cần thêm `pyarrow`: `pip install pandas pyarrow`. Với Spark, dùng `spark.read.parquet(...)` trên thư mục mà Spark đọc được.

## Các cột

Giống `/data/parquet/aq` và `/data/parquet/wx` trong HDFS.

| Cột | Đơn vị / ý nghĩa |
|---|---|
| `station_id`, `city`, `region`, `country`, `lat`, `lon` | Địa điểm |
| `event_time` | Thời điểm của số liệu, UTC (giờ Việt Nam = UTC + 7) |
| `pm25`, `pm10`, `no2`, `o3`, `so2` | µg/m³ |
| `co` | mg/m³ |
| `aqi` | US EPA AQI ước tính từ PM2.5 của giờ đó, không phải AQI 24 giờ chính thức |
| `conflicts` | Số chỉ số có nhiều giá trị khác nhau cho cùng một giờ, đã lấy trung bình |
| `temp_c`, `humidity_pct`, `wind_speed_ms`, `wind_dir_deg`, `precip_mm` | °C, %, m/s, độ, mm |
| `source`, `event_id`, `year`, `month` | Nguồn, mã bản ghi, năm và tháng (UTC) |

## Thư mục `model/`

| File | Nội dung |
|---|---|
| `aq-2024`, `wx-2024` | Chất lượng không khí và thời tiết tháng 1–10/2024, trước khi `aq/` và `wx/` bắt đầu |
| `wx-2026-12` | Thời tiết 1–18/12/2026 |
| `wxf-2024`, `wxf-2025`, `wxf-2026` | Thời tiết **đã được dự báo từ trước** cho từng giờ, đến 18/12/2026: cột `_day1` là bản dự báo trước 24 giờ, `_day2` trước 48 giờ. Lấy từ Previous Runs API của Open-Meteo |

Có `aq/`, `wx/` và `model/` là đủ để học lại model dự báo: `python spark/jobs/ml/pm25_lightgbm.py`. Tên cột và đơn vị như bảng trên.

Xuất thêm tháng mới vào `aq/` và `wx/` thì model vẫn chạy bình thường: giờ nào có ở cả `wx/` và `model/`, nó dùng bản trong `model/`, là bản đã dùng để chấm điểm.

## Đưa lịch sử này vào pipeline trên máy mình

HDFS của mỗi máy là riêng, nên dashboard trên máy bạn chỉ có số liệu từ lúc bật `live-fetcher`. Muốn có đủ từ tháng 11/2024 thì tải và publish một lần, khoảng 40 phút, cần HDFS và Spark đang chạy và 1,8 GB RAM trống:

```powershell
foreach ($p in "2024-11-01 2024-12-31", "2025-01-01 2025-06-30", "2025-07-01 2025-12-31", "2026-01-01 2026-06-30", "2026-07-01 2026-11-30") {
  $start, $end = $p.Split(" ")
  python ingestion/fetch_openmeteo_asean.py --start $start --end $end
  Start-Sleep 45
}
python ingestion/download_openaq_asean.py --years 2024 --months 11,12
python ingestion/download_openaq_asean.py --years 2025,2026 --months 1,2,3,4,5,6,7,8,9,10,11,12
python ingestion/upload_to_hdfs.py
python spark/jobs/batch/publish_production.py --confirm-complete --allow-missing-source --cores 1
```

Khoảng nghỉ 45 giây để không vượt giới hạn của Open-Meteo. `--allow-missing-source` cần vì nhiều trạm OpenAQ đã ngừng gửi số liệu. Tháng đang chạy do `live-fetcher` lấy.

## Cập nhật

```powershell
python spark/jobs/batch/export_dataset.py
```

Cần HDFS và Spark đang chạy. Lệnh chỉ thay file của tháng có dữ liệu đổi.

## Nguồn và giấy phép

- Dữ liệu từ [Open-Meteo.com](https://open-meteo.com/), giấy phép [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Đã đổi đơn vị, tính thêm AQI và gộp theo tháng.
- Chất lượng không khí được tạo từ thông tin của Copernicus Atmosphere Monitoring Service (CAMS). Ủy ban châu Âu và ECMWF không chịu trách nhiệm về việc sử dụng thông tin này.
- Khi dùng lại, ghi nguồn cả Open-Meteo và CAMS.

Dữ liệu OpenAQ không có ở đây vì giấy phép khác nhau theo từng nhà cung cấp. Tải bằng `python ingestion/download_openaq_asean.py`.

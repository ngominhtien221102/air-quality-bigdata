# Dự báo PM2.5 (vai trò E)

Mỗi giờ dự báo PM2.5 cho 20 điểm ở Việt Nam, trước 1, 3, 6, 12 và 24 giờ, kèm khoảng 80% / 90%, xác suất vượt 55,5 µg/m³ và cảnh báo. Model hoạt động thế nào và chính xác tới đâu: [docs/model/MODEL.md](../../../docs/model/MODEL.md).

```
dataset/, HDFS /data/parquet, Open-Meteo ─┐
models/pm25_forecast/lgbm-<ngày> ─────────┴─> forecast_live.py ─┬─> Elasticsearch aqi_forecast, aqi_forecast_latest ─> Kibana
                                                                ├─> HDFS /data/forecast, /models/pm25_forecast
                                                                └─> data/forecast/dashboard.html, mở bằng trình duyệt
```

## Chạy mỗi giờ, trong hệ thống của nhóm

Cần HDFS và Elasticsearch đang chạy, và `.env` để `COMPOSE_PROFILES=all` như mẫu của nhóm.

```powershell
docker compose up -d --force-recreate es-init kibana-init   # một lần sau khi pull: thêm index template và dashboard
docker compose up -d forecast                                # lần đầu mất vài phút để build image
docker logs -f aq-forecast
```

Dự báo đầu tiên có sau khoảng một phút, kèm phần tính bù 7 ngày trước để biểu đồ không trống. Sau đó mỗi giờ một lần, vào phút thứ 5 (đổi bằng `FORECAST_MINUTE` trong `.env`). Mở Kibana, **Dashboards**, chọn **Dự báo PM2.5**.

Để chạy liên tục. Sau khoảng hai ngày, chương trình có đủ kết quả thật để trộn model với dự báo của chính CAMS và chỉnh lại khoảng 80%; dashboard cũng bắt đầu có điểm.

Dừng bằng `docker compose stop forecast`. Hai lệnh `docker compose --profile all stop` và `down` không dừng service này, cũng như `speed-layer`, `live-fetcher` và `batch-daily`.

## Dự báo cho hôm nay, không cần Docker

Bấm đúp `du_bao.bat`, hoặc:

```powershell
pip install -r spark/jobs/ml/requirements.txt
python spark/jobs/ml/forecast_live.py --once --local --open     # cần Internet, khoảng nửa phút
python spark/jobs/ml/forecast_live.py --offline --open          # không Internet: giờ cuối cùng có đủ dữ liệu trong dataset/
```

## Học lại model

```powershell
python spark/jobs/ml/pm25_lightgbm.py                            # học, chấm trên năm 2026, tạo dashboard: khoảng 5 phút, 1,4 GB RAM
python spark/jobs/ml/pm25_lightgbm.py --save lgbm-2027-01-15     # như trên, và lưu model vào models/pm25_forecast/
```

Kết quả nằm trong `data/ml/lightgbm/`. `forecast_live.py` tự dùng bản `lgbm-*` có tên lớn nhất; dự báo đã phát hành không bị tính lại.

## Chấm ở trạm đo thật

Bấm đúp `tram_that.bat`, hoặc:

```powershell
python spark/jobs/ml/real_stations.py     # cần Internet: tải số đo năm 2024 của các trạm OpenAQ ở Việt Nam
```

Học trên tháng 1–9/2024, thi trên tháng 10–12/2024, so model với cách giữ nguyên số hiện tại và với chính CAMS. Bảng điểm nằm trong `data/ml/real_stations/SUMMARY.md`; cách đọc: [MODEL.md, mục 16](../../../docs/model/MODEL.md).

## File

| File | Việc |
|---|---|
| `pm25_model.py` | Model: thông tin đầu vào, ba cách đoán, tự sửa sai, khoảng dự báo |
| `pm25_lightgbm.py` | Học, chấm điểm, lưu model |
| `forecast_live.py`, `forecast_inputs.py` | Dự báo mỗi giờ; gom số liệu từ `dataset/`, HDFS và Open-Meteo |
| `real_stations.py` | Chấm model ở trạm đo thật |
| `lightgbm_report.py`, `make_dashboard.py`, `make_summary.py`, `dashboard_template.html`, `stations_vi.py` | Chỉ số, document cho Elasticsearch, trang dashboard |
| `Dockerfile`, `requirements.txt`, `du_bao.bat`, `tram_that.bat` | Môi trường chạy |
| `train_pm25.py`, `score_pm25.py`, `features.py`, `common.py`, `prep_openmeteo.py`, `fetch_history.py`, `run_local.ps1` | Bản Spark MLlib (GBT + RF), để so sánh và chạy trên cụm. Ghi vào index riêng `aqi_forecast_spark` |

## Test

```powershell
python -m unittest tests/ml/test_forecast.py        # khoảng hai phút, không cần Docker hay Internet
docker exec aq-spark-master /opt/spark/bin/spark-submit --master local[2] /opt/tests/ml/test_features.py     # bản Spark
```

## Khi có trục trặc

| Thấy gì | Vì sao, làm gì |
|---|---|
| `waiting for Elasticsearch` | Elasticsearch chưa sẵn sàng; chương trình tự chờ |
| `WARN HDFS was not read` hoặc `was not updated` | HDFS tắt. Dự báo vẫn chạy bằng `dataset/` và Open-Meteo |
| `Open-Meteo cannot be reached`, `HTTP 429` | Mất mạng hoặc hết lượt gọi; tự thử lại sau 5 phút |
| `+24h skipped, … of its inputs are missing` | Open-Meteo thiếu dự báo thời tiết cho mốc đó; các mốc khác vẫn có |
| `no such service: datanode` hoặc `elasticsearch` | `COMPOSE_PROFILES` trong `.env` thiếu `hdfs` hoặc `serving`; để `all`, hoặc chạy `docker compose --profile hdfs --profile serving up -d forecast` |
| Muốn tính lại từ đầu | Dừng `forecast`, đổi tên thư mục `data/forecast`, bật lại |

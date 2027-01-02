# Hạ tầng Docker Compose — BTL Big Data (Air Quality Lambda Pipeline)

Bộ khung hạ tầng dùng chung cho cả 5 thành viên trong nhóm, tối ưu cho máy cá nhân **16 GB RAM (Windows WSL2 / Linux / macOS)**.

## 1. Cấu trúc thư mục

```text
air-quality-infra/
├── docker-compose.yml     # File compose chính (chia sẵn profile)
├── .env                   # Biến môi trường local (không commit lên Git)
├── .env.example           # Mẫu biến môi trường cho thành viên mới clone
├── config/
│   └── hadoop.env         # Cấu hình HDFS + YARN tối ưu RAM local
├── docs/
│   ├── SCHEMA_CONTRACT.md # Hợp đồng JSON Schema, Kafka topics, HDFS & DB (ĐỌC ĐẦU TIÊN)
│   └── DATA_AND_STACK_GUIDE.md # Giải thích mọi index, topic, thư mục dữ liệu, luồng dữ liệu (sơ đồ) và tính năng đang dùng
├── ingestion/             # Module thu thập dữ liệu (Vai trò A: ASEAN + 3 miền Việt Nam)
│   ├── stations_catalog.py     # Danh mục 43 trạm (20 đô thị 3 miền VN + 6 ASEAN + 17 OpenAQ)
│   ├── normalizer.py           # Chuẩn hoá đơn vị (km/h -> m/s, US EPA AQI, WAQI guard)
│   ├── seed_stations_pg.py     # Nạp danh mục trạm vào PostgreSQL (UPSERT)
│   ├── fetch_openmeteo_asean.py# Kéo AQ + Thời tiết lịch sử (20 TP VN + 6 ASEAN, miễn phí)
│   ├── download_openaq_asean.py# Kéo CSV.gz lịch sử từ OpenAQ S3 Archive (ASEAN)
│   ├── upload_to_hdfs.py       # Đẩy dữ liệu staging từ data/ lên HDFS /data/raw/
│   ├── fetch_realtime_api.py   # Gọi API thời gian thực (Open-Meteo + WAQI) -> Kafka raw.aq/raw.wx
│   └── iot_simulator.py        # Giả lập cảm biến IoT replay vào Kafka raw.aq (+ inject sự cố)
├── sql/
│   └── init_tables.sql    # Script khởi tạo 4 bảng PostgreSQL (cloud dùng chung)
├── scripts/
│   ├── es_init.py         # Khởi tạo Basic Auth + 4 ES Index Templates (geo_point, replicas=0)
│   ├── init_pg.py         # Khởi tạo / migrate 4 bảng PostgreSQL an toàn từ .env
│   └── healthcheck.ps1    # Kiểm tra Liveness + Readiness theo profile
├── spark/jobs/            # Đặt các file .py PySpark (mount read-only vào /opt/spark-jobs)
│   ├── es_sink.py         # Module ghi chung Spark -> ES _bulk HTTP (batching + retry)
│   ├── ml/                # Dự báo PM2.5 mỗi giờ, 1–24 giờ tới (xem spark/jobs/ml/README.md)
│   └── smoke_test.py      # Smoke test hạ tầng cô lập theo run_id
├── models/                # Model dự báo đã train
├── kibana/                # Dashboard "Chất lượng không khí" và "Dự báo PM2.5" (tự nhập khi bật Kibana)
├── monitoring/, backup/   # Giám sát và sao lưu, xem docs/OPERATIONS.md
├── notebooks/             # Đặt notebook EDA / MLlib (mount vào JupyterLab)
└── data/                  # Đặt dữ liệu mẫu cục bộ (mount vào /opt/data)
```

---

## 2. Khởi chạy theo vai trò (tiết kiệm RAM)

Lần đầu clone repo về (nếu chưa có `.env`):
```powershell
Copy-Item .env.example .env
pip install -r requirements.txt
```

**Khởi tạo / migrate 4 bảng PostgreSQL (chạy 1 lần trên DB mới hoặc khi có migration mới):**
```powershell
python scripts/init_pg.py
```
*(Hoặc mở file [sql/init_tables.sql](sql/init_tables.sql) và bấm Execute trong DBeaver.)*

**Khi đồng đội đã bật stack cũ và vừa `git pull` bản mới** (bắt buộc chạy lại init containers để cập nhật ES template `replicas=0` và topic `smoke.probe`):
```powershell
docker compose --profile all up -d --force-recreate es-init kafka-init spark-ivy-init
```
Các service chạy nền chỉ đọc code lúc khởi động, nên sau khi pull cần tạo lại (đang bật giám sát thì thêm `ops-monitor`, đang chạy dự báo thì thêm `forecast`):
```powershell
docker compose up -d --force-recreate speed-layer live-fetcher batch-daily
```

* Profile `all` gồm **15 service** (`namenode`, `datanode`, `kafka`, `kafka-init`, `kafka-ui`, `spark-ivy-init`, `spark-master`, `spark-worker`, `elasticsearch`, `es-init`, `kibana`, `kibana-init`, `speed-layer`, `live-fetcher`, `batch-daily`) — **không bao gồm** `yarn`, `jupyter`, `forecast` (dự báo PM2.5, cần build image: `docker compose up -d forecast`) và `simulator` (dữ liệu giả, chỉ bật khi demo: `docker compose up -d simulator`).
* Mọi cổng mở ra máy Host đều chỉ lắng nghe trên **`127.0.0.1`** (an toàn khi chạy demo trên mạng công cộng).
* Đường chạy đã kiểm chứng chính thức: **Windows 10/11 + Docker Desktop (WSL2) + PowerShell**.

File `.env` đã đặt sẵn `COMPOSE_PROFILES=all`, nên muốn bật full stack chỉ cần gõ ngắn gọn:
```powershell
docker compose up -d     # Bật toàn bộ: hạ tầng + Speed + lấy API + Batch hằng ngày
docker compose stop      # Tắt (giữ nguyên dữ liệu)
docker compose ps        # Xem trạng thái healthy/unhealthy
```

**Tắt rồi bật lại:**

| Luồng | Checkpoint nằm ở | Khi bật lại |
| --- | --- | --- |
| `speed-layer` | HDFS `/checkpoints/` | Đọc tiếp Kafka từ chỗ dừng. Kafka giữ tin 7 ngày, tắt lâu hơn thì mất phần tin cũ |
| `live-fetcher` | `data/state/live_fetcher.json` | Lấy bù các giờ bị thiếu của từng trạm, tối đa 7 ngày |
| `batch-daily` | `/tmp` trong container | Nhớ là hôm nay đã chạy. Tạo lại container thì chạy thêm một lần, không mất dữ liệu |

* Checkpoint của máy nào nằm ở máy đó, vì Kafka và HDFS cũng riêng từng máy. Không chép `data/state/` cho nhau.
* Số đo lấy bù đi qua Speed như bình thường: có trên biểu đồ realtime đúng giờ đo, và sinh cảnh báo cho cả những giờ đã qua. Tắt vài ngày thì lúc bật lại Kafka `alerts` nhận một loạt cảnh báo cũ; `window_start` là giờ đo, `detected_at` là lúc phát hiện.
* Sau khi `down -v` thì xoá luôn `data/state/live_fetcher.json`, để bắt đầu lại từ đầu cùng với Kafka.

Hoặc mỗi thành viên chỉ bật đúng `profile` phần mình đang làm (bằng `--profile` hoặc sửa `COMPOSE_PROFILES` trong `.env`):

| Vai trò | Cần chạy gì | Lệnh PowerShell / Terminal |
| --- | --- | --- |
| **A (Ingestion)** | Kafka KRaft + Kafka UI | `docker compose --profile kafka up -d` |
| **B (Batch - Spark)** | HDFS + Spark | `docker compose --profile hdfs --profile spark up -d` |
| **B (Batch - MapReduce)** | HDFS + YARN + HistoryServer | `docker compose --profile yarn up -d` |
| **C (Speed)** | HDFS (checkpoint) + Kafka + Spark + ES/Kibana | `docker compose --profile hdfs --profile kafka --profile spark --profile serving up -d` |
| **D (Serving)** | Elasticsearch + Kibana | `docker compose --profile serving up -d` |
| **E (EDA & ML)** | HDFS + Spark + JupyterLab | `docker compose --profile hdfs --profile spark --profile jupyter up -d` |
| **Demo toàn hệ thống** | Full Lambda (`hdfs` + `kafka` + `spark` + `serving` + `speed` + `batch`) | `docker compose --profile all up -d` |

> **Dừng mà vẫn giữ dữ liệu (HDFS, Kafka, Elasticsearch):**
> ```powershell
> docker compose --profile all stop
> ```
> **Xoá container (vẫn giữ volume dữ liệu):**
> ```powershell
> docker compose --profile all down
> ```
> **Reset sạch toàn bộ dữ liệu (CẨN THẬN: xoá sạch cả volume HDFS, Kafka, Elasticsearch & Spark Ivy cache — KHÔNG dùng `down -v` để sửa lỗi mật khẩu!):**
> ```powershell
> docker compose --profile all down -v
> ```

---

## 3. Bảng Port & Tài khoản đăng nhập

| Dịch vụ | URL truy cập (từ máy host) | Tài khoản / Token mặc định |
| --- | --- | --- |
| **HDFS NameNode UI** | http://localhost:9870 | Không cần |
| **YARN ResourceManager UI** | http://localhost:8088 | Không cần *(chỉ bật ở profile `yarn`)* |
| **YARN HistoryServer UI** | http://localhost:8188 | Không cần *(chỉ bật ở profile `yarn`)* |
| **Kafka UI** | http://localhost:8085 | Không cần *(tự tạo sẵn `raw.aq`, `raw.wx`, `alerts`, `smoke.probe`)* |
| **Spark Master UI** | http://localhost:8080 | Không cần |
| **Spark Worker UI** | http://localhost:8081 | Không cần |
| **JupyterLab (PySpark)** | http://localhost:8888 | Token: `bigdata` *(sửa trong `.env`)* |
| **Elasticsearch API** | http://localhost:9200 | User: `elastic` / Pass: `changeme` |
| **Kibana Dashboard** | http://localhost:5601 | User: `elastic` / Pass: `changeme` |

---

## 4. Địa chỉ kết nối (Rất hay nhầm giữa Host vs Container)

| Thành phần | Khi chạy code trên **máy host** (VD: Python Simulator) | Khi chạy code **bên trong Docker** (VD: Spark job, Jupyter) |
| --- | --- | --- |
| **Kafka Bootstrap** | `127.0.0.1:29092` | `kafka:9092` |
| **HDFS** | Chỉ dùng Web UI `http://127.0.0.1:9870` *(đọc/ghi file chạy trong container)* | `hdfs://namenode:9000` |
| **Spark Master** | Chỉ dùng Web UI `http://127.0.0.1:8080` *(submit job qua `docker exec aq-spark-master`)* | `spark://spark-master:7077` |
| **Elasticsearch** | `http://127.0.0.1:9200` (Basic Auth: `elastic:changeme`) | `http://elasticsearch:9200` (Basic Auth: `elastic:changeme`) |
| **PostgreSQL (cloud, hiện ở Railway)** | Đọc từ `.env` (`PG_URI`, có `?sslmode=require`) | Đọc biến môi trường `PG_JDBC_URL`, `PG_USER`, `PG_PASSWORD` đã gắn sẵn trong Spark & Jupyter |

> **Lưu ý khi dùng Spark đọc/ghi PostgreSQL:**
> * Kết nối qua Internet nên luôn dùng SSL (`sslmode=require`, đã gắn sẵn trong `PG_JDBC_URL`).
> * Khi chạy `spark-submit`, truyền thêm driver JDBC của PostgreSQL:
>   ```powershell
>   docker exec -it aq-spark-master /opt/spark/bin/spark-submit `
>     --master spark://spark-master:7077 `
>     --packages org.postgresql:postgresql:42.7.4 `
>     /opt/spark-jobs/your_job.py
>   ```
> * **Bảo mật:** Không bao giờ commit file `.env` lên Git (đã được chặn trong `.gitignore`); gửi riêng mật khẩu PostgreSQL cho thành viên qua nhóm chat nội bộ.

---

## 5. Một số lệnh thao tác nhanh

**Kiểm tra sức khoẻ (Liveness + Readiness) theo profile (không bị chặn bởi Windows ExecutionPolicy):**
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\healthcheck.ps1                       # Theo COMPOSE_PROFILES trong .env
powershell -ExecutionPolicy Bypass -File .\scripts\healthcheck.ps1 -Profile kafka        # Chỉ kiểm tra profile kafka
powershell -ExecutionPolicy Bypass -File .\scripts\healthcheck.ps1 -Profile all -CheckDb # Kiểm tra thêm PostgreSQL
```

**Chạy Smoke Test hạ tầng từ đầu đến cuối (Unit test đơn vị + HDFS Parquet `replication=1` thật + Kafka `smoke.probe` + Spark→ES `_bulk` `green/geo_point`):**
```powershell
docker exec -it aq-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --total-executor-cores 2 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 `
  --py-files /opt/spark-jobs/es_sink.py `
  /opt/spark-jobs/smoke_test.py
```

**Chạy unit test** (GitHub Actions tự chạy các test này cùng 3 kiểm tra Spark khi push hoặc mở pull request, xem `.github/workflows/tests.yml`):
```powershell
pip install -r requirements-dev.txt -r spark/jobs/ml/requirements.txt
python -m pytest tests/speed
python -m pytest tests/ingestion
python -m pytest tests/batch
python -m pytest tests/ops
python -m pytest tests/ml
```

**Thu thập dữ liệu mở rộng (ASEAN + 20 thành phố 3 miền Việt Nam + Thời tiết):**
```powershell
# 1. Nạp danh mục 43 trạm vào bảng stations trên PostgreSQL
python ingestion/seed_stations_pg.py

# 2. Kéo dữ liệu AQ + Thời tiết lịch sử từ Open-Meteo (miễn phí, tự đổi gió km/h -> m/s)
python ingestion/fetch_openmeteo_asean.py --start 2024-01-01 --end 2024-12-31 --record-state

# 3. Kéo CSV.gz lịch sử cụm ASEAN từ OpenAQ S3 Archive (không cần AWS key)
python ingestion/download_openaq_asean.py --years 2023,2024 --months 1,2,3,4,5,6,7,8,9,10,11,12

# 4. Đẩy dữ liệu đã tải từ data/ lên HDFS (/data/raw/), gồm cả OpenAQ (chỉ gửi file mới)
python ingestion/upload_to_hdfs.py

# 4b. Batch: xem kế hoạch, rồi publish Parquet, baseline (cho Speed) và aqi_batch_hourly (cho Kibana)
python spark/jobs/batch/publish_production.py
python spark/jobs/batch/publish_production.py --confirm-complete

# 4c. Đã bật sẵn trong profile all, tự khởi động lại khi lỗi: Speed Layer, lấy API thời gian thực mỗi 15 phút, Batch lúc 07:30 mỗi ngày (số đo mới vào biểu đồ lịch sử mỗi 15 phút)
docker compose up -d speed-layer live-fetcher batch-daily

# 4d. Xuất dữ liệu đã làm sạch ra dataset/ (Parquet, đưa lên Git được)
python spark/jobs/batch/export_dataset.py

# 4e. Dự báo PM2.5 mỗi giờ, vào index aqi_forecast và dashboard "Dự báo PM2.5" (lần đầu mất vài phút để build image; tốn khoảng 0,5 GB RAM)
docker compose up -d forecast

# 5. Kéo API thời gian thực một lần bằng tay (không cần nếu live-fetcher đang chạy) -> Kafka raw.aq & raw.wx
python ingestion/fetch_realtime_api.py --scope vn --once --record-state

# 6. Bật IoT Replay Simulator bắn dữ liệu thật vào Kafka raw.aq (+ cài sẵn sự cố để demo Speed Layer)
python ingestion/iot_simulator.py --rate 20 --max-events 200 --inject-spike --inject-fault
# hoặc chạy nền liên tục 50 tin/giây (đổi bằng SIM_RATE trong .env)
docker compose up -d simulator
docker compose stop simulator
```

**Lưu ý khi chạy song song Batch và Speed trên cùng Spark Worker (4 cores / 3 GiB):**
Luôn giới hạn `--total-executor-cores 2 --executor-memory 1g` cho mỗi job để Speed job không chiếm hết core của Batch job. Nếu Worker chỉ có 2 cores, đặt `SPEED_CORES=1` trong `.env` và chạy Batch với `--cores 1`.
* Connector chuẩn cho Spark `3.5.3` (Scala `2.12`):
  `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4`
  *(Volume `spark_ivy_cache:/opt/spark-ivy` đã được `spark-ivy-init` cấp quyền UID `185` và cấu hình sẵn trong `config/spark-defaults.conf`, nên lần chạy thứ 2 trở đi sẽ dùng lại JAR từ cache mà không cần tải lại).*
* **Module ghi chuẩn Spark → Elasticsearch 8.17 (`spark/jobs/es_sink.py`):** Dùng `write_partition_to_es(...)` trong `foreachPartition` / `foreachBatch` (đã có chia batch `batch_size=500`, `refresh=False` mặc định, và retry với exponential backoff khi ES trả `429`/`503`). Truyền `--py-files /opt/spark-jobs/es_sink.py` khi `spark-submit`.
Hoặc xem nhanh trạng thái `healthy / unhealthy` của các container:
```powershell
docker compose --profile all ps
```

**Kiểm tra Elasticsearch đã lên chưa:**
```powershell
curl.exe -u elastic:changeme http://127.0.0.1:9200/_cluster/health
```

**Đẩy dữ liệu mẫu từ `./data/openmeteo/aq` lên HDFS:**
```powershell
docker exec -it aq-namenode hdfs dfs -mkdir -p /data/raw/openmeteo_aq
docker exec -it aq-namenode hdfs dfs -put -f /opt/data/openmeteo/aq/*.jsonl /data/raw/openmeteo_aq/
```

---

## 6. Mẹo tối ưu cho máy 16 GB RAM (Windows WSL2)

1. Tạo/sửa file `C:\Users\<TenUser>\.wslconfig` để nâng RAM WSL2 lên **10 GB** trước khi demo chạy song song Batch + Speed (mặc định WSL2 chỉ cấp ~7.7 GB, dễ thiếu RAM khi bật full stack):
   ```ini
   [wsl2]
   memory=10GB
   processors=4
   swap=4GB
   ```
   Sau đó mở PowerShell chạy `wsl --shutdown` và mở lại Docker Desktop.
2. Khi demo Dashboard Kibana trên tập dữ liệu lớn, sửa trong `.env`: `ES_HEAP_SIZE=1g` rồi khởi động lại profile `serving` (`docker compose --profile serving up -d`) để Elasticsearch chạy mượt hơn.

---

## 7. Dashboard Kibana

Mở http://localhost:5601, vào **Dashboards**, chọn **Chất lượng không khí**: bản đồ trạm theo mức AQI, PM2.5 realtime, so sánh hiện tại với lịch sử theo giờ, heatmap Giờ x Thứ, lịch sử theo quốc gia và cảnh báo. Lọc theo quốc gia, thành phố, dữ liệu giả lập ở đầu trang; mặc định chỉ hiện dữ liệu thật (`false`), khi demo simulator thì bỏ lọc hoặc chọn `true`. Khoảng thời gian chỉ áp dụng cho dữ liệu realtime và cảnh báo; các biểu đồ lịch sử luôn dùng toàn bộ dữ liệu Batch và có thêm số đo mới mỗi 15 phút.

Dashboard **Dự báo PM2.5** có dự báo mới nhất cho 20 điểm ở Việt Nam, bản đồ theo mốc 1–24 giờ, dự báo đặt cạnh thực tế, sai số của model so với dự báo của chính CAMS, và cảnh báo sắp tới. Cần service `forecast` đang chạy; sai số có số sau khoảng một ngày.

Dashboard tự nhập khi bật Kibana lần đầu và không ghi đè phần nhóm đã sửa. Muốn lấy lại bản trong Git:
```powershell
docker compose run --rm -e KIBANA_OVERWRITE=1 kibana-init
```

---

## 8. Giám sát (OpenTelemetry) và sao lưu

Xem [docs/OPERATIONS.md](docs/OPERATIONS.md): bật giám sát, nhận cảnh báo qua Telegram/email, sao lưu hằng ngày và khôi phục dữ liệu.

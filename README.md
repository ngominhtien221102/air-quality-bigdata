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
│   └── SCHEMA_CONTRACT.md # Hợp đồng JSON Schema, Kafka topics, HDFS & DB (ĐỌC ĐẦU TIÊN)
├── sql/
│   └── init_tables.sql    # Script khởi tạo 4 bảng PostgreSQL (Aiven Cloud)
├── scripts/
│   └── healthcheck.ps1    # Kiểm tra sức khoẻ toàn cụm 1 lệnh
├── spark/jobs/            # Đặt các file .py PySpark (mount vào /opt/spark-jobs)
├── notebooks/             # Đặt notebook EDA / MLlib (mount vào JupyterLab)
└── data/                  # Đặt dữ liệu mẫu cục bộ (mount vào /opt/data)
```

---

## 2. Khởi chạy theo vai trò (tiết kiệm RAM)

Lần đầu clone repo về (nếu chưa có `.env`):
```powershell
Copy-Item .env.example .env
```

* Profile `all` gồm **11 service** (`namenode`, `datanode`, `kafka`, `kafka-init`, `kafka-ui`, `spark-ivy-init`, `spark-master`, `spark-worker`, `elasticsearch`, `es-init`, `kibana`) — **không bao gồm** `yarn` và `jupyter`.
* Mọi cổng mở ra máy Host đều chỉ lắng nghe trên **`127.0.0.1`** (an toàn khi chạy demo trên mạng công cộng).
* Đường chạy đã kiểm chứng chính thức: **Windows 10/11 + Docker Desktop (WSL2) + PowerShell**.

File `.env` đã đặt sẵn `COMPOSE_PROFILES=all`, nên muốn bật full stack chỉ cần gõ ngắn gọn:
```powershell
docker compose up -d     # Bật toàn bộ cụm Lambda (hdfs + kafka + spark + serving)
docker compose stop      # Tắt (giữ nguyên dữ liệu)
docker compose ps        # Xem trạng thái healthy/unhealthy
```

Hoặc mỗi thành viên chỉ bật đúng `profile` phần mình đang làm (bằng `--profile` hoặc sửa `COMPOSE_PROFILES` trong `.env`):

| Vai trò | Cần chạy gì | Lệnh PowerShell / Terminal |
| --- | --- | --- |
| **A (Ingestion)** | Kafka KRaft + Kafka UI | `docker compose --profile kafka up -d` |
| **B (Batch - Spark)** | HDFS + Spark | `docker compose --profile hdfs --profile spark up -d` |
| **B (Batch - MapReduce)** | HDFS + YARN + HistoryServer | `docker compose --profile yarn up -d` |
| **C (Speed)** | HDFS (checkpoint) + Kafka + Spark + ES/Kibana | `docker compose --profile hdfs --profile kafka --profile spark --profile serving up -d` *(tương đương `--profile all`)* |
| **D (Serving)** | Elasticsearch + Kibana | `docker compose --profile serving up -d` |
| **E (EDA & ML)** | HDFS + Spark + JupyterLab | `docker compose --profile hdfs --profile spark --profile jupyter up -d` |
| **Demo toàn hệ thống** | Full Lambda (`hdfs` + `kafka` + `spark` + `serving`) | `docker compose --profile all up -d` |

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
| **Kafka UI** | http://localhost:8085 | Không cần *(tự tạo sẵn `raw.aq`, `raw.wx`, `alerts`)* |
| **Spark Master UI** | http://localhost:8080 | Không cần |
| **Spark Worker UI** | http://localhost:8081 | Không cần |
| **JupyterLab (PySpark)** | http://localhost:8888 | Token: `bigdata` *(sửa trong `.env`)* |
| **Elasticsearch API** | http://localhost:9200 | User: `elastic` / Pass: `changeme` |
| **Kibana Dashboard** | http://localhost:5601 | User: `elastic` / Pass: `changeme` |

---

## 4. Địa chỉ kết nối (Rất hay nhầm giữa Host vs Container)

| Thành phần | Khi chạy code trên **máy host** (VD: Python Simulator) | Khi chạy code **bên trong Docker** (VD: Spark job, Jupyter) |
| --- | --- | --- |
| **Kafka Bootstrap** | `localhost:29092` | `kafka:9092` |
| **HDFS** | `hdfs://localhost:9000` | `hdfs://namenode:9000` |
| **Spark Master** | `spark://localhost:7077` | `spark://spark-master:7077` |
| **Elasticsearch** | `http://localhost:9200` (Basic Auth: `elastic:changeme`) | `http://elasticsearch:9200` (Basic Auth: `elastic:changeme`) |
| **PostgreSQL (Aiven Cloud)** | Đọc từ `.env` (`PG_URI`, có `?sslmode=require`) | Đọc biến môi trường `PG_JDBC_URL`, `PG_USER`, `PG_PASSWORD` đã gắn sẵn trong Spark & Jupyter |

> **Lưu ý khi dùng Spark đọc/ghi PostgreSQL (Aiven Cloud):**
> * Aiven bắt buộc kết nối SSL (`sslmode=require`, đã gắn sẵn trong `PG_JDBC_URL`).
> * Khi chạy `spark-submit`, truyền thêm driver JDBC của PostgreSQL:
>   ```powershell
>   docker exec -it aq-spark-master /opt/spark/bin/spark-submit `
>     --master spark://spark-master:7077 `
>     --packages org.postgresql:postgresql:42.7.4 `
>     /opt/spark-jobs/your_job.py
>   ```
> * **Bảo mật:** Không bao giờ commit file `.env` lên Git (đã được chặn trong `.gitignore`); gửi riêng mật khẩu Aiven cho thành viên qua nhóm chat nội bộ.

---

## 5. Một số lệnh thao tác nhanh

**Kiểm tra sức khoẻ (Liveness + Readiness) theo profile:**
```powershell
.\scripts\healthcheck.ps1                       # Kiểm tra theo COMPOSE_PROFILES trong .env
.\scripts\healthcheck.ps1 -Profile kafka        # Chỉ kiểm tra dịch vụ thuộc profile kafka
.\scripts\healthcheck.ps1 -Profile all -CheckDb # Kiểm tra thêm PostgreSQL (TLS + login + 4 bảng)
```

**Chạy Smoke Test hạ tầng từ đầu đến cuối (Unit test đơn vị + HDFS Parquet + Kafka produce/consume + ES `geo_point` + Ivy cache):**
```powershell
docker exec -it aq-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --total-executor-cores 2 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 `
  /opt/spark-jobs/smoke_test.py
```

**Lưu ý khi chạy song song Batch và Speed trên cùng Spark Worker (4 cores / 3 GiB):**
Luôn giới hạn `--total-executor-cores 2 --executor-memory 1g` cho mỗi job để Speed job không chiếm hết core của Batch job.
* Connector chuẩn cho Spark `3.5.3` (Scala `2.12`):
  `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4`
  *(Volume `spark_ivy_cache:/opt/spark-ivy` đã được `spark-ivy-init` cấp quyền UID `185` và cấu hình sẵn trong `config/spark-defaults.conf`, nên lần chạy thứ 2 trở đi sẽ dùng lại JAR từ cache mà không cần tải lại).*
Hoặc xem nhanh trạng thái `healthy / unhealthy` của các container:
```powershell
docker compose --profile all ps
```

**Kiểm tra Elasticsearch đã lên chưa:**
```powershell
curl.exe -u elastic:changeme http://localhost:9200
```

**Đẩy 1 file dữ liệu từ `./data` lên HDFS:**
```powershell
docker exec -it aq-namenode hdfs dfs -mkdir -p /data/raw
docker exec -it aq-namenode hdfs dfs -put /opt/data/sample.csv /data/raw/
```

**Chạy thử 1 Spark job đặt trong `./spark/jobs/test.py`:**
```powershell
docker exec -it aq-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  /opt/spark-jobs/test.py
```

---

## 6. Mẹo tối ưu cho máy 16 GB RAM (Windows WSL2)

1. Tạo/sửa file `C:\Users\<TenUser>\.wslconfig` để giới hạn RAM WSL2 (tránh treo Windows):
   ```ini
   [wsl2]
   memory=10GB
   processors=4
   swap=4GB
   ```
   Sau đó mở PowerShell chạy `wsl --shutdown` và mở lại Docker Desktop.
2. Khi làm demo full 4 biểu đồ Kibana, sửa trong `.env`: `ES_HEAP_SIZE=1g` rồi khởi động lại profile `serving` để Elasticsearch chạy mượt hơn.

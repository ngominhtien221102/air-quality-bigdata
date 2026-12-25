# Batch

- Production chỉ ghi qua `publish_production.py`: Parquet AQ và thời tiết, baseline, alias `aqi_batch_hourly`. Riêng `recent.py` chỉ thêm giờ còn thiếu vào alias đó, không sửa giờ đã có. Không ghi PostgreSQL hay Kafka, trừ catalog Iceberg do `iceberg_sync.py` tạo.
- Dùng catalog và normalizer trong ingestion. Giữ riêng ID từng nguồn và thời gian UTC.
- Chỉ một Batch writer. Production phải đọc cả hai nguồn, trừ tháng có dữ liệu live (OpenAQ đến trễ). Test trong sandbox HDFS riêng.
- Kiểm tra Spark còn trống trước khi dùng hai core. Không dừng ứng dụng của người khác.
- Đọc lại staging, kiểm tra schema, khóa và số dòng từng nguồn trước khi đổi partition. Không bỏ qua mất nguồn.
- Kiểm thử riêng Open-Meteo, OpenAQ rồi tích hợp. Lưu lệnh và kết quả thật. Không ghi bí mật vào log.

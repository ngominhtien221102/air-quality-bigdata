# Batch

- Production chỉ ghi qua `publish_production.py`: Parquet AQ và thời tiết, baseline, alias `aqi_batch_hourly`. Không ghi PostgreSQL hay Kafka.
- Dùng catalog và normalizer trong ingestion. Giữ riêng ID từng nguồn và thời gian UTC.
- Chỉ một Batch writer. Production phải đọc cả hai nguồn. Test trong sandbox HDFS riêng.
- Kiểm tra Spark còn trống trước khi dùng hai core. Không dừng ứng dụng của người khác.
- Đọc lại staging, kiểm tra schema, khóa và số dòng từng nguồn trước khi đổi partition. Không bỏ qua mất nguồn.
- Kiểm thử riêng Open-Meteo, OpenAQ rồi tích hợp. Lưu lệnh và kết quả thật. Không ghi bí mật vào log.

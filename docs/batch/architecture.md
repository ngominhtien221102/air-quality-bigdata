# Kiến trúc Batch AQ

[Job PySpark](../../spark/jobs/batch/job.py) xử lý một nước và một tháng UTC mỗi lần chạy. Dưới hdfs://namenode:9000/data, Spark đọc đệ quy raw/openmeteo_aq/*.jsonl và raw/openaq/**/*.csv.gz. Catalog cục bộ cung cấp metadata. Giữ riêng ID như VN-HN-001 và OAQ-7441. Không kết nối PostgreSQL.

1. Adapter đọc JSONL dạng wide hoặc CSV dạng long. Chuyển timestamp về UTC trước khi lọc partition. Tách bản ghi bị loại hoàn toàn (full) và bản ghi giữ được một số chất (partial). Ghi source, raw_record, reject_reason, rejected_at, run_id và status vào batch/rejects/<run_id> trước khi loại trùng. Một dòng có thể có nhiều lỗi ghép trong một reason.
2. Gom theo source, station_id, event_time. Với từng chất, giữ tập giá trị đã quy đổi riêng cho từng sensors_id. Trong một sensor, mỗi giá trị khác nhau có trọng số bằng nhau. Sau đó lấy trung bình các trung bình sensor. Ví dụ sensor A đo 10, 10, 30 cho kết quả 20. B và C cùng đo 10 vẫn có hai phiếu riêng. Kết quả là 40/3. Open-Meteo dùng một sensor logic cho mỗi trạm. ID sensor được giữ đến bước tổng hợp, không ghi vào hàng tổng hợp cấp trạm.
3. Ghi Parquet vào batch/stage/<run_id>. Đọc lại, kiểm tra tên và kiểu cột, khóa duy nhất, số dòng theo nguồn và các nguồn có trạm trong catalog. Chặn kết quả rỗng, mất nguồn và giảm số dòng ngoài dự kiến. Production bắt buộc xác nhận đầy đủ trước cả lần ghi đầu. Đọc từ parquet/aq để Spark suy ra country, year và month.
4. Đổi tên partition đích, ví dụ parquet/aq/country=VN/year=2024/month=01, sang batch/backup/<run_id> nếu đã tồn tại. Đổi tên staging sang đích. Chỉ tác động partition đã chọn. Lỗi trước khi đổi tên giữ nguyên dữ liệu cũ.

## Khôi phục

Chỉ một writer được phép chạy. Có khoảng trống giữa hai lần rename. Không có transaction bao trùm các bước hoặc nhiều partition. Nếu lần rename thứ hai lỗi và đích vắng, job thử chuyển backup về. Sau crash, tạm dừng ghi, đối chiếu log publish và run_id với HDFS. Nếu đích vắng và backup còn, dùng hdfs dfs -mv với URI đầy đủ để trả backup về đích. Nếu đích tồn tại, kiểm tra schema và số dòng từng nguồn trước. Khi cần rollback, chuyển đích mới sang đường dẫn cách ly chưa tồn tại rồi trả backup về. Không ghi đè backup. Lần đầu không có backup, cần xác minh đầu vào rồi chạy lại. Chỉ dọn staging, backup và sandbox sau khi kiểm tra xong.

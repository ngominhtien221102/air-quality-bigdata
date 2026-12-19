# Phase 4 – Thời tiết lịch sử

**COMPLETE IN SANDBOX**. [Bằng chứng thực thi](weather-evidence.md) gồm lệnh PowerShell, stdout, mã thoát, đường dẫn từng file, kiểm tra join và hồi quy Phase 1–3.

## Dữ liệu cho ML

Gốc Parquet đã kiểm tra là `hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/`. Đọc từ gốc để Spark suy ra country, year và month. Không tải lại dữ liệu. Năm file JSONL gốc do [fetch_station](../../ingestion/fetch_openmeteo_asean.py) tạo cho quý I/2024, cùng đợt với AQ. Mỗi file có 2.184 dòng. Đã so toàn bộ giá trị sau khi đọc lại Parquet với JSONL.

| Partition dưới gốc | Dòng | Byte Parquet sau replay | Giây ghi lần đầu |
|---|---:|---:|---:|
| country=VN/year=2024/month=01/ | 3.720 | 34.795 | 9,050 |
| country=VN/year=2024/month=02/ | 3.480 | 33.412 | 2,031 |
| country=VN/year=2024/month=03/ | 3.720 | 34.449 | 2,032 |
| Tổng | 10.920 | 102.656 | 13,131 |

Tổng thời gian đo bằng perf_counter bao quanh ba lần ETL, gồm đọc, ghi reject, staging, validation, đổi tên và giải phóng cache. Tháng 1 chạy lại trong 2,553 giây. Bài integration gồm upload vào HDFS, ETL, replay, join và fixture lỗi mất 41,21 giây sau khi tạo SparkSession. Mỗi tháng quét lại năm file, nên không cộng ba số scanned để tính số quan sát. Sáu file Parquet trên không bao gồm backup, staging hay _SUCCESS.

Dữ liệu thật có 10.920 dòng hợp lệ, 0 trùng, 0 nhóm xung đột, 0 dòng full hoặc partial, không có lý do reject. Số null đầu ra của temp_c, humidity_pct, wind_speed_ms, wind_dir_deg và precip_mm đều bằng 0. Dòng đầu của VN-HN-001 lúc 00:00 UTC ngày 01/01 có wind_speed_ms = 1,3611, giữ nguyên như JSONL.

## Schema và giả định

[Hợp đồng mục 2, 3.2 và 4](../SCHEMA_CONTRACT.md) quy định đơn vị, ví dụ Kafka và đường dẫn production `hdfs://namenode:9000/data/parquet/wx/` với country=XX/year=YYYY/month=MM. Job không có chế độ ghi production. [Uploader](../../ingestion/upload_to_hdfs.py) dùng raw/openmeteo_wx. Ví dụ Kafka dùng city làm key và không liệt kê station_id. Adapter lịch sử thực tế có station_id. Hợp đồng chưa chỉ định DDL, nullability hay khóa duy nhất Parquet WX. Sandbox chọn khóa (station_id, event_time) cho từng giờ UTC, không dùng city. [Notebook dự báo](../../notebooks/02_pm25_forecast.ipynb) đang ghép lag AQ theo trạm và thời gian, chưa thấy reader WX để xác nhận các giả định sau.

| Cột | Kiểu Spark | Quy tắc |
|---|---|---|
| station_id, city, country, source | string | Bắt buộc, giữ ID gốc, source=open_meteo |
| lat, lon | double | Bắt buộc khớp [catalog](../../ingestion/stations_catalog.py) cùng city và country |
| event_time | timestamp | Có múi giờ ở đầu vào, chuẩn hóa UTC, bắt buộc đúng đầu giờ, không làm tròn |
| temp_c | double | °C, bỏ giá trị dưới −273,15 do giới hạn độ không tuyệt đối. Không đặt ngưỡng khí hậu tùy ý |
| humidity_pct | double | Độ ẩm tương đối 0–100% theo hợp đồng |
| wind_speed_ms | double | Tốc độ không âm, m/s. Ingestion đã dùng kmh_to_ms khi cần |
| wind_dir_deg | double | Góc 0–360°, giữ nguyên cả hai đầu mút |
| precip_mm | double | Lượng mưa không âm, mm |
| year, month | int | Spark suy ra từ đường dẫn cùng country, tháng trên HDFS có hai chữ số |

Năm phép đo có thể null độc lập. [Parser](../../spark/jobs/batch/weather_core.py) không thay null bằng 0. Loại riêng chuỗi, boolean, NaN, vô cực và giá trị ngoài miền. Nếu cả năm thiếu hoặc sai, loại dòng. Không thêm pressure, region hay cột ngoài schema. Không tự suy đoán đơn vị khác.

## Chất lượng và xung đột

Ghi Parquet riêng dưới batch/wx/rejects/<run_id> của sandbox với status, raw_record, reject_reason, run_id, rejected_at. JSON lỗi, key JSON trùng, nguồn, trạm, metadata hoặc thời gian sai bị loại toàn bộ. Trường lạ hoặc phép đo lỗi trên dòng còn dùng được tạo partial và lưu nguyên dòng. Nhiều lý do có thể ghép chung. outside là dòng có trạm và giờ thuộc partition khác. Lỗi không xác định được trạm hoặc thời gian có thể lặp lại khi quét nhiều tháng.

Tại mỗi khóa, loại bản sao có cùng năm giá trị sau chuẩn hóa, kể cả null cùng vị trí. Với các vector khác nhau, chỉ bổ sung giá trị khi từng cột có tối đa một giá trị hợp lệ phân biệt. Không lấy trung bình, chọn dòng đầu/cuối hay suy đoán phiên bản mới hơn. Nếu bất kỳ cột nào mâu thuẫn, lưu toàn bộ nhóm vào nhánh conflict và chặn cả tháng kể cả khi cho phép giảm độ phủ. Dòng partial cũng có thể thuộc nhóm conflict. Cần kiểm tra lại file gốc và phiên bản trước khi chạy lại.

Fixture hai file chồng thời gian có 701 dòng. Một bản sao, hai vector bổ sung, một invalid_json, một unknown_station, một unsupported:pressure và một invalid_range:humidity_pct cho 696 hàng sau gộp. Thử riêng một nhóm hai dòng lệch temp_c đã bị chặn.

## Thay partition

[Job](../../spark/jobs/batch/weather_job.py) chỉ nhận tên sandbox an toàn, danh sách trạm do người vận hành khai báo, nước và tháng UTC. Ghi batch/wx/stage/<run_id>, đọc lại để so tên và kiểu cột, số dòng, khóa duy nhất, thời điểm đầu giờ, tháng và trạm thuộc quốc gia theo catalog. Số hàng kỳ vọng bằng số dòng hợp lệ kể cả partial trừ bản sao và dòng bổ sung. Danh sách trạm phải khớp chính xác. Mặc định mỗi trạm cần đủ 24 × số ngày trong tháng. Với khóa duy nhất đúng giờ, điều này kiểm tra đủ lưới giờ. So sánh với bản cũ theo khóa để chặn cả trường hợp mất giá trị ở một cột dù tổng số dòng giữ nguyên.

Chỉ dùng -AllowShrink sau khi xác nhận nguyên nhân giảm, trạm, tháng và phạm vi đã duyệt. Cờ này chỉ có hiệu lực khi đã có partition cũ. Không chấp nhận partition rỗng. Không có chính sách xóa. Lưới giờ không chứng minh danh sách trạm đầy đủ, chất lượng từng giá trị hoặc nguồn đã hết sửa đổi. Kỳ thiếu tự nhiên sẽ bị chặn ở lần ghi đầu. Phase 5 cần thống nhất manifest và quy tắc cho các kỳ này.

Chỉ một writer. Dùng lại rename của Phase 1, lưu bản cũ vào batch/wx/backup/<run_id> rồi đổi staging thành đích. Giữa hai rename có khoảng trống. Không có transaction nhiều partition. Nếu rename thứ hai lỗi và đích trống, thử khôi phục backup. Khi crash, ngừng ghi, đối chiếu run_id và danh sách file, chuyển backup về đúng đích bằng hdfs dfs -mv nếu đích chưa có. Khi cần rollback bản đã ghi, chuyển đích mới sang vùng cách ly trước. Không dọn backup hoặc reject trước khi kiểm tra. Bài thử đã chặn tháng thiếu giờ, rỗng và mất riêng một phép đo, xác minh rollback bằng lỗi tiêm tại rename, rồi cho phép giảm từ 696 xuống 695 chỉ trong sandbox tổng hợp. Replay tháng 1 thật giữ nguyên tên, kích thước và thời gian sửa file tháng 2–3.

## Join AQ và WX

[Kiểm thử](../../tests/batch/weather_spark.py) kiểm tra kiểu timestamp và khóa không null, không trùng ở hai phía trước khi full outer join. Chỉ nối đúng station_id và event_time, không làm tròn giờ. Mỗi ô bên dưới là số khớp / số dòng AQ và tỷ lệ. Số dòng WX bằng AQ ở từng ô, không có dòng dư bên nào.

| Trạm | 01/2024 | 02/2024 | 03/2024 |
|---|---:|---:|---:|
| VN-HN-001 | 744/744 (100%) | 696/696 (100%) | 744/744 (100%) |
| VN-DN-001 | 744/744 (100%) | 696/696 (100%) | 744/744 (100%) |
| VN-HCM-001 | 744/744 (100%) | 696/696 (100%) | 744/744 (100%) |
| VN-HP-001 | 744/744 (100%) | 696/696 (100%) | 744/744 (100%) |
| VN-CT-001 | 744/744 (100%) | 696/696 (100%) | 744/744 (100%) |

Kết quả join có 10.920 hàng cho 10.920 AQ và 10.920 WX. Kiểm tra bổ sung bằng left join 803 dòng AQ hỗn hợp giữ đúng 803 dòng. Khớp 744/744 open_meteo và 0/59 openaq. OAQ-7441 là ID trạm đo độc lập, không đồng nhất với điểm mô hình VN-HN-001 dù cùng Hà Nội.

**Cần thống nhất với ML.** Xác nhận khóa, kiểu wind_dir_deg, xử lý null, độ trễ và khả năng dùng thời tiết lịch sử tại thời điểm dự báo để tránh rò rỉ thông tin tương lai. Nếu cần bổ sung WX cho OpenAQ, đề xuất hợp đồng ánh xạ có phiên bản, ngưỡng khoảng cách và sai lệch thời gian, thời hạn hiệu lực và cách xử lý nhiều ứng viên. Chưa thực hiện ghép theo thành phố, tọa độ hoặc thời điểm gần nhất. Không huấn luyện mô hình.

## Chạy lại từ PowerShell

Từ gốc repo với Python 3.10, cụm Spark 3.5.3 sẵn có, HDFS, hai core trống. Wrapper kiểm tra cổng 8080, giới hạn hai core, executor 1 GiB và hai shuffle partition. Dùng -Docker với đường dẫn CLI nếu ngoài PATH. Test cần hai gốc AQ trong weather_spark.py còn tồn tại. Cache gốc là năm file VN_VN-…_2024-01-01_2024-03-31.jsonl trong thư mục wx. Nếu cần tạo lại cache trên máy khác, chạy tests/batch/quarter_download.py với PYTHONPATH=. và thư mục đích mới để lấy đúng quý này. Lần kiểm chứng đã dùng file sẵn có.

~~~powershell
$wx = Join-Path $env:TEMP 'aq-quarter-2c81\wx'
python -m unittest discover -s tests/batch -p 'test_*.py' -v
powershell -ExecutionPolicy Bypass -File tests/batch/weather.ps1 -WeatherDir $wx
$root = 'hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx'
docker exec aq-namenode hdfs dfs -ls -R $root
~~~

Mỗi lần test tạo UUID riêng. Đổi $root sang đường dẫn REAL của lần chạy mới. Chạy một tháng từ sandbox khác đã có raw/openmeteo_wx bằng -Sandbox, -Country, -Period và -Stations như [lệnh CLI đã kiểm chứng](weather-evidence.md). Tránh dùng uploader mặc định trong sandbox. Chi phí quét lại raw và gom Python RDD theo khóa chỉ được đo trên mẫu nhỏ. Chưa benchmark toàn lịch sử hay ghi production.

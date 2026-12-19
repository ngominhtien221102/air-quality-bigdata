# Phase 3 – AQ theo giờ và Elasticsearch

**COMPLETE IN SANDBOX**. [Lệnh và stdout](hourly-evidence.md) ghi lại hai bộ Parquet cũ, không tải lại dữ liệu. Chỉ giữ một index demo quý I/2024, tên chính xác là `aqi_batch_sandbox_10ce9f7d-3728-4b02-984c-0ec207a2b962`. Không dùng wildcard trong Kibana vì sẽ trộn các lần thử.

## Kết quả

| Bộ dữ liệu | Quan sát | Giờ hợp lệ | Dòng bỏ | Nhóm bỏ | Document | Tổng hợp (s) | Ghi ES (s) | Tổng (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Hai nguồn, tháng 1 | 803 | 803 | 0 | 0 | 803 | 1,607 | 0,308 | 1,915 |
| Năm trạm, quý I | 10.920 | 10.920 | 0 | 0 | 10.920 | 1,225 | 0,704 | 1,929 |

Thời gian lấy từ lượt ghi đầu trong lần kiểm thử cuối. Tổng hợp gồm đọc, kiểm tra và đếm theo trạm. Ghi gồm đọc iterator Spark đã cache, tạo JSON, gửi Bulk và refresh. Tổng trên mỗi dòng không gồm tạo index, đối chiếu và replay. Lượt replay mất 1,255 và 1,867 giây. Tính cả đối chiếu độc lập, replay và dọn index, hai bộ mất lần lượt 5,548 và 5,183 giây. Toàn bài integration từ lúc vào script Python đến sau spark.stop mất 21,338 giây. Job riêng trên 803 dòng khi Spark chưa warm up mất 9,430 giây tính từ lúc đọc Parquet đến refresh. Không ngoại suy ra toàn bộ lịch sử.

| Dữ liệu | Nguồn | Station ID | Document |
|---|---|---|---:|
| Tháng 1 | open_meteo | VN-HN-001 | 744 |
| Tháng 1 | openaq | OAQ-7441 | 59 |
| Quý I | open_meteo | VN-HN-001 | 2.184 |
| Quý I | open_meteo | VN-DN-001 | 2.184 |
| Quý I | open_meteo | VN-HCM-001 | 2.184 |
| Quý I | open_meteo | VN-HP-001 | 2.184 |
| Quý I | open_meteo | VN-CT-001 | 2.184 |

Hai bộ có giờ Hà Nội trùng nhau nên dùng hai index riêng. Số lượng theo nguồn lấy từ Spark và đối chiếu qua ID đã đọc lại. 59 document OpenAQ có pm10 null. Mỗi bộ đều khớp toàn bộ ID và nội dung giữa hai lượt. Đã so 744 và 2.184 bucket date_histogram với Spark, kiểm tra geo_distance 10 m, đối chiếu mọi hàng với phép nhóm độc lập từ Parquet và kiểm tra AQI mẫu theo breakpoint. Test so UUID, số document, bộ đếm ghi/xóa, max_seq_no của primary shard trên các index mở trước và sau cùng định nghĩa template. Đây là đối chiếu tại hai thời điểm, không phải audit mọi thao tác của cluster.

## Cách tính và hợp đồng

1. [Spark](../../spark/jobs/batch/hourly.py) đọc Parquet chuẩn đã loại trùng. Nhóm theo source, station_id và đầu giờ UTC. Loại dữ liệu mô phỏng nếu có cờ. PM2.5 hợp lệ trong [0,1000], PM10 hữu hạn không âm theo Phase 1. Cả hai dùng µg/m³. Tính hai trung bình số học riêng, sắp xếp các giá trị của từng nhóm trước khi cộng để thứ tự shuffle không thay đổi kết quả. PM10 từ dòng thiếu PM2.5 vẫn có thể đóng góp. Khi thiếu PM10 giữ null. Không sinh giờ vắng mặt. Nếu cả nhóm không có PM2.5 hợp lệ thì bỏ nhóm. skipped_observations đếm các dòng không đóng góp chất nào vào đầu ra, kể cả dòng của nhóm bị bỏ. Hai bộ đếm missing_or_invalid theo chất có thể chồng lấp.
2. Chặn trạm thiếu metadata, tọa độ ngoài phạm vi và xung đột country, city, region, lat, lon trong nhóm. Chặn station_id xuất hiện ở hai nguồn trong cùng lần chạy. Không gộp trạm theo thành phố. [Serializer](../../spark/jobs/batch/hourly_document.py) gọi [normalizer](../../ingestion/normalizer.py) trên PM2.5 trung bình. Đây là **ước tính theo giờ**, không phải AQI 24 giờ chính thức hoặc NowCast. Không lấy trung bình AQI đầu vào.
3. [Contract mục 6](../SCHEMA_CONTRACT.md) mô tả khóa batch (station_id, hour_ts), chỉ ghi chuỗi ID cụ thể cho realtime. Quy ước sandbox là `{station_id}_{hour_ts}`, ví dụ `VN-HN-001_2024-01-01T00:00:00Z`. Giữ nguyên chữ hoa và ID nguồn. Cần nhóm xác nhận định dạng ID batch trước production, kể cả quy tắc khi hai nguồn có cùng ID. [Template](../../scripts/es_init.py) không quy định nullability. Job yêu cầu đủ trường, chỉ pm10 được null. station_id, country, city, region là keyword, hour_ts là date ISO UTC, pm25 và pm10 là double, aqi là integer, location là geo_point dạng object lat/lon. Không có trường ngoài chín trường trên.
4. Các mở rộng cần duyệt riêng gồm source, sample_count, pm25_count, pm10_count, hour_of_day và day_of_week. Cần thống nhất với Serving về múi giờ heatmap và ảnh hưởng của giờ chuyển giữa Batch và Speed. Không tạo dashboard dùng chung.

## Ghi và khôi phục

[Runner](../../spark/jobs/batch/hourly_job.py) chỉ đọc đường dẫn sandbox HDFS. [Client](../../spark/jobs/batch/hourly_es.py) tạo UUID mới, không nhận tên index từ người dùng. Kiểm tra template và mapping thật. Không chạy es_init.py. Sink chung lấy ID từ một trường của document, có thể trả thành công khi thiếu item và không đối chiếu toàn bộ ID. Client Batch dùng lại tập mã retry của [es_sink.py](../../spark/jobs/es_sink.py), gửi tối đa 500 document mỗi request từ driver, kiểm tra số item, action, ID, index, status và lỗi. Retry tối đa bốn lần sau lần gửi đầu với backoff 0,5/1/2/4 giây. Chỉ gửi lại item lỗi tạm thời khi có phản hồi từng item. Nếu mất kết nối có thể gửi lại cả lô đang chờ.

Một phần lô có thể đã ghi khi job báo lỗi. Sửa dữ liệu rồi replay cùng khóa trong index còn thuộc phiên chạy, hoặc chạy lại CLI để tạo index mới nếu phiên đã dừng. Test lỗi mapping thực tế xác minh còn một document thành công rồi replay đủ ba document. Không bảo đảm transaction hoặc exactly-once. Nếu dữ liệu sửa làm mất khóa, replay vào index cũ không tự xóa document cũ. Dùng index sandbox mới cho bản sửa, kiểm tra và chỉ dọn index do phiên thử sở hữu. Không reconcile hoặc xóa index chung. Bản demo được giữ có chủ đích, chỉ dọn sau khi đối chiếu quyền sở hữu và kết thúc demo.

Giới hạn hiện tại gồm collect_list theo từng nhóm giờ, gửi tuần tự qua driver và thu toàn bộ kết quả ở test nhỏ. Chưa benchmark lịch sử đầy đủ. Các việc PostgreSQL, TLS và tích hợp Speed chuyển sang [Phase 5](baseline.md).

## Demo PowerShell từ gốc repo

Dùng Python 3.10, Docker Desktop, cụm có sẵn Spark 3.5.3, HDFS, Elasticsearch và Kibana. Container Spark phải có ELASTIC_PASSWORD qua môi trường. Không đưa mật khẩu vào lệnh. Cấu hình thử nghiệm là i7-11800H, 16 CPU logic, RAM máy khoảng 31,6 GiB, Docker 16 CPU và 15,44 GiB, ES heap 512 MiB. Một worker 2 core, 2.048 MiB, executor giới hạn 2 core và 1 GiB, shuffle 2 partition. Wrapper kiểm tra health, heap, template và Spark trước khi chạy, thoát nếu cụm bận. Không dừng ứng dụng khác.

~~~powershell
$d = (Get-Command docker -CommandType Application).Source
$root = "hdfs://namenode:9000/data/batch-tests"
$quarter = "$root/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/aq"
$mixed = "$root/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq"
& $d exec aq-namenode hdfs dfs -count $quarter $mixed
python -m unittest discover -s tests/batch -p 'test_*.py' -v
powershell -ExecutionPolicy Bypass -File tests/batch/hourly.ps1 -Docker $d
~~~

Nếu docker chưa ở PATH, xem lệnh tìm CLI trong [bằng chứng](hourly-evidence.md). Wrapper mặc định chạy fixture rồi hai bộ thật, đọc lại Parquet và ghi hai lần vào cùng index của từng bộ, đối chiếu toàn bộ rồi dọn index vừa tạo. Dùng -InputPath $quarter để chạy job riêng một lần. Chỉ thêm -KeepDemo khi cần giữ một bản demo mới. Nếu chạy lại với -KeepDemo, thay biến index bằng tên được in trong log. Để truy vấn bản demo đã giữ sẵn, không cần chạy lại Spark.

~~~powershell
$index="aqi_batch_sandbox_10ce9f7d-3728-4b02-984c-0ec207a2b962"
& $d exec -e PYTHONPATH=/opt/spark-jobs:/opt/spark-jobs/batch aq-spark-master python3 /opt/tests/batch/hourly_query.py $index
~~~

Trong Kibana tại http://127.0.0.1:5601, đăng nhập bằng tài khoản được cấp. Mở Dev Tools → Console và chạy lệnh chỉ đọc dưới đây. Trong Discover có thể dùng data view tạm theo đúng tên index, chọn hour_ts và đặt khoảng tuyệt đối từ 01/01/2024 đến 01/04/2024 UTC. Nếu Kibana hiển thị giờ Việt Nam thì cộng 7 giờ. Không lưu thay đổi dashboard hay data view chung.

~~~json
GET aqi_batch_sandbox_10ce9f7d-3728-4b02-984c-0ec207a2b962/_search
{
  "size": 3,
  "query": {"term": {"station_id": "VN-HN-001"}},
  "sort": [{"hour_ts": "asc"}],
  "_source": ["station_id", "hour_ts", "pm25", "pm10", "aqi", "location"],
  "aggs": {
    "hours": {
      "date_histogram": {"field": "hour_ts", "fixed_interval": "1h", "time_zone": "UTC"},
      "aggs": {"mean_pm25": {"avg": {"field": "pm25"}}}
    }
  }
}
~~~

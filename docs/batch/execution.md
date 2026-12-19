# Chạy Batch trên PowerShell

## Phase 4 – Thời tiết lịch sử

Xem [schema, kiểm tra độ phủ và lệnh chạy sandbox](weather.md) và [stdout cùng mã thoát](weather-evidence.md). Không dùng uploader mặc định cho bài thử vì uploader ghi vào raw dùng chung.

## Phase 3 – AQ theo giờ

Xem [quy trình Spark, Elasticsearch và Kibana](hourly.md) và [lệnh cùng kết quả kiểm thử](hourly-evidence.md). Chỉ dùng index sandbox mới cho từng lần chạy.

## Phase 2 – Bàn giao baseline

Chạy từ gốc repo. [Baseline](baseline.md) nhóm theo station_id và hour_of_day UTC, dùng độ lệch chuẩn mẫu (n−1, một mẫu lưu 0) và Spark percentile_approx cho p95, không nội suy tuyến tính. Open-Meteo là dữ liệu mô hình, OpenAQ là dữ liệu đo. Không gộp ID theo thành phố. Replay cùng kỳ tính baseline chỉ kiểm tra trong mẫu. Cần dữ liệu tương lai tách riêng để đánh giá phát hiện bất thường.

### Đề xuất phạm vi trong sandbox

Dùng snapshot đã kiểm tra. Ngày bắt đầu lấy cả ngày, ngày kết thúc loại trừ. Các mốc do người vận hành cung cấp vì hàng tổng hợp không chứa ngày gốc. Đối chiếu lại nhật ký chạy, manifest nguồn, quốc gia, trạm và dữ liệu từng ngày. Lệnh kiểm tra schema, khóa, thống kê và timestamp, sau đó tạo mảng 24 số mẫu mỗi trạm. File có status PROPOSED, không thể dùng trực tiếp để phê duyệt. Chủ dữ liệu phải duyệt độc lập và lưu riêng JSON gồm start, end và counts. Không tự động trích scope từ đề xuất để cấp phép.

~~~powershell
$state=Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$jobs="/opt/spark-jobs/batch"
$id="scope-$([guid]::NewGuid()).json"
$snapshot="hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/quarter"
docker exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --py-files "$jobs/baseline.py,$jobs/baseline_scope.py" "$jobs/publish_baseline.py" propose-scope --snapshot $snapshot --start 2024-01-01 --end 2024-04-01 --output "/tmp/$id"
if ($LASTEXITCODE) { throw "Spark failed" }
docker cp "aq-spark-master:/tmp/$id" "$env:TEMP\$id"
~~~

### Kiểm tra và nạp PostgreSQL

Đặt $candidate và $previous là đường dẫn hai thư mục export. $approval và $priorApproval là hai file đã duyệt tương ứng. Giữ export của lần ghi thành công trước, kể cả khi HDFS đã đổi phiên bản. Chạy offline trước.

~~~powershell
$loader="spark/jobs/batch/load_baseline.py"
python $loader $candidate --approved-scope $approval --previous $previous --previous-approved-scope $priorApproval
~~~

Chỉ chạy lệnh sau khi có phép kết nối riêng. Nó chỉ đọc, không cấp quyền ghi. Cần Docker, image postgres:16-alpine, PG_URI do hệ thống quản lý bí mật cung cấp và PGSSLROOTCERT trỏ đến CA đã được duyệt. Không đưa URL hay mật khẩu vào lệnh.

~~~powershell
python $loader $candidate --approved-scope $approval --preflight
~~~

Nếu kết quả không tương thích, thiếu khóa, giảm số mẫu hoặc không xác định được lịch sử, dừng và đối soát theo [quy trình baseline](baseline.md). Chỉ bỏ hai đối số previous khi SQL thực sự rỗng. Ghi cần phê duyệt production riêng, chỉ dùng export production với --confirm-production thay vì --preflight. Giữ cả hai đối số previous cho bảng đã có dữ liệu. Không cần migration. Phải xác nhận TLS, quyền TEMP, SELECT, INSERT, UPDATE và khóa bảng, lịch sử đầy đủ, cơ chế làm mới Speed và kế hoạch phục hồi trước khi tích hợp. HDFS và PostgreSQL không có transaction chung.

## Phase 1

Từ thư mục gốc, dùng Python 3.10 và cụm Docker Spark 3.5.3 có sẵn. Không cần cài PySpark trên Windows. Docker CLI lấy từ PATH hoặc truyền đường dẫn qua -Docker. [Script](../../spark/jobs/batch/test.ps1) kiểm tra Spark Master tại cổng 8080 trước khi dùng hai core. Nếu bận, đợi hoặc liên hệ người đang chạy.

## Kiểm thử

```powershell
python -m unittest discover -s tests/batch -p test_transform.py -v
$env:PYTHONPATH="."
$sampleDir=Join-Path $env:TEMP "aq-real-$([guid]::NewGuid())"
python tests/batch/download.py $sampleDir
if ($LASTEXITCODE) { throw "download" }
powershell -ExecutionPolicy Bypass -File spark/jobs/batch/test.ps1 -Sample "$sampleDir\sample.zip"
```

Bỏ bước tải và tham số -Sample để chỉ chạy integration với fixture tổng hợp. [Download](../../tests/batch/download.py) gọi fetch_station vì CLI chỉ lọc theo vùng, không chọn được một trạm. Hàm tải thêm thời tiết nhưng chỉ đóng gói AQ. OpenAQ dùng list_keys và download_one để giới hạn đúng trạm 7441. Không bật record-state. [Integration](../../tests/batch/integration.py) ghi mẫu vào các sandbox UUID riêng dưới hdfs://namenode:9000/data/batch-tests, chạy Open-Meteo, OpenAQ rồi cả hai. Các bài kiểm tra lỗi dùng dữ liệu tổng hợp riêng.

## Chạy job thủ công trong sandbox đã có raw

Thay dev01 bằng tên sandbox đã chuẩn bị. Dùng --source openaq hoặc --source open_meteo cho một nguồn. Mặc định đọc cả hai. Chỉ đóng gói bốn file Python cần thiết.

```powershell
$docker = (Get-Command docker -CommandType Application).Source
$state = Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$id = [guid]::NewGuid()
$zip = Join-Path $env:TEMP "batch-$id.zip"
python -c "import zipfile,sys; z=zipfile.ZipFile(sys.argv[1],'w'); [z.write('ingestion/'+n) for n in ('__init__.py','normalizer.py','stations_catalog.py')]; z.write('spark/jobs/batch/job.py','job.py'); z.close()" $zip
if ($LASTEXITCODE) { throw "zip" }
& $docker cp $zip "aq-spark-master:/tmp/$id.zip"
if ($LASTEXITCODE) { throw "copy" }
& $docker exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --py-files "/tmp/$id.zip" /opt/spark-jobs/batch/job.py VN 2024-01 --sandbox dev01
```

Production dùng đường dẫn trong [kiến trúc](architecture.md). Chỉ bỏ --sandbox và thêm --confirm-complete sau khi đối chiếu [điều kiện đầy đủ](assumptions.md). Bộ mẫu tháng 1 không đáp ứng điều kiện này. Xem [kết quả đo](evidence.md).

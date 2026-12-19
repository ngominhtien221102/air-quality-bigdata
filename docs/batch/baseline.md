# Phase 2 – Station baseline

[Job](../../spark/jobs/batch/baseline.py) đọc gốc Parquet AQ chuẩn, giữ nguyên station_id và chỉ nhận open_meteo, openaq. Nếu một ID xuất hiện ở cả hai nguồn trong tập hợp lệ, job dừng để tránh gộp nhầm. Khi có is_simulated chỉ giữ false. Khi không có cột này, dựa vào Phase 1 đã loại dữ liệu giả lập. Giả định mỗi quan sát đã được loại trùng ở Phase 1.

Khoảng ngày UTC gồm ngày bắt đầu và loại ngày kết thúc. Có thể bỏ hai mốc hoặc --countries để dùng toàn bộ lịch sử hoặc mọi nước. Chỉ nhận PM2.5 hữu hạn trong [0, 1000] µg/m³. Spark tính avg, stddev_samp (mẫu số n−1), percentile_approx tại 0,95 với accuracy 10000 (sai số hạng tương đối khoảng 1/10000, không nội suy tuyến tính), count và current_timestamp. Với một mẫu, lưu std_pm25 = 0 để đáp ứng NOT NULL. Không tạo giờ thiếu. Khóa station_id và hour_of_day UTC. Không bỏ nhóm ít mẫu.

Ghi snapshot HDFS không chia partition. Dùng đường dẫn mới cho mỗi kỳ. Job kiểm tra schema, khóa duy nhất và tổng sample_count sau khi đọc lại. Nếu đích đã có dữ liệu, job chỉ chấp nhận kết quả giống nhau ngoài updated_at và giữ timestamp cũ. Khác biệt làm job dừng. Không dùng chung đích giữa các writer. Chỉ dùng snapshot sau khi validation thành công. Snapshot lỗi phải được cách ly thủ công. Chưa thay đổi đường dẫn dùng chung hdfs://namenode:9000/data/parquet/baseline/.

## Chạy PowerShell tại gốc repo

Dùng Docker Desktop, Spark 3.5.3 và PostgreSQL 16 Alpine. Hai script nhận -Docker nếu CLI ngoài PATH. Các lệnh sau đã chạy, gồm cả bước lấy image. Docker helper được thêm vào PATH của tiến trình. Job test dùng [fixture và master 803 dòng](../../tests/batch/baseline_spark.py). CSV chỉ chứa kết quả đọc lại từ Parquet thật. Container PostgreSQL tạm thời dùng --network none, không mở port, tự xóa khi dừng.

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; & $d pull postgres:16-alpine
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/baseline.ps1 -Docker $d > "$env:TEMP\bs.log" 2> "$env:TEMP\bs.err"
$code=$LASTEXITCODE; Get-Content "$env:TEMP\bs.log"; if ($code) {Get-Content "$env:TEMP\bs.err" -Tail 18}; if ($code) { throw "Spark failed" }
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/baseline_pg.ps1 -Docker $d -Csv "$env:TEMP\$(Get-Content "$env:TEMP\bs.log" -Tail 1)"
~~~

Ví dụ chạy riêng job với đường dẫn đầu ra mới trong sandbox, sau khi khởi tạo $d như trên.

~~~powershell
$state = Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$base = "hdfs://namenode:9000/data/batch-tests"
& $d exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 /opt/spark-jobs/batch/baseline.py --input-path "$base/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq" --output-path "$base/$([guid]::NewGuid())/baseline" --countries VN --start 2024-01-01 --end 2024-02-01
~~~

## Kiểm chứng quý I/2024

[Bằng chứng, PowerShell và stdout](quarter-evidence.md) ghi lại 10.920 quan sát Open-Meteo, 120 khóa, ETL 12,736 giây, tính và kiểm tra baseline 2,122 giây. Không có reject, trùng hay xung đột. Đủ 91 mẫu mỗi giờ cho cả năm trạm. Dữ liệu thử này chưa bao gồm toàn bộ trạm, nguồn và quốc gia của production.

| Trạm | Đầu vào | Nhóm UTC | Min–max n | Min–max std (µg/m³) | Giờ đủ điều kiện |
|---|---:|---:|---:|---:|---:|
| VN-HN-001 | 2184 | 24 | 91–91 | 15,511–22,884 | 24 |
| VN-DN-001 | 2184 | 24 | 91–91 | 5,415–8,347 | 24 |
| VN-HCM-001 | 2184 | 24 | 91–91 | 5,571–11,761 | 24 |
| VN-HP-001 | 2184 | 24 | 91–91 | 10,249–12,373 | 24 |
| VN-CT-001 | 2184 | 24 | 91–91 | 3,383–10,435 | 24 |

## Phạm vi phải phê duyệt trước khi công bố

Người vận hành lập JSON độc lập gồm start, end theo YYYY-MM-DD (UTC, loại end) và counts. Mỗi khóa trong counts là station_id, giá trị là mảng 24 số nguyên theo giờ 0…23. Số 0 biểu thị giờ không có quan sát hợp lệ, không tạo hàng giả. Đối chiếu catalog từng nguồn, ngày, file, partition, reject và số phép đo hợp lệ trước khi duyệt. Không lấy chính file xuất làm bằng chứng đủ lịch sử. Không sử dụng approved.json của sandbox cho production. Khi thiếu manifest nguồn đáng tin cậy, cần người phụ trách xác nhận đủ phạm vi. Số lượng khớp không phát hiện được mọi thay thế quan sát có cùng số dòng.

[Publisher](../../spark/jobs/batch/publish_baseline.py) luôn đọc toàn bộ gốc AQ theo khoảng ngày đã duyệt, không nhận bộ lọc trạm hay quốc gia. [Kiểm tra](../../spark/jobs/batch/baseline_scope.py) yêu cầu đúng từng khóa và sample_count, schema, giá trị hợp lệ và một timestamp. Chặn thu hẹp khoảng ngày, mất khóa và giảm số mẫu theo khóa so với bản hiện tại. Baseline cũ không có manifest phải được đối soát trước khi chuyển đổi. Không tự động dùng cửa sổ trượt.

## Công bố HDFS

Chỉ một writer. Trong production đích là hdfs://namenode:9000/data/parquet/baseline/. Thư mục batch/baseline bên dưới hdfs://namenode:9000/data/ chứa snapshots, stage và backup riêng theo UUID. Mỗi snapshot được ghi một lần, không có cơ chế WORM. Job đọc lại staging, kiểm tra nội dung với SHA-256 rồi chuyển đích cũ sang backup và đổi tên staging thành đích. File ẩn _manifest.json đi cùng Parquet. Chỉ dùng snapshot đã xác minh. Có khoảng trống giữa hai lần đổi tên. Nếu rename thứ hai lỗi và đích vắng, job thử phục hồi backup. Khi crash, ngừng ghi, kiểm tra UUID, manifest và hai đường dẫn. Khôi phục backup bằng hdfs dfs -mv nếu đích vắng. Nếu đích sai còn tồn tại, chuyển sang nơi cách ly trước. Giữ snapshot lỗi để điều tra.

Ví dụ PowerShell chỉ cho sandbox sau khi chạy test. Đặt $d là Docker CLI và $sandbox là UUID nhận từ quarter.log. Script test đã tạo approved.json trong thư mục $export trên máy. Production yêu cầu bỏ --sandbox, dùng file phạm vi đầy đủ đã duyệt riêng và xác nhận --confirm-complete. Chưa chạy production.

~~~powershell
$jobs="/opt/spark-jobs/batch"
$scope="/tmp/scope-$([guid]::NewGuid()).json"
& $d cp "$export\approved.json" "aq-spark-master:$scope"
if ($LASTEXITCODE) { throw "copy failed" }
function Invoke-BaselineJob {
    $state=Invoke-RestMethod http://127.0.0.1:8080/json/
    if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
    & $d exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --py-files "$jobs/baseline.py,$jobs/baseline_scope.py" "$jobs/publish_baseline.py" --sandbox $sandbox @args
    if ($LASTEXITCODE) { throw "Spark failed" }
}
Invoke-BaselineJob publish --approved-scope $scope --confirm-complete
$id="baseline-$([guid]::NewGuid())"
Invoke-BaselineJob export "/tmp/$id"
& $d cp "aq-spark-master:/tmp/$id" "$env:TEMP\$id"
if ($LASTEXITCODE) { throw "export failed" }
python spark/jobs/batch/load_baseline.py "$env:TEMP\$id" --approved-scope "$export\approved.json"
~~~

## Đồng bộ PostgreSQL

[Lệnh tải](../../spark/jobs/batch/load_baseline.py) mặc định chỉ kiểm tra offline. Mỗi export gồm baseline.csv và manifest.json. updated_at được xuất UTC theo yyyy-MM-dd HH:mm:ss.SSSSSS, luôn có sáu chữ số kể cả số 0 cuối. Hỗ trợ Python 3.10 và kiểm tra digest cũ trước khi chuẩn hóa CSV. SHA-256 kiểm tra toàn vẹn, không chứng minh nguồn gốc. Bảo vệ quyền ghi export, manifest và hồ sơ duyệt độc lập.

Dùng Docker postgres:16-alpine với psql bên trong, không cài psql trên Windows. Job nhận PG_URI qua môi trường theo seed_stations_pg.py hoặc PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD. Không tự đọc .env. Ví dụ chung của repo dùng sslmode=require, chưa xác nhận cấu hình CA cho Batch. Loader vẫn bắt buộc verify-full, kiểm tra tên máy chủ và chuỗi chứng chỉ với file CA được nhóm duyệt qua PGSSLROOTCERT. Nếu URI có tùy chọn chưa hỗ trợ hoặc không có CA, dừng để xác minh với nhóm. Không chuyển mật khẩu qua tham số. Chỉ dùng Docker host đáng tin cậy vì quản trị viên Docker có thể xem biến môi trường container. Chưa kết nối Railway.

[Preflight](../../spark/jobs/batch/baseline_preflight.sql) dùng REPEATABLE READ READ ONLY rồi ROLLBACK, báo cột và kiểu, khóa chính, số hàng, khoảng updated_at, khóa thiếu và khóa có số mẫu giảm. Nếu schema không phù hợp thì không suy diễn danh sách xung đột. Báo cáo không xác nhận thời kỳ lịch sử, quyền ghi hay mọi ràng buộc của bảng. Kiểm tra lại dưới khóa khi ghi.

[SQL](../../spark/jobs/batch/baseline_upsert.sql) chỉ tạo bảng TEMP theo phiên, không tạo bảng hoặc index lâu dài. Trong một transaction, khóa station_baseline bằng SHARE ROW EXCLUSIVE, so sánh toàn bộ khóa, giá trị và timestamp với export trước đã duyệt rồi mới UPSERT. Bảng rỗng có thể khởi tạo sau khi duyệt phạm vi. Bảng có dữ liệu bắt buộc cung cấp --previous và --previous-approved-scope. Lần nạp mới phải bao trùm khoảng UTC trước, giữ đủ khóa và không giảm sample_count từng khóa. Chặn cả trường hợp số mẫu bằng nhau nhưng dịch kỳ, timestamp cũ hoặc cùng timestamp mà giá trị khác. Không xóa hàng. Chỉ một publisher điều phối hai hệ thống, chưa stress test nhiều phiên.

**Đối soát thủ công khi chưa biết phạm vi cũ.** Dừng công bố. Tìm run_id của lần đồng bộ thành công gần nhất, bản export và manifest HDFS tương ứng, cùng hồ sơ duyệt độc lập. Đối chiếu kỳ, danh sách trạm, nguồn, số mẫu và toàn bộ dữ liệu SQL với chủ dữ liệu. Không dùng updated_at, số mẫu, hay kết quả dump SQL để suy ra lịch sử. Nếu không tìm được bằng chứng hoặc bảng chứa nhiều phiên bản, cần nhóm và DBA phê duyệt phương án khôi phục riêng. Không tự gán kỳ, sửa hay xóa bảng.

Xem [quy trình thực thi](execution.md) và [bằng chứng kiểm thử cuối](evidence.md).

HDFS và PostgreSQL không chung transaction. Nếu HDFS thành công và PostgreSQL lỗi, giữ bản SQL trước đó, xác minh trạng thái commit rồi xuất lại đúng phiên bản và replay sau khi khắc phục. Rollback HDFS không tự hoàn tác SQL. Khôi phục SQL cũ cần quy trình DBA riêng vì guard chặn timestamp cũ.

## Câu hỏi còn mở với Speed Layer

Open-Meteo cung cấp ước tính từ mô hình theo tọa độ. OpenAQ cung cấp quan sát từ trạm đo. Dù cùng thành phố, hai nguồn vẫn giữ ID riêng. Nếu simulator replay chính kỳ đã dùng để tính baseline, đây là đánh giá trong mẫu. Một điểm bất thường có thể làm tăng trung bình và độ lệch chuẩn của chính nhóm giờ đó. Đạt ngưỡng số mẫu và độ lệch chuẩn chưa chứng minh chất lượng cảnh báo. Cần kỳ kiểm thử tách biệt theo thời gian và xác nhận cách Speed làm mới cache trước khi triển khai.

- Đọc PostgreSQL hay Parquet khi hai bản lệch nhau? Chu kỳ làm mới cache và cách chuyển phiên bản khi rename đang diễn ra?
- Khóa giờ sẽ lấy từ event_time UTC cho cả replay chứ? Xử lý trạm chưa có giờ tương ứng và kiểm tra ngưỡng 30 mẫu, std ≥ 1 ở đâu?
- Simulator thay PM2.5 nhưng giữ ID trạm. Speed sẽ tách cảnh báo mô phỏng khỏi dữ liệu thật thế nào khi dùng cùng baseline?

## Kiểm chứng ban đầu tháng 01/2024

Trong checkout chỉ tìm thấy simulator và [contract](../SCHEMA_CONTRACT.md), chưa có consumer Speed để chạy end-to-end. Theo ngưỡng sample_count ≥ 30 và std_pm25 ≥ 1, VN-HN-001 đạt 24/24 giờ, OAQ-7441 đạt 0/24 giờ. Đây là điều kiện số học trên mẫu tháng 01/2024. Chưa xác nhận tính đại diện dài hạn hay hiệu quả phát hiện ngoài thực tế.

## Kết quả gốc trước khi bổ sung kiểm tra phạm vi

Thời gian đo bằng perf_counter từ khi gọi job.run đến sau validation Parquet, không tính khởi động Spark, in mẫu hoặc PostgreSQL. Lần chạy thật dùng Spark đã warm up. Fixture kiểm tra P95 của 1…20 bằng 19, trung bình 10,5 và độ lệch chuẩn mẫu √35. Kiểm tra thêm hai biên 0 và 1000, NaN, vô cực, null, giá trị ngoài khoảng, cờ mô phỏng, múi giờ, nước, ngày, trạm và giờ thiếu.

~~~text
validated hdfs://namenode:9000/data/batch-tests/6b6ad6d311644b63a7378614c266fe38/synthetic rows 3 samples 22
synthetic seconds 3.959
validated hdfs://namenode:9000/data/batch-tests/6b6ad6d311644b63a7378614c266fe38/synthetic rows 3 samples 22
synthetic seconds 4.627
PASS synthetic statistics, UTC, exclusions, missing hours, identity, exact counts, replay
PASS cross-source collision rejected
validated hdfs://namenode:9000/data/batch-tests/6b6ad6d311644b63a7378614c266fe38/baseline rows 48 samples 803
baseline seconds 0.941
Row(station_id='VN-HN-001', hours=24, samples=744, min(sample_count)=31, max(sample_count)=31, min(std_pm25)=13.052646087766002, max(std_pm25)=21.379060703387783, eligible=24)
Row(station_id='OAQ-7441', hours=24, samples=59, min(sample_count)=2, max(sample_count)=3, min(std_pm25)=0.0, max(std_pm25)=30.405591591021544, eligible=0)
Row(station_id='OAQ-7441', hour_of_day=0, mean_pm25=25.5, std_pm25=17.67766952966369, p95_pm25=38.0, sample_count=2, updated_at=datetime.datetime(2026, 12, 18, 23, 41, 51, 139670))
Row(station_id='OAQ-7441', hour_of_day=1, mean_pm25=27.5, std_pm25=12.020815280171307, p95_pm25=36.0, sample_count=2, updated_at=datetime.datetime(2026, 12, 18, 23, 41, 51, 139670))
Row(station_id='VN-HN-001', hour_of_day=0, mean_pm25=32.538709677419355, std_pm25=17.95723953209132, p95_pm25=62.9, sample_count=31, updated_at=datetime.datetime(2026, 12, 18, 23, 41, 51, 139670))
Row(station_id='VN-HN-001', hour_of_day=1, mean_pm25=33.254838709677415, std_pm25=18.503276083073818, p95_pm25=62.2, sample_count=31, updated_at=datetime.datetime(2026, 12, 18, 23, 41, 51, 139670))
PASS real Parquet baseline
baseline-4b08d800-f63d-4db2-8549-d2ef04b73ec5.csv
~~~

[Kiểm thử PostgreSQL](../../tests/batch/baseline_pg.ps1) mất 3,79 giây cho lệnh PowerShell gồm khởi động và dừng container, không gồm tải image. Hai dòng được sửa chủ động để kiểm tra cập nhật và hai dòng được gán thời gian tương lai để kiểm tra chặn ghi cũ.

~~~text
4b82f9ba656a99dcab50501cdd4846228ad3a714f0a476294432407019ec5b62
psql:/tmp/init.sql:66: NOTICE:  column "is_simulated" of relation "alerts" already exists, skipping
psql:/tmp/init.sql:81: NOTICE:  column "scope_key" of relation "ingest_state" already exists, skipping
BEGIN
SET
CREATE TABLE
COPY 48
INSERT 0 48
COMMIT
UPDATE 2
BEGIN
SET
CREATE TABLE
COPY 48
INSERT 0 2
COMMIT
BEGIN
SET
CREATE TABLE
COPY 48
INSERT 0 0
COMMIT
UPDATE 2
BEGIN
SET
CREATE TABLE
COPY 48
INSERT 0 0
COMMIT
PASS isolated PostgreSQL rows|samples|eligible 48|803|24, update, replay, stale write guard
baseline-4a9d4cb2-6da8-402f-b79f-cc4e5e4d661f
~~~

## Nợ kỹ thuật Phase 5 – PostgreSQL, TLS và Speed

Hợp đồng mục 5 ghi Aiven Cloud, còn quy trình bàn giao đề cập Railway. Cần xác nhận đích với nhóm trước bất kỳ kết nối chia sẻ nào.

Preflight hiện đọc timestamp có 0–6 chữ số thập phân bằng strptime, giữ offset UTC và tương thích Python 3.10. Cả hai chế độ psql truyền ON_ERROR_STOP=1. [Kết quả hồi quy](hourly-evidence.md) gồm kiểm thử bằng mock, chưa xác minh kết nối chung.

Trước production, cần duyệt quyền kết nối và khóa bảng, đối soát kỳ cũ với export đã duyệt, thử CA và hostname với verify-full, diễn tập lỗi giữa hai bước HDFS và SQL và kiểm thử cạnh tranh khi ghi. Cùng thành viên Speed xác nhận nguồn đọc, cách chuyển phiên bản cache, giờ UTC, ngưỡng sample_count và std_pm25, cách tránh lẫn replay với dữ liệu thật và đánh giá ngoài mẫu. Chưa chạy các bước này trong Phase 3.

## Nợ kỹ thuật Phase 1

- Xác minh đủ file, trạm và ngày bằng manifest đáng tin cậy. Kiểm thử lịch sử nhiều quốc gia, nhiều tháng và toàn bộ dung lượng thật. Bộ 803 dòng chỉ gồm một trạm Open-Meteo tháng 1 và ba file ngày OpenAQ.
- Kiểm tra phục hồi sau crash thực tế giữa các lần rename. Test hiện có mô phỏng lỗi rename. Vẫn cần một writer cho AQ.
- Phase 5 đo chi phí quét lại raw, Python RDD, groupByKey, shuffle, bộ nhớ và số file nhỏ trước khi tối ưu. Chưa benchmark toàn cụm. Xuất CSV qua driver chỉ dùng cho test baseline nhỏ.

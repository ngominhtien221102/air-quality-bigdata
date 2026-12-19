# Kiểm chứng tích hợp Phase 2

Dữ liệu thật từ fetch_station, 01/01/2024 đến hết 31/03/2024 UTC. Chỉ đóng gói AQ. Mỗi lần ETL quét lại 10.920 dòng để chọn một tháng. Không cộng số dòng quét của ba lượt. Thời gian ETL gồm ba lần job.run, thời gian baseline gồm tính và đọc lại Parquet. Không tính khởi động Spark hay tải dữ liệu. Sandbox riêng, không có lệnh ghi production. Test PostgreSQL dùng PostgreSQL 16 Alpine với --network none.

## PowerShell đã chạy từ gốc repo

Mỗi khối có exit chạy trong một tiến trình riêng. Khi lặp lại, dùng UUID sandbox trong dòng sandbox của quarter.log thay cho UUID cũ. Thư mục tải đã có file cùng tên sẽ dùng cache. Các script kiểm tra Spark Master trước khi dùng cả hai core.

~~~powershell
$env:PYTHONPATH="."; python tests/batch/quarter_download.py "$env:TEMP\aq-quarter-2c81"
~~~

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/quarter.ps1 -Sample "$env:TEMP\aq-quarter-2c81\quarter.zip" -Docker $d > "$env:TEMP\quarter.log" 2> "$env:TEMP\quarter.err"; exit $LASTEXITCODE
~~~

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/publication.ps1 -Sandbox ee7121cd-ae30-4a74-a402-9c6ee0210de5 -Docker $d > "$env:TEMP\pub.log" 2> "$env:TEMP\pub.err"; exit $LASTEXITCODE
~~~

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; $state=Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$jobs="/opt/spark-jobs/batch"
$dest="/tmp/export-$([guid]::NewGuid())"
& $d exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --py-files "$jobs/baseline.py,$jobs/baseline_scope.py" "$jobs/publish_baseline.py" --sandbox ee7121cd-ae30-4a74-a402-9c6ee0210de5 export $dest 2> "$env:TEMP\export.err"
exit $LASTEXITCODE
~~~

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; $export=Join-Path $env:TEMP (Get-Content "$env:TEMP\pub.log" -Tail 1)
python spark/jobs/batch/load_baseline.py $export --approved-scope "$export\approved.json"
if ($LASTEXITCODE) {throw 'validation'}
python tests/batch/publication_pg.py $export
~~~

## Stdout từ các lần chạy thành công

Lần thử đầu của publication không đọc được file ẩn bằng Spark text. Đã chuyển sang mở trực tiếp manifest bằng Hadoop FileSystem và chạy lại. Không thay đổi dữ liệu đã công bố trong lần lỗi.

~~~text
VN-HN-001 2184
VN-DN-001 2184
VN-HCM-001 2184
VN-HP-001 2184
VN-CT-001 2184
sandbox hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5
run_id 70ff500e74354f4c92510b41256a70b1
input open_meteo 10920
rejects []
duplicates [('open_meteo', 0)]
conflicts [Row(source='open_meteo', sum(conflicts)=0)]
counts {} -> {'open_meteo': 3720}
publish hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/aq/country=VN/year=2024/month=01 hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/backup/70ff500e74354f4c92510b41256a70b1
run_id e9bad918a3cd4d178e2c6b3f60459524
input open_meteo 10920
rejects []
duplicates [('open_meteo', 0)]
conflicts [Row(source='open_meteo', sum(conflicts)=0)]
counts {} -> {'open_meteo': 3480}
publish hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/aq/country=VN/year=2024/month=02 hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/backup/e9bad918a3cd4d178e2c6b3f60459524
run_id 89cf8925dda94b1b926db9a7143ab382
input open_meteo 10920
rejects []
duplicates [('open_meteo', 0)]
conflicts [Row(source='open_meteo', sum(conflicts)=0)]
counts {} -> {'open_meteo': 3720}
publish hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/aq/country=VN/year=2024/month=03 hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/backup/89cf8925dda94b1b926db9a7143ab382
ETL seconds 12.736
+----------+------------+
|station_id|observations|
+----------+------------+
| VN-CT-001|        2184|
| VN-DN-001|        2184|
|VN-HCM-001|        2184|
| VN-HN-001|        2184|
| VN-HP-001|        2184|
+----------+------------+

validated hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/quarter rows 120 samples 10920
baseline seconds 2.122
+----------+-------+------+-----+-----+------------------+------------------+--------+
|station_id|samples|groups|min_n|max_n|min_std           |max_std           |eligible|
+----------+-------+------+-----+-----+------------------+------------------+--------+
|VN-CT-001 |2184   |24    |91   |91   |3.383177155853306 |10.434832716518928|24      |
|VN-DN-001 |2184   |24    |91   |91   |5.414801989554243 |8.346716871901345 |24      |
|VN-HCM-001|2184   |24    |91   |91   |5.570825802526959 |11.760746469045129|24      |
|VN-HN-001 |2184   |24    |91   |91   |15.510941823091088|22.88437299714649 |24      |
|VN-HP-001 |2184   |24    |91   |91   |10.249023897059214|12.373146313478626|24      |
+----------+-------+------+-----+-----+------------------+------------------+--------+

PASS real quarter
PASS blocked must confirm complete historical scope and coverage
snapshot hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/ad1e4209945242e98351e2763b33b49d stage hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/stage/ad1e4209945242e98351e2763b33b49d backup hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/backup/ad1e4209945242e98351e2763b33b49d
validated hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/ad1e4209945242e98351e2763b33b49d rows 120 samples 10920
published hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/baseline ad1e4209945242e98351e2763b33b49d
PASS blocked historical scope or station coverage reduced
PASS blocked historical scope or station coverage reduced
snapshot hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/dd252e2021c641aab63085f4eb6e4061 stage hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/stage/dd252e2021c641aab63085f4eb6e4061 backup hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/backup/dd252e2021c641aab63085f4eb6e4061
validated hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/dd252e2021c641aab63085f4eb6e4061 rows 120 samples 10920
PASS blocked unexpected key or sample count
snapshot hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/505767cfc9544091bfc1086bb31bcfd6 stage hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/stage/505767cfc9544091bfc1086bb31bcfd6 backup hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/backup/505767cfc9544091bfc1086bb31bcfd6
validated hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/505767cfc9544091bfc1086bb31bcfd6 rows 120 samples 10920
PASS restored exact previous snapshot
snapshot hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/4c477f735d8646cb8b2ba53e27fa01e2 stage hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/stage/4c477f735d8646cb8b2ba53e27fa01e2 backup hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/backup/4c477f735d8646cb8b2ba53e27fa01e2
validated hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/4c477f735d8646cb8b2ba53e27fa01e2 rows 120 samples 10920
published hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/baseline 4c477f735d8646cb8b2ba53e27fa01e2
PASS replacement, retained backup
exported 4c477f735d8646cb8b2ba53e27fa01e2 /tmp/export-282e20d9-8e09-4780-b56a-a919d671a92b
export-282e20d9-8e09-4780-b56a-a919d671a92b
exported 4c477f735d8646cb8b2ba53e27fa01e2 /tmp/export-1ebdcc81-0ae0-4d6c-9e23-998dca2af890
PASS offline validation only, no database connection
PASS offline wrong scope and modified CSV rejected
BEGIN
SET
LOCK TABLE
CREATE TABLE
CREATE TABLE
COPY 1
CREATE TABLE
COPY 120
DO
INSERT 0 1
INSERT 0 120
COMMIT
BEGIN
SET
LOCK TABLE
CREATE TABLE
CREATE TABLE
COPY 1
CREATE TABLE
COPY 120
DO
INSERT 0 1
INSERT 0 0
COMMIT
PASS PostgreSQL 120 keys 10920 samples, replay, newer but smaller rejected, shorter history rejected
~~~

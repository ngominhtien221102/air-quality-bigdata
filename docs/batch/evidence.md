# Phase 4 – Thời tiết

Xem [lệnh, kết quả join và hồi quy Phase 1–3](weather-evidence.md).

# Phase 3 – AQ theo giờ

Xem [lệnh, stdout và exit code](hourly-evidence.md) và [cách demo](hourly.md).

# Phase 2 – Kiểm thử cuối trước bàn giao

Các lệnh PowerShell chạy riêng từ gốc repo. Mã thoát ghi theo từng tiến trình. Các lệnh Spark có chuyển hướng ghi stdout từ log, bỏ stderr INFO. Docker helper được tìm trong thư mục cài đặt của người dùng. Không cấu hình kết nối chung. PostgreSQL thử nghiệm dùng container --network none. CREATE TABLE trong stdout của loader là TEMP. Test so sánh danh sách đối tượng public trước và sau. Lỗi stale ở cuối test 48 hàng là lỗi cố ý, test xác minh dữ liệu giữ nguyên. Test đó dùng CSV tháng 1 từ [lần chạy baseline trước](baseline.md). FILE previous.csv do test mô phỏng chỉ dùng trong DB cô lập.

Preflight đã chạy bằng psql với SQL read-only và hàm báo cáo trên container thử nghiệm. Lệnh Docker có TLS được kiểm tra bằng mock, chưa thử CA hoặc tài khoản thật. Kết quả không xác nhận quyền truy cập production.

## Unit test Phase 1 và Phase 2

~~~powershell
python -m unittest discover -s tests/batch -p 'test_*.py' -v
~~~

Exit code 0

~~~text
test_container_environment_only (test_hardening.HardeningTests) ... ok
test_fractional_precision (test_hardening.HardeningTests) ... ok
test_incompatible_schema (test_hardening.HardeningTests) ... ok
test_scope (test_hardening.HardeningTests) ... ok
test_invalid_values (test_transform.TransformTests) ... ok
test_missing (test_transform.TransformTests) ... ok
test_publication (test_transform.TransformTests) ... ok
test_sensors (test_transform.TransformTests) ... ok
test_time (test_transform.TransformTests) ... ok
test_units (test_transform.TransformTests) ... ok

----------------------------------------------------------------------
Ran 10 tests in 0.009s

OK
counts {} -> {}
~~~

## Spark HDFS sandbox và rollback

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/publication.ps1 -Sandbox ee7121cd-ae30-4a74-a402-9c6ee0210de5 -Docker $d > "$env:TEMP\hard-pub.log" 2> "$env:TEMP\hard-pub.err"; exit $LASTEXITCODE
~~~

Exit code 0

~~~text
PROPOSED only, independently verify dates, stations and counts
PASS blocked independent scope approval required
PASS blocked must confirm complete historical scope and coverage
snapshot hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/0a75b5daaa004ae2995204aac823a3b8 stage hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/stage/0a75b5daaa004ae2995204aac823a3b8 backup hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/backup/0a75b5daaa004ae2995204aac823a3b8
validated hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/0a75b5daaa004ae2995204aac823a3b8 rows 120 samples 10920
published hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/baseline 0a75b5daaa004ae2995204aac823a3b8
PASS UTC microseconds and trailing zeros
PASS blocked historical scope or station coverage reduced
PASS blocked historical scope or station coverage reduced
PASS blocked historical scope or station coverage reduced
snapshot hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/95fd78ef33e0458c9ae99c4d8bfa983f stage hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/stage/95fd78ef33e0458c9ae99c4d8bfa983f backup hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/backup/95fd78ef33e0458c9ae99c4d8bfa983f
validated hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/95fd78ef33e0458c9ae99c4d8bfa983f rows 120 samples 10920
PASS blocked unexpected key or sample count
snapshot hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/d867fb4a24ac48d8bd0bf899705b1d4c stage hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/stage/d867fb4a24ac48d8bd0bf899705b1d4c backup hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/backup/d867fb4a24ac48d8bd0bf899705b1d4c
validated hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/d867fb4a24ac48d8bd0bf899705b1d4c rows 120 samples 10920
PASS restored exact previous snapshot
snapshot hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/929c894601974d1798ba3d1e624e2983 stage hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/stage/929c894601974d1798ba3d1e624e2983 backup hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/backup/929c894601974d1798ba3d1e624e2983
validated hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/batch/baseline/snapshots/929c894601974d1798ba3d1e624e2983 rows 120 samples 10920
published hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/baseline 929c894601974d1798ba3d1e624e2983
PASS replacement, retained backup
exported 929c894601974d1798ba3d1e624e2983 /tmp/export-08476216-c2fb-4db1-b2b3-075a1391ff55
export-08476216-c2fb-4db1-b2b3-075a1391ff55
~~~

## CLI propose-scope

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; $state=Invoke-RestMethod http://127.0.0.1:8080/json/
if ($state.activeapps.Count -or $state.coresused -ne 0 -or $state.cores -lt 2) { throw "Spark busy" }
$jobs="/opt/spark-jobs/batch"
$id="scope-$([guid]::NewGuid()).json"
& $d exec aq-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 2 --py-files "$jobs/baseline.py,$jobs/baseline_scope.py" "$jobs/publish_baseline.py" propose-scope --snapshot hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/quarter --start 2024-01-01 --end 2024-04-01 --output "/tmp/$id" 2> "$env:TEMP\scope.err"
if ($LASTEXITCODE) {throw "Spark failed"}
& $d cp "aq-spark-master:/tmp/$id" "$env:TEMP\$id"
if ($LASTEXITCODE) {throw "copy failed"}
(Get-Content "$env:TEMP\$id" -Raw | ConvertFrom-Json).status
~~~

Exit code 0

~~~text
PROPOSED only, independently verify dates, stations and counts
PROPOSED
~~~

## Kiểm tra offline với export trước

~~~powershell
$export=Join-Path $env:TEMP (Get-Content "$env:TEMP\hard-pub.log" -Tail 1)
python spark/jobs/batch/load_baseline.py $export --approved-scope "$export\approved.json" --previous $export --previous-approved-scope "$export\approved.json"
~~~

Exit code 0

~~~text
PASS offline validation only, no database connection
~~~

## PostgreSQL cô lập 120 hàng và preflight

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; $export=Join-Path $env:TEMP (Get-Content "$env:TEMP\hard-pub.log" -Tail 1)
python tests/batch/publication_pg.py $export
~~~

Exit code 0

~~~text
PASS offline wrong scope and modified CSV rejected
BEGIN
SET
LOCK TABLE
CREATE TABLE
COPY 1
CREATE TABLE
COPY 120
CREATE TABLE
COPY 0
DO
INSERT 0 120
COMMIT
PASS unknown previous scope blocked
READ ONLY {"required_columns": {"station_id": "character varying(64)", "hour_of_day": "smallint", "mean_pm25": "double precision", "std_pm25": "double precision", "p95_pm25": "double precision", "sample_count": "integer", "updated_at": "timestamp with time zone"}, "actual_schema": {"columns": {"station_id": "character varying(64)", "hour_of_day": "smallint", "mean_pm25": "double precision", "std_pm25": "double precision", "p95_pm25": "double precision", "sample_count": "integer", "updated_at": "timestamp with time zone"}, "primary_key": ["station_id", "hour_of_day"]}, "compatible": true, "row_count": 120, "min_updated_at": "2026-12-18 23:59:46.726765+00:00", "max_updated_at": "2026-12-18 23:59:46.726765+00:00", "missing": [], "smaller": []}
BEGIN
SET
LOCK TABLE
CREATE TABLE
COPY 1
CREATE TABLE
COPY 120
CREATE TABLE
COPY 120
DO
INSERT 0 0
COMMIT
PASS equal counts shifted history rejected
PASS changed prior rows rejected under lock
PASS preflight missing [('VN-CT-001', '0')] smaller [('VN-CT-001', '1'), ('VN-DN-001', '1'), ('VN-HCM-001', '1'), ('VN-HN-001', '1'), ('VN-HP-001', '1')]
PASS public tables and indexes unchanged
PASS PostgreSQL 120 keys 10920 samples, replay, newer but smaller rejected, shorter history rejected
~~~

## Hồi quy PostgreSQL 48 hàng

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/baseline_pg.ps1 -Docker $d -Csv "$env:TEMP\$(Get-Content "$env:TEMP\bs.log" -Tail 1)"; exit $LASTEXITCODE
~~~

Exit code 0

~~~text
a42e4e17cc3e14821443d651d449b566556bd45b004acae1c0ce67a27080d24e
psql:/tmp/init.sql:66: NOTICE:  column "is_simulated" of relation "alerts" already exists, skipping
psql:/tmp/init.sql:81: NOTICE:  column "scope_key" of relation "ingest_state" already exists, skipping
BEGIN
SET
LOCK TABLE
CREATE TABLE
COPY 1
CREATE TABLE
COPY 48
CREATE TABLE
COPY 0
DO
INSERT 0 48
COMMIT
UPDATE 2
COPY 48
BEGIN
SET
LOCK TABLE
CREATE TABLE
COPY 1
CREATE TABLE
COPY 48
CREATE TABLE
COPY 48
DO
INSERT 0 2
COMMIT
BEGIN
SET
LOCK TABLE
CREATE TABLE
COPY 1
CREATE TABLE
COPY 48
CREATE TABLE
COPY 48
DO
INSERT 0 0
COMMIT
UPDATE 2
COPY 48
BEGIN
SET
LOCK TABLE
CREATE TABLE
COPY 1
CREATE TABLE
COPY 48
CREATE TABLE
COPY 48
psql:upsert.sql:37: ERROR:  Missing, stale or reduced baseline coverage
CONTEXT:  PL/pgSQL function inline_code_block line 19 at RAISE
PASS isolated PostgreSQL rows|samples|eligible 48|803|24, update, replay, stale write guard
baseline-ccfcb81d-1c66-4322-966f-3674b160045d
~~~

# Bằng chứng Phase 1

## Dữ liệu thật

Hà Nội, tháng 01/2024 UTC. Tổng thời gian lệnh tải đo được là 7,501 giây, gồm cả phần thời tiết do fetch_station tải kèm. Kết quả fetch_station là `(744, 744, '2024-01-31T23:00:00Z')`. OpenAQ dùng location-7441-20240102.csv.gz, location-7441-20240103.csv.gz và location-7441-20240104.csv.gz. Đây là mẫu giới hạn, không đủ để xuất production.

| Nguồn | Dòng vào không tính header | Hàng Parquet | Full | Partial | Trùng | Xung đột |
|---|---:|---:|---:|---:|---:|---:|
| Open-Meteo | 744 | 744 | 0 | 0 | 0 | 0 |
| OpenAQ | 59 | 59 | 0 | 0 | 0 | 0 |
| Kết hợp | 803 | 803 | 0 | 0 | 0 | 0 |

Không có lý do từ chối trên mẫu thật. Đã đối chiếu toàn bộ hàng kết hợp với hai lần chạy riêng.

## Fixture tổng hợp

Lần ghi tháng 1 đầu tiên quét 5 dòng Open-Meteo (1 thuộc tháng 2), 7 dòng OpenAQ. Kết quả 1 và 2 hàng tương ứng. Open-Meteo bị loại toàn bộ 2 dòng (unknown_station 1, invalid_source 1), một phần 2 dòng (invalid_value:pm10), bỏ 2 phép đo trùng, 0 nhóm xung đột. OpenAQ không có reject, bỏ 1 phép đo trùng, 1 nhóm xung đột. Các lần kiểm tra giảm số hàng dùng 6 dòng OpenAQ. Thử lỗi rename bằng cách gây IOError khi chuyển staging sau khi đã di chuyển partition thật trong sandbox.

## Lệnh PowerShell đã chạy

~~~powershell
$env:PYTHONPATH="."; python tests/batch/download.py "$env:TEMP\aq-real-$([guid]::NewGuid())"
python -m unittest discover -s tests/batch -p test_transform.py -v
$docker=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName
powershell -ExecutionPolicy Bypass -File spark/jobs/batch/test.ps1 -Docker $docker -Sample "$env:TEMP\aq-real-f525f443-feed-486b-a6ce-8cea53d925ff\sample.zip" > "$env:TEMP\batch-out.log" 2> "$env:TEMP\batch-err.log"
$code=$LASTEXITCODE; Write-Output "test.ps1 exit $code"; exit $code
~~~

## Kết quả unit test

~~~text
test_invalid_values (test_transform.TransformTests) ... ok
test_missing (test_transform.TransformTests) ... ok
test_publication (test_transform.TransformTests) ... ok
test_sensors (test_transform.TransformTests) ... ok
test_time (test_transform.TransformTests) ... ok
test_units (test_transform.TransformTests) ... ok

----------------------------------------------------------------------
Ran 6 tests in 0.001s

OK
counts {} -> {}
~~~

## Kết quả Spark và HDFS

Stdout của lần chạy cuối, gồm listing HDFS bằng FileSystem.listStatus (kích thước byte) và hàng mẫu đọc từ gốc Parquet. elapsed_seconds đo từng lần job.run, gồm đọc raw và ghi dữ liệu, không gồm khởi động Spark, tải mẫu hoặc kiểm tra sau khi ghi. Log INFO của Spark nằm ở stderr riêng.

~~~text

REAL open_meteo hdfs://namenode:9000/data/batch-tests/fca325001ad64db19895b3326d47a14e
run_id 316ade383c7c4709a55ad8091c9120b6
input open_meteo 744
rejects []
duplicates [('open_meteo', 0)]
conflicts [Row(source='open_meteo', sum(conflicts)=0)]
counts {} -> {'open_meteo': 744}
publish hdfs://namenode:9000/data/batch-tests/fca325001ad64db19895b3326d47a14e/parquet/aq/country=VN/year=2024/month=01 hdfs://namenode:9000/data/batch-tests/fca325001ad64db19895b3326d47a14e/batch/backup/316ade383c7c4709a55ad8091c9120b6
elapsed_seconds 8.144
HDFS hdfs://namenode:9000/data/batch-tests/fca325001ad64db19895b3326d47a14e/parquet/aq/country=VN/year=2024/month=01/_SUCCESS 0
HDFS hdfs://namenode:9000/data/batch-tests/fca325001ad64db19895b3326d47a14e/parquet/aq/country=VN/year=2024/month=01/part-00000-8bfc65b9-3ce3-4654-825d-1dda16f5e606-c000.snappy.parquet 27949
Row(source='open_meteo', station_id='VN-HN-001', event_time=datetime.datetime(2024, 1, 1, 0, 0), event_id='vn-hn-001_1704067200', city='Hanoi', region='NORTH', lat=21.0285, lon=105.8542, pm25=52.7, pm10=76.1, no2=29.3, o3=14.0, so2=27.5, co=0.873, aqi=143, conflicts=0, country='VN', year=2024, month=1)
PASS REAL open_meteo 744
REAL openaq hdfs://namenode:9000/data/batch-tests/63104ed398b84d7f906d601991dbe33b
run_id b4935f2729c84897927dedb79c9d7ca4
input openaq 59
rejects []
duplicates [('openaq', 0)]
conflicts [Row(source='openaq', sum(conflicts)=0)]
counts {} -> {'openaq': 59}
publish hdfs://namenode:9000/data/batch-tests/63104ed398b84d7f906d601991dbe33b/parquet/aq/country=VN/year=2024/month=01 hdfs://namenode:9000/data/batch-tests/63104ed398b84d7f906d601991dbe33b/batch/backup/b4935f2729c84897927dedb79c9d7ca4
elapsed_seconds 2.064
HDFS hdfs://namenode:9000/data/batch-tests/63104ed398b84d7f906d601991dbe33b/parquet/aq/country=VN/year=2024/month=01/_SUCCESS 0
HDFS hdfs://namenode:9000/data/batch-tests/63104ed398b84d7f906d601991dbe33b/parquet/aq/country=VN/year=2024/month=01/part-00000-ccedee7c-72f2-4be2-a03a-bc74393bebed-c000.snappy.parquet 4933
HDFS hdfs://namenode:9000/data/batch-tests/63104ed398b84d7f906d601991dbe33b/parquet/aq/country=VN/year=2024/month=01/part-00001-ccedee7c-72f2-4be2-a03a-bc74393bebed-c000.snappy.parquet 4806
Row(source='openaq', station_id='OAQ-7441', event_time=datetime.datetime(2024, 1, 2, 7, 0), event_id='oaq-7441_1704178800', city='Hanoi', region='NORTH', lat=21.0215, lon=105.8188, pm25=29.0, pm10=None, no2=None, o3=None, so2=None, co=None, aqi=87, conflicts=0, country='VN', year=2024, month=1)
PASS REAL openaq 59
REAL all hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151
run_id d89aa01166c341e9b1eade235eaa2c18
input open_meteo 744
input openaq 59
rejects []
duplicates [('open_meteo', 0), ('openaq', 0)]
conflicts [Row(source='openaq', sum(conflicts)=0), Row(source='open_meteo', sum(conflicts)=0)]
counts {} -> {'openaq': 59, 'open_meteo': 744}
publish hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq/country=VN/year=2024/month=01 hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/batch/backup/d89aa01166c341e9b1eade235eaa2c18
elapsed_seconds 2.032
HDFS hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq/country=VN/year=2024/month=01/_SUCCESS 0
HDFS hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq/country=VN/year=2024/month=01/part-00000-87004f94-fe4e-41e7-9275-3125c7d7b2a9-c000.snappy.parquet 15411
HDFS hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq/country=VN/year=2024/month=01/part-00001-87004f94-fe4e-41e7-9275-3125c7d7b2a9-c000.snappy.parquet 14384
HDFS hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq/country=VN/year=2024/month=01/part-00002-87004f94-fe4e-41e7-9275-3125c7d7b2a9-c000.snappy.parquet 15336
Row(source='open_meteo', station_id='VN-HN-001', event_time=datetime.datetime(2024, 1, 1, 0, 0), event_id='vn-hn-001_1704067200', city='Hanoi', region='NORTH', lat=21.0285, lon=105.8542, pm25=52.7, pm10=76.1, no2=29.3, o3=14.0, so2=27.5, co=0.873, aqi=143, conflicts=0, country='VN', year=2024, month=1)
Row(source='openaq', station_id='OAQ-7441', event_time=datetime.datetime(2024, 1, 2, 7, 0), event_id='oaq-7441_1704178800', city='Hanoi', region='NORTH', lat=21.0215, lon=105.8188, pm25=29.0, pm10=None, no2=None, o3=None, so2=None, co=None, aqi=87, conflicts=0, country='VN', year=2024, month=1)
PASS REAL all 803
SYNTHETIC hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002
PASS incomplete initial publication blocked with both sources present
run_id 52791d45f5a242088f0f108c23698434
input open_meteo 5
input openaq 7
rejects [Row(source='open_meteo', status='full', reject_reason='unknown_station', count=1), Row(source='open_meteo', status='partial', reject_reason='invalid_value:pm10', count=2), Row(source='open_meteo', status='full', reject_reason='invalid_source', count=1)]
duplicates [('open_meteo', 2), ('openaq', 1)]
conflicts [Row(source='openaq', sum(conflicts)=1), Row(source='open_meteo', sum(conflicts)=0)]
counts {} -> {'openaq': 2, 'open_meteo': 1}
publish hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/parquet/aq/country=VN/year=2024/month=01 hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/batch/backup/52791d45f5a242088f0f108c23698434
elapsed_seconds 1.459
run_id 78bcc2bb308e496fb4fc4c7cef324289
input open_meteo 5
input openaq 7
rejects [Row(source='open_meteo', status='full', reject_reason='unknown_station', count=1), Row(source='open_meteo', status='full', reject_reason='invalid_source', count=1)]
duplicates [('open_meteo', 0)]
conflicts [Row(source='open_meteo', sum(conflicts)=0)]
counts {} -> {'open_meteo': 1}
publish hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/parquet/aq/country=VN/year=2024/month=02 hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/batch/backup/78bcc2bb308e496fb4fc4c7cef324289
elapsed_seconds 1.457
run_id 7a75b276a58b45d1ae44b74ddc26bf1e
input open_meteo 5
input openaq 7
rejects [Row(source='open_meteo', status='full', reject_reason='unknown_station', count=1), Row(source='open_meteo', status='partial', reject_reason='invalid_value:pm10', count=2), Row(source='open_meteo', status='full', reject_reason='invalid_source', count=1)]
duplicates [('open_meteo', 2), ('openaq', 1)]
conflicts [Row(source='openaq', sum(conflicts)=1), Row(source='open_meteo', sum(conflicts)=0)]
counts {'openaq': 2, 'open_meteo': 1} -> {'openaq': 2, 'open_meteo': 1}
publish hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/parquet/aq/country=VN/year=2024/month=01 hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/batch/backup/7a75b276a58b45d1ae44b74ddc26bf1e
elapsed_seconds 1.45
PASS replay, root columns, unaffected February
run_id 1d5895cfebc246af844db0639f1612fb
input open_meteo 5
input openaq 6
rejects [Row(source='open_meteo', status='full', reject_reason='unknown_station', count=1), Row(source='open_meteo', status='partial', reject_reason='invalid_value:pm10', count=2), Row(source='open_meteo', status='full', reject_reason='invalid_source', count=1)]
duplicates [('open_meteo', 2), ('openaq', 1)]
conflicts [Row(source='openaq', sum(conflicts)=1), Row(source='open_meteo', sum(conflicts)=0)]
counts {'openaq': 2, 'open_meteo': 1} -> {'openaq': 1, 'open_meteo': 1}
elapsed_seconds 1.395
PASS rejected all 01 source shrink
run_id c45e9db5c3a6479f974d7de54aed24e2
input open_meteo 5
input openaq 6
rejects [Row(source='open_meteo', status='full', reject_reason='unknown_station', count=1), Row(source='open_meteo', status='full', reject_reason='invalid_source', count=1)]
duplicates []
conflicts []
counts {} -> {}
elapsed_seconds 1.213
PASS rejected all 03 empty or missing source
run_id 5a992400885b4b5985205d387d8ca276
input openaq 6
rejects []
duplicates [('openaq', 1)]
conflicts [Row(source='openaq', sum(conflicts)=1)]
counts {'openaq': 2, 'open_meteo': 1} -> {'openaq': 1}
elapsed_seconds 1.643
PASS rejected openaq 01 empty or missing source
run_id 23c4163b8fcc408aaa851a47a447a468
input open_meteo 5
input openaq 6
rejects [Row(source='open_meteo', status='full', reject_reason='unknown_station', count=1), Row(source='open_meteo', status='partial', reject_reason='invalid_value:pm10', count=2), Row(source='open_meteo', status='full', reject_reason='invalid_source', count=1)]
duplicates [('open_meteo', 2), ('openaq', 1)]
conflicts [Row(source='openaq', sum(conflicts)=1), Row(source='open_meteo', sum(conflicts)=0)]
counts {'openaq': 2, 'open_meteo': 1} -> {'openaq': 1, 'open_meteo': 1}
publish hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/parquet/aq/country=VN/year=2024/month=01 hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/batch/backup/23c4163b8fcc408aaa851a47a447a468
elapsed_seconds 2.206
PASS backup restored
run_id 70b3898a228b491382bd7b4ca1e78b7b
input open_meteo 5
input openaq 6
rejects [Row(source='open_meteo', status='full', reject_reason='unknown_station', count=1), Row(source='open_meteo', status='partial', reject_reason='invalid_value:pm10', count=2), Row(source='open_meteo', status='full', reject_reason='invalid_source', count=1)]
duplicates [('open_meteo', 2), ('openaq', 1)]
conflicts [Row(source='openaq', sum(conflicts)=1), Row(source='open_meteo', sum(conflicts)=0)]
counts {'openaq': 2, 'open_meteo': 1} -> {'openaq': 1, 'open_meteo': 1}
publish hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/parquet/aq/country=VN/year=2024/month=01 hdfs://namenode:9000/data/batch-tests/19c0f1cec9da4e5cbde4c379c1567002/batch/backup/70b3898a228b491382bd7b4ca1e78b7b
elapsed_seconds 1.405
PASS authorized shrink
PASS integration
test.ps1 exit 0
~~~

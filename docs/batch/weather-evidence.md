# Phase 4 – Bằng chứng thực thi

[Hướng dẫn và diễn giải](weather.md). Chạy từ gốc repo, mỗi khối PowerShell có exit dùng tiến trình riêng. Các lệnh hồi quy dùng cache thật từ những phase trước, theo thứ tự để truyền tên file hoặc UUID cho lần sau. Với các khối có Where-Object, phần bên dưới là stdout đã chọn bằng chính bộ lọc trong lệnh. Mã thoát lấy từ lệnh test trước khi lọc. Không trình bày stderr INFO của Spark. PostgreSQL test chạy trong Docker cô lập --network none. Các index Elasticsearch do hồi quy tạo ra đã được dọn.

Khối integration WX hiển thị nội dung stdout của wx-it.log, gồm cả input thật và fixture tổng hợp có lỗi chủ đích. Các dòng HDFS cho biết từng đường dẫn và kích thước file dữ liệu sau replay. CLI tháng 2 cuối cùng dùng bản sao raw trong sandbox mới.

## Phase 1 – AQ

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File spark/jobs/batch/test.ps1 -Sample "$env:TEMP\aq-real-f525f443-feed-486b-a6ce-8cea53d925ff\sample.zip" -Docker $d > "$env:TEMP\wx-aq.log" 2> "$env:TEMP\wx-aq.err"; $code=$LASTEXITCODE; Get-Content "$env:TEMP\wx-aq.log" | Where-Object { $_ -match '^(PASS|sandbox |baseline-|export-|removed |created )' }; exit $code
~~~

Exit code 0

~~~text
PASS REAL open_meteo 744
PASS REAL openaq 59
PASS REAL all 803
PASS incomplete initial publication blocked with both sources present
PASS replay, root columns, unaffected February
PASS rejected all 01 source shrink
PASS rejected all 03 empty or missing source
PASS rejected openaq 01 empty or missing source
PASS backup restored
PASS authorized shrink
PASS integration
~~~

## Phase 2 – Baseline 803 dòng

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/baseline.ps1 -Docker $d > "$env:TEMP\wx-bs.log" 2> "$env:TEMP\wx-bs.err"; $code=$LASTEXITCODE; Get-Content "$env:TEMP\wx-bs.log" | Where-Object { $_ -match '^(PASS|sandbox |baseline-|export-|removed |created )' }; exit $code
~~~

Exit code 0

~~~text
PASS synthetic statistics, UTC, exclusions, missing hours, identity, exact counts, replay
PASS cross-source collision rejected
PASS real Parquet baseline
baseline-59860cb9-b89e-4996-ae83-03403ab1d4b5.csv
~~~

## Phase 2 – PostgreSQL 48 khóa

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/baseline_pg.ps1 -Csv "$env:TEMP\$(Get-Content "$env:TEMP\wx-bs.log" -Tail 1)" -Docker $d > "$env:TEMP\wx-bpg.log" 2> "$env:TEMP\wx-bpg.err"; $code=$LASTEXITCODE; Get-Content "$env:TEMP\wx-bpg.log" | Where-Object { $_ -match '^(PASS|sandbox |baseline-|export-|removed |created )' }; exit $code
~~~

Exit code 0

~~~text
PASS isolated PostgreSQL rows|samples|eligible 48|803|24, update, replay, stale write guard
baseline-d60c1f09-6e5d-416f-9493-89dd9830964e
~~~

## Phase 2 – AQ quý I từ cache

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/quarter.ps1 -Sample "$env:TEMP\aq-quarter-2c81\quarter.zip" -Docker $d > "$env:TEMP\wx-quarter.log" 2> "$env:TEMP\wx-quarter.err"; $code=$LASTEXITCODE; Get-Content "$env:TEMP\wx-quarter.log" | Where-Object { $_ -match '^(PASS|sandbox |baseline-|export-|removed |created )' }; exit $code
~~~

Exit code 0

~~~text
sandbox hdfs://namenode:9000/data/batch-tests/f94d5ee4-a13a-42a4-85cd-9b46d8878394
PASS real quarter
~~~

## Phase 2 – Công bố baseline sandbox

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/publication.ps1 -Sandbox ((Get-Content "$env:TEMP\wx-quarter.log" | Where-Object { $_ -like "sandbox hdfs*" } | Select-Object -First 1).Split("/")[-1]) -Docker $d > "$env:TEMP\wx-pub.log" 2> "$env:TEMP\wx-pub.err"; $code=$LASTEXITCODE; Get-Content "$env:TEMP\wx-pub.log" | Where-Object { $_ -match '^(PASS|sandbox |baseline-|export-|removed |created )' }; exit $code
~~~

Exit code 0

~~~text
PASS blocked independent scope approval required
PASS blocked must confirm complete historical scope and coverage
PASS UTC microseconds and trailing zeros
PASS blocked historical scope or station coverage reduced
PASS blocked historical scope or station coverage reduced
PASS blocked historical scope or station coverage reduced
PASS blocked unexpected key or sample count
PASS restored exact previous snapshot
PASS replacement, retained backup
export-6328ac8b-6a58-4c21-99c5-a00af823e17d
~~~

## Phase 2 – PostgreSQL 120 khóa

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; python tests/batch/publication_pg.py "$env:TEMP\$(Get-Content "$env:TEMP\wx-pub.log" -Tail 1)" > "$env:TEMP\wx-ppg.log" 2> "$env:TEMP\wx-ppg.err"; $code=$LASTEXITCODE; Get-Content "$env:TEMP\wx-ppg.log" | Where-Object { $_ -match '^(PASS|sandbox |baseline-|export-|removed |created )' }; exit $code
~~~

Exit code 0

~~~text
PASS offline wrong scope and modified CSV rejected
PASS unknown previous scope blocked
PASS equal counts shifted history rejected
PASS changed prior rows rejected under lock
PASS preflight missing [('VN-CT-001', '0')] smaller [('VN-CT-001', '1'), ('VN-DN-001', '1'), ('VN-HCM-001', '1'), ('VN-HN-001', '1'), ('VN-HP-001', '1')]
PASS public tables and indexes unchanged
PASS PostgreSQL 120 keys 10920 samples, replay, newer but smaller rejected, shorter history rejected
~~~

## Phase 3 – Hourly và Elasticsearch

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/hourly.ps1 -Docker $d > "$env:TEMP\wx-es.log" 2> "$env:TEMP\wx-es.err"; $code=$LASTEXITCODE; Get-Content "$env:TEMP\wx-es.log" | Where-Object { $_ -match '^(PASS|sandbox |baseline-|export-|removed |created )' }; exit $code
~~~

Exit code 0

~~~text
created aqi_batch_sandbox_45ff7d8a-e002-42f4-abc4-7c0219677d0c
PASS detected partial response permanent bulk failure id=OAQ-7441_2024-01-31T23:00:00Z status=400
PASS recovered by replaying corrected synthetic documents
removed aqi_batch_sandbox_45ff7d8a-e002-42f4-abc4-7c0219677d0c
PASS synthetic UTC offsets/month boundary, independent means, AQI, nulls, metadata and ID conflicts {'input': 9, 'eligible': 3, 'skipped_hours': 1, 'missing_or_invalid_pm25': 5, 'missing_or_invalid_pm10': 5, 'skipped_observations': 4}
created aqi_batch_sandbox_fcccfbd5-10e8-4905-91e9-cb800e82e8d3
PASS histogram buckets 744 geo 10m hits 744
PASS replay identical IDs, count and all fields 803
removed aqi_batch_sandbox_fcccfbd5-10e8-4905-91e9-cb800e82e8d3
created aqi_batch_sandbox_38eafe61-5681-4c11-a1e1-6a8a8cad7f23
PASS histogram buckets 2184 geo 10m hits 2184
PASS replay identical IDs, count and all fields 10920
removed aqi_batch_sandbox_38eafe61-5681-4c11-a1e1-6a8a8cad7f23
PASS unchanged pre-existing open index stats 13 and template, production present False
PASS integration total seconds 20.75
~~~

## Unit test Phase 1–4

~~~powershell
python -m unittest discover -s tests/batch -p 'test_*.py' -v
~~~

Exit code 0

~~~text
test_container_environment_only (test_hardening.HardeningTests) ... ok
test_fractional_precision (test_hardening.HardeningTests) ... ok
test_incompatible_schema (test_hardening.HardeningTests) ... ok
test_preflight_fraction_and_offset (test_hardening.HardeningTests) ... ok
test_scope (test_hardening.HardeningTests) ... ok
test_partial_bulk (test_hourly.HourlyTests) ... ok
test_shape_and_id (test_hourly.HourlyTests) ... ok
test_target_and_bounds (test_hourly.HourlyTests) ... ok
test_invalid_values (test_transform.TransformTests) ... ok
test_missing (test_transform.TransformTests) ... ok
test_publication (test_transform.TransformTests) ... ok
test_sensors (test_transform.TransformTests) ... ok
test_time (test_transform.TransformTests) ... ok
test_units (test_transform.TransformTests) ... ok
test_bad_rows (test_weather.WeatherTests) ... ok
test_boundary (test_weather.WeatherTests) ... ok
test_overlap (test_weather.WeatherTests) ... ok
test_wind_and_partial (test_weather.WeatherTests) ... ok

----------------------------------------------------------------------
Ran 18 tests in 0.018s

OK
counts {} -> {}
~~~

## Phase 4 – Weather, Parquet, join và rollback

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/weather.ps1 -Docker $d -WeatherDir "$env:TEMP\aq-quarter-2c81\wx" > "$env:TEMP\wx-it.log" 2> "$env:TEMP\wx-it.err"; exit $LASTEXITCODE
~~~

Exit code 0

~~~text
REAL hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54
input VN_VN-HN-001_2024-01-01_2024-03-31.jsonl 2184 561946
input VN_VN-DN-001_2024-01-01_2024-03-31.jsonl 2184 566568
input VN_VN-HCM-001_2024-01-01_2024-03-31.jsonl 2184 588469
input VN_VN-CT-001_2024-01-01_2024-03-31.jsonl 2184 566260
input VN_VN-HP-001_2024-01-01_2024-03-31.jsonl 2184 570411
run cd15ce6a732f439d8061d70e8b02c125 hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=01 allow_shrink False
scanned 10920 status {'ok': 3720, 'outside': 7200} duplicates 0 complementary 0 conflicting_keys 0 conflict_rows 0
rejects []
2024-01 station_rows [('VN-CT-001', 744), ('VN-DN-001', 744), ('VN-HCM-001', 744), ('VN-HN-001', 744), ('VN-HP-001', 744)]
missing {'temp_c': 0, 'humidity_pct': 0, 'wind_speed_ms': 0, 'wind_dir_deg': 0, 'precip_mm': 0}
published 2024-01 rows 3720 seconds 9.05
run db29f7dd00ab43bfb4a3369134ca90cf hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=02 allow_shrink False
scanned 10920 status {'outside': 7440, 'ok': 3480} duplicates 0 complementary 0 conflicting_keys 0 conflict_rows 0
rejects []
2024-02 station_rows [('VN-CT-001', 696), ('VN-DN-001', 696), ('VN-HCM-001', 696), ('VN-HN-001', 696), ('VN-HP-001', 696)]
missing {'temp_c': 0, 'humidity_pct': 0, 'wind_speed_ms': 0, 'wind_dir_deg': 0, 'precip_mm': 0}
published 2024-02 rows 3480 seconds 2.031
run 127d8a86094d4cd4a13f601d3fdfe986 hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=03 allow_shrink False
scanned 10920 status {'outside': 7200, 'ok': 3720} duplicates 0 complementary 0 conflicting_keys 0 conflict_rows 0
rejects []
2024-03 station_rows [('VN-CT-001', 744), ('VN-DN-001', 744), ('VN-HCM-001', 744), ('VN-HN-001', 744), ('VN-HP-001', 744)]
missing {'temp_c': 0, 'humidity_pct': 0, 'wind_speed_ms': 0, 'wind_dir_deg': 0, 'precip_mm': 0}
published 2024-03 rows 3720 seconds 2.032
ETL seconds 13.131
run 1772c19a46bf4f369830c588b0b2352b hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=01 allow_shrink False
scanned 10920 status {'ok': 3720, 'outside': 7200} duplicates 0 complementary 0 conflicting_keys 0 conflict_rows 0
rejects []
2024-01 station_rows [('VN-CT-001', 744), ('VN-DN-001', 744), ('VN-HCM-001', 744), ('VN-HN-001', 744), ('VN-HP-001', 744)]
2024-01 previous rows losing keys or values 0
missing {'temp_c': 0, 'humidity_pct': 0, 'wind_speed_ms': 0, 'wind_dir_deg': 0, 'precip_mm': 0}
backup hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/batch/wx/backup/1772c19a46bf4f369830c588b0b2352b
published 2024-01 rows 3720 seconds 2.553
PASS full JSONL equality, wind unchanged, schema [('station_id', 'string'), ('event_time', 'timestamp'), ('city', 'string'), ('lat', 'double'), ('lon', 'double'), ('source', 'string'), ('temp_c', 'double'), ('humidity_pct', 'double'), ('wind_speed_ms', 'double'), ('wind_dir_deg', 'double'), ('precip_mm', 'double'), ('country', 'string'), ('year', 'int'), ('month', 'int')]
PASS January replay, unchanged February and March files
HDFS hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=01/part-00000-a6cc5a9f-a540-458a-ad34-588f72b7020b-c000.snappy.parquet bytes 17530
HDFS hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=01/part-00001-a6cc5a9f-a540-458a-ad34-588f72b7020b-c000.snappy.parquet bytes 17265
HDFS hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=02/part-00000-dc04f4b7-109e-4761-9a23-d855975d070b-c000.snappy.parquet bytes 16574
HDFS hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=02/part-00001-dc04f4b7-109e-4761-9a23-d855975d070b-c000.snappy.parquet bytes 16838
HDFS hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=03/part-00000-e04d373e-1657-4529-a826-15df8d34c413-c000.snappy.parquet bytes 17378
HDFS hdfs://namenode:9000/data/batch-tests/1a572251-0383-4cfc-a2d8-c1482d9f8c54/parquet/wx/country=VN/year=2024/month=03/part-00001-e04d373e-1657-4529-a826-15df8d34c413-c000.snappy.parquet bytes 17071
missing total Row(temp_c=0, humidity_pct=0, wind_speed_ms=0, wind_dir_deg=0, precip_mm=0)
station month AQ WX matched AQ_only WX_only rate_pct
VN-CT-001 2024-01 744 744 744 0 0 100.0
VN-CT-001 2024-02 696 696 696 0 0 100.0
VN-CT-001 2024-03 744 744 744 0 0 100.0
VN-DN-001 2024-01 744 744 744 0 0 100.0
VN-DN-001 2024-02 696 696 696 0 0 100.0
VN-DN-001 2024-03 744 744 744 0 0 100.0
VN-HCM-001 2024-01 744 744 744 0 0 100.0
VN-HCM-001 2024-02 696 696 696 0 0 100.0
VN-HCM-001 2024-03 744 744 744 0 0 100.0
VN-HN-001 2024-01 744 744 744 0 0 100.0
VN-HN-001 2024-02 696 696 696 0 0 100.0
VN-HN-001 2024-03 744 744 744 0 0 100.0
VN-HP-001 2024-01 744 744 744 0 0 100.0
VN-HP-001 2024-02 696 696 696 0 0 100.0
VN-HP-001 2024-03 744 744 744 0 0 100.0
PASS exact join no multiplication 10920 10920 10920 AQ_only 0 WX_only 0
mixed left join [('open_meteo', 744, 744, 0), ('openaq', 59, 0, 59)]
PASS duplicate key rejected before join
SYNTHETIC hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156
run fa1b6072ed774af5b604fbe44acf782d hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156/parquet/wx/country=VN/year=2024/month=02 allow_shrink False
scanned 701 status {'ok': 697, 'partial': 2, 'full': 2} duplicates 1 complementary 2 conflicting_keys 0 conflict_rows 0
rejects [Row(status='full', reject_reason='invalid_json', count=1), Row(status='partial', reject_reason='unsupported:pressure', count=1), Row(status='partial', reject_reason='invalid_range:humidity_pct', count=1), Row(status='full', reject_reason='unknown_station', count=1)]
2024-02 station_rows [('VN-HN-001', 696)]
missing {'temp_c': 0, 'humidity_pct': 0, 'wind_speed_ms': 0, 'wind_dir_deg': 0, 'precip_mm': 0}
published 2024-02 rows 696 seconds 1.859
PASS overlap reasons Counter({('partial', 'unsupported:pressure'): 1, ('partial', 'invalid_range:humidity_pct'): 1, ('full', 'invalid_json'): 1, ('full', 'unknown_station'): 1})
run cd0d5f45e8e04e4894dd25fb764d547b hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156/parquet/wx/country=VN/year=2024/month=02 allow_shrink True
scanned 697 status {'ok': 697} duplicates 0 complementary 0 conflicting_keys 1 conflict_rows 2
rejects [Row(status='conflict', reject_reason='conflict:temp_c', count=2)]
PASS blocked conflicting weather
run afdd0a9436644c5ab9e2ac645293596a hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156/parquet/wx/country=VN/year=2024/month=02 allow_shrink False
scanned 696 status {'ok': 696} duplicates 0 complementary 0 conflicting_keys 0 conflict_rows 0
rejects []
2024-02 station_rows [('VN-HN-001', 696)]
2024-02 previous rows losing keys or values 1
PASS blocked reduced coverage
run 4c4027e8af7a4cbd8a64ea8196c6be4f hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156/parquet/wx/country=VN/year=2024/month=02 allow_shrink True
PASS blocked empty
run 36bac3193ef84691a3d275c1d191214d hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156/parquet/wx/country=VN/year=2024/month=02 allow_shrink False
scanned 695 status {'ok': 695} duplicates 0 complementary 0 conflicting_keys 0 conflict_rows 0
rejects []
2024-02 station_rows [('VN-HN-001', 695)]
PASS blocked incomplete month
run d53d96b9a73a489b94075bfbc5591ca4 hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156/parquet/wx/country=VN/year=2024/month=02 allow_shrink True
scanned 695 status {'ok': 695} duplicates 0 complementary 0 conflicting_keys 0 conflict_rows 0
rejects []
2024-02 station_rows [('VN-HN-001', 695)]
2024-02 previous rows losing keys or values 1
missing {'temp_c': 0, 'humidity_pct': 0, 'wind_speed_ms': 0, 'wind_dir_deg': 0, 'precip_mm': 0}
backup hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156/batch/wx/backup/d53d96b9a73a489b94075bfbc5591ca4
PASS backup restored after injected stage rename failure
run 7b8869ee90474e3bb78e031af42f9ac6 hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156/parquet/wx/country=VN/year=2024/month=02 allow_shrink True
scanned 695 status {'ok': 695} duplicates 0 complementary 0 conflicting_keys 0 conflict_rows 0
rejects []
2024-02 station_rows [('VN-HN-001', 695)]
2024-02 previous rows losing keys or values 1
missing {'temp_c': 0, 'humidity_pct': 0, 'wind_speed_ms': 0, 'wind_dir_deg': 0, 'precip_mm': 0}
backup hdfs://namenode:9000/data/batch-tests/9caba400abf944a2befbfa43a64f0156/batch/wx/backup/7b8869ee90474e3bb78e031af42f9ac6
published 2024-02 rows 695 seconds 2.458
PASS explicit shrink in synthetic sandbox only
PASS weather integration seconds 41.21
~~~

## Phase 4 – CLI một tháng

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; $sandbox=[guid]::NewGuid().ToString()
$root='hdfs://namenode:9000/data/batch-tests'
& $d exec aq-namenode hdfs dfs -mkdir -p "$root/$sandbox/raw"
if ($LASTEXITCODE) { throw 'mkdir' }
& $d exec aq-namenode hdfs dfs -cp "$root/1a572251-0383-4cfc-a2d8-c1482d9f8c54/raw/openmeteo_wx" "$root/$sandbox/raw/"
if ($LASTEXITCODE) { throw 'copy' }
$env:WX_SANDBOX=$sandbox
$env:WX_DOCKER=$d
powershell -ExecutionPolicy Bypass -Command '& ./tests/batch/weather.ps1 -Docker $env:WX_DOCKER -Sandbox $env:WX_SANDBOX -Period 2024-02 -Stations VN-HN-001,VN-DN-001,VN-HCM-001,VN-HP-001,VN-CT-001' 2> "$env:TEMP\wx-standalone.err"
exit $LASTEXITCODE
~~~

Exit code 0

~~~text
2026-12-19 00:42:07,569 INFO sasl.SaslDataTransferClient: SASL encryption trust check: localHostTrusted = false, remoteHostTrusted = false
2026-12-19 00:42:07,656 INFO sasl.SaslDataTransferClient: SASL encryption trust check: localHostTrusted = false, remoteHostTrusted = false
2026-12-19 00:42:07,701 INFO sasl.SaslDataTransferClient: SASL encryption trust check: localHostTrusted = false, remoteHostTrusted = false
2026-12-19 00:42:07,720 INFO sasl.SaslDataTransferClient: SASL encryption trust check: localHostTrusted = false, remoteHostTrusted = false
2026-12-19 00:42:07,738 INFO sasl.SaslDataTransferClient: SASL encryption trust check: localHostTrusted = false, remoteHostTrusted = false
2026-12-19 00:42:07,756 INFO sasl.SaslDataTransferClient: SASL encryption trust check: localHostTrusted = false, remoteHostTrusted = false
run 49fd984d5e3147d5912abfc041eb21d2 hdfs://namenode:9000/data/batch-tests/93d6a076-6b1f-4610-b3c4-410fe1674677/parquet/wx/country=VN/year=2024/month=02 allow_shrink False
scanned 10920 status {'outside': 7440, 'ok': 3480} duplicates 0 complementary 0 conflicting_keys 0 conflict_rows 0
rejects []
2024-02 station_rows [('VN-CT-001', 696), ('VN-DN-001', 696), ('VN-HCM-001', 696), ('VN-HN-001', 696), ('VN-HP-001', 696)]
missing {'temp_c': 0, 'humidity_pct': 0, 'wind_speed_ms': 0, 'wind_dir_deg': 0, 'precip_mm': 0}
published 2024-02 rows 3480 seconds 9.251
~~~

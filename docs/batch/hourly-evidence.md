# Bằng chứng Phase 3

Các khối PowerShell chạy từ gốc repo trong tiến trình riêng. Các lệnh chuyển hướng ghi lại stdout từ file log. stderr INFO của Spark tách riêng. Thời gian trong log dùng perf_counter. Xem [phạm vi đo và demo](hourly.md).

Hai đầu vào HDFS là dữ liệu thật có sẵn từ Phase 1 và 2. Fixture tích hợp có 9 dòng tổng hợp. Lần đầu giữ index demo cho quý I. Lần cuối thêm lỗi mapping có chủ đích trên sandbox tổng hợp và xác minh phục hồi, giữ nguyên demo đã có. Các index tạm còn lại được dọn trong chính phiên tạo. Các kiểm tra psql của Phase 2 trong lượt này dùng mock, không kết nối database.

## Hồi quy hai sửa đổi Phase 2 trước khi triển khai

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
test_invalid_values (test_transform.TransformTests) ... ok
test_missing (test_transform.TransformTests) ... ok
test_publication (test_transform.TransformTests) ... ok
test_sensors (test_transform.TransformTests) ... ok
test_time (test_transform.TransformTests) ... ok
test_units (test_transform.TransformTests) ... ok

----------------------------------------------------------------------
Ran 11 tests in 0.011s

OK
counts {} -> {}
~~~

## Kiểm tra ID, HDFS và tài nguyên

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; git grep -n -E 'station_id.*hour_ts|hour_ts.*station_id|aqi_batch_hourly' -- '*.md' '*.py' | Select-Object -First 12; & $d exec aq-spark-master python3 -c "import os; print('credential available',bool(os.getenv('ELASTIC_PASSWORD')))" ; & $d exec aq-namenode hdfs dfs -count /data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/aq /data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq; & $d stats --no-stream --format "{{.Name}} {{.MemUsage}}" aq-elasticsearch aq-spark-worker; (Invoke-RestMethod http://127.0.0.1:8080/json/) | Select-Object aliveworkers,cores,coresused,memory,memoryused; Get-CimInstance Win32_Processor | Select-Object Name,NumberOfLogicalProcessors; (Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory; & $d info --format "{{.NCPU}} {{.MemTotal}}"
~~~

Exit code 0

~~~text
docs/SCHEMA_CONTRACT.md:146:> **Tự động cài sẵn Mapping `geo_point`:** Container `es-init` trong `docker-compose.yml` tự động đăng ký 3 Index Template (`aqi_batch_hourly_tpl`, `aqi_rt_5m_tpl`, `alerts_tpl`) trước khi Kibana khởi động, đảm bảo trường `location` luôn được map đúng kiểu **`geo_point`** và các trường thời gian map kiểu **`date`** ngay từ lần ghi đầu tiên.
docs/SCHEMA_CONTRACT.md:152:| `aqi_batch_hourly` | **B (Batch)** | Thống kê lịch sử theo `(station_id, hour_ts)` cho chuỗi thời gian & Heatmap Giờ × Thứ. Trường `location` phải map kiểu **`geo_point`**. |
docs/SCHEMA_CONTRACT.md:157:* Biểu đồ chuỗi thời gian vẽ **2 lớp (layers)**: đường trung bình lịch sử lấy từ `aqi_batch_hourly`, đường hiện tại chồng lên từ `aqi_rt_5m`.
docs/SCHEMA_CONTRACT.md:158:* Bản đồ trạm hiện tại lấy bản ghi mới nhất theo từng `station_id` từ `aqi_rt_5m` (fallback sang `aqi_batch_hourly` cho các trạm ASEAN chỉ có dữ liệu lịch sử).
scripts/es_init.py:61:        "aqi_batch_hourly_tpl": {
credential available True
           6            9             253592 /data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/aq
           4            4              45131 /data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq
aq-elasticsearch 1.42GiB / 15.44GiB
aq-spark-worker 406.6MiB / 15.44GiB


aliveworkers : 1
cores        : 2
coresused    : 0
memory       : 2048
memoryused   : 0

Name                      : 11th Gen Intel(R) Core(TM) i7-11800H @ 2.30GHz
NumberOfLogicalProcessors : 16

33979961344
16 16582037504
~~~

## Health, heap và template trước khi chạy

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; & $d exec -e PYTHONPATH=/opt/spark-jobs aq-spark-master python3 /opt/spark-jobs/batch/hourly_es.py
~~~

Exit code 0

~~~text
ES green nodes 1
heap used percent 44 max bytes 536870912
template aqi_batch_hourly_tpl ['aqi_batch_*']
~~~

## Unit test cả ba phase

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

----------------------------------------------------------------------
Ran 14 tests in 0.012s

OK
counts {} -> {}
~~~

## Tạo và giữ demo quý I

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/hourly.ps1 -Docker $d -KeepDemo > "$env:TEMP\p3.log" 2> "$env:TEMP\p3.err"; exit $LASTEXITCODE
~~~

Exit code 0

~~~text
ES green nodes 1
heap used percent 62 max bytes 536870912
template aqi_batch_hourly_tpl ['aqi_batch_*']
Spark workers=1 cores=2 used=0 memory_MiB=2048
Spark 3.5.3 master spark://spark-master:7077 shuffle 2
PASS synthetic UTC offsets/month boundary, independent means, AQI, nulls, metadata and ID conflicts {'input': 9, 'eligible': 3, 'skipped_hours': 1, 'missing_or_invalid_pm25': 5, 'missing_or_invalid_pm10': 5, 'skipped_observations': 4}
input hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq
independent eligible 803 by source/station [(('open_meteo', 'VN-HN-001'), 744), (('openaq', 'OAQ-7441'), 59)]
created aqi_batch_sandbox_869e874d-9789-4197-a67b-11f98e1ee33d
mapping {'aqi': 'integer', 'city': 'keyword', 'country': 'keyword', 'hour_ts': 'date', 'location': 'geo_point', 'pm10': 'double', 'pm25': 'double', 'region': 'keyword', 'station_id': 'keyword'}
quality {'input': 803, 'eligible': 803, 'skipped_hours': 0, 'missing_or_invalid_pm25': 0, 'missing_or_invalid_pm10': 59, 'skipped_observations': 0}
documents openaq OAQ-7441 59
documents open_meteo VN-HN-001 744
seconds aggregation=1.749 publication=0.415 total=2.165
PASS histogram buckets 744 geo 10m hits 744
sample ('OAQ-7441_2024-01-02T07:00:00Z', {'station_id': 'OAQ-7441', 'country': 'VN', 'city': 'Hanoi', 'region': 'NORTH', 'hour_ts': '2024-01-02T07:00:00Z', 'pm25': 29.0, 'pm10': None, 'aqi': 87, 'location': {'lat': 21.0215, 'lon': 105.8188}})
sample ('VN-HN-001_2024-01-01T00:00:00Z', {'station_id': 'VN-HN-001', 'country': 'VN', 'city': 'Hanoi', 'region': 'NORTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 52.7, 'pm10': 76.1, 'aqi': 143, 'location': {'lat': 21.0285, 'lon': 105.8542}})
quality {'input': 803, 'eligible': 803, 'skipped_hours': 0, 'missing_or_invalid_pm25': 0, 'missing_or_invalid_pm10': 59, 'skipped_observations': 0}
documents openaq OAQ-7441 59
documents open_meteo VN-HN-001 744
seconds aggregation=1.112 publication=0.221 total=1.332
PASS replay identical IDs, count and all fields 803
removed aqi_batch_sandbox_869e874d-9789-4197-a67b-11f98e1ee33d
dataset seconds including reference, replay and verification 6.486
input hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/aq
independent eligible 10920 by source/station [(('open_meteo', 'VN-CT-001'), 2184), (('open_meteo', 'VN-DN-001'), 2184), (('open_meteo', 'VN-HCM-001'), 2184), (('open_meteo', 'VN-HN-001'), 2184), (('open_meteo', 'VN-HP-001'), 2184)]
created aqi_batch_sandbox_10ce9f7d-3728-4b02-984c-0ec207a2b962
mapping {'aqi': 'integer', 'city': 'keyword', 'country': 'keyword', 'hour_ts': 'date', 'location': 'geo_point', 'pm10': 'double', 'pm25': 'double', 'region': 'keyword', 'station_id': 'keyword'}
quality {'input': 10920, 'eligible': 10920, 'skipped_hours': 0, 'missing_or_invalid_pm25': 0, 'missing_or_invalid_pm10': 0, 'skipped_observations': 0}
documents open_meteo VN-CT-001 2184
documents open_meteo VN-DN-001 2184
documents open_meteo VN-HCM-001 2184
documents open_meteo VN-HN-001 2184
documents open_meteo VN-HP-001 2184
seconds aggregation=1.235 publication=0.854 total=2.090
PASS histogram buckets 2184 geo 10m hits 2184
sample ('VN-CT-001_2024-01-01T00:00:00Z', {'station_id': 'VN-CT-001', 'country': 'VN', 'city': 'Can Tho', 'region': 'SOUTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 12.3, 'pm10': 19.2, 'aqi': 51, 'location': {'lat': 10.0452, 'lon': 105.7469}})
sample ('VN-DN-001_2024-01-01T00:00:00Z', {'station_id': 'VN-DN-001', 'country': 'VN', 'city': 'Da Nang', 'region': 'CENTRAL', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 15.2, 'pm10': 29.2, 'aqi': 58, 'location': {'lat': 16.0544, 'lon': 108.2022}})
sample ('VN-HCM-001_2024-01-01T00:00:00Z', {'station_id': 'VN-HCM-001', 'country': 'VN', 'city': 'Ho Chi Minh City', 'region': 'SOUTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 35.9, 'pm10': 52.3, 'aqi': 102, 'location': {'lat': 10.7769, 'lon': 106.7009}})
sample ('VN-HN-001_2024-01-01T00:00:00Z', {'station_id': 'VN-HN-001', 'country': 'VN', 'city': 'Hanoi', 'region': 'NORTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 52.7, 'pm10': 76.1, 'aqi': 143, 'location': {'lat': 21.0285, 'lon': 105.8542}})
sample ('VN-HP-001_2024-01-01T00:00:00Z', {'station_id': 'VN-HP-001', 'country': 'VN', 'city': 'Hai Phong', 'region': 'NORTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 30.2, 'pm10': 45.4, 'aqi': 89, 'location': {'lat': 20.8449, 'lon': 106.6881}})
quality {'input': 10920, 'eligible': 10920, 'skipped_hours': 0, 'missing_or_invalid_pm25': 0, 'missing_or_invalid_pm10': 0, 'skipped_observations': 0}
documents open_meteo VN-CT-001 2184
documents open_meteo VN-DN-001 2184
documents open_meteo VN-HCM-001 2184
documents open_meteo VN-HN-001 2184
documents open_meteo VN-HP-001 2184
seconds aggregation=0.964 publication=0.729 total=1.693
PASS replay identical IDs, count and all fields 10920
dataset seconds including reference, replay and verification 5.273
retained demo aqi_batch_sandbox_10ce9f7d-3728-4b02-984c-0ec207a2b962
PASS unchanged pre-existing open index stats 12 and template, production present False
PASS integration total seconds 21.601
~~~

## Integration cuối với lỗi Bulk thật và replay

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/hourly.ps1 -Docker $d > "$env:TEMP\p3-final.log" 2> "$env:TEMP\p3-final.err"; exit $LASTEXITCODE
~~~

Exit code 0

~~~text
ES green nodes 1
heap used percent 78 max bytes 536870912
template aqi_batch_hourly_tpl ['aqi_batch_*']
Spark workers=1 cores=2 used=0 memory_MiB=2048
Spark 3.5.3 master spark://spark-master:7077 shuffle 2
created aqi_batch_sandbox_a1fc91b2-a817-425b-8a5d-95c247c09dff
mapping {'aqi': 'integer', 'city': 'keyword', 'country': 'keyword', 'hour_ts': 'date', 'location': 'geo_point', 'pm10': 'double', 'pm25': 'double', 'region': 'keyword', 'station_id': 'keyword'}
PASS detected partial response permanent bulk failure id=OAQ-7441_2024-01-31T23:00:00Z status=400
PASS recovered by replaying corrected synthetic documents
removed aqi_batch_sandbox_a1fc91b2-a817-425b-8a5d-95c247c09dff
PASS synthetic UTC offsets/month boundary, independent means, AQI, nulls, metadata and ID conflicts {'input': 9, 'eligible': 3, 'skipped_hours': 1, 'missing_or_invalid_pm25': 5, 'missing_or_invalid_pm10': 5, 'skipped_observations': 4}
input hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq
independent eligible 803 by source/station [(('open_meteo', 'VN-HN-001'), 744), (('openaq', 'OAQ-7441'), 59)]
created aqi_batch_sandbox_5b284262-dec8-4bf9-bdf4-f9813748299d
mapping {'aqi': 'integer', 'city': 'keyword', 'country': 'keyword', 'hour_ts': 'date', 'location': 'geo_point', 'pm10': 'double', 'pm25': 'double', 'region': 'keyword', 'station_id': 'keyword'}
quality {'input': 803, 'eligible': 803, 'skipped_hours': 0, 'missing_or_invalid_pm25': 0, 'missing_or_invalid_pm10': 59, 'skipped_observations': 0}
documents openaq OAQ-7441 59
documents open_meteo VN-HN-001 744
seconds aggregation=1.607 publication=0.308 total=1.915
PASS histogram buckets 744 geo 10m hits 744
sample ('OAQ-7441_2024-01-02T07:00:00Z', {'station_id': 'OAQ-7441', 'country': 'VN', 'city': 'Hanoi', 'region': 'NORTH', 'hour_ts': '2024-01-02T07:00:00Z', 'pm25': 29.0, 'pm10': None, 'aqi': 87, 'location': {'lat': 21.0215, 'lon': 105.8188}})
sample ('VN-HN-001_2024-01-01T00:00:00Z', {'station_id': 'VN-HN-001', 'country': 'VN', 'city': 'Hanoi', 'region': 'NORTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 52.7, 'pm10': 76.1, 'aqi': 143, 'location': {'lat': 21.0285, 'lon': 105.8542}})
quality {'input': 803, 'eligible': 803, 'skipped_hours': 0, 'missing_or_invalid_pm25': 0, 'missing_or_invalid_pm10': 59, 'skipped_observations': 0}
documents openaq OAQ-7441 59
documents open_meteo VN-HN-001 744
seconds aggregation=1.066 publication=0.189 total=1.255
PASS replay identical IDs, count and all fields 803
removed aqi_batch_sandbox_5b284262-dec8-4bf9-bdf4-f9813748299d
dataset seconds including reference, replay and verification 5.548
input hdfs://namenode:9000/data/batch-tests/ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/aq
independent eligible 10920 by source/station [(('open_meteo', 'VN-CT-001'), 2184), (('open_meteo', 'VN-DN-001'), 2184), (('open_meteo', 'VN-HCM-001'), 2184), (('open_meteo', 'VN-HN-001'), 2184), (('open_meteo', 'VN-HP-001'), 2184)]
created aqi_batch_sandbox_f3daea39-fd97-4f13-9640-a9c36d0327f8
mapping {'aqi': 'integer', 'city': 'keyword', 'country': 'keyword', 'hour_ts': 'date', 'location': 'geo_point', 'pm10': 'double', 'pm25': 'double', 'region': 'keyword', 'station_id': 'keyword'}
quality {'input': 10920, 'eligible': 10920, 'skipped_hours': 0, 'missing_or_invalid_pm25': 0, 'missing_or_invalid_pm10': 0, 'skipped_observations': 0}
documents open_meteo VN-CT-001 2184
documents open_meteo VN-DN-001 2184
documents open_meteo VN-HCM-001 2184
documents open_meteo VN-HN-001 2184
documents open_meteo VN-HP-001 2184
seconds aggregation=1.225 publication=0.704 total=1.929
PASS histogram buckets 2184 geo 10m hits 2184
sample ('VN-CT-001_2024-01-01T00:00:00Z', {'station_id': 'VN-CT-001', 'country': 'VN', 'city': 'Can Tho', 'region': 'SOUTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 12.3, 'pm10': 19.2, 'aqi': 51, 'location': {'lat': 10.0452, 'lon': 105.7469}})
sample ('VN-DN-001_2024-01-01T00:00:00Z', {'station_id': 'VN-DN-001', 'country': 'VN', 'city': 'Da Nang', 'region': 'CENTRAL', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 15.2, 'pm10': 29.2, 'aqi': 58, 'location': {'lat': 16.0544, 'lon': 108.2022}})
sample ('VN-HCM-001_2024-01-01T00:00:00Z', {'station_id': 'VN-HCM-001', 'country': 'VN', 'city': 'Ho Chi Minh City', 'region': 'SOUTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 35.9, 'pm10': 52.3, 'aqi': 102, 'location': {'lat': 10.7769, 'lon': 106.7009}})
sample ('VN-HN-001_2024-01-01T00:00:00Z', {'station_id': 'VN-HN-001', 'country': 'VN', 'city': 'Hanoi', 'region': 'NORTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 52.7, 'pm10': 76.1, 'aqi': 143, 'location': {'lat': 21.0285, 'lon': 105.8542}})
sample ('VN-HP-001_2024-01-01T00:00:00Z', {'station_id': 'VN-HP-001', 'country': 'VN', 'city': 'Hai Phong', 'region': 'NORTH', 'hour_ts': '2024-01-01T00:00:00Z', 'pm25': 30.2, 'pm10': 45.4, 'aqi': 89, 'location': {'lat': 20.8449, 'lon': 106.6881}})
quality {'input': 10920, 'eligible': 10920, 'skipped_hours': 0, 'missing_or_invalid_pm25': 0, 'missing_or_invalid_pm10': 0, 'skipped_observations': 0}
documents open_meteo VN-CT-001 2184
documents open_meteo VN-DN-001 2184
documents open_meteo VN-HCM-001 2184
documents open_meteo VN-HN-001 2184
documents open_meteo VN-HP-001 2184
seconds aggregation=1.149 publication=0.718 total=1.867
PASS replay identical IDs, count and all fields 10920
removed aqi_batch_sandbox_f3daea39-fd97-4f13-9640-a9c36d0327f8
dataset seconds including reference, replay and verification 5.183
PASS unchanged pre-existing open index stats 13 and template, production present False
PASS integration total seconds 21.338
~~~

## Truy vấn chỉ đọc trên demo

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; $index="aqi_batch_sandbox_10ce9f7d-3728-4b02-984c-0ec207a2b962"
& $d exec -e PYTHONPATH=/opt/spark-jobs:/opt/spark-jobs/batch aq-spark-master python3 /opt/tests/batch/hourly_query.py $index
~~~

Exit code 0

~~~text
documents 10920
{
  "total": {
    "value": 2184,
    "relation": "eq"
  },
  "max_score": null,
  "hits": [
    {
      "_index": "aqi_batch_sandbox_10ce9f7d-3728-4b02-984c-0ec207a2b962",
      "_id": "VN-HN-001_2024-01-01T00:00:00Z",
      "_score": null,
      "_source": {
        "station_id": "VN-HN-001",
        "hour_ts": "2024-01-01T00:00:00Z",
        "pm25": 52.7,
        "pm10": 76.1,
        "aqi": 143,
        "location": {
          "lat": 21.0285,
          "lon": 105.8542
        }
      },
      "sort": [
        1704067200000
      ]
    },
    {
      "_index": "aqi_batch_sandbox_10ce9f7d-3728-4b02-984c-0ec207a2b962",
      "_id": "VN-HN-001_2024-01-01T01:00:00Z",
      "_score": null,
      "_source": {
        "station_id": "VN-HN-001",
        "hour_ts": "2024-01-01T01:00:00Z",
        "pm25": 57.5,
        "pm10": 82.9,
        "aqi": 152,
        "location": {
          "lat": 21.0285,
          "lon": 105.8542
        }
      },
      "sort": [
        1704070800000
      ]
    },
    {
      "_index": "aqi_batch_sandbox_10ce9f7d-3728-4b02-984c-0ec207a2b962",
      "_id": "VN-HN-001_2024-01-01T02:00:00Z",
      "_score": null,
      "_source": {
        "station_id": "VN-HN-001",
        "hour_ts": "2024-01-01T02:00:00Z",
        "pm25": 48.8,
        "pm10": 71.2,
        "aqi": 134,
        "location": {
          "lat": 21.0285,
          "lon": 105.8542
        }
      },
      "sort": [
        1704074400000
      ]
    }
  ]
}
~~~

## Chạy CLI riêng và dọn sandbox

~~~powershell
$d=(Get-ChildItem "$env:LOCALAPPDATA\Programs" -Recurse -Filter docker.exe | Select-Object -First 1).FullName; $env:Path="$(Split-Path $d);$env:Path"; powershell -ExecutionPolicy Bypass -File tests/batch/hourly.ps1 -Docker $d -InputPath hdfs://namenode:9000/data/batch-tests/ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq > "$env:TEMP\p3-cli.log" 2> "$env:TEMP\p3-cli.err"; exit $LASTEXITCODE
~~~

Exit code 0

~~~text
ES green nodes 1
heap used percent 29 max bytes 536870912
template aqi_batch_hourly_tpl ['aqi_batch_*']
Spark workers=1 cores=2 used=0 memory_MiB=2048
ES green nodes 1
heap used percent 31 max bytes 536870912
template aqi_batch_hourly_tpl ['aqi_batch_*']
created aqi_batch_sandbox_ddbb29cb-c1ee-4c9f-8e6c-b943f3c38ed1
mapping {'aqi': 'integer', 'city': 'keyword', 'country': 'keyword', 'hour_ts': 'date', 'location': 'geo_point', 'pm10': 'double', 'pm25': 'double', 'region': 'keyword', 'station_id': 'keyword'}
quality {'input': 803, 'eligible': 803, 'skipped_hours': 0, 'missing_or_invalid_pm25': 0, 'missing_or_invalid_pm10': 59, 'skipped_observations': 0}
documents openaq OAQ-7441 59
documents open_meteo VN-HN-001 744
seconds aggregation=9.067 publication=0.363 total=9.430
removed aqi_batch_sandbox_ddbb29cb-c1ee-4c9f-8e6c-b943f3c38ed1
~~~

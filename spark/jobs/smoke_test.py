"""Isolated end-to-end infrastructure smoke test (run inside aq-spark-master):
1. Unit normalization checks (Open-Meteo km/h -> m/s, WAQI AQI != ug/m3).
2. Spark Standalone -> HDFS Parquet dynamic partition overwrite (isolated by run_id,
   with exact ID/value verification + untouched control partition + strict cleanup).
3. Kafka produce & consume round-trip via Spark Kafka connector (isolated by run_id).
4. Elasticsearch isolated alerts-smoke-<run_id> write + geo_point mapping check + strict cleanup.
"""

import base64
import json
import os
import sys
import urllib.error
import urllib.request
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def check(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(f"SMOKE CHECK FAILED: {message}")


def kmh_to_ms(kmh: float) -> float:
    return round(kmh / 3.6, 4)


def normalize_waqi_pm25_aqi(iaqi_pm25: int) -> dict:
    """WAQI reports pollutant AQI, NOT ug/m3 concentration."""
    return {
        "aqi": iaqi_pm25,
        "pm25": None,
        "raw_value": float(iaqi_pm25),
        "raw_unit": "us_epa_aqi",
    }


def es_request(method: str, path: str, payload=None):
    es_url = os.environ.get("ES_URL", "http://elasticsearch:9200").rstrip("/")
    es_pass = os.environ.get("ELASTIC_PASSWORD", "changeme")
    auth = "Basic " + base64.b64encode(f"elastic:{es_pass}".encode("utf-8")).decode("ascii")
    headers = {"Authorization": auth}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(f"{es_url}{path}", data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        body = resp.read().decode("utf-8")
        return resp.status, json.loads(body) if body else {}


def main():
    run_id = uuid.uuid4().hex[:10]
    hdfs_run_dir = f"hdfs://namenode:9000/data/smoke_test/run_{run_id}"
    hdfs_parquet = f"{hdfs_run_dir}/aq_parquet"
    es_index = f"alerts-smoke-{run_id}"
    print(f"Starting isolated smoke test run_id={run_id}")

    # ------------------------------------------------------------------
    # 1. Unit normalization checks
    # ------------------------------------------------------------------
    print("=== 1. Unit normalization checks ===")
    check(kmh_to_ms(36.0) == 10.0, f"Expected 10.0 m/s, got {kmh_to_ms(36.0)}")
    waqi_norm = normalize_waqi_pm25_aqi(120)
    check(
        waqi_norm["aqi"] == 120 and waqi_norm["pm25"] is None and waqi_norm["raw_unit"] == "us_epa_aqi",
        f"WAQI AQI leaked into pm25: {waqi_norm}",
    )
    print("  [OK] 36 km/h -> 10.0 m/s; WAQI AQI 120 != 120 ug/m3")

    # ------------------------------------------------------------------
    # 2. Spark Standalone -> HDFS Parquet (with control partition & ID checks)
    # 3. Kafka produce + consume round-trip (via spark-sql-kafka)
    # ------------------------------------------------------------------
    print("=== 2. Spark -> HDFS Parquet dynamic overwrite & control partition check ===")
    spark = (
        SparkSession.builder.appName(f"air-quality-smoke-{run_id}")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    hdfs_created = False
    hdfs_cleanup_err = None
    try:
        fixture_path = "/opt/tests/fixtures/sample_aq.jsonl"
        df = spark.read.json(fixture_path)
        total_raw = df.count()
        check(total_raw == 6, f"Expected 6 fixture rows, got {total_raw}")

        faults_rows = df.filter((F.col("pm25") < 0) | (F.col("pm25") > 1000)).select("event_id", "pm25").collect()
        fault_ids = {r["event_id"] for r in faults_rows}
        check(
            fault_ids == {"vn-dn-001_1797148800"},
            f"Expected exact fault ID {{'vn-dn-001_1797148800'}}, got {fault_ids}",
        )

        valid = (
            df.filter((F.col("pm25") >= 0) & (F.col("pm25") <= 1000))
            .withColumn("ts", F.to_timestamp("event_time"))
            .withColumn("year", F.year("ts"))
            .withColumn("month", F.month("ts"))
            .select("event_id", "station_id", "country", "year", "month", "pm25")
        )
        expected_valid = {
            "vn-hn-001_1797148800": 45.0,
            "vn-hn-001_1797149100": 210.0,
            "vn-hcm-001_1797148800": 28.5,
            "th-bkk-001_1797148800": 62.0,
            "sg-001_1797148800": 14.0,
        }

        # Write a control partition (LA / 2025 / 11) that MUST survive subsequent dynamic overwrites
        control_id = f"la-vte-control_{run_id}"
        control_df = spark.createDataFrame(
            [(control_id, "LA-VTE-001", "LA", 2025, 11, 31.5)],
            ["event_id", "station_id", "country", "year", "month", "pm25"],
        )
        control_df.write.mode("overwrite").partitionBy("country", "year", "month").parquet(hdfs_parquet)
        hdfs_created = True

        # Write 2026/12 partitions TWICE to verify dynamic overwrite:
        # - no duplicates in 2026/12
        # - control partition LA/2025/11 remains untouched
        expected_all = dict(expected_valid)
        expected_all[control_id] = 31.5

        for run_idx in (1, 2):
            valid.write.mode("overwrite").partitionBy("country", "year", "month").parquet(hdfs_parquet)
            reloaded_rows = spark.read.parquet(hdfs_parquet).select("event_id", "pm25").collect()
            check(
                len(reloaded_rows) == len(expected_all),
                f"Run {run_idx}: expected {len(expected_all)} rows, got {len(reloaded_rows)}",
            )
            reloaded_map = {r["event_id"]: float(r["pm25"]) for r in reloaded_rows}
            check(
                reloaded_map == expected_all,
                f"Run {run_idx}: reloaded IDs/values mismatch: got {reloaded_map}, expected {expected_all}",
            )

        print("  [OK] HDFS Parquet dynamic overwrite verified (5 exact IDs + 1 untouched control partition, 0 duplicates)")

        # ------------------------------------------------------------------
        # 3. Kafka produce & consume round-trip via Spark Kafka connector
        # ------------------------------------------------------------------
        print("=== 3. Kafka produce & consume round-trip (topic raw.aq) ===")
        probe_key = f"SMOKE-{run_id}"
        probe_payload = json.dumps(
            {
                "event_id": f"smoke_{run_id}",
                "station_id": probe_key,
                "country": "VN",
                "city": "Hanoi",
                "lat": 21.0285,
                "lon": 105.8542,
                "event_time": "2026-12-13T08:00:00Z",
                "pm25": 45.0,
                "aqi": 124,
                "source": "smoke_test",
                "is_simulated": True,
            }
        )
        kafka_in = spark.createDataFrame([(probe_key, probe_payload)], ["key", "value"])
        (
            kafka_in.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
            .write.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("topic", "raw.aq")
            .save()
        )
        kafka_out = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "raw.aq")
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value")
            .filter(F.col("key") == probe_key)
            .collect()
        )
        check(
            len(kafka_out) == 1 and kafka_out[0]["value"] == probe_payload,
            f"Kafka round-trip failed for key={probe_key}, got {len(kafka_out)} records",
        )
        print(f"  [OK] Kafka produce/consume verified on 'raw.aq' (key={probe_key})")
    finally:
        if hdfs_created:
            try:
                hadoop_conf = spark._jsc.hadoopConfiguration()
                path_obj = spark._jvm.org.apache.hadoop.fs.Path(hdfs_run_dir)
                fs = path_obj.getFileSystem(hadoop_conf)
                deleted = fs.delete(path_obj, True)
                if not deleted:
                    hdfs_cleanup_err = f"HDFS delete returned False for {hdfs_run_dir}"
            except Exception as exc:
                hdfs_cleanup_err = f"HDFS cleanup error for {hdfs_run_dir}: {exc}"
        spark.stop()

    if hdfs_cleanup_err:
        raise RuntimeError(hdfs_cleanup_err)

    # ------------------------------------------------------------------
    # 4. Elasticsearch isolated index write + geo_point mapping check + strict cleanup
    # ------------------------------------------------------------------
    print(f"=== 4. Elasticsearch geo_point check (index '{es_index}') ===")
    smoke_alert = {
        "alert_id": f"VN-HN-001_{run_id}_ZSCORE_SPIKE",
        "station_id": "VN-HN-001",
        "country": "VN",
        "city": "Hanoi",
        "location": {"lat": 21.0285, "lon": 105.8542},
        "window_start": "2026-12-13T08:00:00Z",
        "window_end": "2026-12-13T08:05:00Z",
        "detected_at": "2026-12-13T08:05:12Z",
        "alert_type": "ZSCORE_SPIKE",
        "severity": "HIGH",
        "metric": "pm25",
        "observed_value": 210.0,
        "aqi": 260,
        "is_simulated": True,
        "message": f"Smoke test alert {run_id}",
    }
    es_created = False
    es_cleanup_err = None
    try:
        es_request("PUT", f"/{es_index}/_doc/smoke-{run_id}?refresh=true", payload=smoke_alert)
        es_created = True
        _, mapping = es_request("GET", f"/{es_index}/_mapping/field/location")
        loc_type = mapping[es_index]["mappings"]["location"]["mapping"]["location"]["type"]
        check(loc_type == "geo_point", f"Expected geo_point for {es_index}, got {loc_type}")
        print(f"  [OK] Elasticsearch '{es_index}' auto-mapped location as geo_point")
    finally:
        if es_created:
            try:
                es_request("DELETE", f"/{es_index}")
            except Exception as exc:
                es_cleanup_err = f"Elasticsearch cleanup failed for {es_index}: {exc}"

    if es_cleanup_err:
        raise RuntimeError(es_cleanup_err)

    print(f"\nSMOKE TEST PASSED 100% (run_id={run_id})!")


if __name__ == "__main__":
    main()

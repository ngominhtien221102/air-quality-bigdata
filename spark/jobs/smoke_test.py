"""End-to-end infrastructure smoke test (run inside aq-spark-master):
1. Unit normalization checks (Open-Meteo km/h -> m/s, WAQI AQI != ug/m3).
2. Spark Standalone -> HDFS Parquet dynamic partition overwrite idempotency check.
3. Elasticsearch alerts-smoke write + geo_point template verification + cleanup.
"""

import base64
import json
import os
import sys
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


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
    print("=== 1. Unit normalization assertions ===")
    assert kmh_to_ms(36.0) == 10.0, f"Expected 10.0 m/s, got {kmh_to_ms(36.0)}"
    waqi_norm = normalize_waqi_pm25_aqi(120)
    assert waqi_norm["aqi"] == 120 and waqi_norm["pm25"] is None, f"WAQI AQI leaked into pm25: {waqi_norm}"
    print("  [OK] 36 km/h -> 10.0 m/s; WAQI AQI 120 != 120 ug/m3")

    print("=== 2. Spark Standalone -> HDFS Parquet idempotency test ===")
    spark = (
        SparkSession.builder.appName("air-quality-infra-smoke-test")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    try:
        fixture_path = "/opt/tests/fixtures/sample_aq.jsonl"
        hdfs_out = "hdfs://namenode:9000/data/smoke_test/aq_parquet"

        df = spark.read.json(fixture_path)
        total_raw = df.count()
        assert total_raw == 6, f"Expected 6 fixture rows, got {total_raw}"

        # Filter sensor faults BEFORE pollution analytics (SCHEMA_CONTRACT Section 7)
        faults = df.filter((F.col("pm25") < 0) | (F.col("pm25") > 1000))
        valid = (
            df.filter((F.col("pm25") >= 0) & (F.col("pm25") <= 1000))
            .withColumn("ts", F.to_timestamp("event_time"))
            .withColumn("year", F.year("ts"))
            .withColumn("month", F.month("ts"))
        )
        assert faults.count() == 1, f"Expected 1 sensor fault row, got {faults.count()}"
        assert valid.count() == 5, f"Expected 5 valid rows, got {valid.count()}"

        # Write twice to verify dynamic partition overwrite does not duplicate rows
        for run_idx in (1, 2):
            valid.write.mode("overwrite").partitionBy("country", "year", "month").parquet(hdfs_out)
            reloaded = spark.read.parquet(hdfs_out)
            cnt = reloaded.count()
            assert cnt == 5, f"Run {run_idx}: expected 5 rows in HDFS Parquet, got {cnt}"
        print("  [OK] HDFS Parquet dynamic partition overwrite verified (5 valid rows, 1 fault filtered, 0 duplicates)")
    finally:
        spark.stop()

    print("=== 3. Elasticsearch geo_point template verification ===")
    smoke_alert = {
        "alert_id": "VN-HN-001_20261213T080500Z_ZSCORE_SPIKE",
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
        "message": "Smoke test alert",
    }
    try:
        es_request("PUT", "/alerts-smoke/_doc/smoke-1?refresh=true", payload=smoke_alert)
        _, mapping = es_request("GET", "/alerts-smoke/_mapping/field/location")
        loc_type = mapping["alerts-smoke"]["mappings"]["location"]["mapping"]["location"]["type"]
        assert loc_type == "geo_point", f"Expected geo_point, got {loc_type}"
        print("  [OK] Elasticsearch 'alerts-smoke' auto-mapped location as geo_point")
    finally:
        try:
            es_request("DELETE", "/alerts-smoke")
        except Exception:
            pass

    print("\nSMOKE TEST PASSED 100%!")


if __name__ == "__main__":
    main()

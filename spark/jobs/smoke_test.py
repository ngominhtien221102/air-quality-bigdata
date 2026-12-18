"""Isolated end-to-end infrastructure smoke test (run inside aq-spark-master):
1. Unit normalization checks (Open-Meteo km/h -> m/s, WAQI AQI != ug/m3).
2. Spark Standalone -> HDFS Parquet dynamic partition overwrite (isolated by run_id,
   actual Parquet file replication==1 check, exact ID/value checks + control partition + strict cleanup).
3. Kafka produce & consume round-trip on dedicated topic `smoke.probe` (1h retention, never pollutes `raw.aq`).
4. Spark Executor -> Elasticsearch `_bulk` write via shared `es_sink` module into `alerts-smoke-<run_id>`,
   verifying `geo_point` mapping AND `green` index health + strict cleanup (even on partial error).
"""

import base64
import json
import os
import sys
import urllib.error
import urllib.request
import uuid

sys.path.insert(0, "/opt/spark-jobs")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from es_sink import write_partition_to_es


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


def es_request(method: str, path: str, payload=None, allow_404: bool = False):
    es_url = os.environ.get("ES_URL", "http://elasticsearch:9200").rstrip("/")
    es_pass = os.environ.get("ELASTIC_PASSWORD", "changeme")
    auth = "Basic " + base64.b64encode(f"elastic:{es_pass}".encode("utf-8")).decode("ascii")
    headers = {"Authorization": auth}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(f"{es_url}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = resp.read().decode("utf-8")
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        if allow_404 and exc.code == 404:
            return 404, None
        raise


def alert_row_to_doc(r) -> dict:
    return {
        "alert_id": r["alert_id"],
        "station_id": r["station_id"],
        "country": r["country"],
        "city": r["city"],
        "location": {"lat": float(r["lat"]), "lon": float(r["lon"])},
        "window_start": r["window_start"],
        "window_end": r["window_end"],
        "detected_at": r["detected_at"],
        "alert_type": r["alert_type"],
        "severity": r["severity"],
        "metric": r["metric"],
        "observed_value": float(r["observed_value"]),
        "aqi": int(r["aqi"]),
        "is_simulated": bool(r["is_simulated"]),
        "message": r["message"],
    }


def main():
    run_id = uuid.uuid4().hex[:10]
    hdfs_run_dir = f"hdfs://namenode:9000/data/smoke_test/run_{run_id}"
    hdfs_parquet = f"{hdfs_run_dir}/aq_parquet"
    es_index = f"alerts-smoke-{run_id}"
    es_url = os.environ.get("ES_URL", "http://elasticsearch:9200").rstrip("/")
    es_pass = os.environ.get("ELASTIC_PASSWORD", "changeme")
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
    # 2. Spark -> HDFS Parquet (actual file replication==1, control partition, exact IDs)
    # 3. Kafka produce + consume on dedicated `smoke.probe` topic
    # 4. Spark foreachPartition -> Elasticsearch `_bulk` via shared `es_sink`
    # ------------------------------------------------------------------
    print("=== 2. Spark -> HDFS Parquet dynamic overwrite & actual file replication check ===")
    spark = (
        SparkSession.builder.appName(f"air-quality-smoke-{run_id}")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    hdfs_cleanup_err = None
    es_cleanup_err = None
    es_attempted = False
    try:
        fixture_path = "/opt/tests/fixtures/sample_aq.jsonl"
        df = spark.read.json(fixture_path)
        check(df.count() == 6, f"Expected 6 fixture rows, got {df.count()}")

        faults_rows = df.filter((F.col("pm25") < 0) | (F.col("pm25") > 1000)).select("event_id").collect()
        fault_ids = {r["event_id"] for r in faults_rows}
        check(fault_ids == {"vn-dn-001_1797148800"}, f"Unexpected fault IDs: {fault_ids}")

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

        control_id = f"la-vte-control_{run_id}"
        control_df = spark.createDataFrame(
            [(control_id, "LA-VTE-001", "LA", 2025, 11, 31.5)],
            ["event_id", "station_id", "country", "year", "month", "pm25"],
        )
        control_df.write.mode("overwrite").partitionBy("country", "year", "month").parquet(hdfs_parquet)

        expected_all = dict(expected_valid)
        expected_all[control_id] = 31.5
        for run_idx in (1, 2):
            valid.write.mode("overwrite").partitionBy("country", "year", "month").parquet(hdfs_parquet)
            reloaded_rows = spark.read.parquet(hdfs_parquet).select("event_id", "pm25").collect()
            check(len(reloaded_rows) == len(expected_all), f"Run {run_idx}: row count mismatch")
            reloaded_map = {r["event_id"]: float(r["pm25"]) for r in reloaded_rows}
            check(reloaded_map == expected_all, f"Run {run_idx}: reloaded IDs/values mismatch")

        # Verify ACTUAL replication factor of written Parquet files on HDFS (not just config!)
        hadoop_conf = spark._jsc.hadoopConfiguration()
        parquet_path = spark._jvm.org.apache.hadoop.fs.Path(hdfs_parquet)
        fs = parquet_path.getFileSystem(hadoop_conf)
        files_iter = fs.listFiles(parquet_path, True)
        parquet_files = 0
        while files_iter.hasNext():
            fstatus = files_iter.next()
            name = fstatus.getPath().getName()
            if name.endswith(".parquet"):
                parquet_files += 1
                actual_repl = int(fstatus.getReplication())
                check(actual_repl == 1, f"HDFS file {name} has actual replication={actual_repl}, expected 1")
        check(parquet_files >= 1, "No .parquet files found in HDFS output directory")
        print(
            f"  [OK] HDFS Parquet verified ({parquet_files} files with actual replication=1, "
            "5 exact IDs + 1 untouched control partition, 0 duplicates)"
        )

        # ------------------------------------------------------------------
        # 3. Kafka produce & consume on dedicated `smoke.probe` topic
        # ------------------------------------------------------------------
        print("=== 3. Kafka produce & consume round-trip (dedicated topic 'smoke.probe') ===")
        probe_key = f"SMOKE-{run_id}"
        probe_payload = json.dumps({"event_id": f"smoke_{run_id}", "station_id": probe_key, "is_simulated": True})
        kafka_in = spark.createDataFrame([(probe_key, probe_payload)], ["key", "value"])
        (
            kafka_in.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
            .write.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("topic", "smoke.probe")
            .save()
        )
        kafka_out = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "smoke.probe")
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value")
            .filter(F.col("key") == probe_key)
            .collect()
        )
        check(
            len(kafka_out) == 1 and kafka_out[0]["value"] == probe_payload,
            f"Kafka round-trip failed on smoke.probe for key={probe_key}",
        )
        print(f"  [OK] Kafka produce/consume verified on 'smoke.probe' (key={probe_key})")

        # ------------------------------------------------------------------
        # 4. Spark Executor -> Elasticsearch `_bulk` via shared `es_sink`
        # ------------------------------------------------------------------
        print(f"=== 4. Spark -> Elasticsearch _bulk via es_sink (index '{es_index}') ===")
        alert_df = spark.createDataFrame(
            [
                (
                    f"VN-HN-001_{run_id}_ZSCORE_SPIKE",
                    "VN-HN-001",
                    "VN",
                    "Hanoi",
                    21.0285,
                    105.8542,
                    "2026-12-13T08:00:00Z",
                    "2026-12-13T08:05:00Z",
                    "2026-12-13T08:05:12Z",
                    "ZSCORE_SPIKE",
                    "HIGH",
                    "pm25",
                    210.0,
                    260,
                    True,
                    f"Spark bulk smoke alert {run_id}",
                )
            ],
            [
                "alert_id", "station_id", "country", "city", "lat", "lon",
                "window_start", "window_end", "detected_at", "alert_type",
                "severity", "metric", "observed_value", "aqi", "is_simulated", "message",
            ],
        )
        es_attempted = True
        alert_df.foreachPartition(
            lambda it: write_partition_to_es(
                it,
                index_name=es_index,
                to_doc_fn=alert_row_to_doc,
                id_field="alert_id",
                es_url=es_url,
                es_password=es_pass,
                batch_size=100,
                refresh=True,
            )
        )

        _, mapping = es_request("GET", f"/{es_index}/_mapping/field/location")
        loc_type = mapping[es_index]["mappings"]["location"]["mapping"]["location"]["type"]
        check(loc_type == "geo_point", f"Expected geo_point for {es_index}, got {loc_type}")

        _, health = es_request("GET", f"/_cluster/health/{es_index}")
        idx_status = health.get("status")
        check(idx_status == "green", f"Expected green index status (number_of_replicas=0), got {idx_status!r}")
        print(f"  [OK] Spark -> ES _bulk verified via es_sink: index='{es_index}', mapping=geo_point, status={idx_status}")
    finally:
        # Always attempt HDFS run_dir cleanup if it exists (even after partial failure)
        try:
            hadoop_conf = spark._jsc.hadoopConfiguration()
            path_obj = spark._jvm.org.apache.hadoop.fs.Path(hdfs_run_dir)
            fs = path_obj.getFileSystem(hadoop_conf)
            if fs.exists(path_obj):
                if not fs.delete(path_obj, True):
                    hdfs_cleanup_err = f"HDFS delete returned False for {hdfs_run_dir}"
        except Exception as exc:
            hdfs_cleanup_err = f"HDFS cleanup error for {hdfs_run_dir}: {exc}"
        spark.stop()
        # Always attempt ES index cleanup if write was attempted (ignore 404 if index was never created)
        if es_attempted:
            try:
                es_request("DELETE", f"/{es_index}", allow_404=True)
            except Exception as exc:
                es_cleanup_err = f"Elasticsearch cleanup failed for {es_index}: {exc}"

    if hdfs_cleanup_err:
        raise RuntimeError(hdfs_cleanup_err)
    if es_cleanup_err:
        raise RuntimeError(es_cleanup_err)

    print(f"\nSMOKE TEST PASSED 100% (run_id={run_id})!")


if __name__ == "__main__":
    main()

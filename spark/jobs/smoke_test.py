"""Isolated end-to-end infrastructure smoke test (run inside aq-spark-master):
1. Unit normalization checks (Open-Meteo km/h -> m/s, WAQI AQI != ug/m3).
2. Spark Standalone -> HDFS Parquet dynamic partition overwrite (isolated by run_id,
   replication=1, exact ID/value checks + untouched control partition + strict cleanup).
3. Kafka produce & consume round-trip on dedicated topic `smoke.probe` (never pollutes `raw.aq`).
4. Spark Executor -> Elasticsearch `_bulk` HTTP write into isolated `alerts-smoke-<run_id>`,
   verifying `geo_point` mapping AND `green` index health (number_of_replicas=0) + strict cleanup.
"""

import base64
import json
import os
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


def es_request(method: str, path: str, payload=None, raw_body: bytes = None, content_type: str = "application/json"):
    es_url = os.environ.get("ES_URL", "http://elasticsearch:9200").rstrip("/")
    es_pass = os.environ.get("ELASTIC_PASSWORD", "changeme")
    auth = "Basic " + base64.b64encode(f"elastic:{es_pass}".encode("utf-8")).decode("ascii")
    headers = {"Authorization": auth}
    data = raw_body
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
    if data is not None:
        headers["Content-Type"] = content_type
    req = urllib.request.Request(f"{es_url}{path}", data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        body = resp.read().decode("utf-8")
        return resp.status, json.loads(body) if body else {}


def write_partition_to_es_bulk(rows_iter, index_name: str, es_url: str, es_pass: str):
    """Standard Spark -> Elasticsearch 8.17 sink using Bulk HTTP API inside foreachPartition."""
    lines = []
    for r in rows_iter:
        doc = {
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
        lines.append(json.dumps({"index": {"_index": index_name, "_id": doc["alert_id"]}}))
        lines.append(json.dumps(doc))
    if not lines:
        return
    body = ("\n".join(lines) + "\n").encode("utf-8")
    auth = "Basic " + base64.b64encode(f"elastic:{es_pass}".encode("utf-8")).decode("ascii")
    req = urllib.request.Request(
        f"{es_url.rstrip('/')}/_bulk?refresh=true",
        data=body,
        headers={"Authorization": auth, "Content-Type": "application/x-ndjson"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        res = json.loads(resp.read().decode("utf-8"))
        if res.get("errors"):
            raise RuntimeError(f"Elasticsearch bulk write errors: {res}")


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
    # 2. Spark -> HDFS Parquet (replication=1, control partition, exact IDs)
    # 3. Kafka produce + consume on dedicated `smoke.probe` topic
    # 4. Spark foreachPartition -> Elasticsearch `_bulk` write
    # ------------------------------------------------------------------
    print("=== 2. Spark -> HDFS Parquet dynamic overwrite & control partition check ===")
    spark = (
        SparkSession.builder.appName(f"air-quality-smoke-{run_id}")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    hdfs_created = False
    hdfs_cleanup_err = None
    es_created = False
    es_cleanup_err = None
    try:
        repl = spark.sparkContext._jsc.hadoopConfiguration().get("dfs.replication")
        check(repl == "1", f"Expected Spark dfs.replication=1, got {repl!r}")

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
        hdfs_created = True

        expected_all = dict(expected_valid)
        expected_all[control_id] = 31.5
        for run_idx in (1, 2):
            valid.write.mode("overwrite").partitionBy("country", "year", "month").parquet(hdfs_parquet)
            reloaded_rows = spark.read.parquet(hdfs_parquet).select("event_id", "pm25").collect()
            check(len(reloaded_rows) == len(expected_all), f"Run {run_idx}: row count mismatch")
            reloaded_map = {r["event_id"]: float(r["pm25"]) for r in reloaded_rows}
            check(reloaded_map == expected_all, f"Run {run_idx}: reloaded IDs/values mismatch")

        print("  [OK] HDFS Parquet verified (dfs.replication=1, 5 exact IDs + 1 untouched control partition, 0 duplicates)")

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
        # 4. Spark Executor -> Elasticsearch `_bulk` write + green + geo_point check
        # ------------------------------------------------------------------
        print(f"=== 4. Spark -> Elasticsearch _bulk write (index '{es_index}') ===")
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
        alert_df.foreachPartition(lambda it: write_partition_to_es_bulk(it, es_index, es_url, es_pass))
        es_created = True

        _, mapping = es_request("GET", f"/{es_index}/_mapping/field/location")
        loc_type = mapping[es_index]["mappings"]["location"]["mapping"]["location"]["type"]
        check(loc_type == "geo_point", f"Expected geo_point for {es_index}, got {loc_type}")

        _, health = es_request("GET", f"/_cluster/health/{es_index}")
        idx_status = health.get("status")
        check(idx_status == "green", f"Expected green index status (number_of_replicas=0), got {idx_status!r}")
        print(f"  [OK] Spark -> ES _bulk verified: index='{es_index}', mapping=geo_point, status={idx_status}")
    finally:
        if hdfs_created:
            try:
                hadoop_conf = spark._jsc.hadoopConfiguration()
                path_obj = spark._jvm.org.apache.hadoop.fs.Path(hdfs_run_dir)
                fs = path_obj.getFileSystem(hadoop_conf)
                if not fs.delete(path_obj, True):
                    hdfs_cleanup_err = f"HDFS delete returned False for {hdfs_run_dir}"
            except Exception as exc:
                hdfs_cleanup_err = f"HDFS cleanup error for {hdfs_run_dir}: {exc}"
        spark.stop()
        if es_created:
            try:
                es_request("DELETE", f"/{es_index}")
            except Exception as exc:
                es_cleanup_err = f"Elasticsearch cleanup failed for {es_index}: {exc}"

    if hdfs_cleanup_err:
        raise RuntimeError(hdfs_cleanup_err)
    if es_cleanup_err:
        raise RuntimeError(es_cleanup_err)

    print(f"\nSMOKE TEST PASSED 100% (run_id={run_id})!")


if __name__ == "__main__":
    main()

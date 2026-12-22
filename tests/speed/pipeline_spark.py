"""Spark check for speed_layer.classify() + window_stats() on a batch DataFrame (no Kafka needed).

docker exec aq-spark-master /opt/spark/bin/spark-submit --master local[2] /opt/tests/speed/pipeline_spark.py
"""
import datetime as dt
import json
import sys

sys.path.insert(0, "/opt/spark-jobs")

from pyspark.sql import SparkSession, functions as F  # noqa: E402

from speed import speed_layer as sl  # noqa: E402

spark = (SparkSession.builder.appName("SpeedPipelineCheck")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

KTS = dt.datetime(2026, 12, 13, 8, 4, 0)


def rec(**kw):
    r = {"event_id": "vn-hn-001_1", "station_id": "VN-HN-001", "country": "VN", "city": "Hanoi",
         "lat": 21.0285, "lon": 105.8542, "event_time": "2026-12-13T08:01:00Z", "pm25": 40.0, "aqi": 112,
         "pm10": 60.0, "source": "simulator", "is_simulated": True}
    r.update(kw)
    return json.dumps(r)


cases = [
    ("ok", rec()),
    ("ok_dup", rec()),                                                     # exact replay -> collapsed
    ("ok2", rec(event_id="vn-hn-001_2", event_time="2026-12-13T08:02:00Z", pm25=60.0, aqi=153)),
    ("ok_lower", rec(event_id="", station_id=" vn-hn-001 ", country="vn", event_time="2026-12-13T08:03:00Z", pm25=50.0)),
    ("ok_waqi", rec(station_id="VN-HN-001-WAQI", pm25=None, aqi=160, source="waqi_api", is_simulated=False)),
    ("fault_neg", rec(station_id="VN-DN-001", pm25=-5.0, aqi=None)),
    ("fault_big", rec(station_id="VN-DN-001", pm25=1500.0, aqi=None)),
    ("bad_json", "{not json"),
    ("missing_station_id", rec(station_id=None)),
    ("missing_station_id2", rec(station_id="   ")),
    ("bad_event_time", rec(event_time="hom qua")),
    ("country_out_of_scope", rec(station_id="SG-001", country="SG")),
    ("country_out_of_scope2", rec(station_id="SMOKE-1", country=None)),
    ("bad_coordinates", rec(lat=200.0)),
    ("no_measurement", rec(pm25=None, aqi=None)),
    ("future_event_time", rec(event_time="2026-12-13T09:30:00Z")),
]
expected = {"ok": "ok", "ok_dup": "ok", "ok2": "ok", "ok_lower": "ok", "ok_waqi": "ok",
            "fault_neg": "sensor_fault", "fault_big": "sensor_fault"}
raw = spark.createDataFrame([(name, js.encode("utf-8"), KTS) for name, js in cases],
                            "name string, value binary, timestamp timestamp")
tagged = sl.classify(sl.parse(raw), ["VN"]).cache()
got = {r.name: r.reason for r in tagged.join(raw.select("name", F.col("value").cast("string").alias("json")), "json")
       .select("name", "reason").collect()}
fails = []
for name, _ in cases:
    want = expected.get(name, name.rstrip("2"))
    if got.get(name) != want:
        fails.append(f"{name}: want {want} got {got.get(name)}")
print("REASONS", dict(sorted(got.items())))

good = tagged.where("reason = 'ok'")
stats = {r.station_id: r for r in sl.window_stats(sl.window_aggregate(good, "10 minutes", "5 minutes")).collect()}
hn = stats["VN-HN-001"]
print("HN window", hn.asDict())
if not (hn.n_events == 3 and hn.n_pm25 == 3 and abs(hn.pm25 - 50.0) < 1e-9
        and hn.pm25_min == 40.0 and hn.pm25_max == 60.0
        and str(hn.window_start) == "2026-12-13 08:00:00"):
    fails.append(f"HN window stats wrong: {hn}")
waqi = stats["VN-HN-001-WAQI"]
if not (waqi.pm25 is None and waqi.aqi_reported == 160 and waqi.is_simulated is False):
    fails.append(f"WAQI window wrong: {waqi}")
faults = sl.fault_aggregate(tagged.where("reason = 'sensor_fault'"), "10 minutes", "5 minutes").collect()
if not (len(faults) == 1 and faults[0].n_bad == 2 and faults[0].bad_min == -5.0 and faults[0].bad_max == 1500.0):
    fails.append(f"fault aggregate wrong: {faults}")

if fails:
    print("FAIL\n  " + "\n  ".join(fails))
    sys.exit(1)
print(f"PASS spark pipeline check: {len(cases)} records, {len(got)} classified, windows + faults correct")

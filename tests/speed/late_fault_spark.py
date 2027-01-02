import datetime as dt
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "/opt/spark-jobs")

from pyspark.sql import SparkSession

from speed import speed_layer as sl

spark = (SparkSession.builder.appName("SpeedLateFaultCheck")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

NOW = dt.datetime(2026, 12, 13, 9, 0, tzinfo=dt.timezone.utc)


def fault(station, minutes_ago, simulated):
    at = NOW - dt.timedelta(minutes=minutes_ago)
    value = {"station_id": station, "country": "VN", "city": "x", "lat": 21.0, "lon": 105.8,
             "event_time": at.strftime("%Y-%m-%dT%H:%M:%SZ"), "pm25": -5.0,
             "source": "simulator" if simulated else "open_meteo", "is_simulated": simulated}
    return json.dumps(value).encode("utf-8"), NOW


arrivals = [[fault("VN-DN-001", 0, True), fault("VN-CT-001", 0, False)],
            [fault("VN-DN-001", 0, True)],
            [fault("VN-HN-001", 60, False), fault("VN-HP-001", 20, True)],
            [fault("VN-HUE-001", 150, False)]]


def stations(simulated, watermark):
    folder = Path(tempfile.mkdtemp())
    schema = "value binary, timestamp timestamp"
    (folder / "in").mkdir()
    found = set()
    raw = spark.readStream.schema(schema).parquet(f"file://{folder}/in")
    query = (sl.fault_windows(raw, ["VN"], simulated, watermark, "5 minutes").writeStream.outputMode("update")
             .foreachBatch(lambda df, _: found.update(r.station_id for r in df.collect()))
             .option("checkpointLocation", f"file://{folder}/checkpoint").start())
    for rows in arrivals:
        spark.createDataFrame(rows, schema).coalesce(1).write.mode("append").parquet(f"file://{folder}/in")
        query.processAllAvailable()
    query.stop()
    return found


got = {"real": stations(False, "90 minutes"), "simulated": stations(True, "10 minutes")}
want = {"real": {"VN-CT-001", "VN-HN-001"}, "simulated": {"VN-DN-001"}}
if got != want:
    print(f"FAIL want {want} got {got}")
    sys.exit(1)
print("PASS late real faults are kept, faults past each limit are dropped")

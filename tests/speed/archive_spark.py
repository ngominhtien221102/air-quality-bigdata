import datetime as dt
import json
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "/opt/spark-jobs")

from pyspark.sql import SparkSession

from speed import speed_layer as sl

spark = (SparkSession.builder.appName("SpeedArchiveCheck")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

DAY = dt.datetime(2026, 12, 25, 23, 59, tzinfo=dt.timezone.utc)
REAL = {"station_id": "VN-HN-001", "source": "open_meteo", "is_simulated": False}
WEATHER = {"station_id": "VN-HN-001", "source": "open_meteo", "temp_c": 19.5}


def message(topic, partition, offset, value, minutes=0):
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return topic, partition, offset, DAY + dt.timedelta(minutes=minutes), text.encode("utf-8")


def frame(rows):
    return spark.createDataFrame(rows, "topic string, partition int, offset long, timestamp timestamp, value binary")


root = Path(tempfile.mkdtemp())
save = sl.make_archive_handler("file://" + str(root))


def saved():
    return {folder.relative_to(root).as_posix(): sorted(part.read_text(encoding="utf-8").splitlines())
            for folder in root.glob("*/*/*") if folder.is_dir() for part in folder.glob("part-*")}


first = [message("raw.aq", 0, 10, REAL),
         message("raw.aq", 0, 11, dict(REAL, source="simulator", is_simulated=True)),
         message("raw.aq", 0, 12, {"station_id": "VN-HN-001", "source": "simulator"}),
         message("raw.aq", 0, 13, dict(REAL, city="Hà Nội")),
         message("raw.aq", 2, 5, "{broken"),
         message("raw.aq", 1, 7, json.dumps(REAL, indent=1), minutes=2),
         message("raw.wx", 0, 3, WEATHER)]
expected = {
    "live_aq/date=2026-12-25/0.10-13_2.5-5": sorted([json.dumps(REAL), first[3][4].decode("utf-8"), "{broken"]),
    "live_aq/date=2026-12-26/1.7-7": [json.dumps(REAL, indent=1).replace("\n", " ")],
    "live_wx/date=2026-12-25/0.3-3": [json.dumps(WEATHER)],
}
fails = []


def check(name, condition):
    print("PASS" if condition else "FAIL", name)
    if not condition:
        fails.append(name)


try:
    save(frame(first), 0)
    check("real readings are saved by topic and day, simulated ones are not", saved() == expected)
    check("one line per message", json.loads(saved()["live_aq/date=2026-12-26/1.7-7"][0]) == REAL)
    save(frame(first), 0)
    check("a repeated batch replaces its own files", saved() == expected)
    save(frame([message("raw.aq", 0, 14, REAL)]), 1)
    check("the next batch adds a folder", saved() == {**expected, "live_aq/date=2026-12-25/0.14-14": [json.dumps(REAL)]})
    save(frame([message("raw.aq", 0, 15, dict(REAL, is_simulated=True))]), 2)
    check("nothing is written for simulated data only", len(saved()) == 4)
finally:
    shutil.rmtree(str(root), ignore_errors=True)
print("ALL PASS" if not fails else "FAILED: " + ", ".join(fails))
sys.exit(1 if fails else 0)

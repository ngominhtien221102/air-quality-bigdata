"""End-to-end checks over bounded cached data. Never alter AQ or published paths."""
import json
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from unittest.mock import patch
from zipfile import ZipFile

from pyspark.sql import functions as F
import weather_job as wx

STATIONS = ["VN-HN-001", "VN-DN-001", "VN-HCM-001", "VN-CT-001", "VN-HP-001"]
QUARTER = "ee7121cd-ae30-4a74-a402-9c6ee0210de5"
MIXED = "ceab4b35ec2a4abb9c5473c0ddd9a151"
spark = wx.session()
sc = spark.sparkContext
Path = sc._jvm.org.apache.hadoop.fs.Path
sandbox = sys.argv[1]
base = wx.sandbox_root(sandbox)
fs = Path(base).getFileSystem(sc._jsc.hadoopConfiguration())


def write(root, name, data):
    dest = Path(root + "/raw/openmeteo_wx/" + name)
    stream = fs.create(dest, True)
    try:
        stream.write(bytearray(data))
    finally:
        stream.close()


def contents(path):
    return sorted((f.getPath().toString(), f.getLen(), f.getModificationTime())
                  for f in fs.listStatus(Path(path)) if f.getPath().getName().endswith(".parquet"))


def compare_join(weather):
    aq = spark.read.parquet(wx.sandbox_root(QUARTER) + "/parquet/aq").where("source='open_meteo'")
    wx.unique(aq)
    wx.unique(weather)
    assert dict(aq.dtypes)["event_time"] == dict(weather.dtypes)["event_time"] == "timestamp"
    left = aq.select(*wx.KEY, F.lit(1).alias("aq"))
    right = weather.select(*wx.KEY, F.lit(1).alias("wx"))
    joined = left.join(right, wx.KEY, "full").cache()
    summary = (joined.groupBy("station_id", F.date_format("event_time","yyyy-MM").alias("month"))
               .agg(F.count("aq").alias("aq"), F.count("wx").alias("wx"),
                    F.count(F.col("aq") * F.col("wx")).alias("matched"))
               .orderBy("station_id", "month").collect())
    print("station month AQ WX matched AQ_only WX_only rate_pct")
    for r in summary:
        print(r.station_id, r.month, r.aq, r.wx, r.matched, r.aq-r.matched, r.wx-r.matched,
              round(100*r.matched/r.aq, 3) if r.aq else None)
    n, m, matches = sum(r.aq for r in summary), sum(r.wx for r in summary), sum(r.matched for r in summary)
    assert n == aq.count() and m == weather.count()
    assert joined.count() == n + m - matches
    print("PASS exact join no multiplication", n, m, matches, "AQ_only", n-matches, "WX_only", m-matches)
    assert matches == n == m and len(summary) == len(STATIONS)*3
    joined.unpersist()
    mixed = spark.read.parquet(wx.sandbox_root(MIXED) + "/parquet/aq")
    wx.unique(mixed)
    stats = mixed.join(right, wx.KEY, "left").groupBy("source").agg(
        F.count("*").alias("input"), F.count("wx").alias("matched")).collect()
    assert sum(r.input for r in stats) == mixed.count()
    print("mixed left join", sorted((r.source,r.input,r.matched,r.input-r.matched) for r in stats))
    by_source = {r.source:r for r in stats}
    assert by_source["openaq"].matched == 0
    assert by_source["open_meteo"].matched == by_source["open_meteo"].input
    try:
        wx.unique(aq.select(*wx.KEY).union(aq.select(*wx.KEY).limit(1)))
        raise AssertionError("duplicate AQ allowed")
    except ValueError as exc:
        assert str(exc) == "duplicate key"
    print("PASS duplicate key rejected before join")


def real():
    print("REAL", base)
    expected = {}
    with ZipFile("/tmp/" + sandbox + ".zip") as archive:
        for name in archive.namelist():
            if "/" in name or not name.endswith(".jsonl"):
                raise ValueError(name)
            data = archive.read(name)
            print("input", name, len(data.splitlines()), len(data))
            write(base, name, data)
            for line in data.splitlines():
                rec = json.loads(line)
                key = rec["station_id"], int(datetime.fromisoformat(rec["event_time"].replace("Z","+00:00")).timestamp())
                assert key not in expected
                expected[key] = tuple(rec.get(f) for f in ("city","lat","lon","source", *wx.FIELDS))
    start = time.perf_counter()
    targets = [wx.run(spark, sandbox, "VN", "2024-"+month, STATIONS) for month in ("01","02","03")]
    print("ETL seconds", round(time.perf_counter()-start, 3))
    root = base + "/parquet/wx"

    def read():
        spark.catalog.refreshByPath(root)
        result = spark.read.parquet(root)
        assert dict(result.dtypes) == dict(station_id="string", event_time="timestamp", city="string",
            lat="double", lon="double", source="string", country="string", year="int", month="int",
            **{f:"double" for f in wx.FIELDS})
        return result

    def verify(frame):
        assert frame.count() == len(expected)
        for row in frame.withColumn("epoch", F.col("event_time").cast("long")).collect():
            assert (row.country,row.year,row.month) == ("VN",2024,datetime.fromtimestamp(row.epoch,timezone.utc).month)
            assert expected[row.station_id,row.epoch] == tuple(row[f] for f in ("city","lat","lon","source",*wx.FIELDS))

    before = read()
    wx.unique(before)
    verify(before)
    other = [contents(t) for t in targets[1:]]
    wx.run(spark, sandbox, "VN", "2024-01", STATIONS)
    assert other == [contents(t) for t in targets[1:]]
    after = read()
    verify(after)
    print("PASS full JSONL equality, wind unchanged, schema", after.dtypes)
    print("PASS January replay, unchanged February and March files")
    for target in targets:
        for path, size, _ in contents(target):
            print("HDFS", path, "bytes", size)
    print("missing total", after.agg(*[(F.count("*")-F.count(f)).alias(f) for f in wx.FIELDS]).first())
    compare_join(after)


def synthetic():
    sid = uuid.uuid4().hex
    root = wx.sandbox_root(sid)
    print("SYNTHETIC", root)
    station = "VN-HN-001"
    raw = dict(city="Hanoi",station_id=station,country="VN",lat=21.0285,lon=105.8542,
               temp_c=18.,humidity_pct=90,wind_speed_ms=1.3611,wind_dir_deg=73,precip_mm=0.,source="open_meteo")
    observations = [dict(raw, event_time=f"2024-02-{day:02}T{hour:02}:00:00Z")
                    for day in range(1,30) for hour in range(24)]

    def upload(name, rows):
        write(root, name+".jsonl", "\n".join(r if isinstance(r,str) else json.dumps(r) for r in rows).encode())

    def execute(allow=False):
        return wx.run(spark, sid, "VN", "2024-02", [station], allow)

    upload("full", observations)
    upload("overlap", [observations[0],dict(observations[1],temp_c=None,pressure=1),
                       dict(observations[2],humidity_pct=130),"{",dict(observations[3],station_id="unknown")])
    target = execute()
    rejects = spark.read.parquet(root + "/batch/wx/rejects/*")
    reasons = Counter((r.status, r.reject_reason) for r in rejects.collect())
    assert reasons == {("partial","unsupported:pressure"):1, ("partial","invalid_range:humidity_pct"):1,
                       ("full","invalid_json"):1, ("full","unknown_station"):1}
    print("PASS overlap reasons", reasons)
    original = contents(target)
    assert spark.read.parquet(target).count() == len(observations)

    def reject(message, allow=False):
        try:
            execute(allow)
            raise AssertionError("unsafe replacement")
        except ValueError as exc:
            assert message in str(exc), str(exc)
        assert contents(target) == original
        print("PASS blocked", message)

    upload("overlap", [dict(observations[0],temp_c=40)])
    reject("conflicting weather", True)
    upload("overlap", [])
    upload("full", [dict(observations[0],temp_c=None), *observations[1:]])
    reject("reduced coverage")
    upload("full", [])
    reject("empty", True)
    upload("full", observations[1:])
    reject("incomplete month")
    move = wx.rename
    moves = []

    def fail(fs, path, src, dst):
        moves.append((src,dst))
        if "/stage/" in src:
            raise IOError("injected")
        move(fs,path,src,dst)

    with patch.object(wx,"rename",fail):
        try:
            execute(True)
            raise AssertionError("rename failure expected")
        except IOError as exc:
            assert str(exc) == "injected"
    assert len(moves) == 3 and moves[-1] == (moves[0][1],target)
    assert original == contents(target)
    print("PASS backup restored after injected stage rename failure")
    execute(True)
    assert spark.read.parquet(target).count() == len(observations)-1
    print("PASS explicit shrink in synthetic sandbox only")


started = time.perf_counter()
real()
synthetic()
spark.stop()
print("PASS weather integration seconds", round(time.perf_counter()-started, 3))

import gzip
import json
import sys
import uuid
from time import perf_counter
from unittest.mock import patch
from zipfile import ZipFile

import job

spark = job.session()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext
Path = sc._jvm.org.apache.hadoop.fs.Path
fs = Path(job.ROOT).getFileSystem(sc._jsc.hadoopConfiguration())


def write(name, payload):
    stream = fs.create(Path(base + "/raw/" + name), True)
    try:
        stream.write(bytearray(payload))
    finally:
        stream.close()


def execute(source, month="01", **options):
    start = perf_counter()
    try:
        return job.run(spark, "VN", "2024-" + month, source, sandbox, **options)
    finally:
        print("elapsed_seconds", round(perf_counter() - start, 3))


def snapshot():
    spark.catalog.refreshByPath(root)
    return sorted(spark.read.parquet(root).collect())


def synthetic():
    global base, sandbox, root
    sandbox = uuid.uuid4().hex
    base = job.ROOT + "/batch-tests/" + sandbox
    root = base + "/parquet/aq"
    print("SYNTHETIC", base)
    record = dict(source="open_meteo", station_id="VN-HN-001", event_time="2024-01-02T07:00:00Z",
                  pm25=9, pm10=-1, co=0.2, aqi=50)
    lines = [json.dumps(record)] * 2 + ["{}", json.dumps(dict(record, station_id="unknown")),
        json.dumps(dict(record, event_time="2024-02-01T00:00:00Z", pm10=40))]
    write("openmeteo_aq/test.jsonl", "\n".join(lines).encode())
    header = "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value"
    rows = [header]
    for sensor, item in [(1,"pm25,ug/m3,10"), (1,"pm25,mg/m3,0.01"), (1,"pm25,ug/m3,30"),
                         (2,"pm25,ug/m3,10"), (3,"pm25,ug/m3,10"), (4,"co,ug/m3,300")]:
        rows.append(f'7441,{sensor},"HN, VN",2024-01-02T14:00:00+07:00,21,105,{item}')
    def upload(items):
        write("openaq/test.csv.gz", gzip.compress("\n".join(items).encode()))
    upload(rows + [rows[1].replace("14:00", "15:00")])
    with patch.object(job, "ROOT", base):
        try:
            job.run(spark, "VN", "2024-01", "all", None)
            raise AssertionError("unconfirmed initial publication")
        except ValueError as error:
            assert "confirm-complete" in str(error)
        assert not fs.exists(Path(root))
        print("PASS incomplete initial publication blocked with both sources present")
    target = execute("all")
    rejects = spark.read.parquet(base + "/batch/rejects/*")
    assert {(r.status, r.reject_reason):r["count"] for r in
            rejects.groupBy("status","reject_reason").count().collect()} == {
        ("partial","invalid_value:pm10"):2, ("full","unknown_station"):1, ("full","invalid_source"):1}
    data = snapshot()
    assert len(data) == 3
    r = next(x for x in data if x.station_id == "OAQ-7441" and x.event_time.hour == 7)
    assert (r.pm25, r.conflicts, r.co) == (40/3, 1, 0.3)
    assert any(x.station_id == "VN-HN-001" and x.pm10 is None and x.aqi == 50 for x in data)
    execute("all", "02")
    before = snapshot()
    assert {(x.country, x.year, x.month) for x in before} == {("VN",2024,1), ("VN",2024,2)}
    execute("all")
    assert snapshot() == before
    print("PASS replay, root columns, unaffected February")
    upload(rows)
    for source, month, reason in [("all","01","source shrink"), ("all","03","empty or missing source"),
                                  ("openaq","01","empty or missing source")]:
        try:
            execute(source, month, shrink=source=="openaq")
            raise AssertionError(reason)
        except ValueError as error:
            assert str(error) == reason
        assert snapshot() == before
        print("PASS rejected", source, month, reason)
    original = job.rename
    moves = []
    def fail_stage(fs, path, a, b):
        moves.append((a,b))
        if "/stage/" in a:
            raise IOError("simulated rename failure")
        original(fs,path,a,b)
    with patch.object(job, "rename", fail_stage):
        try:
            execute("all", shrink=True)
            raise AssertionError("expected failure")
        except IOError as error:
            assert str(error) == "simulated rename failure"
    assert len(moves) == 3 and moves[2] == (moves[0][1], target)
    assert snapshot() == before
    print("PASS backup restored")
    execute("all", shrink=True)
    assert len(snapshot()) == 3
    assert [r for r in snapshot() if r.month == 2] == [r for r in before if r.month == 2]
    print("PASS authorized shrink")
    fresh = dict(record, pm25=99, is_simulated=False)
    folder = "live_aq/date=2024-02-01/0.1-5"
    write(folder + "/part-0", "\n".join(json.dumps(r) for r in [
        fresh, dict(fresh, event_time="2024-01-31T23:00:00Z", pm25=12),
        dict(fresh, event_time="2024-01-31T23:00:00Z", pm25=12), dict(fresh, event_time="2024-02-01T00:00:00Z"),
        dict(fresh, source="waqi_api", station_id="VN-HN-001-WAQI", pm25=None),
        dict(fresh, event_time="2024-01-31T22:00:00Z", is_simulated=True)]).encode())
    live = [base + "/raw/" + folder + "/part-0"]
    execute("all", live=live)
    meteo = {str(r.event_time): r.pm25 for r in snapshot() if r.source == "open_meteo" and r.month == 1}
    assert meteo == {"2024-01-02 07:00:00": 9, "2024-01-31 23:00:00": 12}, meteo
    before = snapshot()
    execute("all", live=live)
    assert snapshot() == before
    print("PASS live readings fill gaps, downloaded history wins")


if len(sys.argv) > 1:
    with ZipFile(sys.argv[1]) as archive:
        for source in ("open_meteo", "openaq", "all"):
            sandbox = uuid.uuid4().hex
            base = job.ROOT + "/batch-tests/" + sandbox
            root = base + "/parquet/aq"
            print("REAL", source, base)
            for name in archive.namelist():
                if ".." in name or not name.startswith(("openmeteo_aq/", "openaq/")):
                    raise ValueError(name)
                if source == "all" or name.startswith(job.ADAPTERS[source][1] + "/"):
                    write(name, archive.read(name))
            target = execute(source)
            for f in fs.listStatus(Path(target)):
                print("HDFS", f.getPath().toString(), f.getLen())
            data = snapshot()
            expected = set(job.ADAPTERS) if source == "all" else {source}
            assert {r.source for r in data} == expected
            for key in sorted(expected):
                print(next(r for r in data if r.source == key))
            if source == "all":
                assert data == combined
            elif source == "open_meteo":
                combined = data
            else:
                combined = sorted(combined + data)
            print("PASS REAL", source, len(data))
synthetic()
print("PASS integration")

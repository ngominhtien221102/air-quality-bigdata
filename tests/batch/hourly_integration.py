"""Small real sandboxes only. Independently group raw Parquet on the driver for assertions."""
import math
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from time import perf_counter

from pyspark.sql import functions as F
from ingestion.normalizer import pm25_to_us_epa_aqi
from hourly import aggregate, validate
from hourly_document import serialize
from hourly_es import Sandbox, request, TEMPLATE
from hourly_job import publish, session

BASE = "hdfs://namenode:9000/data/batch-tests/"
QUARTER = BASE + "ee7121cd-ae30-4a74-a402-9c6ee0210de5/parquet/aq"
MIXED = BASE + "ceab4b35ec2a4abb9c5473c0ddd9a151/parquet/aq"


def synthetic(spark):
    def row(time, fine, coarse, station="VN-HN-001", source="open_meteo", city="Hanoi"):
        return (source, station, time, "VN", city, "NORTH", 21., 105., fine, coarse,
                0 if fine == 0 else 76)

    stamp = "2024-02-01T06:01:00+07:00"
    rows = [row(stamp, 0., None), row("2024-01-31T23:49:00Z", 24., 10.),
            row(stamp, None, 30.), row(stamp, -1., -1.), row(stamp, float("nan"), float("inf")),
            row("2024-02-01T07:00:00+07:00", 10., None),
            row("2024-02-01T01:01:00Z", None, 50.), row("2024-02-01T01:02:00Z", 1001., None),
            row(stamp, 7., 11., "OAQ-7441", "openaq")]

    def grouped(items):
        df = spark.createDataFrame(items, "source string, station_id string, time string, country string, "
                                   "city string, region string, lat double, lon double, pm25 double, pm10 double, aqi int")
        return aggregate(df.withColumn("event_time", F.to_timestamp("time")))

    groups = grouped(rows).cache()
    stats = validate(groups)
    assert stats == dict(input=9, eligible=3, skipped_hours=1, missing_or_invalid_pm25=5,
                         missing_or_invalid_pm10=5, skipped_observations=4), stats
    docs = dict(serialize(r) for r in groups.where("pm25 is not null").collect())
    assert len(docs) == 3
    combined = docs["VN-HN-001_2024-01-31T23:00:00Z"]
    assert (combined["pm25"], combined["pm10"], combined["aqi"]) == (12., 20., 56)
    assert docs["VN-HN-001_2024-02-01T00:00:00Z"]["pm10"] is None
    assert docs["OAQ-7441_2024-01-31T23:00:00Z"]["pm25"] == 7.
    # A real HTTP 200 bulk response with one successful item and one mapping error.
    partial = Sandbox()
    try:
        partial.create()
        valid, other = list(docs.items())[:2]
        try:
            partial.publish([valid, (other[0], dict(other[1], pm25="not-a-number"))])
            raise AssertionError("partial success reported as complete")
        except RuntimeError as exc:
            assert "status=400" in str(exc), exc
            print("PASS detected partial response", exc)
        request("POST", "/" + partial.name + "/_refresh")
        readback(partial.name, dict([valid]))
        partial.publish(docs.items())
        readback(partial.name, docs)
        print("PASS recovered by replaying corrected synthetic documents")
    finally:
        partial.cleanup()
    groups.unpersist()
    for bad, reason in [(row(stamp, 1., 2., city="Another"), "metadata"),
                        (row(stamp, 1., 2., source="openaq"), "collision")]:
        try:
            validate(grouped(rows + [bad]))
        except ValueError as exc:
            assert reason in str(exc)
        else:
            raise AssertionError(reason)
    print("PASS synthetic UTC offsets/month boundary, independent means, AQI, nulls, metadata and ID conflicts", stats)


def reference(spark, path):
    buckets = defaultdict(list)
    for r in spark.read.parquet(path).withColumn("epoch", F.col("event_time").cast("long")).collect():
        buckets[r.source, r.station_id, r.epoch // 3600].append(r)
    docs, counts = {}, Counter()
    for (source, station, hour), rows in buckets.items():
        fine = [r.pm25 for r in rows if r.pm25 is not None and 0 <= r.pm25 <= 1000]
        coarse = [r.pm10 for r in rows if r.pm10 is not None and math.isfinite(r.pm10) and r.pm10 >= 0]
        if not fine:
            continue
        ts = datetime.fromtimestamp(hour*3600, timezone.utc).strftime("%Y-%m-%dT%H:00:00Z")
        key = station + "_" + ts
        assert key not in docs
        first = rows[0]
        mean = math.fsum(fine)/len(fine)
        docs[key] = dict(station_id=station, country=first.country, city=first.city, region=first.region,
                         hour_ts=ts, pm25=mean, pm10=math.fsum(coarse)/len(coarse) if coarse else None,
                         aqi=pm25_to_us_epa_aqi(mean)[0], location=dict(lat=first.lat, lon=first.lon))
        counts[source, station] += 1
    print("independent eligible", len(docs), "by source/station", sorted(counts.items()))
    return docs


def search(name, query):
    result = request("POST", "/" + name + "/_search", query)
    assert not result["timed_out"] and not result["_shards"]["failed"]
    return result


def readback(name, expected):
    count = request("GET", "/" + name + "/_count")
    assert not count["_shards"]["failed"] and count["count"] == len(expected)
    docs = {}
    query = {"size":500, "sort":["hour_ts","station_id"]}
    while True:
        hits = search(name, query)["hits"]["hits"]
        for hit in hits:
            assert hit["_id"] not in docs and hit["_index"] == name
            docs[hit["_id"]] = hit["_source"]
        if len(hits) < query["size"]:
            break
        query["search_after"] = hits[-1]["sort"]
    assert docs.keys() == expected.keys()
    for key, doc in docs.items():
        assert set(doc) == set(expected[key])
        for field, value in expected[key].items():
            if field in ("pm25","pm10") and value is not None:
                assert math.isclose(doc[field], value, abs_tol=1e-10)
            else:
                assert doc[field] == value, (key, field)
    # Independently check two real examples against the applicable breakpoint intervals.
    for key, lower, upper, base in [("VN-HN-001_2024-01-01T00:00:00Z", 35.5, 55.4, 101),
                                    ("OAQ-7441_2024-01-02T07:00:00Z", 9.1, 35.4, 51)]:
        if key in docs:
            value = round(expected[key]["pm25"], 1)
            assert lower <= value <= upper
            assert docs[key]["aqi"] == round(base + 49 * (value - lower) / (upper - lower))
    return docs


def queries(name, eligible, docs):
    hours = {r.hour_ts:r["avg(pm25)"] for r in eligible.groupBy("hour_ts").avg("pm25").collect()}
    query = {"size":0, "aggs":{"hours":{"date_histogram":{"field":"hour_ts","fixed_interval":"1h",
             "time_zone":"UTC","min_doc_count":1,"format":"yyyy-MM-dd'T'HH:mm:ss'Z'"},
             "aggs":{"mean":{"avg":{"field":"pm25"}}}}}}
    buckets = search(name, query)["aggregations"]["hours"]["buckets"]
    assert {b["key_as_string"] for b in buckets} == hours.keys()
    for b in buckets:
        assert math.isclose(b["mean"]["value"], hours[b["key_as_string"]], abs_tol=1e-10)
    sample = next(iter(docs.values()))
    response = search(name, {"size":0, "track_total_hits":True, "query":{"geo_distance":{
        "distance":"10m", "location":sample["location"]}}})
    matches = response["hits"]["total"]["value"]
    assert matches == sum(doc["location"] == sample["location"] for doc in docs.values())
    print("PASS histogram buckets", len(hours), "geo 10m hits", matches)
    for station in sorted({doc["station_id"] for doc in docs.values()}):
        print("sample", next((k,d) for k,d in docs.items() if d["station_id"] == station))


def shared():
    indices = request("GET", "/_stats/docs,indexing?level=shards&expand_wildcards=open")["indices"]
    stats = {key:(v["uuid"], v["primaries"]["docs"]["count"], v["primaries"]["indexing"]["index_total"],
                  v["primaries"]["indexing"]["delete_total"],
                  sorted((shard, s["seq_no"]["max_seq_no"]) for shard, entries in v["shards"].items()
                         for s in entries if s["routing"]["primary"])) for key,v in indices.items() if ".otel-" not in key}
    return stats, request("GET", "/_index_template/" + TEMPLATE)


def integration(spark, path, keep):
    start = perf_counter()
    print("input", path, flush=True)
    expected = reference(spark, path)
    assert expected
    index = Sandbox()
    first = {}
    success = False

    def check(eligible, stats):
        assert stats["eligible"] == len(expected)
        docs = readback(index.name, expected)
        if first:
            assert first == docs
            print("PASS replay identical IDs, count and all fields", len(docs))
        else:
            first.update(docs)
            queries(index.name, eligible, docs)

    try:
        index.create()
        publish(spark, path, index, check)
        publish(spark, path, index, check)
        success = True
    finally:
        if not (keep and success):
            index.cleanup()
    print("dataset seconds including reference, replay and verification", round(perf_counter()-start, 3))
    return index.name


if __name__ == "__main__":
    started = perf_counter()
    before, template = shared()
    spark = session()
    print("Spark", spark.version, "master", spark.sparkContext.master, "shuffle", spark.conf.get("spark.sql.shuffle.partitions"))
    synthetic(spark)
    integration(spark, MIXED, False)
    retain = "--keep-demo" in sys.argv
    demo = integration(spark, QUARTER, retain)
    after, latest = shared()
    if retain:
        after.pop(demo)
        print("retained demo", demo)
    assert before == after and template == latest
    print("PASS unchanged pre-existing open index stats", len(before), "and template, production present", "aqi_batch_hourly" in before)
    spark.stop()
    print("PASS integration total seconds", round(perf_counter()-started, 3))

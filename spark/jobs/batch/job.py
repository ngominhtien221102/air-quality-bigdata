import argparse
import csv
import json
import math
import re
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from ingestion.normalizer import pm25_to_us_epa_aqi, build_event_id
from ingestion.stations_catalog import ASEAN_BENCHMARK_CITIES, VIETNAM_CITIES, OPENAQ_ASEAN_LOCATIONS

ROOT = "hdfs://namenode:9000/data"
LIVE = "live"
FIELDS = "pm25 pm10 no2 o3 so2 co".split()
CAT = {s["station_id"]: s for s in VIETNAM_CITIES + ASEAN_BENCHMARK_CITIES}
SCHEMA = ("source string, station_id string, event_time timestamp, event_id string, "
          "city string, region string, lat double, lon double, "
          + ", ".join(p + " double" for p in FIELDS) + ", aqi int, conflicts int")


def measure(p, v, unit):
    if p not in FIELDS:
        raise ValueError("unsupported_parameter")
    unit = unit.lower().strip().replace("³", "3").replace("µ", "u").replace("μ", "u")
    if unit not in ("mg/m3", "ug/m3"):
        raise ValueError("unsupported_unit")
    try:
        x = Decimal(str(v))
        if not x.is_finite() or x < 0 or x > 1e300:
            raise ValueError("invalid_value")
        x = x.scaleb(3 * (int(unit == "mg/m3") - int(p == "co")))
        if p == "pm25" and x > 1000:
            raise ValueError("invalid_value")
        return float(x)
    except InvalidOperation:
        raise ValueError("invalid_value")


def meteo(raw, sensor="model"):
    try:
        d = json.loads(raw)
    except ValueError:
        raise ValueError("invalid_json")
    if sensor == LIVE and isinstance(d, dict) and d.get("source") == "waqi_api":
        return None
    if not isinstance(d, dict) or d.get("source") != "open_meteo" or d.get("is_simulated"):
        raise ValueError("invalid_source")
    station = CAT.get(str(d.get("station_id")))
    return station, d.get("event_time"), [
        (p, d[p], "mg/m3" if p == "co" else "ug/m3")
        for p in FIELDS if d.get(p) is not None], sensor


def live_meteo(raw):
    return meteo(raw, LIVE)


def openaq(raw):
    try:
        fields = next(csv.reader([raw], strict=True))
    except csv.Error:
        raise ValueError("invalid_csv")
    if fields == "location_id sensors_id location datetime lat lon parameter units value".split():
        return None
    if len(fields) != 9:
        raise ValueError("invalid_csv")
    loc, sensor, _, stamp, _, _, p, unit, value = fields
    station = OPENAQ_ASEAN_LOCATIONS.get(int(loc)) if re.fullmatch("[0-9]{1,12}", loc) else None
    if not sensor.strip():
        raise ValueError("missing_sensor")
    return station, stamp, [(p.lower(), value, unit)], sensor.strip()


ADAPTERS = {"open_meteo": (meteo, "openmeteo_aq", "*.jsonl"),
            "openaq": (openaq, "openaq", "*.csv.gz")}
STATIONS = {**CAT, **{s["station_id"]: s for s in OPENAQ_ASEAN_LOCATIONS.values()}}


def parse(source, raw, country, period, adapter=None):
    try:
        row = (adapter or ADAPTERS[source][0])(raw)
        if row is None:
            return
        station, stamp, items, sensor = row
        if not station:
            raise ValueError("unknown_station")
        try:
            t = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
            if not t.tzinfo or t.microsecond:
                raise ValueError()
            t = t.astimezone(timezone.utc)
        except (ValueError, OverflowError):
            raise ValueError("invalid_time")
        if station["country"] != country or t.strftime("%Y-%m") != period:
            return
        good, errors = {}, []
        for p, value, unit in items:
            try:
                good[p] = measure(p, value, unit)
            except ValueError as error:
                errors.append(str(error) + ":" + p)
        if not good:
            raise ValueError(",".join(errors) or "no_measurements")
        if errors:
            yield ("partial", source, raw, ",".join(errors))
        yield ("ok", (source, station["station_id"], t), (sensor, good))
    except ValueError as error:
        yield ("full", source, raw, str(error))


def resolve(group):
    (source, sid, t), rows = group
    station = STATIONS[sid]
    values = {p: {} for p in FIELDS}
    duplicates = conflicts = 0
    rows = list(rows)
    downloaded = [row for row in rows if row[0] != LIVE]
    for sensor, measurements in downloaded or rows:
        for p, v in measurements.items():
            distinct = values[p].setdefault(sensor, set())
            duplicates += int(v in distinct)
            distinct.add(v)

    def average(numbers):
        return math.fsum(sorted(numbers)) / len(numbers)

    means = []
    for sensors in values.values():
        conflicts += sum(len(samples) > 1 for samples in sensors.values())
        means.append(average([average(v) for v in sensors.values()]) if sensors else None)
    aqi = pm25_to_us_epa_aqi(means[0])[0] if means[0] is not None else None
    return ((source, sid, t, build_event_id(sid, t.isoformat()),
            *(station[k] for k in ("city", "region", "lat", "lon")),
            *means, aqi, conflicts), duplicates)


def check_counts(old, new, shrink):
    print("counts", old, "->", new)
    if not new or old.keys() - new.keys():
        raise ValueError("empty or missing source")
    if not shrink and any(new[k] < n for k, n in old.items()):
        raise ValueError("source shrink")


def require_confirmation(sandbox, confirm_complete):
    if not sandbox and not confirm_complete:
        raise ValueError("production requires --confirm-complete")


def rename(fs, path, a, b):
    fs.mkdirs(path(b).getParent())
    if fs.exists(path(b)) or not fs.rename(path(a), path(b)):
        raise IOError(b)


def run(spark, country, period, source, sandbox, shrink=False, confirm_complete=False, routed=False, metrics=None,
        files=None, may_be_missing=(), live=()):
    if not re.fullmatch("[A-Z]{2}", country) or not re.fullmatch(r"\d{4}-(0[1-9]|1[012])", period):
        raise ValueError("invalid partition")
    base = ROOT
    if routed and not sandbox:
        raise ValueError("routed inputs are sandbox only")
    if sandbox:
        if not re.fullmatch("[a-z0-9_-]+", sandbox):
            raise ValueError("invalid sandbox")
        base += "/batch-tests/" + sandbox
    elif source != "all":
        raise ValueError("sandbox required")
    require_confirmation(sandbox, confirm_complete)
    from pyspark.sql import functions as F
    run_id = uuid.uuid4().hex
    print("run_id", run_id, flush=True)
    sc = spark.sparkContext
    inputs = []
    events = None
    for name, (_, folder, pattern) in ADAPTERS.items():
        if source in ("all", name):
            root = base + "/raw/" + folder
            if routed:
                root += f"/{country}_{period}"
            lines = spark.read.option("recursiveFileLookup", True).option(
                "pathGlobFilter", (files or {}).get(name, pattern)).text(root)
            if not routed:
                records = lines if name != "openaq" else lines.where(~F.col("value").startswith('"location_id",') &
                                                                   ~F.col("value").startswith("location_id,"))
                print("input", name, records.count())
            inputs.append(lines.rdd.flatMap(
                lambda r, n=name: parse(n, r.value, country, period)))
    if live:
        lines = spark.read.text(list(live))
        print("input live", len(live), "files,", lines.count(), "lines")
        inputs.append(lines.rdd.flatMap(lambda r: parse("open_meteo", r.value, country, period, live_meteo)))
    parsed = sc.union(inputs).persist()
    try:
        rejects = spark.createDataFrame(parsed.filter(lambda r: r[0] != "ok"),
            "status string, source string, raw_record string, reject_reason string")
        rejects = rejects.withColumn("run_id", F.lit(run_id)).withColumn("rejected_at", F.current_timestamp())
        rejects.write.parquet(base + "/batch/rejects/" + run_id)
        issues = rejects.groupBy("source", "status", "reject_reason").count().collect()
        print("rejects", issues)
        events = parsed.filter(lambda r: r[0] == "ok").map(lambda r: r[1:]).groupByKey().map(resolve).persist()
        duplicates = events.map(lambda r: (r[0][0], r[1])).reduceByKey(lambda a, b: a+b).collect()
        print("duplicates", duplicates)
        if metrics is not None:
            metrics.update(rejects=sum(r["count"] for r in issues), duplicates=sum(n for _,n in duplicates))
        df = spark.createDataFrame(events.keys(), SCHEMA)
        stage = base + "/batch/stage/" + run_id
        df.write.parquet(stage)
        candidate = spark.read.parquet(stage)
        if candidate.dtypes != df.dtypes:
            raise ValueError("schema mismatch")
        keys = ["source", "station_id", "event_time"]
        if candidate.groupBy(*keys).count().where("count > 1").take(1):
            raise ValueError("duplicate key")
        print("conflicts", candidate.groupBy("source").sum("conflicts").collect())
        year, month = period.split("-")
        target = f"{base}/parquet/aq/country={country}/year={year}/month={month}"
        backup = base + "/batch/backup/" + run_id
        path = sc._jvm.org.apache.hadoop.fs.Path
        fs = path(target).getFileSystem(sc._jsc.hadoopConfiguration())

        def counts(frame):
            return {r.source: r["count"] for r in frame.groupBy("source").count().collect()}

        def move(a, b):
            rename(fs, path, a, b)

        exists = fs.exists(path(target))
        old = counts(spark.read.parquet(target)) if exists else {}
        new = counts(candidate)
        check_counts(old, new, shrink)
        if not sandbox:
            for name, stations in [("open_meteo", CAT.values()), ("openaq", OPENAQ_ASEAN_LOCATIONS.values())]:
                if any(s["country"] == country for s in stations) and name not in {*new, *may_be_missing}:
                    raise ValueError("missing applicable source " + name)
        print("publish", target, backup, flush=True)
        if exists:
            move(target, backup)
        try:
            move(stage, target)
        except Exception:
            if exists and not fs.exists(path(target)):
                move(backup, target)
            raise
        return target
    finally:
        if events is not None:
            events.unpersist()
        parsed.unpersist()


def session():
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName("BatchAQ").config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.sql.shuffle.partitions", "4").getOrCreate())


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("country")
    cli.add_argument("period")
    cli.add_argument("--source", choices=["all", *ADAPTERS], default="all")
    cli.add_argument("--sandbox")
    cli.add_argument("--allow-shrink", dest="shrink", action="store_true")
    cli.add_argument("--confirm-complete", action="store_true")
    run(session(), **vars(cli.parse_args()))

"""Historical weather publication, in an isolated HDFS sandbox or (confirmed) to the shared /data/parquet/wx."""
import argparse
import calendar
from functools import reduce
import operator
import re
from time import perf_counter
import uuid

from pyspark.sql import SparkSession, functions as F
from job import ROOT, rename, require_confirmation
from weather_core import CATALOG, FIELDS, classify, consolidate

KEY = ["station_id", "event_time"]
SCHEMA = ("station_id string, event_time timestamp, city string, lat double, lon double, source string, "
          + ", ".join(f"{name} double" for name in FIELDS))


def session():
    spark = (SparkSession.builder.appName("WeatherBatchSandbox")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "true")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def sandbox_root(name):
    if not re.fullmatch("[a-z0-9_-]+", name):
        raise ValueError("invalid sandbox")
    return "hdfs://namenode:9000/data/batch-tests/" + name


def unique(frame):
    if frame.where("station_id is null or event_time is null").take(1):
        raise ValueError("null key")
    if frame.groupBy(*KEY).count().where("count > 1").take(1):
        raise ValueError("duplicate key")


def validate(candidate, expected_types, expected_rows, stations, period, prior, allow_shrink):
    if candidate.dtypes != expected_types:
        raise ValueError("schema mismatch")
    unique(candidate)
    counts = {r.station_id:r["count"] for r in candidate.groupBy("station_id").count().collect()}
    if not counts or sum(counts.values()) != expected_rows:
        raise ValueError("empty or incorrect row count")
    if set(counts) != set(stations):
        raise ValueError("unexpected station coverage")
    if candidate.where((F.date_format("event_time", "yyyy-MM") != period) |
                       (F.date_trunc("hour", "event_time") != F.col("event_time"))).take(1):
        raise ValueError("invalid UTC partition")
    year, month = map(int, period.split("-"))
    hours = 24 * calendar.monthrange(year, month)[1]
    print(period, "station_rows", sorted(counts.items()))
    if prior is None or not allow_shrink:
        if any(n != hours for n in counts.values()):
            raise ValueError("incomplete month")
    if prior is not None:
        if prior.dtypes != expected_types:
            raise ValueError("incompatible previous schema")
        unique(prior)
        loss = reduce(operator.or_, [F.col("old." + f).isNotNull() & F.col("new." + f).isNull()
                                    for f in FIELDS])
        losses = prior.alias("old").join(candidate.alias("new"), KEY, "left").where(
            F.col("new.source").isNull() | loss).count()
        print(period, "previous rows losing keys or values", losses)
        if losses and not allow_shrink:
            raise ValueError("reduced coverage")


def run(spark, sandbox, country, period, stations, allow_shrink=False, routed=False, metrics=None,
        confirm_complete=False, files="*.jsonl"):
    start = perf_counter()
    require_confirmation(sandbox, confirm_complete)
    if routed and not sandbox:
        raise ValueError("routed inputs are sandbox only")
    base = sandbox_root(sandbox) if sandbox else ROOT
    if not re.fullmatch("[A-Z]{2}", country) or not re.fullmatch("[1-9][0-9]{3}-(0[1-9]|1[012])", period):
        raise ValueError("invalid partition")
    if not stations or any(CATALOG.get(s, {}).get("country") != country for s in stations):
        raise ValueError("invalid station inventory")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    run_id = uuid.uuid4().hex
    year, month = period.split("-")
    target = f"{base}/parquet/wx/country={country}/year={year}/month={month}"
    root = base + "/batch/wx"
    stage = root + "/stage/" + run_id
    backup = root + "/backup/" + run_id
    path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path
    fs = path(target).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    print("run", run_id, target, "allow_shrink", allow_shrink, flush=True)
    raw = base + "/raw/openmeteo_wx" + (f"/{country}_{period}" if routed else "")
    lines = spark.read.option("recursiveFileLookup", True).option("pathGlobFilter", files).text(raw)
    parsed = lines.rdd.map(lambda r: classify(r.value, country, period)).persist()
    groups = (parsed.filter(lambda r: r[1] is not None).map(lambda r: (r[1], r))
              .groupByKey(2).map(consolidate).persist())
    try:
        statuses = dict(parsed.map(lambda r: r[0]).countByValue())
        accepted = statuses.get("ok", 0) + statuses.get("partial", 0)
        dup, merged, conflicts, conflict_rows = groups.map(
            lambda g: (g[1], g[3], int(bool(g[2])), len(g[2]))).fold(
                (0, 0, 0, 0), lambda a,b: tuple(x+y for x,y in zip(a,b)))
        print("scanned", sum(statuses.values()), "status", statuses, "duplicates", dup,
              "complementary", merged, "conflicting_keys", conflicts, "conflict_rows", conflict_rows)
        if metrics is not None:
            metrics.update(rejects=statuses.get("full", 0)+statuses.get("partial", 0), duplicates=dup)
        issues = parsed.filter(lambda r: r[0] in ("partial", "full")).map(lambda r: (r[0], r[3], r[4]))
        issues = issues.union(groups.flatMap(lambda g: [("conflict", raw, reason) for raw, reason in g[2]]))
        rejects = spark.createDataFrame(issues, "status string, raw_record string, reject_reason string")
        rejects = rejects.withColumn("run_id", F.lit(run_id)).withColumn("rejected_at", F.current_timestamp())
        rejects.write.parquet(root + "/rejects/" + run_id)
        print("rejects", rejects.groupBy("status", "reject_reason").count().collect())
        if conflicts:
            raise ValueError("conflicting weather observations")
        frame = spark.createDataFrame(groups.map(lambda g: g[0]), SCHEMA)
        frame.write.parquet(stage)
        saved = spark.read.parquet(stage)
        exists = fs.exists(path(target))
        prior = spark.read.parquet(target) if exists else None
        validate(saved, frame.dtypes, accepted-dup-merged, stations, period, prior, allow_shrink)
        print("missing", saved.agg(*[(F.count("*")-F.count(name)).alias(name) for name in FIELDS]).first().asDict())
        if exists:
            print("backup", backup, flush=True)
            rename(fs, path, target, backup)
        try:
            rename(fs, path, stage, target)
        except Exception:
            if exists and not fs.exists(path(target)):
                rename(fs, path, backup, target)
            raise
        print("published", period, "rows", accepted-dup-merged, "seconds", round(perf_counter()-start, 3))
        return target
    finally:
        groups.unpersist()
        parsed.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sandbox", help="omit to publish to /data/parquet/wx, with --confirm-complete")
    parser.add_argument("--confirm-complete", action="store_true")
    parser.add_argument("--country", required=True)
    parser.add_argument("--period", required=True)
    parser.add_argument("--stations", nargs="+", required=True)
    parser.add_argument("--allow-shrink", action="store_true")
    run(session(), **vars(parser.parse_args()))

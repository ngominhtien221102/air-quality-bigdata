"""Hourly batch sandbox runner. Each invocation owns one fresh index."""
import argparse
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

from hourly import aggregate, validate
from hourly_document import serialize
from hourly_es import Sandbox, preflight


def session():
    spark = (SparkSession.builder.appName("HourlyAQSandbox")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.ansi.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def publish(spark, path, sandbox, check=None):
    if not path.startswith("hdfs://namenode:9000/data/batch-tests/") or ".." in path:
        raise ValueError("sandbox HDFS input required")
    start = perf_counter()
    groups = aggregate(spark.read.parquet(path)).persist()
    try:
        stats = validate(groups)
        print("quality", stats)
        if not stats["eligible"]:
            raise ValueError("no eligible hours")
        eligible = groups.where("pm25 is not null")
        for row in eligible.groupBy("source", "station_id").count().orderBy("station_id").collect():
            print("documents", row.source, row.station_id, row["count"])
        aggregated = perf_counter()
        sandbox.publish(serialize(row) for row in eligible.toLocalIterator())
        published = perf_counter()
        print("seconds aggregation=%.3f publication=%.3f total=%.3f" %
              (aggregated-start, published-aggregated, published-start), flush=True)
        if check:
            check(eligible, stats)
    finally:
        groups.unpersist()


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("path")
    cli.add_argument("--keep-demo", action="store_true")
    args = cli.parse_args()
    preflight()
    spark = session()
    index = Sandbox()
    success = False
    try:
        index.create()
        publish(spark, args.path, index)
        success = True
    finally:
        if not (success and args.keep_demo):
            index.cleanup()
        spark.stop()

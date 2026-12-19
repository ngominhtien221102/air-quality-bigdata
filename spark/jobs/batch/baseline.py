"""UTC station baseline snapshots from the canonical AQ Parquet root."""
import argparse
from datetime import date

from pyspark.sql import SparkSession, functions as F

KEY = ["station_id", "hour_of_day"]
ACCURACY = 10000


def history(frame, countries=None, start=None, end=None):
    frame.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    if start and end and start >= end:
        raise ValueError("end must follow start")
    if countries:
        frame = frame.where(F.col("country").isin(countries))
    if start:
        frame = frame.where(F.col("event_time") >= F.lit(start).cast("timestamp"))
    if end:
        frame = frame.where(F.col("event_time") < F.lit(end).cast("timestamp"))
    if "is_simulated" in frame.columns:
        frame = frame.where(F.col("is_simulated") == False)
    return frame.where(
        F.col("source").isin("open_meteo", "openaq")
        & (F.length(F.trim("station_id")) > 0)
        & F.col("event_time").isNotNull()
        & F.col("pm25").between(0, 1000)
        & ~F.isnan("pm25")
    ).select("station_id", "source", F.hour("event_time").cast("short").alias("hour_of_day"), "pm25")


def aggregate(samples):
    collisions = samples.groupBy("station_id").agg(F.countDistinct("source").alias("n"))
    if collisions.where("n > 1").take(1):
        raise ValueError("station_id shared across sources")
    return samples.groupBy(*KEY).agg(
        F.avg("pm25").alias("mean_pm25"),
        F.coalesce(F.stddev_samp("pm25"), F.lit(0.0)).alias("std_pm25"),
        F.percentile_approx("pm25", 0.95, ACCURACY).alias("p95_pm25"),
        F.count("*").cast("int").alias("sample_count"),
    ).withColumn("updated_at", F.current_timestamp())


def run(spark, input_path, output_path, countries=None, start=None, end=None):
    from posixpath import normpath
    from urllib.parse import urlparse
    destination = normpath(urlparse(output_path).path)
    if destination == "/data/parquet/baseline" or destination.startswith("/data/parquet/baseline/"):
        raise ValueError("use publish_baseline.py for the canonical dataset")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    samples = history(spark.read.parquet(input_path), countries, start, end).persist()
    try:
        n = samples.count()
        if not n:
            raise ValueError("empty history")
        baseline = aggregate(samples)
        # Immutable snapshots prevent a filtered run from replacing other countries.
        sc = spark.sparkContext
        path = sc._jvm.org.apache.hadoop.fs.Path(output_path)
        exists = path.getFileSystem(sc._jsc.hadoopConfiguration()).exists(path)
        if not exists:
            baseline.write.mode("errorifexists").parquet(output_path)
        saved = spark.read.parquet(output_path)
        stats = saved.agg(F.count("*"), F.countDistinct(*KEY), F.sum("sample_count")).first()
        if saved.dtypes != baseline.dtypes or stats[0] != stats[1] or stats[2] != n:
            raise ValueError("snapshot validation failed")
        if exists and baseline.drop("updated_at").exceptAll(saved.drop("updated_at")).take(1):
            raise ValueError("different snapshot, choose a new output path")
        print("validated", output_path, "rows", stats[0], "samples", n)
        return saved
    finally:
        samples.unpersist()


def session():
    return (SparkSession.builder.appName("StationBaseline")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.shuffle.partitions", "4").getOrCreate())


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("--input-path", required=True)
    cli.add_argument("--output-path", required=True)
    cli.add_argument("--countries", nargs="+")
    cli.add_argument("--start", type=date.fromisoformat)
    cli.add_argument("--end", type=date.fromisoformat)
    run(session(), **vars(cli.parse_args()))

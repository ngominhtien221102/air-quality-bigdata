"""Turn the Open-Meteo JSONL cache written by ingestion/fetch_openmeteo_asean.py into the
Parquet layout of docs/SCHEMA_CONTRACT.md (country/year/month) that train_pm25.py and
score_pm25.py read.

For local runs and experiments only. In production the batch layer writes this Parquet
(spark/jobs/batch/job.py and weather_job.py, hdfs://namenode:9000/data/parquet/...).

  spark-submit --master local[2] /opt/spark-jobs/ml/prep_openmeteo.py \
      --in /opt/data/openmeteo --out file:///opt/data/ml/parquet --start 2024-01-01 --end 2024-12-31

Reads every *.jsonl under <in>/aq and <in>/wx, keeps one row per (station, hour) within
[start, end], drops simulated records, writes <out>/aq and <out>/wx (dynamic partition overwrite).
When <in>/wxf exists (weather forecasts from fetch_history.py) it also writes <out>/wxf, whose
event_time is the hour the forecast is FOR.
"""
import argparse
import glob
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

from common import spark_session  # noqa: E402
from features import FC_FIELDS, FC_LEADS  # noqa: E402

AQ_COLS = {"station_id": "string", "source": "string", "country": "string", "city": "string",
           "region": "string", "lat": "double", "lon": "double", "pm25": "double", "pm10": "double",
           "no2": "double", "o3": "double", "so2": "double", "co": "double", "aqi": "int",
           "is_simulated": "boolean"}
WX_COLS = {"station_id": "string", "source": "string", "country": "string", "city": "string",
           "lat": "double", "lon": "double", "temp_c": "double", "humidity_pct": "double",
           "wind_speed_ms": "double", "wind_dir_deg": "double", "precip_mm": "double"}


WXF_COLS = {"station_id": "string", "source": "string", "country": "string", "city": "string",
            "lat": "double", "lon": "double",
            **{f"{c}_{lead}": "double" for lead in FC_LEADS for c in FC_FIELDS}}


def local(path):
    """A path on this machine without its file:// prefix, with forward slashes (C:/data/... on Windows)."""
    if path.startswith("file:"):
        path = path[5:].lstrip("/")
        path = path if path[1:2] == ":" else "/" + path
    return os.path.abspath(path).replace(os.sep, "/")


def uri(path):
    """The form Spark wants: file:///C:/... or file:///home/...; hdfs:// and the like stay as they are."""
    if "://" in path and not path.startswith("file:"):
        return path
    return "file:///" + local(path).lstrip("/")


def load(spark, folder, cols, start, end):
    df = spark.read.json(uri(folder) + "/*.jsonl")
    for c, t in cols.items():
        df = df.withColumn(c, F.col(c).cast(t) if c in df.columns else F.lit(None).cast(t))
    df = df.withColumn("event_time", F.to_timestamp("event_time"))   # ISO 8601 with Z, session UTC
    df = df.where(F.col("event_time").isNotNull() & F.col("station_id").isNotNull())
    if start:
        df = df.where(F.col("event_time") >= F.to_timestamp(F.lit(start + " 00:00:00")))
    if end:   # inclusive day
        df = df.where(F.col("event_time") < F.date_add(F.to_date(F.lit(end)), 1).cast("timestamp"))
    # one row per station and hour: the same hour can sit in two overlapping cache files
    w = Window.partitionBy("station_id", "event_time").orderBy(F.col("source").asc_nulls_last())
    df = df.withColumn("_n", F.row_number().over(w)).where(F.col("_n") == 1).drop("_n")
    return (df.select("event_time", *cols)
            .withColumn("year", F.year("event_time")).withColumn("month", F.month("event_time")))


def summary(df, value):
    return (df.groupBy("country", "station_id")
            .agg(F.count("*").alias("hours"), F.min("event_time").alias("first"),
                 F.max("event_time").alias("last"), F.round(F.avg(value), 1).alias("mean_" + value))
            .orderBy("country", "station_id"))


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--in", dest="src", default="/opt/data/openmeteo")
    p.add_argument("--out", default="file:///opt/data/ml/parquet")
    p.add_argument("--start", default="", help="first day YYYY-MM-DD (UTC)")
    p.add_argument("--end", default="", help="last day YYYY-MM-DD (UTC), inclusive")
    args = p.parse_args()

    spark = spark_session("pm25-prep-openmeteo", 8)
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    args.out = uri(args.out)
    aq = load(spark, args.src + "/aq", AQ_COLS, args.start, args.end)
    aq = aq.where(~F.coalesce(F.col("is_simulated"), F.lit(False)) & F.col("pm25").isNotNull())
    wx = load(spark, args.src + "/wx", WX_COLS, args.start, args.end)
    tables = [("aq", aq, "pm25"), ("wx", wx, "temp_c")]
    if glob.glob(local(args.src) + "/wxf/*.jsonl"):
        # keyed by the hour the forecast is FOR: the last issue hours need the forecast of the next days
        tables.append(("wxf", load(spark, args.src + "/wxf", WXF_COLS, args.start, ""), "temp_c_day1"))
    for name, df, value in tables:
        df.write.mode("overwrite").partitionBy("country", "year", "month").parquet(args.out + "/" + name)
        written = spark.read.parquet(args.out + "/" + name)
        print(f"{name}: {written.count()} rows -> {args.out}/{name}")
        summary(written, value).show(60, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

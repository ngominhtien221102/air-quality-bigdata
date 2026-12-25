import argparse
import json
from pathlib import Path
import shutil
import subprocess
import uuid

ROOT = Path(__file__).resolve().parents[3]
MASTER = "aq-spark-master"
HDFS = "hdfs://namenode:9000/data/parquet"
SUBMIT = ["/opt/spark/bin/spark-submit", "--master", "local[1]", "--driver-memory", "640m",
          "--conf", "spark.ui.enabled=false", "--conf", "spark.locality.wait=0", "/opt/spark-jobs/batch/export_dataset.py"]


def pages(file):
    content = file.read_bytes()
    footer = int.from_bytes(content[-8:-4], "little")
    return content[:-8 - footer], footer


def write(spark, frame, folder):
    from pyspark.sql import functions as F
    (frame.withColumn("file", F.date_format("event_time", "yyyy-MM"))
     .repartition(1).sortWithinPartitions("file", "country", "station_id", "event_time")
     .write.partitionBy("file").parquet("file://" + str(folder)))
    for part in sorted(folder.glob("file=*/part-*.parquet")):
        month = part.parent.name.split("=")[1]
        target = folder / (month + ".parquet")
        part.rename(target)
        shutil.rmtree(part.parent)
    for extra in [*folder.glob("_*"), *folder.glob(".*")]:
        extra.unlink()
    saved = spark.read.parquet("file://" + str(folder))
    if saved.count() != frame.count() or saved.dtypes != frame.dtypes:
        raise ValueError(f"{folder.name} differs from HDFS")
    return {r["file"]: r["count"] for r in
            saved.withColumn("file", F.date_format("event_time", "yyyy-MM")).groupBy("file").count().collect()}


def export(folder, openaq):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("ExportDataset").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS").getOrCreate())
    try:
        aq, wx = (spark.read.parquet(f"{HDFS}/{name}") for name in ("aq", "wx"))
        tables = {"aq": aq.where("source = 'open_meteo'"), "wx": wx}
        if openaq:
            tables["aq_openaq"] = aq.where("source = 'openaq'")
        result = {name: write(spark, frame, folder / name) for name, frame in tables.items()}
        (folder / "result.json").write_text(json.dumps(result))
    finally:
        spark.stop()


def docker(*args):
    result = subprocess.run(["docker", *args], capture_output=True, text=True, encoding="utf-8")
    if result.returncode:
        raise SystemExit(f"docker {args[0]} failed:\n{result.stderr[-2000:]}")


def launch(target, openaq):
    from publish_production import require_memory
    require_memory(1000)
    folder = "/tmp/dataset-" + uuid.uuid4().hex
    fresh = target / ".new"
    shutil.rmtree(fresh, ignore_errors=True)
    fresh.mkdir(parents=True)
    try:
        docker("exec", MASTER, *SUBMIT, "--inside", folder, *(["--openaq"] if openaq else []))
        docker("cp", f"{MASTER}:{folder}/.", str(fresh))
        result = json.loads((fresh / "result.json").read_text())
        for name, months in result.items():
            old = target / name
            old.mkdir(exist_ok=True)
            for file in old.glob("*.parquet"):
                if file.stem not in months:
                    print(f"kept {name}/{file.name}, which is not in HDFS")
            changed = 0
            for month in months:
                new, current = fresh / name / f"{month}.parquet", old / f"{month}.parquet"
                if not current.exists() or pages(current) != pages(new):
                    new.replace(current)
                    changed += 1
            size = sum(f.stat().st_size for f in old.glob("*.parquet")) / 1e6
            print(f"{name}: {sum(months.values())} rows, {min(months)} to {max(months)}, "
                  f"{len(months)} files, {size:.1f} MB, {changed} files changed")
    finally:
        shutil.rmtree(fresh, ignore_errors=True)
        subprocess.run(["docker", "exec", "-u", "0", MASTER, "rm", "-rf", folder], capture_output=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description="Export the cleaned data in HDFS to Parquet files for Git, one per month")
    cli.add_argument("--out", type=Path, default=ROOT / "dataset")
    cli.add_argument("--openaq", action="store_true", help="also export OpenAQ; check each provider's licence first")
    cli.add_argument("--inside", type=Path, help=argparse.SUPPRESS)
    args = cli.parse_args()
    if args.inside:
        export(args.inside, args.openaq)
    else:
        launch(args.out, args.openaq)

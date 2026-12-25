import argparse
import os
import re
import subprocess
import sys

MASTER = "aq-spark-master"
PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.2,org.postgresql:postgresql:42.7.4"
SUBMIT = ["/opt/spark/bin/spark-submit", "--master", "local[1]", "--driver-memory", "640m",
          "--conf", "spark.ui.enabled=false", "--conf", "spark.locality.wait=0", "--packages", PACKAGES, "/opt/spark-jobs/batch/iceberg_sync.py"]
PARQUET = "hdfs://namenode:9000/data/parquet"
WAREHOUSE = "hdfs://namenode:9000/data/iceberg"
TABLES = ("aq", "wx")


def session(catalog):
    from pyspark.sql import SparkSession
    prefix = "spark.sql.catalog." + catalog
    return (SparkSession.builder.appName("IcebergSync").config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
            .config(prefix + ".type", "jdbc")
            .config(prefix + ".uri", os.environ["PG_JDBC_URL"])
            .config(prefix + ".jdbc.user", os.environ["PG_USER"])
            .config(prefix + ".jdbc.password", os.environ["PG_PASSWORD"])
            .config(prefix + ".warehouse", f"{WAREHOUSE}/{catalog}")
            .getOrCreate())


def summary(frame):
    from pyspark.sql import functions as F
    rows = frame.groupBy("country", F.date_format("event_time", "yyyy-MM").alias("period")).agg(
        F.count("*").alias("rows"),
        F.sum(F.xxhash64(*sorted(frame.columns)).cast("decimal(38,0)")).alias("digest")).collect()
    return {(r["country"], r["period"]): (r["rows"], r["digest"]) for r in rows}


def sync(spark, table, source):
    from pyspark.sql import functions as F
    wanted = summary(source)
    if spark.catalog.tableExists(table):
        current = summary(spark.table(table))
        lost = sorted(current.keys() - wanted.keys())
        if lost:
            raise ValueError(f"{table} has months that Parquet no longer has: {lost[:5]}")
        changed = sorted(key for key in wanted if wanted[key] != current.get(key))
        if changed:
            period = F.concat_ws(" ", "country", F.date_format("event_time", "yyyy-MM"))
            (source.where(period.isin([" ".join(key) for key in changed]))
             .select(*spark.table(table).columns).writeTo(table).overwritePartitions())
    else:
        changed = sorted(wanted)
        source.writeTo(table).using("iceberg").partitionedBy(F.col("country"), F.months("event_time")).create()
    spark.catalog.refreshTable(table)
    if summary(spark.table(table)) != wanted:
        raise ValueError(f"{table} differs from Parquet after the sync")
    print(f"{table}: {sum(rows for rows, _ in wanted.values())} rows, {len(changed)} of {len(wanted)} "
          "country months written", flush=True)


def history(spark, table):
    for r in spark.sql(f"""SELECT s.committed_at, s.snapshot_id, s.operation, s.summary['total-records'] AS total,
                           h.snapshot_id IS NOT NULL AS current FROM {table}.snapshots s
                           LEFT JOIN {table}.refs h ON h.snapshot_id = s.snapshot_id AND h.name = 'main'
                           ORDER BY s.committed_at""").collect():
        print(f"{table} {r.committed_at:%Y-%m-%d %H:%M:%S} UTC  {r.snapshot_id}  {r.operation}  {r.total} rows"
              f"{'  <- current' if r.current else ''}", flush=True)


def run(args):
    spark = session(args.catalog)
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.catalog}.air")
        for name in TABLES:
            table = f"{args.catalog}.air.{name}"
            if args.rollback and args.rollback[0] == name:
                spark.sql(f"CALL {args.catalog}.system.rollback_to_snapshot('air.{name}', {int(args.rollback[1])})")
            elif not args.history and not args.rollback:
                sync(spark, table, spark.read.parquet(f"{PARQUET}/{name}"))
            history(spark, table)
    finally:
        spark.stop()


def launch(args):
    from publish_production import ROOT, load_env_file, require_memory
    load_env_file(ROOT / ".env")
    catalog = args.catalog or os.environ.get("ICEBERG_CATALOG", "")
    if not re.fullmatch("[a-z][a-z0-9_]{2,30}", catalog):
        raise SystemExit("Set ICEBERG_CATALOG in .env to lake_ and your own name, in small letters. "
                         "Every computer needs a different name, because the catalog is shared and the data is not.")
    require_memory(1000)
    command = ["docker", "exec", MASTER, *SUBMIT, "--inside", "--catalog", catalog, *sys.argv[1:]]
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8")
    print("\n".join(line for line in result.stdout.splitlines() if line.startswith(catalog)))
    if result.returncode:
        raise SystemExit("Iceberg sync failed:\n" + result.stderr[-3000:])


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description="Copy the cleaned Parquet in HDFS into Iceberg tables, catalog in PostgreSQL")
    cli.add_argument("--catalog", help="default: ICEBERG_CATALOG in .env")
    action = cli.add_mutually_exclusive_group()
    action.add_argument("--history", action="store_true", help="only list the versions")
    action.add_argument("--rollback", nargs=2, metavar=("TABLE", "SNAPSHOT"), help="e.g. --rollback aq 123456789")
    cli.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    args = cli.parse_args()
    if args.rollback and (args.rollback[0] not in TABLES or not args.rollback[1].isdigit()):
        cli.error("--rollback needs a table (aq or wx) and a version number from --history")
    run(args) if args.inside else launch(args)

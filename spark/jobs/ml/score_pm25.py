"""Score PM2.5 forecasts for every station and write them to Elasticsearch (role E).

For each station the issue hour is its latest hour with PM2.5 at or before --as-of
(default: the latest hour in the data), no older than --max-staleness-h. Each horizon
in the model's meta.json gives one forecast document:

  index  aqi_forecast_spark  (aqi_forecast belongs to forecast_live.py, the model that runs every hour)
  _id    {station_id}_{issued_at}_h{H}   -> re-running the same issue hour upserts, no duplicates
  fields station_id, country, city, region, source, location (geo_point), issued_at, target_time,
         horizon_h, pm25_now, pm25_pred, pm25_lo80, pm25_hi80, pm25_lo90, pm25_hi90,
         p_usg (P(PM2.5 >= 35.5)), p_unhealthy (P(PM2.5 >= 55.5)), alert_unhealthy,
         aqi_pred, aqi_level_pred, model_version, model_name, is_simulated
         (model_name is "baseline/<name>" for a horizon whose model lost to a baseline in training)

The forecasts are few (stations x horizons), so they are collected to the driver and
sent with es_sink's bulk writer from there: executors run no Python.

Run (PowerShell, from the repo root):
  docker exec -it aq-spark-master /opt/spark/bin/spark-submit `
    --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g `
    /opt/spark-jobs/ml/score_pm25.py --countries VN
Add --dry-run to print the documents instead of writing them, and --save-jsonl PATH to keep
every document in a file (both together: a full run with no Elasticsearch).
"""
import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.dirname(HERE))  # spark/jobs: es_sink.py

try:
    import numpy  # noqa: F401  (pyspark.ml needs it on the driver)
except ImportError:
    sys.exit("numpy is missing on the driver, and pyspark.ml needs it. Either run "
             "`docker exec -u root aq-spark-master python3 -m pip install numpy` once, or submit from aq-jupyter (see docs/model/MODEL.md §9).")

from pyspark.sql import functions as F  # noqa: E402

from common import (AQ_ROOT, BASELINE_COLS, MODEL_ROOT, USG_PM25, UNHEALTHY_PM25, WX_ROOT, WXF_ROOT,  # noqa: E402
                    aqi_expr, aqi_level_expr, by_source, forecast_expr, interval_cols, load_meta,
                    load_pipeline, materialise, model_path, p_exceed_expr, resolve_version, scale_from_meta,
                    spark_session, transform_any)
from features import (LOOKBACK_HOURS, build_features, finish_features, issue_rows,  # noqa: E402
                      prepare_aq, prepare_wx, prepare_wxf, read_partitioned)

FORECAST_TEMPLATE = {
    "index_patterns": ["aqi_forecast_spark*"],
    "template": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {"properties": {
            "forecast_id": {"type": "keyword"},
            "station_id": {"type": "keyword"}, "country": {"type": "keyword"},
            "city": {"type": "keyword"}, "region": {"type": "keyword"}, "source": {"type": "keyword"},
            "location": {"type": "geo_point"},
            "issued_at": {"type": "date"}, "target_time": {"type": "date"},
            "horizon_h": {"type": "integer"},
            "pm25_now": {"type": "double"}, "pm25_pred": {"type": "double"},
            "pm25_lo80": {"type": "double"}, "pm25_hi80": {"type": "double"},
            "pm25_lo90": {"type": "double"}, "pm25_hi90": {"type": "double"},
            "p_usg": {"type": "double"}, "p_unhealthy": {"type": "double"},
            "alert_unhealthy": {"type": "boolean"},
            "aqi_pred": {"type": "integer"}, "aqi_level_pred": {"type": "keyword"},
            "model_version": {"type": "keyword"}, "model_name": {"type": "keyword"},
            "is_simulated": {"type": "boolean"},
        }},
    },
}


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Score PM2.5 forecasts and write them to Elasticsearch")
    p.add_argument("--aq", default=AQ_ROOT)
    p.add_argument("--wx", default=WX_ROOT, help="empty string = no weather (must match training)")
    p.add_argument("--wxf", default=WXF_ROOT,
                   help="weather-forecast Parquet root, for a model trained with --wxf; refresh it before "
                        "scoring (fetch_history.py --live, then prep_openmeteo.py)")
    p.add_argument("--countries", default="")
    p.add_argument("--as-of", default="", help="UTC hour, e.g. 2024-03-31T23:00:00Z (default: latest in data)")
    p.add_argument("--max-staleness-h", type=int, default=3)
    p.add_argument("--model-root", default=MODEL_ROOT)
    p.add_argument("--version", default="latest")
    p.add_argument("--es-index", default="aqi_forecast_spark")
    p.add_argument("--es-url", default=os.environ.get("ES_URL", "http://elasticsearch:9200"))
    p.add_argument("--save-parquet", default="",
                   help="also append forecasts here, e.g. hdfs://namenode:9000/data/parquet/forecast/")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--save-jsonl", default="",
                   help="also write every forecast document to this file on the driver, one JSON per line "
                        "(e.g. /opt/data/ml/forecast_latest.jsonl, which is data/ml/ in the repo)")
    p.add_argument("--shuffle-partitions", type=int, default=8)
    return p.parse_args(argv)


def parse_hour(text):
    stamp = datetime.strptime(text.replace("Z", ""), "%Y-%m-%dT%H:%M:%S")
    return stamp.replace(minute=0, second=0)


def ensure_template(es_url, password):
    """Idempotent PUT of the aqi_forecast_spark index template (geo_point + dates)."""
    auth = "Basic " + base64.b64encode(f"elastic:{password}".encode("utf-8")).decode("ascii")
    req = urllib.request.Request(f"{es_url.rstrip('/')}/_index_template/aqi_forecast_spark_tpl",
                                 data=json.dumps(FORECAST_TEMPLATE).encode("utf-8"),
                                 headers={"Authorization": auth, "Content-Type": "application/json"},
                                 method="PUT")
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read()
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"PUT _index_template/aqi_forecast_spark_tpl -> HTTP {exc.code}: "
                           f"{exc.read().decode('utf-8', 'replace')}") from exc


def main(argv=None):
    args = parse_args(argv)
    spark = spark_session("pm25-score", args.shuffle_partitions)
    version = resolve_version(spark, args.model_root, args.version)
    meta = load_meta(spark, args.model_root, version)
    if bool(args.wx) != bool(meta["data"].get("wx")):
        print("WARNING: weather setting differs from training; weather features will be sentinels",
              file=sys.stderr)
    if bool(args.wxf) != bool(meta["data"].get("wxf")):
        print("WARNING: this model was trained " + ("with" if meta["data"].get("wxf") else "without")
              + " weather forecasts (--wxf) and is now scored " + ("with" if args.wxf else "without")
              + " them", file=sys.stderr)
    countries = [c.strip() for c in args.countries.split(",") if c.strip()] or None

    # find the issue hour, then read only the history the features need
    if args.as_of:
        as_of = parse_hour(args.as_of)
    else:
        probe = read_partitioned(spark, args.aq, countries)
        latest_t = (probe.where(F.col("pm25").between(0, 1000))
                    .agg(F.max(F.floor(F.unix_timestamp("event_time") / 3600))).first()[0])
        if latest_t is None:
            sys.exit("no AQ rows in the selected scope")
        as_of = datetime(1970, 1, 1) + timedelta(hours=int(latest_t))
    start = as_of - timedelta(hours=LOOKBACK_HOURS)
    end = as_of + timedelta(hours=1)
    as_of_t = int((as_of - datetime(1970, 1, 1)).total_seconds() // 3600)

    aq = prepare_aq(read_partitioned(spark, args.aq, countries, start, end)).persist()
    wx = prepare_wx(read_partitioned(spark, args.wx, countries, start, end)) if args.wx else None
    # empty map built in SQL, not createDataFrame: keeps executors free of Python workers
    smap = spark.sql("SELECT CAST(NULL AS STRING) AS station_id, CAST(NULL AS STRING) AS point_id, "
                     "CAST(NULL AS DOUBLE) AS map_dist_km WHERE 1 = 0")
    rows = meta.get("station_map") or []
    if rows:
        # the station map is versioned with the model: rebuild it as a SQL VALUES table (no Python workers)
        values = ", ".join(
            "('{}', {}, {})".format(r["station_id"].replace("'", "''"),
                                    "'{}'".format(r["point_id"].replace("'", "''")) if r.get("point_id") else "NULL",
                                    r["map_dist_km"] if r.get("map_dist_km") is not None else "NULL")
            for r in rows)
        smap = spark.sql(f"SELECT * FROM VALUES {values} AS m(station_id, point_id, map_dist_km)") \
            .select("station_id", "point_id", F.col("map_dist_km").cast("double"))
    horizons = sorted(int(k) for k in meta["horizons"])
    dups = {st: kept for kept, copies in (meta["data"].get("duplicate_series") or {}).items() for st in copies}
    wxf = None
    if args.wxf:   # keyed by the hour the forecast is FOR: up to the longest horizon after the issue hour
        wxf = prepare_wxf(read_partitioned(spark, args.wxf, countries, as_of - timedelta(hours=args.max_staleness_h),
                                           end + timedelta(hours=max(horizons))))
    feat = materialise(issue_rows(build_features(aq, wx, smap, horizons, labels=False, wxf=wxf,
                                                 neighbours=meta.get("neighbours"), dups=dups), as_of_t, args.max_staleness_h))
    n_issue = feat.count()
    print(f"model {version} | as of {as_of:%Y-%m-%dT%H:00:00Z} | stations with a fresh reading: {n_issue}")
    if n_issue == 0:
        sys.exit("no station has PM2.5 within --max-staleness-h of --as-of")
    if wx is not None:
        no_wx = feat.where(F.col("temp_c").isNull()).count()
        if no_wx:
            print(f"WARNING: {no_wx} of {n_issue} stations have no weather at their issue hour "
                  "(no point within the mapping radius, or weather data ends earlier than AQ)", file=sys.stderr)

    if wxf is not None:
        no_fc = feat.where(F.col(f"fc_temp_h{max(horizons)}").isNull()).count()
        if no_fc:
            print(f"WARNING: {no_fc} of {n_issue} stations have no weather forecast for +{max(horizons)} h", file=sys.stderr)

    # residual scale the model was calibrated with: pred (+ pm25_std24 since round 3) + floor;
    # runs before v3 stored no column and used the 24 h mean
    scale_meta = meta["scale"]
    parts = []
    for key, hz in sorted(meta["horizons"].items(), key=lambda kv: int(kv[0])):
        h = int(key)
        q = hz["residual_quantiles"]            # {"all": [...], "<source>": [...]}
        df = finish_features(feat, h)
        fallback = hz.get("fallback")
        if fallback:                            # the model lost to this baseline on calibration
            df = df.withColumn("pred", F.col(BASELINE_COLS[fallback]))
            name = f"baseline/{fallback}"
        else:                                   # one model, or the GBT + RF average ("ens")
            paths = hz.get("paths") or {hz["model"]: hz["path"]}
            models = {k: load_pipeline(model_path(args.model_root, version, p)) for k, p in paths.items()}
            df = transform_any(models, hz["model"], df).withColumn(
                "pred", forecast_expr(hz.get("target", "delta"), F.col("pm25"), F.col("prediction")))
            name = f"{hz['model']}/{hz.get('target', 'delta')}"
        df = df.withColumn("scale", scale_from_meta(scale_meta))
        pred, scale = F.col("pred"), F.col("scale")
        lo80 = by_source(q, lambda ql: interval_cols(pred, scale, ql, 0.8)[0])
        hi80 = by_source(q, lambda ql: interval_cols(pred, scale, ql, 0.8)[1])
        lo90 = by_source(q, lambda ql: interval_cols(pred, scale, ql, 0.9)[0])
        hi90 = by_source(q, lambda ql: interval_cols(pred, scale, ql, 0.9)[1])
        p_unh = by_source(q, lambda ql: p_exceed_expr(pred, scale, ql, UNHEALTHY_PM25))
        p_usg = by_source(q, lambda ql: p_exceed_expr(pred, scale, ql, USG_PM25))
        issued = F.date_format(F.to_timestamp(F.from_unixtime(F.col("t") * 3600)), "yyyy-MM-dd'T'HH:00:00'Z'")
        target = F.date_format(F.to_timestamp(F.from_unixtime(F.col("target_t") * 3600)),
                               "yyyy-MM-dd'T'HH:00:00'Z'")
        aqi = aqi_expr(F.col("pred"))
        parts.append(df.select(
            F.concat_ws("_", "station_id", issued, F.lit(f"h{h}")).alias("forecast_id"),
            "station_id", "country", "city", "region", "source", "lat", "lon",
            issued.alias("issued_at"), target.alias("target_time"), F.lit(h).alias("horizon_h"),
            F.round("pm25", 2).alias("pm25_now"), F.round("pred", 2).alias("pm25_pred"),
            F.round(lo80, 2).alias("pm25_lo80"), F.round(hi80, 2).alias("pm25_hi80"),
            F.round(lo90, 2).alias("pm25_lo90"), F.round(hi90, 2).alias("pm25_hi90"),
            F.round(p_usg, 3).alias("p_usg"), F.round(p_unh, 3).alias("p_unhealthy"),
            (p_unh >= F.lit(float(hz.get("decision_threshold_unhealthy", 0.5)))).alias("alert_unhealthy"),
            aqi.alias("aqi_pred"), aqi_level_expr(aqi).alias("aqi_level_pred"),
            F.lit(version).alias("model_version"),
            F.lit(name).alias("model_name"),
            # batch Parquet excludes simulator records (contract §7.1), so forecasts are never simulated
            F.lit(False).alias("is_simulated")))

    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    out = out.persist()
    if args.save_parquet:
        # one partition per issue hour: re-running an hour replaces it, other hours stay
        (out.withColumn("issued_date", F.substring("issued_at", 1, 10))
         .withColumn("issued_hour", F.substring("issued_at", 12, 2))
         .write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
         .partitionBy("issued_date", "issued_hour").parquet(args.save_parquet))
        print(f"forecasts saved under {args.save_parquet}")

    docs = []
    for r in out.orderBy("station_id", "horizon_h").collect():
        d = r.asDict()
        lat, lon = d.pop("lat"), d.pop("lon")
        d["location"] = {"lat": lat, "lon": lon} if lat is not None and lon is not None else None
        docs.append(d)
    print(f"{len(docs)} forecast documents ({n_issue} stations x {len(parts)} horizons)")

    if args.save_jsonl:
        folder = os.path.dirname(os.path.abspath(args.save_jsonl))
        os.makedirs(folder, exist_ok=True)
        with open(args.save_jsonl, "w", encoding="utf-8") as f:
            for d in docs:
                f.write(json.dumps(d, ensure_ascii=False) + "\n")
        print(f"{len(docs)} forecast documents written to {args.save_jsonl}")

    if args.dry_run:
        for d in docs[: min(len(docs), 2 * len(parts))]:
            print(json.dumps(d, ensure_ascii=False))
        print("dry run: nothing written to Elasticsearch")
    else:
        from es_sink import write_partition_to_es
        password = os.environ.get("ELASTIC_PASSWORD", "changeme")
        ensure_template(args.es_url, password)
        write_partition_to_es(iter(docs), args.es_index, lambda d: d, id_field="forecast_id",
                              es_url=args.es_url, es_password=password)
        print(f"written to Elasticsearch index {args.es_index}")
    spark.stop()


if __name__ == "__main__":
    main()

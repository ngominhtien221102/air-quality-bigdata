"""Train the PM2.5 forecast models (role E, contract path hdfs://namenode:9000/models/pm25_forecast/).

One Spark MLlib model per horizon h (hours ahead): a GBT, a random forest, or the average
of the two ("ens"). The model predicts how PM2.5 will change from now, either as a
difference (target "delta") or as a relative change on a log scale (target "logratio");
the forecast adds that change to the current value, so the naive "persistence" forecast
is the starting point the model has to beat.

Split is chronological with purging: train | calibration | test.
  calibration  picks the candidate (model x target) with the lowest MAE, at every horizon
               (--select-at each, the default) or at one horizon whose winner is reused;
               checks it against the baselines (persistence, same-hour mean): a baseline
               that does better is deployed instead and flagged in meta.json ("fallback");
               gives split-conformal residual quantiles per data source (Mondrian), residuals
               scaled by forecast + 24 h standard deviation + floor, which turn the point
               forecast into intervals and P(PM2.5 >= threshold); picks the alert threshold
               on P(PM2.5 >= 55.5) by F-beta.
  test         touched once, for the reported metrics (with the calibration quantiles and
               threshold). Then, for deployment only, the same quantiles and threshold are
               taken again from the test window: quantiles from its last 30 days, threshold from
               all of it (--deploy-calibration, --deploy-days).
Stations whose PM2.5 series repeats another station's (one grid cell, several points) count once
in training, calibration and test; scoring forecasts them under the same series_id.
Then the chosen candidate is refitted on all labelled rows (unless --no-refit) and saved.

Output (version = UTC time of the run):
  {model_root}/{version}/h{H}/      Spark PipelineModel per horizon (h{H}/gbt and h{H}/rf for "ens")
  {model_root}/{version}/meta.json  features, station map, residual quantiles, metrics; model
                                    paths relative to the version folder, so it can be copied
  {model_root}/LATEST               the version score_pm25.py loads by default

Run (PowerShell, from the repo root; see docs/model/MODEL.md):
  docker exec -it aq-spark-master /opt/spark/bin/spark-submit `
    --master spark://spark-master:7077 --total-executor-cores 2 --executor-memory 1g `
    /opt/spark-jobs/ml/train_pm25.py --countries VN --since 2024-01-01 --until 2025-01-01
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

try:
    import numpy  # noqa: F401  (pyspark.ml needs it on the driver)
except ImportError:
    sys.exit("numpy is missing on the driver, and pyspark.ml needs it. Either run "
             "`docker exec -u root aq-spark-master python3 -m pip install numpy` once, "
             "or submit from aq-jupyter (see docs/model/MODEL.md §9).")

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.feature import StringIndexer, VectorAssembler  # noqa: E402
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import (AQ_ROOT, BASELINE_COLS, ENS_KINDS, MODEL_ROOT, PERCENTILES, SCALE,  # noqa: E402
                    UNHEALTHY_PM25, WX_ROOT, WXF_ROOT, by_source, forecast_expr, interval_cols, materialise,
                    model_path, p_exceed_expr, pick_fallback, scale_from_meta, spark_session, target_expr,
                    transform_any, write_text)
from features import (FC_FEATURES, FEATURES, LAGS, build_features, duplicate_series,  # noqa: E402
                      finish_features, neighbour_table, prepare_aq, prepare_wx, prepare_wxf,
                      read_partitioned, station_map, t_to_iso, time_split)


HORIZON_PARAMS = {   # GBT
    "short": {"max_iter": 150, "max_depth": 6, "step": 0.1, "min_leaf": 50},       # 1-3 h
    "long": {"max_iter": 150, "max_depth": 4, "step": 0.05, "min_leaf": 200},      # 6 h and more
}


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Train PM2.5 forecast models, one per horizon")
    p.add_argument("--aq", default=AQ_ROOT)
    p.add_argument("--wx", default=WX_ROOT, help="weather Parquet root; empty string = no weather")
    p.add_argument("--wxf", default=WXF_ROOT,
                   help="Parquet root of archived weather FORECASTS (prep_openmeteo.py from fetch_history.py's "
                        "files); adds the fc_* features. Empty = none. Scoring then needs --wxf as well")
    p.add_argument("--countries", default="", help="comma list, e.g. VN or VN,TH (default: all)")
    p.add_argument("--since", default="", help="first UTC day, YYYY-MM-DD")
    p.add_argument("--until", default="", help="day after the last UTC day, YYYY-MM-DD")
    p.add_argument("--horizons", default="1,3,6,12,24")
    p.add_argument("--label-source", choices=["all", "openaq", "open_meteo"], default="all",
                   help="whose PM2.5 is the target: real monitors (openaq), CAMS points (open_meteo) or both")
    p.add_argument("--models", default="gbt,rf",
                   help="candidates, comma list of gbt, rf; with both, their average (ens) is a candidate too")
    p.add_argument("--no-ensemble", action="store_true", help="do not consider the GBT + RF average")
    p.add_argument("--targets", default="delta,logratio", help="candidates, comma list of delta, logratio")
    p.add_argument("--drop-features", default="",
                   help="comma list of FEATURES left out of the models (ablation); scoring needs no flag, "
                        "the saved pipeline knows its inputs")
    p.add_argument("--select-at", default="each",
                   help="'each' compares the candidates at every horizon; a horizon such as 6 compares them "
                        "there only and reuses the winner elsewhere (about half the fits)")
    p.add_argument("--loss", choices=["squared", "absolute"], default="squared",
                   help="GBT loss. Spark's absolute loss moves each tree by at most --step, so it learns slowly")
    # tree settings: by default they depend on the horizon (tree_params); a value given here holds for all
    p.add_argument("--max-iter", type=int, default=None, help="GBT trees")
    p.add_argument("--max-depth", type=int, default=None, help="GBT depth")
    p.add_argument("--step", type=float, default=None, help="GBT learning rate")
    p.add_argument("--min-leaf", type=int, default=None, help="GBT minInstancesPerNode")
    p.add_argument("--rf-trees", type=int, default=60)
    p.add_argument("--rf-depth", type=int, default=None)
    p.add_argument("--rf-min-leaf", type=int, default=20, help="RF minInstancesPerNode: no leaf for a few spiky hours")
    p.add_argument("--cal-frac", type=float, default=0.15)
    p.add_argument("--test-frac", type=float, default=0.20)
    p.add_argument("--cal-start", default="", help="first UTC day of the calibration period (with --test-start; "
                                                   "replaces the fractions)")
    p.add_argument("--test-start", default="", help="first UTC day of the test period, e.g. a year before the end so "
                                                    "that the test covers every season")
    p.add_argument("--map-max-km", type=float, default=30.0)
    p.add_argument("--keep-duplicate-series", action="store_true",
                   help="use every station, even those whose PM2.5 series repeats another station's "
                        "(default: such a series counts once)")
    p.add_argument("--scale-floor", type=float, default=5.0,
                   help="residual scale = forecast PM2.5 + this (µg/m³)")
    p.add_argument("--min-group-rows", type=int, default=200,
                   help="calibration rows a source needs for its own residual quantiles")
    p.add_argument("--deploy-calibration", choices=["recent", "cal"], default="recent",
                   help="residual quantiles and alert threshold the deployed model uses: from the test window "
                        "(recent, default; see --deploy-days) or from the calibration period (cal). "
                        "Reported test metrics always use the calibration period's")
    p.add_argument("--deploy-days", type=int, default=30,
                   help="with --deploy-calibration recent: residual quantiles come from the last N days of the "
                        "test window (0 = all of it); the alert threshold always uses the whole window")
    p.add_argument("--alert-beta", type=float, default=1.0,
                   help="F-beta for the alert threshold; 2 weighs missed episodes more than false alarms")
    p.add_argument("--sample-frac", type=float, default=1.0, help="random share of training rows to keep")
    p.add_argument("--no-refit", action="store_true",
                   help="save the model fitted on the training period only. By default the chosen candidate "
                        "is refitted on every labelled row (train + calibration + test) before saving, so the "
                        "deployed model has seen the most recent weeks; the reported metrics and the conformal "
                        "quantiles still come from the train-only fit")
    p.add_argument("--save-test-predictions", action="store_true",
                   help="also write every test-period forecast to {version}/test_predictions/h{H} (Parquet): forecast "
                        "against reality on the dashboard, and interval checks")
    p.add_argument("--model-root", default=MODEL_ROOT)
    p.add_argument("--version", default="")
    p.add_argument("--no-latest", action="store_true", help="do not point LATEST at this version")
    p.add_argument("--checkpoint-dir", default="", help="e.g. hdfs://namenode:9000/tmp/ml-checkpoints")
    p.add_argument("--shuffle-partitions", type=int, default=8)
    p.add_argument("--fit-partitions", type=int, default=0,
                   help="partitions of the rows a model is fitted on (default: the job's cores). Trees run one "
                        "task per partition at every level, so more partitions than cores only adds overhead")
    p.add_argument("--tree-memory-mb", type=int, default=64,
                   help="memory each task may use for split statistics (maxMemoryInMB; MLlib's own default is 256). "
                        "Two tasks of 256 MB do not fit an executor with 1 GB: the forest ends in 'Java heap space'. "
                        "A smaller value grows the same trees in more passes")
    return p.parse_args(argv)


def tree_params(h, args):
    """Tree settings for one horizon; the command line overrides them.

    The further the target, the noisier the label: big trees then learn noise. On 2024 folds that end
    before the test period, many small steps with shallow trees and large leaves beat the former 60
    trees of depth 5 from 6 h on, deep forests won up to 12 h and shallower ones at 24 h."""
    p = dict(HORIZON_PARAMS["short" if h <= 3 else "long"], rf_trees=args.rf_trees,
             rf_depth=12 if h <= 12 else 10, rf_min_leaf=args.rf_min_leaf)
    for k in ("max_iter", "max_depth", "step", "min_leaf", "rf_depth"):
        if getattr(args, k) is not None:
            p[k] = getattr(args, k)
    return p


def make_model(kind, args, max_bins, h):
    p = tree_params(h, args)
    common = dict(labelCol="y", featuresCol="features", maxBins=max_bins, subsamplingRate=0.8, seed=42,
                  featureSubsetStrategy="onethird", maxMemoryInMB=args.tree_memory_mb)
    if kind == "gbt":
        kw = dict(maxIter=p["max_iter"], maxDepth=p["max_depth"], stepSize=p["step"], lossType=args.loss,
                  minInstancesPerNode=p["min_leaf"])
        if args.checkpoint_dir:
            kw.update(cacheNodeIds=True, checkpointInterval=10)
        return GBTRegressor(**common, **kw)
    if kind == "rf":
        return RandomForestRegressor(**common, numTrees=p["rf_trees"], maxDepth=p["rf_depth"],
                                     minInstancesPerNode=p["rf_min_leaf"])
    raise ValueError(f"unknown model {kind}")


def fit(kind, target, rows, args, max_bins, h):
    pipe = Pipeline(stages=[
        StringIndexer(inputCol="series_id", outputCol="station_idx", handleInvalid="keep"),
        VectorAssembler(inputCols=args.feature_list, outputCol="features", handleInvalid="keep"),
        make_model(kind, args, max_bins, h)])
    return pipe.fit(rows.withColumn("y", target_expr(target, F.col("label"), F.col("pm25"))))


def predict(models, kind, target, df, scale):
    """Forecast in µg/m³ (pred) and its residual scale; models = {kind: PipelineModel} or both for "ens"."""
    return (transform_any(models, kind, df)
            .withColumn("pred", forecast_expr(target, F.col("pm25"), F.col("prediction")))
            .withColumn("scale", scale_from_meta(scale)))


def apply_baseline(df, name, scale):
    """The baseline forecast in place of the model's (score_pm25.py does the same)."""
    return (df.withColumn("pred", F.col(BASELINE_COLS[name]))
            .withColumn("scale", scale_from_meta(scale)))


def say(text):
    """Progress line, shown at once even when the output goes to a file or a notebook."""
    print(text, flush=True)


def mae(df):
    return df.agg(F.avg(F.abs(F.col("label") - F.col("pred")))).first()[0]


def r4(x, nd=4):
    """Four decimals in meta.json, so that a table rounded to two is not rounded twice."""
    return None if x is None else round(x, nd)


def residual_quantiles(cal_pred, min_rows):
    """Scaled residual quantiles, pooled ("all") and per source with enough rows."""
    qmap = {"all": [round(q, 4) for q in cal_pred.approxQuantile("rn", PERCENTILES, 0.001)]}
    counts = {r["source"]: r["count"] for r in cal_pred.groupBy("source").count().collect()}
    for src, n in sorted(counts.items()):
        if n >= min_rows and len(counts) > 1:
            qs = cal_pred.where(F.col("source") == src).approxQuantile("rn", PERCENTILES, 0.001)
            qmap[src] = [round(q, 4) for q in qs]
    return qmap, counts


def choose_threshold(df, beta):
    """Alert threshold on P(unhealthy) with the best F-beta on the calibration period."""
    grid = [round(0.05 * i, 2) for i in range(2, 19)]
    y = F.col("label") >= UNHEALTHY_PM25
    aggs = []
    for th in grid:
        key = int(round(th * 100))
        hit = F.col("p_unhealthy") >= th
        aggs += [F.sum((hit & y).cast("int")).alias(f"tp{key}"),
                 F.sum((hit & ~y).cast("int")).alias(f"fp{key}"),
                 F.sum((~hit & y).cast("int")).alias(f"fn{key}")]
    row = df.agg(*aggs).first()
    b2 = beta * beta
    best, best_f = 0.5, None
    for th in grid:
        key = int(round(th * 100))
        tp, fp, fn = row[f"tp{key}"] or 0, row[f"fp{key}"] or 0, row[f"fn{key}"] or 0
        if tp == 0:
            continue
        f = (1 + b2) * tp / ((1 + b2) * tp + b2 * fn + fp)
        if best_f is None or f > best_f:
            best, best_f = th, f
    return best, r4(best_f)


def recent_calibration(test_pred, days, min_rows, beta):
    """What the deployed model uses: residual quantiles of the last `days` of the test window (0 = all of it),
    and the alert threshold chosen on the whole window with those quantiles.

    Replayed month by month on 2026: quantiles of the last 30 days cover 80 % best (0.80 against 0.77-0.78
    for everything since January), while a threshold needs far more hours than that, because most months
    have few hours above 55.5.
    """
    rn = test_pred.withColumn("rn", (F.col("label") - F.col("pred")) / F.col("scale"))
    first, last = rn.agg(F.min("t"), F.max("t")).first()
    start = max(first, last - 24 * days + 1) if days > 0 else first
    fresh = rn.where(F.col("t") >= start)
    if fresh.count() < min_rows:
        start, fresh = first, rn
    q, counts = residual_quantiles(fresh, min_rows)
    prob = by_source(q, lambda v: p_exceed_expr(F.col("pred"), F.col("scale"), v, UNHEALTHY_PM25))
    th, best_f = choose_threshold(rn.withColumn("p_unhealthy", prob), beta)
    return q, th, {"source": "recent", "window": [t_to_iso(start), t_to_iso(last)],
                   "threshold_window": [t_to_iso(first), t_to_iso(last)],
                   "rows_by_source": counts, "fbeta_unhealthy": best_f}


def evaluate(df, threshold):
    """Test-period metrics in one aggregation pass."""
    err = F.col("label") - F.col("pred")
    y = F.col("label") >= UNHEALTHY_PM25
    point_alert = F.col("pred") >= UNHEALTHY_PM25
    prob_alert = F.col("p_unhealthy") >= threshold
    r = df.agg(
        F.count("*").alias("n"),
        F.avg(F.abs(err)).alias("mae"),
        F.sqrt(F.avg(err * err)).alias("rmse"),
        F.var_pop("label").alias("var"),
        F.avg(F.abs(F.col("label") - F.col("pm25"))).alias("mae_persistence"),
        F.avg(F.abs(F.col("label") - F.col("clim_pred"))).alias("mae_climatology"),
        F.avg(F.abs(F.col("label") - F.col("pm25_samehour"))).alias("mae_samehour"),
        F.sum(y.cast("int")).alias("n_high"),
        F.avg(F.when(y, F.abs(err))).alias("mae_high"),
        F.avg(F.when(y, F.abs(F.col("label") - F.col("pm25")))).alias("mae_high_persistence"),
        F.avg(F.col("label").between(F.col("lo80"), F.col("hi80")).cast("double")).alias("coverage80"),
        F.avg(F.col("label").between(F.col("lo90"), F.col("hi90")).cast("double")).alias("coverage90"),
        F.avg(F.col("hi80") - F.col("lo80")).alias("width80"),
        F.avg((F.col("p_unhealthy") - y.cast("double")) ** 2).alias("brier"),
        F.avg(y.cast("double")).alias("base_rate"),
        F.sum((point_alert & y).cast("int")).alias("tp_point"),
        F.sum((point_alert & ~y).cast("int")).alias("fp_point"),
        F.sum((~point_alert & y).cast("int")).alias("fn_point"),
        F.sum((prob_alert & y).cast("int")).alias("tp_prob"),
        F.sum((prob_alert & ~y).cast("int")).alias("fp_prob"),
        F.sum((~prob_alert & y).cast("int")).alias("fn_prob"),
    ).first().asDict()

    def ratio(a, b):
        return round(a / b, 4) if b else None

    mse = r["rmse"] ** 2 if r["rmse"] is not None else None
    base = r["base_rate"] or 0.0
    return {
        "n": r["n"], "mae": r4(r["mae"]), "rmse": r4(r["rmse"]),
        "r2": r4(1 - mse / r["var"]) if r["var"] else None,
        "mae_persistence": r4(r["mae_persistence"]), "mae_climatology": r4(r["mae_climatology"]),
        "mae_samehour": r4(r["mae_samehour"]),
        "skill_vs_persistence": ratio(r["mae_persistence"] - r["mae"], r["mae_persistence"]),
        "skill_vs_samehour": ratio(r["mae_samehour"] - r["mae"], r["mae_samehour"]),
        "n_high": r["n_high"], "mae_high": r4(r["mae_high"]),
        "mae_high_persistence": r4(r["mae_high_persistence"]),
        "coverage80": r4(r["coverage80"]), "coverage90": r4(r["coverage90"]), "width80": r4(r["width80"], 2),
        "brier_unhealthy": r4(r["brier"], 4), "brier_climatology": round(base * (1 - base), 4),
        "base_rate_unhealthy": round(base, 4),
        "alert_point": {"precision": ratio(r["tp_point"], r["tp_point"] + r["fp_point"]),
                        "recall": ratio(r["tp_point"], r["tp_point"] + r["fn_point"])},
        "alert_prob": {"threshold": threshold,
                       "precision": ratio(r["tp_prob"], r["tp_prob"] + r["fp_prob"]),
                       "recall": ratio(r["tp_prob"], r["tp_prob"] + r["fn_prob"])},
    }


def main(argv=None):
    args = parse_args(argv)
    spark = spark_session("pm25-train", args.shuffle_partitions)
    if args.checkpoint_dir:
        spark.sparkContext.setCheckpointDir(args.checkpoint_dir)
    version = args.version or datetime.now(timezone.utc).strftime("%Y%m%dT%H%MZ")
    countries = [c.strip() for c in args.countries.split(",") if c.strip()] or None
    since = datetime.strptime(args.since, "%Y-%m-%d") if args.since else None
    until = datetime.strptime(args.until, "%Y-%m-%d") if args.until else None
    horizons = [int(h) for h in args.horizons.split(",") if h.strip()]
    kinds = [m.strip() for m in args.models.split(",") if m.strip()]
    targets = [t.strip() for t in args.targets.split(",") if t.strip()]
    drop = {f.strip() for f in args.drop_features.split(",") if f.strip()}
    offered = FEATURES[:-1] + (FC_FEATURES if args.wxf else []) + FEATURES[-1:]   # station_idx stays last
    unknown = drop - set(offered)
    if unknown:
        sys.exit(f"--drop-features: not a feature of this run: {', '.join(sorted(unknown))}")
    args.feature_list = [f for f in offered if f not in drop]
    args.scale = dict(SCALE, floor=args.scale_floor)
    each = args.select_at.strip().lower() == "each"
    use_ens = not args.no_ensemble and set(ENS_KINDS) <= set(kinds)
    if each:
        order = horizons
    else:
        sel = int(args.select_at)
        sel = sel if sel in horizons else sorted(horizons)[len(horizons) // 2]
        order = [sel] + [h for h in horizons if h != sel]

    aq_raw = read_partitioned(spark, args.aq, countries, since, until)
    aq = prepare_aq(aq_raw).persist()
    wx_raw = read_partitioned(spark, args.wx, countries, since, until) if args.wx else None
    wx = prepare_wx(wx_raw) if wx_raw is not None else None
    # forecasts are keyed by the hour they are FOR, so read past the last issue hour
    wxf = (prepare_wxf(read_partitioned(spark, args.wxf, countries, since,
                                        until + timedelta(hours=max(horizons)) if until else None))
           if args.wxf else None)
    smap = station_map(aq, wx_raw, args.map_max_km).persist()
    n_rows = aq.count()
    n_stations = aq.select("station_id").distinct().count()
    if n_rows == 0:
        sys.exit("no AQ rows in the selected scope")
    all_dups = duplicate_series(aq)
    neighbours = neighbour_table(aq, all_dups)
    feat = materialise(build_features(aq, wx, smap, horizons, wxf=wxf, neighbours=neighbours, dups=all_dups))
    max_bins = max(32, n_stations + 2)  # station_idx is categorical: maxBins must cover every station
    n_fit = args.fit_partitions or spark.sparkContext.defaultParallelism
    say(f"AQ rows {n_rows}, stations {n_stations}, version {version}, fit partitions {n_fit}")
    # identical series (one grid cell, several points) count once in training, calibration and test;
    # the other points are scored under the same series_id
    dups = {} if args.keep_duplicate_series else all_dups
    dup_groups = {}
    for st, kept in sorted(dups.items()):
        dup_groups.setdefault(kept, []).append(st)
    if dups:
        say(f"{len(dups)} stations repeat another station's PM2.5 series and are counted once: "
              + "; ".join(f"{k} = {', '.join(v)}" for k, v in sorted(dup_groups.items())))
    smap_rows = [r.asDict() for r in smap.orderBy("station_id").collect()]

    meta = {
        "version": version,
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "spark_version": spark.version,
        "data": {"aq": args.aq, "wx": args.wx or None, "wxf": args.wxf or None, "countries": countries,
                 "since": args.since or None, "until": args.until or None,
                 "label_source": args.label_source, "aq_rows": n_rows, "stations": n_stations,
                 "duplicate_series": dup_groups, "eval_stations": n_stations - len(dups)},
        "target": {"delta": "pm25(t+h) - pm25(t)", "logratio": "log1p(pm25(t+h)) - log1p(pm25(t))",
                   "forecast": "max(0, back-transformed pm25(t) + prediction)"},
        "features": args.feature_list, "lags": LAGS,
        "scale": args.scale,
        "baselines": BASELINE_COLS,
        "map_max_km": args.map_max_km, "station_map": smap_rows, "neighbours": neighbours,
        "params": {k: getattr(args, k) for k in ("models", "no_ensemble", "targets", "select_at", "loss", "max_iter",
                                                   "max_depth", "step", "rf_trees", "min_leaf", "rf_depth",
                                                   "rf_min_leaf", "cal_start", "test_start", "cal_frac",
                                                   "test_frac", "min_group_rows", "alert_beta",
                                                   "sample_frac", "no_refit", "fit_partitions",
                                                   "keep_duplicate_series", "drop_features",
                                                   "deploy_calibration", "deploy_days")},
        "selection": {}, "horizons": {},
    }

    bounds = ()
    if args.cal_start and args.test_start:
        bounds = tuple(int((datetime.strptime(d, "%Y-%m-%d") - datetime(1970, 1, 1)).total_seconds() // 3600)
                       for d in (args.cal_start, args.test_start))
    chosen = None
    for h in order:
        data = finish_features(feat, h).where(F.col("label").isNotNull())
        if args.label_source != "all":
            data = data.where(F.col("source") == args.label_source)
        data = materialise(data)
        train, cal, test, cal_start, test_start = time_split(data, h, args.cal_frac, args.test_frac, *bounds)
        if dups:   # one copy of each series everywhere; scoring reaches the copies through series_id
            distinct = ~F.col("station_id").isin(sorted(dups))
            train, cal, test = train.where(distinct), cal.where(distinct), test.where(distinct)
            data_fit = data.where(distinct)
        else:
            data_fit = data
        if args.sample_frac < 1.0:
            train = train.sample(False, args.sample_frac, seed=42)
        train = train.coalesce(n_fit).persist()
        n_train, n_cal, n_test = train.count(), cal.count(), test.count()
        say(f"[h={h}] train {n_train} | cal {n_cal} from {t_to_iso(cal_start)} | "
              f"test {n_test} from {t_to_iso(test_start)}")
        if min(n_train, n_cal, n_test) == 0:
            say(f"[h={h}] skipped: an empty split")
            train.unpersist()
            continue

        if each or chosen is None:
            fit_list = [(k, t) for k in kinds for t in targets]
            ens_targets = targets if use_ens else []
        else:   # reuse the winner of the selection horizon
            ck, ct = chosen
            fit_list = [(k, ct) for k in (ENS_KINDS if ck == "ens" else [ck])]
            ens_targets = [ct] if ck == "ens" else []
        fitted, raw_mae = {}, {}
        for kind, target in fit_list:
            t0 = time.time()
            fitted[(kind, target)] = fit(kind, target, train, args, max_bins, h)
            raw_mae[f"{kind}/{target}"] = mae(predict({kind: fitted[(kind, target)]}, kind, target, cal,
                                                      args.scale))
            say(f"[h={h}] {kind}/{target} fitted in {time.time() - t0:.0f} s, "
                f"calibration MAE {r4(raw_mae[f'{kind}/{target}'])}")
        for target in ens_targets:   # the GBT + RF average needs no fit of its own
            pair = {k: fitted[(k, target)] for k in ENS_KINDS if (k, target) in fitted}
            if len(pair) == len(ENS_KINDS):
                raw_mae[f"ens/{target}"] = mae(predict(pair, "ens", target, cal, args.scale))
        best_key = min(raw_mae, key=raw_mae.get)
        kind, target = best_key.split("/")
        models = {k: fitted[(k, target)] for k in (ENS_KINDS if kind == "ens" else [kind])}
        model_cal_mae = raw_mae[best_key]
        cal_mae = {k: r4(v) for k, v in raw_mae.items()}
        cal_cached = predict(models, kind, target, cal, args.scale).persist()
        if len(raw_mae) > 1:
            meta["selection"][str(h)] = {"candidates_cal_mae": cal_mae, "chosen": best_key}
            say(f"[h={h}] calibration MAE by candidate: {cal_mae} -> {best_key}")
        if chosen is None or each:
            chosen = (kind, target)

        # never deploy a model that a baseline beats on the calibration period
        row = cal_cached.agg(*[F.avg(F.abs(F.col("label") - F.col(c))).alias(n)
                               for n, c in BASELINE_COLS.items()]).first()
        base_mae = {n: r4(row[n]) for n in BASELINE_COLS}
        fallback = pick_fallback(model_cal_mae, {n: row[n] for n in BASELINE_COLS})
        cal_used = apply_baseline(cal_cached, fallback, args.scale) if fallback else cal_cached
        if fallback:
            say(f"[h={h}] WARNING: baseline {fallback} (calibration MAE {base_mae[fallback]}) beats "
                  f"{kind}/{target} ({r4(model_cal_mae)}): the forecast for this horizon will be the baseline")

        # split-conformal on the calibration period, per source (Mondrian)
        cal_pred = cal_used.withColumn("rn", (F.col("label") - F.col("pred")) / F.col("scale"))
        qmap, cal_groups = residual_quantiles(cal_pred, args.min_group_rows)
        pred, scale = F.col("pred"), F.col("scale")
        p_unh = by_source(qmap, lambda q: p_exceed_expr(pred, scale, q, UNHEALTHY_PM25))
        threshold, cal_f = choose_threshold(cal_pred.withColumn("p_unhealthy", p_unh), args.alert_beta)

        clim = train.groupBy("station_id", "hour_local").agg(F.avg("label").alias("clim_pred"))
        gmean = train.agg(F.avg("label")).first()[0]
        test_fc = (apply_baseline(test, fallback, args.scale) if fallback
                   else predict(models, kind, target, test, args.scale))
        test_pred = (test_fc.join(clim, ["station_id", "hour_local"], "left")
                     .fillna({"clim_pred": gmean})
                     .withColumn("lo80", by_source(qmap, lambda q: interval_cols(pred, scale, q, 0.8)[0]))
                     .withColumn("hi80", by_source(qmap, lambda q: interval_cols(pred, scale, q, 0.8)[1]))
                     .withColumn("lo90", by_source(qmap, lambda q: interval_cols(pred, scale, q, 0.9)[0]))
                     .withColumn("hi90", by_source(qmap, lambda q: interval_cols(pred, scale, q, 0.9)[1]))
                     .withColumn("p_unhealthy", p_unh)
                     .persist())
        metrics = evaluate(test_pred, threshold)
        by_src = {r["source"]: {"n": r["n"], "mae": r4(r["mae"]), "mae_persistence": r4(r["mae_p"]),
                                "coverage80": r4(r["cov80"])}
                  for r in test_pred.groupBy("source").agg(
                      F.count("*").alias("n"),
                      F.avg(F.abs(F.col("label") - F.col("pred"))).alias("mae"),
                      F.avg(F.abs(F.col("label") - F.col("pm25"))).alias("mae_p"),
                      F.avg(F.col("label").between(F.col("lo80"), F.col("hi80")).cast("double")).alias("cov80"))
                  .collect()}
        # At real monitors, the same hours forecast by CAMS itself: its archived value for the target hour, so CAMS at
        # its best. At an Open-Meteo point that value is the label.
        for r in (test_pred.where((F.col("source") != "open_meteo") & F.col("cams_target").isNotNull())
                  .groupBy("source").agg(
                      F.count("*").alias("n"),
                      F.avg(F.abs(F.col("label") - F.col("pred"))).alias("mae"),
                      F.avg(F.abs(F.col("label") - F.col("pm25"))).alias("mae_p"),
                      F.avg(F.abs(F.col("label") - F.col("cams_target"))).alias("mae_c"),
                      F.avg(F.col("cams_target") - F.col("label")).alias("bias_c")).collect()):
            by_src[r["source"]]["against_cams"] = {
                "n": r["n"], "mae": r4(r["mae"]), "mae_persistence": r4(r["mae_p"]), "mae_cams": r4(r["mae_c"]),
                "bias_cams": r4(r["bias_c"], 1)}
            say(f"[h={h}] {r['source']}, {r['n']} hours with a CAMS value: MAE model {r4(r['mae'], 2)}, "
                f"persistence {r4(r['mae_p'], 2)}, CAMS {r4(r['mae_c'], 2)} (bias {r4(r['bias_c'], 1)})")
        by_station = [{"station_id": r["station_id"], "n": r["n"], "mae": r4(r["mae"]),
                       "mae_persistence": r4(r["mae_p"]), "mae_samehour": r4(r["mae_s"]),
                       "coverage80": r4(r["cov80"]), "mean_pm25": r4(r["mean"], 1)}
                      for r in test_pred.groupBy("station_id").agg(
                          F.count("*").alias("n"),
                          F.avg(F.abs(F.col("label") - F.col("pred"))).alias("mae"),
                          F.avg(F.abs(F.col("label") - F.col("pm25"))).alias("mae_p"),
                          F.avg(F.abs(F.col("label") - F.col("pm25_samehour"))).alias("mae_s"),
                          F.avg(F.col("label").between(F.col("lo80"), F.col("hi80")).cast("double")).alias("cov80"),
                          F.avg("label").alias("mean"))
                      .orderBy("station_id").collect()]
        month = F.date_format(F.to_timestamp(F.from_unixtime((F.col("target_t") + 7) * 3600)), "yyyy-MM")
        by_month = [{"month": r["month"], "n": r["n"], "mean_pm25": r4(r["mean"], 1), "mae": r4(r["mae"]),
                     "mae_persistence": r4(r["mae_p"]), "mae_samehour": r4(r["mae_s"]), "coverage80": r4(r["cov80"])}
                    for r in test_pred.groupBy(month.alias("month")).agg(
                        F.count("*").alias("n"), F.avg("label").alias("mean"),
                        F.avg(F.abs(F.col("label") - F.col("pred"))).alias("mae"),
                        F.avg(F.abs(F.col("label") - F.col("pm25"))).alias("mae_p"),
                        F.avg(F.abs(F.col("label") - F.col("pm25_samehour"))).alias("mae_s"),
                        F.avg(F.col("label").between(F.col("lo80"), F.col("hi80")).cast("double")).alias("cov80"))
                    .orderBy("month").collect()]
        if args.save_test_predictions:
            (test_pred.select("station_id", "source", "t", "target_t", F.lit(h).alias("horizon_h"), "label", "pm25",
                              "pm25_samehour", "pred", "scale", "lo80", "hi80", "p_unhealthy")
             .coalesce(1).write.mode("overwrite").parquet(f"{args.model_root}/{version}/test_predictions/h{h}"))
        reliability = [{"bin": round(r["bin"], 1), "n": r["n"], "p_mean": r4(r["p"]), "observed": r4(r["o"])}
                       for r in test_pred.groupBy(
                           (F.least(F.floor(F.col("p_unhealthy") * 10), F.lit(9)) / 10).alias("bin"))
                       .agg(F.count("*").alias("n"), F.avg("p_unhealthy").alias("p"),
                            F.avg((F.col("label") >= UNHEALTHY_PM25).cast("double")).alias("o"))
                       .orderBy("bin").collect()]
        imps = [m.stages[-1].featureImportances.toArray().tolist() for m in models.values()]
        imp = [sum(v) / len(imps) for v in zip(*imps)]
        importance = sorted(zip(args.feature_list, imp), key=lambda x: -x[1])   # every feature, largest first
        test_end = test.agg(F.max("t")).first()[0]

        # The deployed model forecasts hours after the data ends, months after the calibration period
        # (on the 2024 data: rainy-season calibration, dry-season forecasts). So it gets the freshest
        # calibration: the latest test residuals of the same train-only forecasts. The metrics above
        # keep the calibration period's quantiles and threshold, so they stay out-of-sample.
        if args.deploy_calibration == "recent":
            q_deploy, th_deploy, deploy_info = recent_calibration(test_pred, args.deploy_days,
                                                                  args.min_group_rows, args.alert_beta)
        else:
            q_deploy, th_deploy = qmap, threshold
            deploy_info = {"source": "cal", "window": [t_to_iso(cal_start), t_to_iso(test_start)],
                           "rows_by_source": cal_groups, "fbeta_unhealthy": cal_f}

        refit = not args.no_refit and not fallback
        if refit:  # deploy models that have also seen the calibration and test periods
            rows = data_fit.sample(False, args.sample_frac, seed=42) if args.sample_frac < 1.0 else data_fit
            rows = rows.coalesce(n_fit).persist()
            t0 = time.time()
            models = {k: fit(k, target, rows, args, max_bins, h) for k in models}
            say(f"[h={h}] refitted on all {rows.count()} labelled rows in {time.time() - t0:.0f} s")
            rows.unpersist()
        paths = {}
        for k, m in models.items():   # kept for inspection even when a baseline is deployed
            paths[k] = f"h{h}" + (f"/{k}" if kind == "ens" else "")   # relative to the version folder
            m.write().overwrite().save(model_path(args.model_root, version, paths[k]))
        meta["horizons"][str(h)] = {
            "model": kind, "target": target, "path": paths[next(iter(paths))], "paths": paths,
            "cal_mae": cal_mae,
            "fallback": fallback, "model_cal_mae": r4(model_cal_mae), "baselines_cal_mae": base_mae,
            "rows": {"train": n_train, "cal": n_cal, "test": n_test},
            "train_until": t_to_iso(cal_start), "cal_start": t_to_iso(cal_start),
            "test_start": t_to_iso(test_start), "test_end": t_to_iso(test_end),
            "refit_all": refit, "tree_params": tree_params(h, args),
            # what score_pm25.py uses
            "residual_quantiles": q_deploy, "decision_threshold_unhealthy": th_deploy,
            "deploy_calibration": deploy_info,
            # what the test metrics used
            "residual_quantiles_cal": qmap, "calibration_rows_by_source": cal_groups,
            "decision_threshold_unhealthy_cal": threshold, "cal_fbeta_unhealthy": cal_f,
            "metrics_test": metrics, "metrics_by_source": by_src, "metrics_by_station": by_station,
            "metrics_by_month": by_month,
            "reliability": reliability,
            "feature_importance": [[n, round(v, 4)] for n, v in importance],
        }
        say(f"[h={h}] {('baseline/' + fallback) if fallback else kind + '/' + target}: MAE {metrics['mae']} "
              f"vs persistence {metrics['mae_persistence']} vs same-hour {metrics['mae_samehour']} "
              f"vs climatology {metrics['mae_climatology']} | 80% coverage {metrics['coverage80']} | "
              f"alert threshold {threshold} (deployed: {th_deploy}, from the {args.deploy_calibration} window)")
        for df in (test_pred, cal_cached, train):   # `data` is freed by Spark once nothing refers to it
            df.unpersist()

    if not meta["horizons"]:
        sys.exit("no horizon could be trained (empty splits)")
    meta["horizons"] = {k: meta["horizons"][k] for k in sorted(meta["horizons"], key=int)}
    write_text(spark, f"{args.model_root}/{version}/meta.json", json.dumps(meta, ensure_ascii=False, indent=2))
    if not args.no_latest:
        write_text(spark, f"{args.model_root}/LATEST", version + "\n")
    print(f"saved {args.model_root}/{version} ({', '.join('h' + k for k in meta['horizons'])})"
          + ("" if args.no_latest else "; LATEST updated"))
    spark.stop()


if __name__ == "__main__":
    main()

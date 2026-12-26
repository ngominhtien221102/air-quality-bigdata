"""Shared helpers for the PM2.5 forecast jobs (role E).

Everything here runs as native Spark expressions or on the driver only, so
executors never start Python workers (no Python UDFs, no createDataFrame from
Python lists). That keeps the jobs independent of the Python/numpy setup of the
spark-worker image.
"""
import json
import math

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

MODEL_ROOT = "hdfs://namenode:9000/models/pm25_forecast"
AQ_ROOT = "hdfs://namenode:9000/data/parquet/aq"
WX_ROOT = "hdfs://namenode:9000/data/parquet/wx"
WXF_ROOT = ""   # weather forecasts are optional: the batch layer does not write them yet

# US EPA PM2.5 breakpoints, same table as ingestion/normalizer.py (SCHEMA_CONTRACT §2).
PM25_BREAKPOINTS = [
    (0.0, 9.0, 0, 50, "GOOD"),
    (9.1, 35.4, 51, 100, "MODERATE"),
    (35.5, 55.4, 101, 150, "USG"),
    (55.5, 125.4, 151, 200, "UNHEALTHY"),
    (125.5, 225.4, 201, 300, "VERY_UNHEALTHY"),
    (225.5, 325.4, 301, 500, "HAZARDOUS"),
]
USG_PM25 = 35.5        # AQI 101: kém cho nhóm nhạy cảm
UNHEALTHY_PM25 = 55.5  # AQI 151: ngưỡng phát cảnh báo của hợp đồng (alert THRESHOLD_EXCEEDED)

PERCENTILES = [i / 100.0 for i in range(1, 100)]  # stored residual quantiles, 1 % .. 99 %


def spark_session(app_name: str, shuffle_partitions: int = 8) -> SparkSession:
    """Master and resources come from spark-submit; only job-level settings here."""
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
            .getOrCreate())


def materialise(df):
    """Compute df once, keep its rows and forget the plan behind them.

    persist() keeps the rows too, but every later action still walks the whole plan (window functions over
    more than 100 columns) to find its cached part: 2 to 4 seconds of planning each time, dozens of times a
    run. On two cores this took the quick run from 5:03 to 2:46 for two horizons, with the same errors."""
    return df.localCheckpoint(eager=True)


def load_pipeline(path):
    """A saved PipelineModel, read by the JVM alone.

    PipelineModel.load first reads the metadata through a Python RDD. That starts a Python worker, which the
    executors may not have, and which crashes on Windows with Python 3.12 and later ("Python worker exited
    unexpectedly")."""
    from pyspark.ml import PipelineModel
    from pyspark.ml.util import JavaMLReader
    return JavaMLReader(PipelineModel).load(path)


# --------------------------------------------------------------------------- HDFS text I/O
def _fs_and_path(spark: SparkSession, path: str):
    jvm = spark.sparkContext._jvm
    jpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = jpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return jvm, fs, jpath


def write_text(spark: SparkSession, path: str, text: str) -> None:
    """Write one small UTF-8 file (hdfs:// or file://) from the driver, overwriting it."""
    jvm, fs, jpath = _fs_and_path(spark, path)
    out = fs.create(jpath, True)
    try:
        out.write(bytearray(text.encode("utf-8")))
    finally:
        out.close()


def read_text(spark: SparkSession, path: str) -> str:
    jvm, fs, jpath = _fs_and_path(spark, path)
    stream = fs.open(jpath)
    try:
        reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, "UTF-8"))
        lines = []
        line = reader.readLine()
        while line is not None:
            lines.append(line)
            line = reader.readLine()
        return "\n".join(lines)
    finally:
        stream.close()


def path_exists(spark: SparkSession, path: str) -> bool:
    _, fs, jpath = _fs_and_path(spark, path)
    return bool(fs.exists(jpath))


def resolve_version(spark: SparkSession, model_root: str, version: str = "latest") -> str:
    if version and version.lower() != "latest":
        return version
    return read_text(spark, f"{model_root}/LATEST").strip()


def load_meta(spark: SparkSession, model_root: str, version: str) -> dict:
    return json.loads(read_text(spark, f"{model_root}/{version}/meta.json"))


# --------------------------------------------------------------------------- AQI (native Spark)
def aqi_expr(pm25: Column) -> Column:
    """US EPA AQI from a PM2.5 concentration column, same rule as normalizer.pm25_to_us_epa_aqi."""
    c = F.floor(pm25 * 10 + 1e-6) / 10
    expr = F.when(pm25.isNull() | (pm25 < 0) | (pm25 > 1000), F.lit(None).cast("int"))
    expr = expr.when(c > 325.4, F.lit(500))
    for c_lo, c_hi, i_lo, i_hi, _ in PM25_BREAKPOINTS:
        slope = (i_hi - i_lo) / (c_hi - c_lo)
        expr = expr.when((c >= c_lo) & (c <= c_hi),
                         F.round(F.lit(slope) * (c - F.lit(c_lo)) + F.lit(i_lo)).cast("int"))
    return expr.otherwise(F.lit(500))


def aqi_level_expr(aqi: Column) -> Column:
    return (F.when(aqi.isNull(), F.lit(None).cast("string"))
            .when(aqi <= 50, "GOOD").when(aqi <= 100, "MODERATE").when(aqi <= 150, "USG")
            .when(aqi <= 200, "UNHEALTHY").when(aqi <= 300, "VERY_UNHEALTHY")
            .otherwise("HAZARDOUS"))


# --------------------------------------------------------------------------- models
ENS_KINDS = ("gbt", "rf")   # "ens" = the average of these two models' outputs


def transform_any(models: dict, kind: str, df):
    """Add the model output `prediction` (target space) of one fitted PipelineModel, or of the
    GBT + RF average when kind == "ens"; models = {"gbt": ..., "rf": ...}."""
    if kind != "ens":
        return models[kind].transform(df).drop("features")
    a = models["gbt"].transform(df).withColumnRenamed("prediction", "p_gbt").drop("features", "station_idx")
    b = models["rf"].transform(a).withColumnRenamed("prediction", "p_rf").drop("features")
    return b.withColumn("prediction", (F.col("p_gbt") + F.col("p_rf")) / 2).drop("p_gbt", "p_rf")


# --------------------------------------------------------------------------- baselines
# Forecasts a model must beat on the calibration period, else the horizon falls back to the best of them.
BASELINE_COLS = {"persistence": "pm25",            # PM2.5 stays as it is now
                 "samehour": "pm25_samehour"}      # usual PM2.5 at the target's hour of day (last 7 days)


def pick_fallback(model_mae: float, baseline_mae: dict):
    """Name of the baseline to deploy instead of the model, or None when the model is better."""
    usable = {k: v for k, v in baseline_mae.items() if v is not None}
    if model_mae is None or not usable:
        return None
    best = min(usable, key=usable.get)
    return best if usable[best] < model_mae else None


# --------------------------------------------------------------------------- conformal intervals
def scale_expr(level: Column, floor: float) -> Column:
    """Residual scale: errors grow with the pollution level, so residuals are divided by
    (level + floor) before their quantiles are taken. Models since v3 use the forecast
    itself as the level (meta.json scale.column = "pred"); older ones the 24 h mean."""
    return level + F.lit(float(floor))


# Since round 3 the scale also grows with how much PM2.5 moved in the last 24 h: on the real 2024
# data that kept 80 % intervals closer to 80 % in the dry season, mostly for high forecasts.
SCALE = {"column": "pred", "plus": ["pm25_std24"]}


def scale_from_meta(scale_meta: dict) -> Column:
    """The residual scale a model was calibrated with: column + sum(plus) + floor (meta.json "scale")."""
    level = F.col(scale_meta.get("column", "pm25_mean24"))
    for c in scale_meta.get("plus", []):
        level = level + F.col(c)
    return scale_expr(level, scale_meta["floor"])


def model_path(model_root: str, version: str, stored: str) -> str:
    """Full path of a saved model. Since round 3 meta.json keeps paths relative to the version
    folder (h12/gbt), so a model folder can be copied between HDFS and a local disk; older
    runs kept absolute paths, which are used as they are."""
    if "://" in stored or stored.startswith("/"):
        return stored
    return f"{model_root.rstrip('/')}/{version}/{stored}"


def quantile_at(q_list, level: float) -> float:
    """Linear interpolation in the stored 1..99 % residual quantiles."""
    pos = level * 100.0 - 1.0
    pos = min(max(pos, 0.0), len(q_list) - 1.0)
    lo = int(math.floor(pos))
    hi = min(lo + 1, len(q_list) - 1)
    w = pos - lo
    return q_list[lo] * (1 - w) + q_list[hi] * w


def interval_cols(pred: Column, scale: Column, q_list, level: float):
    """Two-sided split-conformal interval at `level` (e.g. 0.8), clipped at 0."""
    lo_q = quantile_at(q_list, (1 - level) / 2)
    hi_q = quantile_at(q_list, 1 - (1 - level) / 2)
    lo = F.greatest(F.lit(0.0), pred + scale * F.lit(lo_q))
    hi = F.greatest(F.lit(0.0), pred + scale * F.lit(hi_q))
    return lo, hi


def by_source(qmap, make) -> Column:
    """Mondrian (group-wise) conformal: pick the residual quantiles of the row's source.

    qmap = {"all": [...], "openaq": [...], "open_meteo": [...]} (groups with too few
    calibration rows are absent and fall back to "all"); make(q_list) builds the Column."""
    if isinstance(qmap, list):            # meta.json of an older run: one pooled list
        return make(qmap)
    expr = make(qmap["all"])
    for src in sorted(k for k in qmap if k != "all"):
        expr = F.when(F.col("source") == src, make(qmap[src])).otherwise(expr)
    return expr


def forecast_expr(target: str, pm25: Column, prediction: Column) -> Column:
    """Back-transform the model output to µg/m³, never below 0.

    delta:    prediction = PM2.5(t+h) - PM2.5(t)
    logratio: prediction = log(1 + PM2.5(t+h)) - log(1 + PM2.5(t)), i.e. a relative change"""
    if target == "delta":
        value = pm25 + prediction
    elif target == "logratio":
        value = F.expm1(F.log1p(pm25) + prediction)
    else:
        raise ValueError(f"unknown target {target}")
    return F.greatest(F.lit(0.0), value)


def target_expr(target: str, label: Column, pm25: Column) -> Column:
    if target == "delta":
        return label - pm25
    if target == "logratio":
        return F.log1p(label) - F.log1p(pm25)
    raise ValueError(f"unknown target {target}")


def p_exceed_expr(pred: Column, scale: Column, q_list, threshold: float) -> Column:
    """P(PM2.5 >= threshold) = share of calibration residuals r with pred + scale*r >= threshold.

    Uses Spark's higher-order `filter` over a literal array, so it stays in the JVM.
    The share is clipped to [0.01, 0.99]: 99 stored quantiles cannot resolve tails
    finer than that, and an exact 0 or 1 would overstate certainty.
    """
    arr = F.array(*[F.lit(float(q)) for q in q_list])
    need = (F.lit(float(threshold)) - pred) / scale
    share = F.size(F.filter(arr, lambda r: r >= need)) / F.lit(float(len(q_list)))
    return F.least(F.lit(0.99), F.greatest(F.lit(0.01), share))

"""Feature building for the PM2.5 forecast (role E).

One row = one station at issue hour t. Every feature uses only data at or before t;
the label is PM2.5 at t + h. Hours are an integer index t = floor(epoch / 3600).

Lags, rolling statistics, same-hour means and labels are all window functions over ONE
window spec (partition by station, order by t). A range frame on t picks an exact hour:
rangeBetween(-k, -k) is the row at t-k if it exists, else null. So a gap in the
sensor data never shifts a lag or a label, and Spark sorts the data once instead of
running one shuffle join per lag.

Same-hour mean (pm25_samehour): the mean PM2.5 at the target's hour of day over the
last SAMEHOUR_DAYS days, all at or before t. It tells the model the level the series
has recently had at that hour, so long-horizon forecasts revert to the current season's
level instead of the training period's average.

Inputs follow docs/SCHEMA_CONTRACT.md §4:
  AQ  hdfs://namenode:9000/data/parquet/aq/  (source, station_id, event_time, city, region,
      lat, lon, pm25, pm10, no2, o3, so2, co, aqi, ... ; country/year/month partitions)
  WX  hdfs://namenode:9000/data/parquet/wx/  (station_id, event_time, temp_c, humidity_pct,
      wind_speed_ms, wind_dir_deg, precip_mm, lat, lon ; country/year/month partitions)

Open-Meteo "stations" (VN-HN-001, ...) are CAMS model grid points; OpenAQ stations
(OAQ-...) are real monitors. Weather only exists at the Open-Meteo points, so each
station is mapped to its nearest Open-Meteo point (itself for Open-Meteo rows) within
max_km; that point's weather and CAMS PM2.5 become features.

Round 4 adds three groups:
  neighbours  PM2.5 now at the other Open-Meteo cells, weighted by distance (near, region)
              and by whether the wind blows from them (upwind): pollution moves between cells
  level       how far PM2.5 has been above or below its usual level over the last 6 / 24 h,
              and the last day against the last week
  fc_*        the weather FORECAST for the target hour and for the hours up to it (optional
              parquet/wxf root). Only forecasts already published at t are used: see fc_lead
"""
import math
from datetime import datetime, timedelta

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

LAGS = [1, 2, 3, 6, 12, 24, 48, 168]
SAMEHOUR_DAYS = 7                        # days averaged by the same-hour-of-day features
# history a scoring run must read: the typical level (7 days) is itself averaged over the last 24 h
LOOKBACK_HOURS = max(max(LAGS), 24 * SAMEHOUR_DAYS) + 48
POLLUTANTS = ["pm10", "no2", "o3", "so2", "co"]
WEATHER = ["temp_c", "humidity_pct", "wind_speed_ms", "wind_dir_deg", "precip_mm"]
UTC8_COUNTRIES = ["MY", "SG", "PH"]     # everything else in the catalog is UTC+7
PI = 3.141592653589793

FC_FIELDS = ["temp_c", "humidity_pct", "wind_speed_ms", "wind_dir_deg", "precip_mm"]
FC_LEADS = ["day1", "day2"]             # predicted at least 24 h / 48 h before the valid hour
NB_MIN_KM = 30.0                        # closer cells are the station's own cell (cams_pm25)
NB_SCALE_KM = {"near": 150.0, "region": 500.0, "up": 250.0}   # e-folding distance of the weights

# Sentinel for a missing value after imputation; trees split it off like any value.
MISSING = -1.0
MISSING_TEMP = -99.0

LEVEL = ["anomaly6", "anomaly24", "level_24_168", "lgap_24h", "trend24", "lgap_last_sameh", "lgap_min24"]
NEIGHBOUR = ["nb_near_lgap", "nb_near_d3", "nb_near_d24", "nb_region_lgap", "nb_region_d24",
             "nb_up_lgap", "nb_up_d6"]

FEATURES = (
    ["pm25"] + [f"pm25_lag{k}" for k in LAGS] + ["n_lag_missing"]
    + ["pm25_mean6", "pm25_mean24", "pm25_max24", "pm25_std24", "pm25_d1", "pm25_d3"]
    + ["pm25_samehour", "samehour_lgap", "now_anomaly"]
    + LEVEL + NEIGHBOUR
    + POLLUTANTS + ["pm_ratio"]
    + ["temp_c", "humidity_pct", "wind_speed_ms", "wind_u", "wind_v", "precip_mm",
       "precip_6h", "wind_mean6", "rh_growth", "has_weather"]
    + ["cams_pm25", "cams_d3", "cams_minus_obs", "map_dist_km", "is_model_point"]
    + ["hour_local", "hour_sin", "hour_cos", "dow", "is_weekend"]
    + ["station_idx"]   # added by the pipeline's StringIndexer
)
# added to FEATURES by train_pm25.py when a weather-forecast root is given (--wxf)
FC_FEATURES = ["fc_temp", "fc_rh", "fc_wind", "fc_u", "fc_v", "fc_wind_mean", "fc_u_mean", "fc_v_mean",
               "fc_precip_sum", "fc_dtemp", "fc_dwind", "has_fc"]
# finish_features still computes month_sin / month_cos, which models before round 3 read. They are
# no longer model inputs: with one year of data the months of a chronological test period (and of
# the forecasts after the data ends) never occur in training, and on the 2024 data the trees used
# them for spurious splits (test MAE at 6-24 h 0-1 % worse, at high PM2.5 up to 6 % worse).
OLD_CALENDAR = ["month_sin", "month_cos"]


# --------------------------------------------------------------------------- loading
def _month_key(d: datetime) -> int:
    return d.year * 100 + d.month


def read_partitioned(spark: SparkSession, root: str, countries=None, start=None, end=None) -> DataFrame:
    """Read a country/year/month Parquet root with partition pruning and an event_time range.

    start/end are naive UTC datetimes (end exclusive)."""
    df = spark.read.parquet(root)
    cols = set(df.columns)
    if countries and "country" in cols:
        df = df.where(F.col("country").isin(list(countries)))
    if "year" in cols and "month" in cols:
        key = F.col("year") * 100 + F.col("month")
        if start is not None:
            df = df.where(key >= _month_key(start))
        if end is not None:
            df = df.where(key <= _month_key(end - timedelta(seconds=1)))
    # string literals are parsed in the session time zone (UTC); Python datetimes would use the OS zone
    if start is not None:
        df = df.where(F.col("event_time") >= F.to_timestamp(F.lit(start.strftime("%Y-%m-%d %H:%M:%S"))))
    if end is not None:
        df = df.where(F.col("event_time") < F.to_timestamp(F.lit(end.strftime("%Y-%m-%d %H:%M:%S"))))
    return df


def _hour_index(col):
    return F.floor(F.unix_timestamp(col) / 3600).cast("long")


def prepare_aq(aq: DataFrame) -> DataFrame:
    """Hourly AQ table keyed by (station_id, t); tolerant of the notebook's aq_sample schema."""
    cols = set(aq.columns)
    if "source" not in cols:
        aq = aq.withColumn("source", F.when(F.col("station_id").startswith("OAQ-"), "openaq")
                           .otherwise("open_meteo"))
    for c in ["city", "region", "country"]:
        if c not in cols:
            aq = aq.withColumn(c, F.lit(None).cast("string"))
    for c in ["lat", "lon"] + POLLUTANTS:
        if c not in cols:
            aq = aq.withColumn(c, F.lit(None).cast("double"))
    return (aq.where(F.col("pm25").between(0, 1000))           # contract §7.3 sensor guard
            .withColumn("t", _hour_index("event_time"))
            .select("station_id", "source", "country", "city", "region", "lat", "lon", "t",
                    "pm25", *POLLUTANTS)
            .dropDuplicates(["station_id", "t"]))


def prepare_wx(wx: DataFrame) -> DataFrame:
    return (wx.withColumn("t", _hour_index("event_time"))
            .select(F.col("station_id").alias("point_id"), "t", *WEATHER)
            .dropDuplicates(["point_id", "t"]))


def prepare_wxf(wxf: DataFrame) -> DataFrame:
    """Archived weather forecasts keyed by (point_id, t = VALID hour), fields <name>_<lead>."""
    return (wxf.withColumn("t", _hour_index("event_time"))
            .select(F.col("station_id").alias("point_id"), "t",
                    *[f"{c}_{lead}" for lead in FC_LEADS for c in FC_FIELDS])
            .dropDuplicates(["point_id", "t"]))


def fc_lead(h: int) -> str:
    """Which archived forecast a forecast issued at t may use for the hour t + h.

    day1 was made 24 h before the valid hour t + h, i.e. at t + h - 24, and takes a few hours to
    be published: usable at t when h <= 18. Beyond that, day2 (made at t + h - 48)."""
    if h > 42:
        raise ValueError("weather forecasts are archived for horizons up to 42 h")
    return "day1" if h <= 18 else "day2"


def duplicate_series(aq: DataFrame) -> dict:
    """Stations whose PM2.5 series repeats another station's hour for hour.

    A gridded source gives every point inside one grid cell the same values: with
    Open-Meteo (CAMS, ~45 km cells) five 2024 points around Ho Chi Minh City share one
    series, as do Hanoi-001 and Bac Ninh. Counting such a series once per point would
    weight it several times in calibration and test metrics. Returns {station: kept},
    kept being the smallest station_id of its group; aq is the output of prepare_aq."""
    sig = (aq.groupBy("station_id")
           .agg(F.count("*").alias("n"), F.min("t").alias("t0"), F.max("t").alias("t1"),
                # order-free fingerprint of the (hour, value) pairs; a sum of values mod a prime fits in a long
                F.sum(F.pmod(F.xxhash64("t", "pm25"), F.lit(2147483647))).alias("fp")))
    w = Window.partitionBy("n", "t0", "t1", "fp").orderBy("station_id")
    rows = (sig.withColumn("kept", F.first("station_id").over(w))
            .where(F.col("kept") != F.col("station_id")).collect())
    return {r["station_id"]: r["kept"] for r in rows}


# --------------------------------------------------------------------------- station mapping
def station_map(aq: DataFrame, wx: DataFrame = None, max_km: float = 30.0) -> DataFrame:
    """Nearest Open-Meteo point for every station (versioned with the model in meta.json).

    Candidate points are the WX stations when weather is given, else the Open-Meteo AQ
    stations. Returns station_id, point_id (null beyond max_km), map_dist_km."""
    stations = (aq.groupBy("station_id")
                .agg(F.first("lat", True).alias("lat"), F.first("lon", True).alias("lon")))
    if wx is not None and {"lat", "lon"} <= set(wx.columns):
        points = wx.groupBy("station_id").agg(F.first("lat", True).alias("p_lat"),
                                              F.first("lon", True).alias("p_lon"))
    else:
        points = (aq.where(F.col("source") == "open_meteo").groupBy("station_id")
                  .agg(F.first("lat", True).alias("p_lat"), F.first("lon", True).alias("p_lon")))
    points = points.withColumnRenamed("station_id", "point_id")
    rad = F.lit(PI / 180.0)
    dlat = (F.col("p_lat") - F.col("lat")) * rad
    dlon = (F.col("p_lon") - F.col("lon")) * rad
    a = (F.sin(dlat / 2) ** 2
         + F.cos(F.col("lat") * rad) * F.cos(F.col("p_lat") * rad) * F.sin(dlon / 2) ** 2)
    dist = F.lit(2 * 6371.0) * F.asin(F.sqrt(F.least(F.lit(1.0), a)))
    pairs = (stations.where(F.col("lat").isNotNull()).crossJoin(F.broadcast(points))
             .withColumn("map_dist_km", dist))
    best = (pairs.withColumn("rk", F.row_number().over(
        Window.partitionBy("station_id").orderBy("map_dist_km", "point_id")))
        .where(F.col("rk") == 1)
        .select("station_id",
                F.when(F.col("map_dist_km") <= max_km, F.col("point_id")).alias("point_id"),
                F.round("map_dist_km", 2).alias("map_dist_km")))
    # stations without coordinates keep a row with no point
    return stations.select("station_id").join(best, "station_id", "left")


def neighbour_table(aq: DataFrame, dups: dict) -> dict:
    """{"points": [cell ids], "stations": {station: [[dx_km, dy_km], ...]}}: where every distinct
    Open-Meteo cell lies from every station. Versioned with the model in meta.json, so scoring uses
    the cells the model was trained with. aq is the output of prepare_aq."""
    rows = (aq.groupBy("station_id").agg(F.first("lat", True).alias("lat"), F.first("lon", True).alias("lon"),
                                         F.first("source", True).alias("source"))
            .orderBy("station_id").collect())
    cells = [r for r in rows if r["source"] == "open_meteo" and r["station_id"] not in dups
             and r["lat"] is not None and r["lon"] is not None]
    out = {}
    for r in rows:
        if r["lat"] is None or r["lon"] is None:
            continue
        kx = 111.32 * math.cos(math.radians(r["lat"]))
        own = dups.get(r["station_id"], r["station_id"])   # its own cell is no neighbour: distance 0
        out[r["station_id"]] = [[0.0, 0.0] if c["station_id"] == own else
                                [round((c["lon"] - r["lon"]) * kx, 1), round((c["lat"] - r["lat"]) * 110.57, 1)]
                                for c in cells]
    return {"points": [c["station_id"] for c in cells], "stations": out}


# --------------------------------------------------------------------------- features
def _weighted(vals: Column, weights: Column) -> Column:
    """Weighted mean of an array column, skipping nulls; null when no weight is left."""
    num = F.aggregate(F.zip_with(vals, weights, lambda v, w: F.coalesce(v * w, F.lit(0.0))),
                      F.lit(0.0).cast("double"), lambda a, x: a + x)
    den = F.aggregate(F.zip_with(vals, weights, lambda v, w: F.when(v.isNotNull(), w).otherwise(F.lit(0.0))),
                      F.lit(0.0).cast("double"), lambda a, x: a + x)
    return F.when(den > 1e-9, num / den)


def add_neighbours(feat: DataFrame, aq: DataFrame, neighbours: dict) -> DataFrame:
    """Neighbour columns nb_near, nb_near_3, ... (µg/m³) for every (station_id, t) of `feat`.

    One row per hour holds the PM2.5 of all cells as an array (cells x 1 row, broadcast), so
    this needs no shuffle of the big table. feat must have wind_u3 / wind_v3 (3 h mean wind)."""
    names = ["nb_near", "nb_near_3", "nb_near_dd", "nb_region", "nb_region_dd", "nb_up", "nb_up_6"]
    points = (neighbours or {}).get("points") or []
    stations = {k: v for k, v in ((neighbours or {}).get("stations") or {}).items()
                if any(math.hypot(*xy) > NB_MIN_KM for xy in v)}
    if not points or not stations:
        for c in names:
            feat = feat.withColumn(c, F.lit(None).cast("double"))
        return feat
    spark = feat.sparkSession
    grid = (aq.where(F.col("station_id").isin(points)).groupBy("t").pivot("station_id", points)
            .agg(F.first("pm25")).select("t", F.array(*[F.col(f"`{p}`") for p in points]).alias("v0")))
    # the arrays k hours earlier by an exact-hour join on the small table
    small = grid
    for k in (3, 6, 24):
        small = small.join(grid.select((F.col("t") + k).alias("t"), F.col("v0").alias(f"v{k}")), "t", "left")

    def arr(xs):
        return "array(" + ", ".join(f"{x!r}D" for x in xs) + ")"

    rows = []
    for st, xy in sorted(stations.items()):
        d = [math.hypot(*p) for p in xy]
        far = [x > NB_MIN_KM for x in d]
        w = {k: [round(math.exp(-x / s), 6) if ok else 0.0 for x, ok in zip(d, far)]
             for k, s in NB_SCALE_KM.items()}
        ux = [round(p[0] / x, 4) if ok else 0.0 for p, x, ok in zip(xy, d, far)]   # unit vector to the cell
        uy = [round(p[1] / x, 4) if ok else 0.0 for p, x, ok in zip(xy, d, far)]
        rows.append("('{}', {}, {}, {}, {}, {})".format(st.replace("'", "''"), arr(w["near"]), arr(w["region"]),
                                                        arr(w["up"]), arr(ux), arr(uy)))
    weights = spark.sql("SELECT * FROM VALUES " + ", ".join(rows) + " AS n(station_id, w_near, w_region, w_up, ux, uy)")
    out = (feat.join(F.broadcast(weights), "station_id", "left").join(F.broadcast(small), "t", "left"))
    speed = F.sqrt(F.col("wind_u3") ** 2 + F.col("wind_v3") ** 2) + F.lit(1e-6)
    # air arrives from direction -(u, v): weight a cell by cos² of its angle to that direction
    along = F.zip_with("ux", "uy", lambda x, y: F.greatest(
        F.lit(0.0), -(x * F.col("wind_u3") + y * F.col("wind_v3")) / speed) ** 2)
    out = out.withColumn("w_upwind", F.zip_with("w_up", along, lambda a, b: a * b))
    diff = F.zip_with("v0", "v24", lambda a, b: a - b)
    out = (out.withColumn("nb_near", _weighted(F.col("v0"), F.col("w_near")))
           .withColumn("nb_near_3", _weighted(F.col("v3"), F.col("w_near")))
           .withColumn("nb_near_dd", _weighted(diff, F.col("w_near")))
           .withColumn("nb_region", _weighted(F.col("v0"), F.col("w_region")))
           .withColumn("nb_region_dd", _weighted(diff, F.col("w_region")))
           .withColumn("nb_up", _weighted(F.col("v0"), F.col("w_upwind")))
           .withColumn("nb_up_6", _weighted(F.col("v6"), F.col("w_upwind"))))
    return out.drop("v0", "v3", "v6", "v24", "w_near", "w_region", "w_up", "ux", "uy", "w_upwind")


def samehour_offset(h: int) -> int:
    """Offset (<= 0) from t to the latest hour at or before t whose hour of day is that of t + h."""
    return int(h) - 24 * math.ceil(int(h) / 24)


def _mean_of(cols):
    """Mean of the non-null columns, null when all are null."""
    total = sum(F.coalesce(c, F.lit(0.0)) for c in cols)
    n = sum(c.isNotNull().cast("int") for c in cols)
    return F.when(n > 0, total / n)


def build_features(aq: DataFrame, wx: DataFrame = None, smap: DataFrame = None, horizons=(),
                   labels: bool = True, wxf: DataFrame = None, neighbours: dict = None,
                   dups: dict = None) -> DataFrame:
    """Raw (not yet imputed) features for every (station_id, t) in `aq` (output of prepare_aq).

    wx is the output of prepare_wx; smap the output of station_map. `horizons` gives the
    per-horizon same-hour mean pm25_sh_h{h} and, when `labels` is true (training),
    label_h{h} = PM2.5 at exactly t + h (null when that hour is missing). wxf is the output of
    prepare_wxf and gives fc_*_h{h}; neighbours is the output of neighbour_table; dups is the
    output of duplicate_series and names the series each station carries (series_id)."""
    w = Window.partitionBy("station_id").orderBy("t")

    def at(k):                      # the row at exactly t + k (k < 0: the past)
        return w.rangeBetween(k, k)

    def last(n):                    # the n hours ending at t
        return w.rangeBetween(-(n - 1), 0)

    def pm_at(k):
        return F.first("pm25").over(at(k))

    cols = [pm_at(-k).alias(f"pm25_lag{k}") for k in LAGS]
    cols += [F.avg("pm25").over(last(6)).alias("pm25_mean6"),
             F.avg("pm25").over(last(24)).alias("pm25_mean24"),
             F.max("pm25").over(last(24)).alias("pm25_max24"),
             F.stddev_samp("pm25").over(last(24)).alias("pm25_std24")]
    # the last day against the day before and the week
    cols += [F.min("pm25").over(last(24)).alias("pm25_min24"),
             F.avg("pm25").over(last(168)).alias("pm25_mean168"),
             F.avg("pm25").over(w.rangeBetween(-47, -24)).alias("pm25_mean24_prev")]
    # usual level at this hour of day: the previous SAMEHOUR_DAYS days, now excluded
    cols += [_mean_of([pm_at(-24 * d) for d in range(1, SAMEHOUR_DAYS + 1)]).alias("pm25_typical_now")]
    # usual level at the target's hour of day: the latest SAMEHOUR_DAYS such hours up to t
    for h in horizons:
        off = samehour_offset(h)
        cols += [_mean_of([pm_at(off - 24 * d) for d in range(SAMEHOUR_DAYS)]).alias(f"pm25_sh_h{int(h)}"),
                 pm_at(off).alias(f"pm25_lastsh_h{int(h)}")]
    if labels:
        cols += [pm_at(int(h)).alias(f"label_h{int(h)}") for h in horizons]
    # points inside one grid cell carry one series: the model knows them by that series' name
    series = F.col("station_id")
    for st, kept in sorted((dups or {}).items()):
        series = F.when(F.col("station_id") == st, F.lit(kept)).otherwise(series)
    feat = aq.select("*", series.alias("series_id"), *cols)   # one sort by (station_id, t) serves every column
    # how unusual each hour was, averaged over the last 6 and 24 h (same partitioning and order: no new shuffle)
    typical = F.coalesce("pm25_typical_now", "pm25_mean24", "pm25")
    feat = (feat.withColumn("anomaly", F.log1p("pm25") - F.log1p(typical))
            .withColumn("anomaly6", F.avg("anomaly").over(last(6)))
            .withColumn("anomaly24", F.avg("anomaly").over(last(24))).drop("anomaly"))

    if smap is None:
        feat = (feat.withColumn("point_id", F.when(F.col("source") == "open_meteo", F.col("station_id")))
                .withColumn("map_dist_km", F.when(F.col("source") == "open_meteo", F.lit(0.0))))
    else:
        feat = feat.join(F.broadcast(smap), "station_id", "left")

    # point table: CAMS PM2.5 and weather at each Open-Meteo point (small: points x hours),
    # joined to the stations in ONE join
    pw = Window.partitionBy("point_id").orderBy("t")
    points = (aq.where(F.col("source") == "open_meteo")
              .select(F.col("station_id").alias("point_id"), "t", F.col("pm25").alias("cams_pm25"))
              .withColumn("cams_d3", F.col("cams_pm25") - F.first("cams_pm25").over(pw.rangeBetween(-3, -3))))
    if labels:      # what CAMS says for the target hour: compared with the model at real monitors, never a feature
        points = points.select("*", *[F.first("cams_pm25").over(pw.rangeBetween(int(h), int(h))).alias(f"cams_h{int(h)}")
                                      for h in horizons])
    if wx is not None:
        u, v = _uv(F.col("wind_speed_ms"), F.col("wind_dir_deg"))
        wxh = (wx.withColumn("precip_6h", F.sum("precip_mm").over(pw.rangeBetween(-5, 0)))
               .withColumn("wind_mean6", F.avg("wind_speed_ms").over(pw.rangeBetween(-5, 0)))
               .withColumn("_u", u).withColumn("_v", v)
               .withColumn("wind_u3", F.avg("_u").over(pw.rangeBetween(-2, 0)))
               .withColumn("wind_v3", F.avg("_v").over(pw.rangeBetween(-2, 0))).drop("_u", "_v"))
        points = points.join(wxh, ["point_id", "t"], "full")
    else:
        for c in WEATHER + ["precip_6h", "wind_mean6", "wind_u3", "wind_v3"]:
            points = points.withColumn(c, F.lit(None).cast("double"))
    if wxf is not None:
        points = points.join(forecast_weather(wxf, horizons), ["point_id", "t"], "left")
    feat = feat.join(points, ["point_id", "t"], "left")
    return add_neighbours(feat, aq, neighbours)


def _uv(speed: Column, direction: Column):
    """Wind blowing FROM `direction` degrees as (u, v), pointing where the air goes."""
    rad = F.lit(PI / 180.0)
    return -speed * F.sin(direction * rad), -speed * F.cos(direction * rad)


def forecast_weather(wxf: DataFrame, horizons) -> DataFrame:
    """fc_*_h{h} for every (point_id, issue hour t): forecast at t + h and over t+1 .. t+h."""
    df = wxf
    for lead in FC_LEADS:
        u, v = _uv(F.col(f"wind_speed_ms_{lead}"), F.col(f"wind_dir_deg_{lead}"))
        df = df.withColumn(f"u_{lead}", u).withColumn(f"v_{lead}", v)
    # the issue hours just before the first valid hour need rows too: shift each valid hour back
    hs = sorted({int(h) for h in horizons})
    if not hs:
        return df.select("point_id", "t")
    issue = df.select("point_id", "t")
    first = df.groupBy("point_id").agg(F.min("t").alias("t0"))
    early = first.select("point_id", F.explode(F.sequence(F.col("t0") - F.lit(max(hs)), F.col("t0") - 1)).alias("t"))
    df = issue.unionByName(early).join(df, ["point_id", "t"], "left")
    pw = Window.partitionBy("point_id").orderBy("t")
    cols = []
    for h in hs:
        ld, at_h, path = fc_lead(h), pw.rangeBetween(h, h), pw.rangeBetween(1, h)
        for name, src in (("temp", "temp_c"), ("rh", "humidity_pct"), ("wind", "wind_speed_ms"), ("u", "u"), ("v", "v")):
            cols.append(F.first(f"{src}_{ld}").over(at_h).alias(f"fc_{name}_h{h}"))
        for name, src in (("wind_mean", "wind_speed_ms"), ("u_mean", "u"), ("v_mean", "v")):
            cols.append(F.avg(f"{src}_{ld}").over(path).alias(f"fc_{name}_h{h}"))
        cols.append(F.sum(f"precip_mm_{ld}").over(path).alias(f"fc_precip_sum_h{h}"))
    return df.select("point_id", "t", *cols)


def finish_features(feat: DataFrame, horizon: int) -> DataFrame:
    """Derived columns, calendar of the target hour, imputation; adds h, target_t and, when
    build_features computed them, `label` and `cams_target` (CAMS at the target hour) for this horizon."""
    rad = F.lit(PI / 180.0)
    offset = F.when(F.col("country").isin(UTC8_COUNTRIES), F.lit(8)).otherwise(F.lit(7))
    target_t = F.col("t") + F.lit(horizon)
    local_t = target_t + offset
    month = F.month(F.to_timestamp(F.from_unixtime(local_t * 3600)))
    lag_cols = [f"pm25_lag{k}" for k in LAGS]
    out = feat
    if f"label_h{horizon}" in feat.columns:
        out = out.withColumn("label", F.col(f"label_h{horizon}")).withColumn("cams_target", F.col(f"cams_h{horizon}"))
    # a missing same-hour mean (new station, long gap) falls back to the 24 h mean, then to now
    sh, last_sh = f"pm25_sh_h{horizon}", f"pm25_lastsh_h{horizon}"
    samehour = F.coalesce(*([F.col(sh)] if sh in feat.columns else []), F.col("pm25_mean24"), F.col("pm25"))
    typical_now = F.coalesce(F.col("pm25_typical_now"), F.col("pm25_mean24"), F.col("pm25"))
    out = (out
           .withColumn("h", F.lit(horizon))
           .withColumn("target_t", target_t)
           .withColumn("n_lag_missing", sum(F.col(c).isNull().cast("int") for c in lag_cols))
           .withColumn("pm25_samehour", samehour)
           # relative gap between the usual level at the target hour and now, and how unusual now is
           .withColumn("samehour_lgap", F.log1p(F.col("pm25_samehour")) - F.log1p(F.col("pm25")))
           .withColumn("now_anomaly", F.log1p(F.col("pm25")) - F.log1p(typical_now))
           .withColumn("level_24_168", F.log1p("pm25_mean24") - F.log1p("pm25_mean168"))
           .withColumn("lgap_24h", F.log1p("pm25") - F.log1p("pm25_lag24"))
           .withColumn("trend24", F.log1p("pm25_mean24") - F.log1p("pm25_mean24_prev"))
           .withColumn("lgap_last_sameh", (F.log1p(F.col(last_sh)) if last_sh in feat.columns
                                           else F.lit(None).cast("double")) - F.log1p("pm25"))
           .withColumn("lgap_min24", F.log1p("pm25_min24") - F.log1p("pm25"))
           .withColumn("nb_near_lgap", F.log1p("nb_near") - F.log1p("pm25"))
           .withColumn("nb_near_d3", F.col("nb_near") - F.col("nb_near_3"))
           .withColumn("nb_near_d24", F.col("nb_near_dd"))
           .withColumn("nb_region_lgap", F.log1p("nb_region") - F.log1p("pm25"))
           .withColumn("nb_region_d24", F.col("nb_region_dd"))
           .withColumn("nb_up_lgap", F.log1p("nb_up") - F.log1p("pm25"))
           .withColumn("nb_up_d6", F.col("nb_up") - F.col("nb_up_6"))
           .withColumn("pm25_d1", F.col("pm25") - F.col("pm25_lag1"))
           .withColumn("pm25_d3", F.col("pm25") - F.col("pm25_lag3"))
           .withColumn("pm_ratio", F.col("pm25") / (F.col("pm10") + F.lit(1.0)))
           # wind blowing FROM wind_dir_deg: (u, v) points where the air goes
           .withColumn("wind_u", -F.col("wind_speed_ms") * F.sin(F.col("wind_dir_deg") * rad))
           .withColumn("wind_v", -F.col("wind_speed_ms") * F.cos(F.col("wind_dir_deg") * rad))
           # hygroscopic growth of particles, kappa-Koehler-like, RH capped at 95 %
           .withColumn("rh_growth", F.pow(F.lit(1.0) - F.least(F.col("humidity_pct"), F.lit(95.0)) / 100.0,
                                          F.lit(-0.5)))
           .withColumn("has_weather", F.col("temp_c").isNotNull().cast("double"))
           .withColumn("cams_minus_obs", F.col("cams_pm25") - F.col("pm25"))
           .withColumn("is_model_point", (F.col("source") == "open_meteo").cast("double"))
           .withColumn("hour_local", F.pmod(local_t, F.lit(24)).cast("double"))
           .withColumn("hour_sin", F.sin(2 * PI * F.col("hour_local") / 24))
           .withColumn("hour_cos", F.cos(2 * PI * F.col("hour_local") / 24))
           # 1970-01-01 was a Thursday: Monday = 0
           .withColumn("dow", F.pmod(F.floor(local_t / 24) + F.lit(3), F.lit(7)).cast("double"))
           .withColumn("is_weekend", (F.col("dow") >= 5).cast("double"))
           .withColumn("month_sin", F.sin(2 * PI * (month - 1) / 12))
           .withColumn("month_cos", F.cos(2 * PI * (month - 1) / 12)))
    if f"fc_temp_h{horizon}" in feat.columns:
        for c in FC_FEATURES[:9]:
            out = out.withColumn(c, F.col(f"{c}_h{horizon}"))
        out = (out.withColumn("fc_dtemp", F.col("fc_temp") - F.col("temp_c"))
               .withColumn("fc_dwind", F.col("fc_wind") - F.col("wind_speed_ms"))
               .withColumn("has_fc", F.col("fc_temp").isNotNull().cast("double")))
        out = out.fillna({**{c: 0.0 for c in ("fc_u", "fc_v", "fc_u_mean", "fc_v_mean", "fc_dtemp", "fc_dwind")},
                          **{c: MISSING for c in ("fc_rh", "fc_wind", "fc_wind_mean", "fc_precip_sum")},
                          "fc_temp": MISSING_TEMP})
    # differences and log gaps are neutral at 0 when one side is missing
    out = out.fillna(0.0, subset=LEVEL + NEIGHBOUR)
    # imputation: lags fall back to the current value (as in notebook 02), the rest to sentinels
    for c in lag_cols:
        out = out.withColumn(c, F.coalesce(F.col(c), F.col("pm25")))
    out = (out.withColumn("pm25_d1", F.coalesce("pm25_d1", F.lit(0.0)))
           .withColumn("pm25_d3", F.coalesce("pm25_d3", F.lit(0.0)))
           .withColumn("pm25_std24", F.coalesce("pm25_std24", F.lit(0.0))))
    fill = {c: MISSING for c in POLLUTANTS + ["pm_ratio", "humidity_pct", "wind_speed_ms", "wind_u",
                                              "wind_v", "precip_mm", "precip_6h", "wind_mean6",
                                              "rh_growth", "cams_pm25", "map_dist_km"]}
    fill["temp_c"] = MISSING_TEMP
    fill["cams_minus_obs"] = 0.0
    fill["cams_d3"] = 0.0
    return out.fillna(fill)


def issue_rows(feat: DataFrame, as_of_t: int, max_staleness_h: int) -> DataFrame:
    """Per station, the latest hour t <= as_of_t that has PM2.5, if no older than max_staleness_h."""
    w = Window.partitionBy("station_id").orderBy(F.col("t").desc())
    return (feat.where((F.col("t") <= as_of_t) & (F.col("t") >= as_of_t - max_staleness_h))
            .withColumn("rk", F.row_number().over(w)).where(F.col("rk") == 1).drop("rk"))


def time_split(data: DataFrame, horizon: int, cal_frac: float, test_frac: float, cal_start: int = None,
               test_start: int = None):
    """Chronological train / calibration / test split with purging.

    A row's label lives at t + h, so a training row is kept only if its label time is
    before the calibration start (same for calibration vs test). The boundaries are the given
    hours, or the fractions of the rows. Returns (train, cal, test, cal_start_t, test_start_t)."""
    if cal_start is None or test_start is None:
        cal_q, test_q = data.approxQuantile("t", [1 - test_frac - cal_frac, 1 - test_frac], 0.001)
        cal_start, test_start = int(cal_q), int(test_q)
    train = data.where(F.col("t") + horizon < cal_start)
    cal = data.where((F.col("t") >= cal_start) & (F.col("t") + horizon < test_start))
    test = data.where(F.col("t") >= test_start)
    return train, cal, test, cal_start, test_start


def t_to_iso(t: int) -> str:
    return (datetime(1970, 1, 1) + timedelta(hours=int(t))).strftime("%Y-%m-%dT%H:00:00Z")

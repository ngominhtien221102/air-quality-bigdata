import argparse
import datetime as dt
import os
import sys
import time
import traceback

# spark/jobs (parent of this folder) on sys.path: the `speed` package and the shared `es_sink` module
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T  # noqa: E402

from otel_lite import Telemetry
from speed import rules, telemetry  # noqa: E402
from speed.supervisor import Supervisor
from speed.sinks import EsClient, PgAlertSink, publish_kafka  # noqa: E402

AQ_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("station_id", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("pm25", T.DoubleType()),
    T.StructField("pm10", T.DoubleType()),
    T.StructField("no2", T.DoubleType()),
    T.StructField("o3", T.DoubleType()),
    T.StructField("so2", T.DoubleType()),
    T.StructField("co", T.DoubleType()),
    T.StructField("aqi", T.DoubleType()),
    T.StructField("raw_value", T.DoubleType()),
    T.StructField("raw_unit", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("is_simulated", T.BooleanType()),
])

REASONS = ["ok", "sensor_fault", "bad_json", "missing_station_id", "bad_event_time", "country_out_of_scope",
           "bad_coordinates", "no_measurement", "future_event_time"]


def log(msg: str) -> None:
    now = dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S")
    print(f"[speed {now}Z] {msg}", flush=True)


LIVE_FOLDERS = {"raw.aq": "live_aq", "raw.wx": "live_wx"}


def live_messages(raw: DataFrame) -> DataFrame:
    simulated = F.coalesce(F.get_json_object("line", "$.is_simulated") == "true",
                           F.get_json_object("line", "$.source") == "simulator", F.lit(False))
    return (raw.select("topic", "partition", "offset", F.date_format("timestamp", "yyyy-MM-dd").alias("date"),
                       F.regexp_replace(F.col("value").cast("string"), "[\r\n]+", " ").alias("line"))
            .where(F.col("line").isNotNull() & ~simulated))


def make_archive_handler(root: str):
    def handle(df: DataFrame, batch_id: int):
        live = live_messages(df).persist()
        try:
            folders = {}
            spans = live.groupBy("topic", "date", "partition").agg(
                F.min("offset").alias("first"), F.max("offset").alias("last"), F.count("*").alias("messages"))
            for r in spans.orderBy("topic", "date", "partition").collect():
                folders.setdefault((r.topic, r.date), []).append((f"{r.partition}.{r.first}-{r.last}", r.messages))
            for (topic, date), parts in folders.items():
                folder = f"{LIVE_FOLDERS[topic]}/date={date}/{'_'.join(name for name, _ in parts)}"
                (live.where((F.col("topic") == topic) & (F.col("date") == date)).select("line").coalesce(1)
                 .write.mode("overwrite").text(f"{root.rstrip('/')}/{folder}"))
                log(f"speed_archive batch {batch_id}: {sum(n for _, n in parts)} messages -> {folder}")
        finally:
            live.unpersist()
    return handle


#1. Read + 2. Clean data from raw.aq topic
def parse(raw: DataFrame) -> DataFrame:
    """Kafka rows (value, timestamp) -> typed records with kafka_ts.

    Input (1 Kafka row, value is raw bytes):
        value     = b'{"event_id":"vn-hn-001_1797148800","station_id":"VN-HN-001","country":"VN",
                       "city":"Hanoi","lat":21.0285,"lon":105.8542,"event_time":"2026-12-13T08:00:00Z",
                       "pm25":82.4,"pm10":115.0,"no2":34.2,"o3":41.5,"so2":12.1,"co":0.9,"aqi":165,
                       "raw_value":82.4,"raw_unit":"ug/m3","source":"simulator","is_simulated":true}'
        timestamp = 2026-12-13 08:00:02

    Output: 1 row, 20 columns (original json + kafka_ts + the 18 schema fields).
    Second column = a broken input (value = b'abc xyz'): still 1 row, all 18 fields null
    (PERMISSIVE mode, the job does not fail); classify() later tags it bad_json.

        +--------------+------------------------------+---------------------+
        | column       | valid input                  | broken input        |
        +--------------+------------------------------+---------------------+
        | json         | '{"event_id":...}'           | 'abc xyz'           |
        | kafka_ts     | 2026-12-13 08:00:02          | 2026-12-13 08:00:05 |
        +--------------+------------------------------+---------------------+
        | event_id     | 'vn-hn-001_1797148800'       | null                |
        | station_id   | 'VN-HN-001'                  | null                |
        | country      | 'VN'                         | null                |
        | city         | 'Hanoi'                      | null                |
        | lat          | 21.0285                      | null                |
        | lon          | 105.8542                     | null                |
        | event_time   | '2026-12-13T08:00:00Z'       | null                |
        | pm25         | 82.4                         | null                |
        | pm10         | 115.0                        | null                |
        | no2          | 34.2                         | null                |
        | o3           | 41.5                         | null                |
        | so2          | 12.1                         | null                |
        | co           | 0.9                          | null                |
        | aqi          | 165.0                        | null                |
        | raw_value    | 82.4                         | null                |
        | raw_unit     | 'ug/m3'                      | null                |
        | source       | 'simulator'                  | null                |
        | is_simulated | True                         | null                |
        +--------------+------------------------------+---------------------+
    """
    j = raw.select(
        F.col("value").cast("string").alias("json"),
        F.col("timestamp").alias("kafka_ts"),
    ).withColumn("r", F.from_json("json", AQ_SCHEMA, {"mode": "PERMISSIVE"}))
    return j.select("json", "kafka_ts", "r.*")


def classify(parsed: DataFrame, countries, future_tolerance_min: int = 10) -> DataFrame:
    """Normalise fields and add `reason` (first failing rule wins). Pure DataFrame logic, testable in batch.

    Input : the 20-column rows from parse().
    Output: the same rows (none removed) with cleaned columns + 2 new columns: event_ts, reason.
            main() then keeps reason == 'ok' (windows) or reason == 'sensor_fault' (fault alerts).

    1) Normalisation (input -> output):
        +--------------+-------------------------------+--------------------------------------+
        | column       | input                         | output                               |
        +--------------+-------------------------------+--------------------------------------+
        | station_id   | ' vn-hn-001 '                 | 'VN-HN-001'           (trim + upper) |
        | country      | 'vn'                          | 'VN'                  (trim + upper) |
        | event_ts     | event_time '...T08:00:00Z'    | 2026-12-13 08:00:00   (new column)   |
        |              | event_time '13/12/2026 08:00' | null                                 |
        | pm25         | NaN                           | null                                 |
        | aqi          | -1 (or NaN, or > 1000)        | null                                 |
        | is_simulated | missing, source='simulator'   | True                                 |
        | event_id     | ''                            | 'vn-hn-001_1797148800' (station_sec) |
        +--------------+-------------------------------+--------------------------------------+

    2) Labels, checked top-down; the first matching rule sets `reason`
        +---+-----------------------------------------+----------------------+---------------------+
        | # | example input                           | reason               | goes to             |
        +---+-----------------------------------------+----------------------+---------------------+
        | 1 | value = b'abc xyz'                      | bad_json             | dropped (counted)   |
        | 2 | station_id missing / ''                 | missing_station_id   | dropped (counted)   |
        | 3 | event_time = '13/12/2026 08:00'         | bad_event_time       | dropped (counted)   |
        | 4 | country = 'TH'                          | country_out_of_scope | dropped (counted)   |
        | 5 | lat = 95 or lon missing                 | bad_coordinates      | dropped (counted)   |
        | 6 | pm25 and aqi both missing               | no_measurement       | dropped (counted)   |
        | 7 | event_time 09:00, kafka_ts 08:00:02     | future_event_time    | dropped (counted)   |
        |   | (more than 10 min ahead)                |                      |                     |
        | 8 | pm25 = -5 (or > 1000)                   | sensor_fault         | speed_sensor_fault* |
        | - | pm25 = 82.4, all fields valid           | ok                   | speed_aq_real / _sim|
        | - | pm25 = 245 (spike, still valid)         | ok                   | speed_aq_real / _sim|
        +---+-----------------------------------------+----------------------+---------------------+

    3) Example: 3 columns normalised + 2 NEW columns (other columns hidden).
       Input:
        +---------------+------------------------+------+
        | station_id    | event_time             | aqi  |
        +---------------+------------------------+------+
        | 'VN-HN-001'   | '2026-12-13T08:00:00Z' | 165  |
        | ' vn-hn-001 ' | '2026-12-13T08:01:30Z' | -1   |
        | 'VN-DN-001'   | '13/12/2026 08:00'     | 1500 |
        +---------------+------------------------+------+
       Output:
        +-------------+------------------------+-------+------------------------+----------------+
        | station_id  | event_time             | aqi   | event_ts NEW           | reason NEW     |
        +-------------+------------------------+-------+------------------------+----------------+
        | 'VN-HN-001' | '2026-12-13T08:00:00Z' | 165.0 | 2026-12-13 08:00:00    | ok             |
        | 'VN-HN-001' | '2026-12-13T08:01:30Z' | null  | 2026-12-13 08:01:30    | ok             |
        | 'VN-DN-001' | '13/12/2026 08:00'     | null  | null                   | bad_event_time |
        +-------------+------------------------+-------+------------------------+----------------+
        station_id: trim + upper.  aqi: < 0 or > 1000 is invalid -> null.
        event_ts: event_time string -> real timestamp (needed for windows/watermark); bad format -> null.
    """
    ts = F.coalesce(F.to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm:ssX"),
                    F.to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm:ss.SSSX"))
    pm25 = F.when(F.isnan("pm25"), F.lit(None).cast("double")).otherwise(F.col("pm25"))
    aqi = F.when(F.isnan("aqi") | (F.col("aqi") < 0) | (F.col("aqi") > 1000), F.lit(None).cast("double")) \
        .otherwise(F.col("aqi"))
    df = (parsed
          .withColumn("station_id", F.upper(F.trim("station_id")))
          .withColumn("country", F.upper(F.trim("country")))
          .withColumn("event_ts", ts)
          .withColumn("pm25", pm25)
          .withColumn("aqi", aqi)
          .withColumn("is_simulated", F.coalesce(F.col("is_simulated"), F.col("source") == "simulator", F.lit(False)))
          .withColumn("event_id", F.coalesce(
              F.when(F.length(F.trim("event_id")) > 0, F.trim("event_id")),
              F.concat_ws("_", F.lower("station_id"), F.unix_timestamp("event_ts").cast("string")))))
    reason = (
        F.when(F.col("json").isNull() | (F.col("station_id").isNull() & F.col("event_time").isNull()), "bad_json")
        .when(F.col("station_id").isNull() | (F.length("station_id") == 0), "missing_station_id")
        .when(F.col("event_ts").isNull(), "bad_event_time")
        .when(F.col("country").isNull() | ~F.col("country").isin(*countries), "country_out_of_scope")
        .when(F.col("lat").isNull() | F.col("lon").isNull() | ~F.col("lat").between(-90, 90)
              | ~F.col("lon").between(-180, 180), "bad_coordinates")
        .when(F.col("pm25").isNull() & F.col("aqi").isNull(), "no_measurement")
        .when(F.col("event_ts") > F.col("kafka_ts") + F.expr(f"INTERVAL {int(future_tolerance_min)} MINUTES"),
              "future_event_time")
        .when((F.col("pm25") < rules.PM25_MIN) | (F.col("pm25") > rules.PM25_MAX), "sensor_fault")
        .otherwise("ok"))
    return df.withColumn("reason", reason)


#3. Window
def window_aggregate(good: DataFrame, watermark: str, window: str) -> DataFrame:
    events = F.struct("event_id", "pm25", "aqi", "pm10")
    return (good
            .withWatermark("event_ts", watermark)
            .groupBy(F.window("event_ts", window).alias("w"), "station_id", "is_simulated")
            .agg(F.first("country", ignorenulls=True).alias("country"),
                 F.first("city", ignorenulls=True).alias("city"),
                 F.first("lat", ignorenulls=True).alias("lat"),
                 F.first("lon", ignorenulls=True).alias("lon"),
                 F.max("event_ts").alias("last_event_time"),
                 F.collect_set(events).alias("events")))


def window_stats(win: DataFrame) -> DataFrame:
    """Per window (station + 5 minutes): count, mean/min/max pm25, mean pm10, mean aqi.

    `events` is already de-duplicated by collect_set in window_aggregate, so each event counts once.
    avg/min/max/count skip nulls by themselves.

    Input (1 row per window, from window_aggregate; station columns hidden):
        +-------------+-------------+--------------------------------------------------+
        | w           | station_id  | events                                           |
        +-------------+-------------+--------------------------------------------------+
        | 08:00-08:05 | 'VN-HN-001' | [{pm25:40, pm10:60, aqi:100},                    |
        |             |             |  {pm25:44, pm10:66, aqi:100},                    |
        |             |             |  {pm25:48, pm10:72, aqi:100}]                    |
        +-------------+-------------+--------------------------------------------------+

    Step 1 - explode (1 row per event):
        +-------------+-------------+---------+---------+-------+
        | w           | station_id  | e.pm25  | e.pm10  | e.aqi |
        +-------------+-------------+---------+---------+-------+
        | 08:00-08:05 | 'VN-HN-001' | 40      | 60      | 100   |
        | 08:00-08:05 | 'VN-HN-001' | 44      | 66      | 100   |
        | 08:00-08:05 | 'VN-HN-001' | 48      | 72      | 100   |
        +-------------+-------------+---------+---------+-------+

    Step 2 - groupBy window + agg -> Output (1 row per window):
        +--------------+------------+-------------+----------+--------+------+----------+----------+------+--------------+
        | window_start | window_end | station_id  | n_events | n_pm25 | pm25 | pm25_min | pm25_max | pm10 | aqi_reported |
        +--------------+------------+-------------+----------+--------+------+----------+----------+------+--------------+
        | 08:00        | 08:05      | 'VN-HN-001' | 3        | 3      | 44.0 | 40       | 48       | 66.0 | 100.0        |
        +--------------+------------+-------------+----------+--------+------+----------+----------+------+--------------+
        pm25 = (40 + 44 + 48) / 3.  A window whose events have no pm25 gets pm25 = null and only aqi_reported.
    """
    keys = ["w", "station_id", "is_simulated", "country", "city", "lat", "lon", "last_event_time"]
    # 1. explode: one row per event of the window
    one_row_per_event = win.select(*keys, F.explode("events").alias("e"))
    # 2. group back per window and compute the stats
    return (one_row_per_event.groupBy(*keys)
            .agg(F.count("*").alias("n_events"),         # events in the window
                 F.count("e.pm25").alias("n_pm25"),      # events that have pm25
                 F.avg("e.pm25").alias("pm25"),          # mean pm25 (used by all alert rules)
                 F.min("e.pm25").alias("pm25_min"),
                 F.max("e.pm25").alias("pm25_max"),
                 F.avg("e.pm10").alias("pm10"),
                 F.avg("e.aqi").alias("aqi_reported"))   # fallback when a source sends aqi but no pm25
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    *keys[1:], "n_events", "n_pm25", "pm25", "pm25_min", "pm25_max", "pm10", "aqi_reported"))


def fault_aggregate(bad: DataFrame, watermark: str, window: str) -> DataFrame:
    return (bad
            .withWatermark("event_ts", watermark)
            .groupBy(F.window("event_ts", window).alias("w"), "station_id", "is_simulated")
            .agg(F.first("country", ignorenulls=True).alias("country"),
                 F.first("city", ignorenulls=True).alias("city"),
                 F.first("lat", ignorenulls=True).alias("lat"),
                 F.first("lon", ignorenulls=True).alias("lon"),
                 F.count("*").alias("n_bad"),
                 F.min("pm25").alias("bad_min"),
                 F.max("pm25").alias("bad_max"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "station_id", "is_simulated", "country", "city", "lat", "lon", "n_bad", "bad_min", "bad_max"))


def fault_windows(raw: DataFrame, countries, is_simulated: bool, watermark: str, window: str) -> DataFrame:
    bad = (classify(parse(raw), countries)
           .where((F.col("reason") == "sensor_fault") & (F.col("is_simulated") == F.lit(is_simulated))))
    return fault_aggregate(bad, watermark, window)


# 4. Baseline
class BaselineCache:
    """station_baseline as a driver-side dict {(station_id, hour): row}, refreshed every `refresh_sec`."""

    def __init__(self, spark, args):
        self.spark = spark
        self.args = args
        self.data = {}
        self.loaded_at = 0.0

    def _load(self):
        a = self.args
        if a.baseline_source == "none":
            return {}
        if a.baseline_source == "parquet":
            df = self.spark.read.parquet(a.baseline_path)
        elif a.baseline_source == "jdbc":
            props = {"user": a.pg_user or "", "password": a.pg_password or "", "driver": "org.postgresql.Driver"}
            df = self.spark.read.jdbc(a.pg_jdbc_url, "station_baseline", properties=props)
        else:
            raise ValueError(f"unknown baseline source {a.baseline_source}")
        rows = df.select("station_id", "hour_of_day", "mean_pm25", "std_pm25", "sample_count").collect()
        return {(r.station_id, int(r.hour_of_day)): r.asDict() for r in rows}

    def get(self):
        if time.time() - self.loaded_at >= self.args.baseline_refresh_sec:
            try:
                data = self._load()
                usable = sum(1 for v in data.values() if rules.baseline_usable(v))
                log(f"baseline loaded from {self.args.baseline_source}: {len(data)} rows, {usable} usable")
                self.data = data
            except Exception as exc:  # keep serving the previous snapshot
                log(f"WARN baseline reload failed, keeping {len(self.data)} cached rows: {exc}")
            self.loaded_at = time.time()
        return self.data


# 5. Alerts
class AlertPublisher:
    def __init__(self, spark, args, es: EsClient):
        self.spark = spark
        self.args = args
        self.es = es
        self.pg = PgAlertSink(spark, args.pg_jdbc_url, args.pg_user, args.pg_password) if args.pg else None
        self.totals = {"kafka": 0, "es": 0, "pg": 0}

    def publish(self, alerts, origin: str, batch_id: int):
        alerts = rules.dedupe_alerts(alerts)
        if not alerts:
            return
        existing = self.es.mget(self.args.alerts_index, [a["alert_id"] for a in alerts], ["detected_at", "severity"])
        upserts, fresh = rules.merge_with_existing(alerts, existing)
        k = publish_kafka(self.spark, self.args.kafka_bootstrap, self.args.alerts_topic, fresh)
        e = self.es.bulk(self.args.alerts_index, upserts, "alert_id")
        p = self.pg.upsert([rules.to_pg_row(a) for a in upserts]) if self.pg else 0
        self.totals["kafka"] += k
        self.totals["es"] += e
        self.totals["pg"] += p
        for a in fresh:
            log(f"ALERT {a['alert_type']:<18} {a['severity']:<8} {a['station_id']:<11} "
                f"{a['window_start'][11:16]}-{a['window_end'][11:16]} obs={a['observed_value']} "
                f"z={a['z_score']} aqi={a['aqi']} sim={a['is_simulated']}")
        log(f"{origin} batch {batch_id}: alerts upserted={len(upserts)} -> kafka(new/escalated)={k} es={e} pg={p} "
            f"| totals {self.totals}")


# Field types of every aqi_rt_5m doc. The shared template (scripts/es_init.py) only lists the base fields;
# without this ES guesses the rest (aqi_level would become `text`, so the dashboard could not filter/group by it).
RT_MAPPING = {
    "doc_id": {"type": "keyword"}, "station_id": {"type": "keyword"}, "country": {"type": "keyword"},
    "city": {"type": "keyword"}, "location": {"type": "geo_point"},
    "window_start": {"type": "date"}, "window_end": {"type": "date"},
    "pm25": {"type": "double"}, "pm25_min": {"type": "double"}, "pm25_max": {"type": "double"},
    "pm10": {"type": "double"}, "aqi": {"type": "integer"}, "aqi_level": {"type": "keyword"},
    "n_events": {"type": "integer"}, "baseline_mean": {"type": "double"}, "baseline_std": {"type": "double"},
    "z_score": {"type": "double"}, "last_event_time": {"type": "date"}, "updated_at": {"type": "date"},
    "is_simulated": {"type": "boolean"},
}


def make_window_handler(name: str, args, baseline: BaselineCache, es: EsClient, publisher: AlertPublisher):
    def handle(df: DataFrame, batch_id: int):
        rows = window_stats(df).collect()
        if not rows:
            return
        now = dt.datetime.now(dt.timezone.utc)
        base = baseline.get()
        dashboard_docs, alerts = [], []  # dashboard_docs -> ES aqi_rt_5m (Kibana), alerts -> Kafka alerts
        windows = []
        for r in rows:
            w = r.asDict()
            w["aqi"] = rules.window_aqi(w["pm25"], w["aqi_reported"])
            hour = w["window_start"].hour  # session timezone is UTC -> UTC hour, same key as Batch baseline
            b = base.get((w["station_id"], hour))
            z = rules.zscore(w["pm25"], b)
            dashboard_docs.append({
                "doc_id": rules.window_doc_id(w["station_id"], w["window_start"], w["is_simulated"], args.sim_id_suffix),
                "station_id": w["station_id"], "country": w["country"], "city": w["city"],
                "location": {"lat": w["lat"], "lon": w["lon"]},
                "window_start": rules.iso_z(w["window_start"]), "window_end": rules.iso_z(w["window_end"]),
                "pm25": rules._r(w["pm25"]), "pm25_min": w["pm25_min"], "pm25_max": w["pm25_max"],
                "pm10": rules._r(w["pm10"]),
                "aqi": w["aqi"], "aqi_level": rules.aqi_level(w["aqi"]),
                "n_events": w["n_events"],
                "baseline_mean": rules._r(b["mean_pm25"]) if rules.baseline_usable(b) else None,
                "baseline_std": rules._r(b["std_pm25"]) if rules.baseline_usable(b) else None,
                "z_score": rules._r(z),
                "last_event_time": rules.iso_z(w["last_event_time"]),
                "updated_at": rules.iso_z(now),
                "is_simulated": bool(w["is_simulated"]),
            })
            alerts.extend(rules.evaluate_window(w, b, now, args.sim_id_suffix))
            windows.append(w)
        es.bulk(args.rt_index, dashboard_docs, "doc_id")
        history = es.mget(args.rt_index, {i for w in windows for i in rules.previous_hour_ids(w)},
                          ["pm25", "pm25_min", "pm25_max"])
        alerts.extend(a for a in (rules.stuck_hours_alert(w, history, now) for w in windows) if a)
        log(f"{name} batch {batch_id}: {len(dashboard_docs)} windows -> ES {args.rt_index}, {len(alerts)} alert candidates")
        publisher.publish(alerts, name, batch_id)
    return handle


def make_fault_handler(name: str, args, publisher: AlertPublisher):
    def handle(df: DataFrame, batch_id: int):
        rows = df.collect()
        if not rows:
            return
        now = dt.datetime.now(dt.timezone.utc)
        alerts = [rules.fault_alert(r.asDict(), now, args.sim_id_suffix) for r in rows]
        publisher.publish(alerts, name, batch_id)
    return handle


def make_quality_handler(totals: dict):
    def handle(df: DataFrame, batch_id: int):
        counts = {r["reason"]: r["count"] for r in df.groupBy("reason").count().collect()}
        if not counts:
            return
        for k, v in counts.items():
            totals[k] = totals.get(k, 0) + v
        junk = {k: v for k, v in totals.items() if k not in ("ok", "sensor_fault")}
        log(f"speed_quality batch {batch_id}: {counts} | totals ok={totals.get('ok', 0)} "
            f"sensor_fault={totals.get('sensor_fault', 0)} dropped_junk={junk}")
    return handle


def parse_args(argv=None):
    env = os.environ.get
    p = argparse.ArgumentParser(description="Speed Layer: raw.aq -> 5m windows -> alerts")

    # --- Group 1: Kafka (input / output) ---
    # Kafka address (hostname inside the docker network).
    p.add_argument("--kafka-bootstrap", default=env("KAFKA_BOOTSTRAP", "kafka:9092"))
    # Topic to read raw air-quality events from.
    p.add_argument("--input-topic", default=env("SPEED_INPUT_TOPIC", "raw.aq"))
    # Topic to publish alerts to.
    p.add_argument("--alerts-topic", default=env("SPEED_ALERTS_TOPIC", "alerts"))
    # Where the first run starts: latest = new messages only; earliest = whole topic (for testing).
    # Later runs resume from the checkpoint, so this has no effect then.
    p.add_argument("--starting-offsets", default=env("SPEED_STARTING_OFFSETS", "latest"),
                   help="latest | earliest (only used when the checkpoint is new)")
    # Back-pressure: max messages read per micro-batch.
    p.add_argument("--max-offsets-per-trigger", type=int, default=int(env("SPEED_MAX_OFFSETS", "50000")))

    # --- Group 2: Filtering + windowing ---
    # Only these countries are accepted; others are tagged country_out_of_scope.
    p.add_argument("--countries", nargs="+", default=env("SPEED_COUNTRIES", "VN").split(","))
    # How long to wait for late events; later ones are dropped. Simulator events are stamped "now".
    p.add_argument("--watermark", default=env("SPEED_WATERMARK", "10 minutes"))
    # Real API data runs on its own query: Open-Meteo stamps the top of the hour and is fetched
    # up to ~60 min later, so it needs a longer wait than the simulator.
    p.add_argument("--real-watermark", default=env("SPEED_REAL_WATERMARK", "90 minutes"))
    # Tumbling window length (project requirement: 5 minutes).
    p.add_argument("--window", default=env("SPEED_WINDOW", "5 minutes"))
    # Micro-batch interval.
    p.add_argument("--trigger", default=env("SPEED_TRIGGER", "30 seconds"))
    # HDFS root for the checkpoints (processed offsets + state) of the 3 queries.
    p.add_argument("--checkpoint-root", default=env("SPEED_CHECKPOINT_ROOT", "hdfs://namenode:9000/checkpoints"))
    p.add_argument("--archive-root", default=env("SPEED_ARCHIVE_ROOT", "hdfs://namenode:9000/data/raw"))
    p.add_argument("--archive-trigger", default=env("SPEED_ARCHIVE_TRIGGER", "5 minutes"))

    # --- Group 3: Elasticsearch ---
    # ES address and password.
    p.add_argument("--es-url", default=env("ES_URL", "http://elasticsearch:9200"))
    p.add_argument("--es-password", default=env("ELASTIC_PASSWORD", "changeme"))
    # Index for per-station 5-minute window stats (Kibana dashboards).
    p.add_argument("--rt-index", default=env("SPEED_RT_INDEX", "aqi_rt_5m"))
    # Index for alerts; also looked up to tell whether an alert was already sent (dedupe).
    p.add_argument("--alerts-index", default=env("SPEED_ALERTS_INDEX", "alerts"))

    # --- Group 4: Baseline ---
    # Baseline source: parquet = file on HDFS; jdbc = station_baseline table in Postgres (owned by Batch);
    # none = no baseline comparison (only threshold + sensor-fault rules).
    p.add_argument("--baseline-source", choices=["parquet", "jdbc", "none"],
                   default=env("BASELINE_SOURCE", "parquet"))
    # Baseline path for the parquet source: Batch's published snapshot (publish_baseline.py). Speed only reads it.
    p.add_argument("--baseline-path", default=env("BASELINE_PATH", "hdfs://namenode:9000/data/parquet/baseline/"))
    # Seconds between baseline reloads (picks up Batch updates without a restart).
    p.add_argument("--baseline-refresh-sec", type=int, default=int(env("BASELINE_REFRESH_SEC", "600")))

    # --- Group 5: PostgreSQL (OFF by default: it is the team's shared DB) ---
    # Also upsert alerts into the Postgres `alerts` table.
    p.add_argument("--pg", action="store_true", default=env("SPEED_PG", "0") == "1",
                   help="also upsert alerts into PostgreSQL `alerts`")
    # Postgres URL and credentials: needed for --pg or --baseline-source jdbc.
    p.add_argument("--pg-jdbc-url", default=env("SPEED_PG_JDBC_URL") or env("PG_JDBC_URL", ""))
    p.add_argument("--pg-user", default=env("SPEED_PG_USER") or env("PG_USER", ""))
    p.add_argument("--pg-password", default=env("SPEED_PG_PASSWORD") or env("PG_PASSWORD", ""))

    # --- Group 6: Misc ---
    # Suffix added to ids of simulated windows/alerts so they never overwrite real ones; '' = off.
    p.add_argument("--sim-id-suffix", default=env("SPEED_SIM_ID_SUFFIX", "_SIM"),
                   help="suffix for ids of simulated windows/alerts so they never overwrite real ones; '' = off")
    return p.parse_args(argv)


def log_config(args) -> None:
    rows = [
        ("Kafka", f"{args.kafka_bootstrap}  {args.input_topic} -> {args.alerts_topic}"
                  f"  (start={args.starting_offsets}, max {args.max_offsets_per_trigger}/batch)"),
        ("Countries", ", ".join(args.countries)),
        ("Window", f"{args.window}  (watermark real {args.real_watermark} / sim {args.watermark}, "
                   f"trigger every {args.trigger})"),
        ("Baseline", args.baseline_source
                     + (f"  {args.baseline_path}" if args.baseline_source == "parquet" else "")
                     + f"  (reload every {args.baseline_refresh_sec}s)"),
        ("Elasticsearch", f"{args.es_url}  index {args.rt_index} + {args.alerts_index}"),
        ("Postgres", "ON" if args.pg else "off"),
        ("Live archive", f"{args.archive_root}  {', '.join(LIVE_FOLDERS.values())}  (every {args.archive_trigger})"),
        ("Checkpoints", args.checkpoint_root),
        ("Sim id suffix", repr(args.sim_id_suffix)),
    ]
    log("=" * 22 + " Speed Layer config " + "=" * 22)
    for k, v in rows:
        log(f"  {k:<14}: {v}")
    log("=" * 64)


def main(argv=None):
    # --- Setup: read config and start Spark ---
    args = parse_args(argv)
    # Fail fast: the Postgres sink is enabled but has nowhere to write.
    if args.pg and not args.pg_jdbc_url:
        raise SystemExit("--pg needs --pg-jdbc-url (or PG_JDBC_URL)")
    spark = (SparkSession.builder.appName("SpeedLayer")          # job name shown in the Spark UI (:8080)
             .config("spark.sql.session.timeZone", "UTC")       # all timestamps in UTC, same hour key as the baseline
             .config("spark.sql.shuffle.partitions", "4")       # 4 instead of 200 shuffle partitions: small cluster / 8 GB RAM
             .config("spark.sql.streaming.metricsEnabled", "true")  # expose streaming metrics (input rows, latency)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")                      # hide Spark's INFO noise, keep warnings/errors
    # Print the effective config once at startup, one setting per line.
    log_config(args)

    def source(topics=args.input_topic, offsets=args.starting_offsets, limit=args.max_offsets_per_trigger):
        return (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", args.kafka_bootstrap)
                .option("subscribe", topics)
                .option("startingOffsets", offsets)
                .option("maxOffsetsPerTrigger", limit)
                .option("failOnDataLoss", "false")
                .load())

    def checkpoint(name):
        return f"{args.checkpoint_root.rstrip('/')}/{name}/"

    def es_waiting(waited, exc):
        log(f"WARN Elasticsearch is not available for {waited:.0f}s, holding the batch: {str(exc)[:200]}")

    es = EsClient(args.es_url, args.es_password, on_wait=es_waiting)
    log(f"ES mapping {args.rt_index}: {es.ensure_mapping(args.rt_index, RT_MAPPING)}")
    baseline = BaselineCache(spark, args)
    baseline.get()
    publisher = AlertPublisher(spark, args, es)

    # Real and simulated data get separate queries: one watermark is shared by a whole query, so
    # simulator events ("now") would otherwise push it past the hourly API data and drop it as late.
    def aq_query(name, is_sim, watermark):
        good = (classify(parse(source()), args.countries)
                .where((F.col("reason") == "ok") & (F.col("is_simulated") == F.lit(is_sim))))
        return (window_aggregate(good, watermark, args.window)
                .writeStream.queryName(name).outputMode("update")
                .foreachBatch(make_window_handler(name, args, baseline, es, publisher))
                .option("checkpointLocation", checkpoint(name))
                .trigger(processingTime=args.trigger).start())

    def fault_query(name, is_sim, watermark):
        return (fault_windows(source(), args.countries, is_sim, watermark, args.window)
                .writeStream.queryName(name).outputMode("update")
                .foreachBatch(make_fault_handler(name, args, publisher))
                .option("checkpointLocation", checkpoint(name))
                .trigger(processingTime=args.trigger).start())

    totals = {}

    def quality_query():
        return (classify(parse(source()), args.countries).select("reason")
                .writeStream.queryName("speed_quality")
                .foreachBatch(make_quality_handler(totals))
                .option("checkpointLocation", checkpoint("speed_quality"))
                .trigger(processingTime=args.trigger).start())

    def archive_query():
        return (source(",".join(LIVE_FOLDERS), "earliest", 500000)
                .writeStream.queryName("speed_archive")
                .foreachBatch(make_archive_handler(args.archive_root))
                .option("checkpointLocation", checkpoint("speed_archive"))
                .trigger(processingTime=args.archive_trigger).start())

    reporter = telemetry.StreamReporter(Telemetry("speed-layer"), totals)
    supervisor = Supervisor({
        "speed_aq_real": lambda: aq_query("speed_aq_real", False, args.real_watermark),
        "speed_aq_sim": lambda: aq_query("speed_aq_sim", True, args.watermark),
        "speed_sensor_fault_real": lambda: fault_query("speed_sensor_fault_real", False, args.real_watermark),
        "speed_sensor_fault": lambda: fault_query("speed_sensor_fault", True, args.watermark),
        "speed_quality": quality_query,
        "speed_archive": archive_query,
    }, log, on_failure=reporter.failed)
    supervisor.start()
    log("started queries: " + ", ".join(supervisor.names))
    try:
        last = last_report = 0.0
        while supervisor.check():
            time.sleep(5)
            queries = supervisor.running()
            if time.time() - last_report >= 30:
                last_report = time.time()
                reporter.report(queries, supervisor.recent_failures())
            if time.time() - last >= 60:
                last = time.time()
                for q in queries:
                    if q.name not in ("speed_aq_real", "speed_aq_sim"):
                        continue
                    p = q.lastProgress or {}
                    ops = p.get("stateOperators") or [{}]
                    log(f"progress {q.name}: inputRows={p.get('numInputRows')} "
                        f"watermark={p.get('eventTime', {}).get('watermark')} "
                        f"stateRows={ops[0].get('numRowsTotal')} lateDropped={ops[0].get('numRowsDroppedByWatermark')}")
        reporter.ended(supervisor.names, telemetry.FAILED, supervisor.gave_up)
        raise SystemExit(1)
    except KeyboardInterrupt:
        reporter.ended(supervisor.names, telemetry.STOPPED)
    finally:
        for q in supervisor.running():
            try:
                q.stop()
            except Exception:
                traceback.print_exc()


if __name__ == "__main__":
    main()

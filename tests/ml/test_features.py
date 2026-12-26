"""Leakage and correctness tests for spark/jobs/ml (no numpy, no cluster needed).

Inside the Spark container (tests are mounted at /opt/tests):
  docker exec aq-spark-master /opt/spark/bin/spark-submit --master local[2] /opt/tests/ml/test_features.py
On a machine with pyspark 3.5 and Java:
  python tests/ml/test_features.py
"""
import math
import os
import random
import sys
import unittest
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
for cand in ("/opt/spark-jobs/ml", os.path.join(HERE, "..", "..", "spark", "jobs", "ml"),
             os.path.join(HERE, "..", "src")):
    if os.path.isfile(os.path.join(cand, "features.py")):
        sys.path.insert(0, os.path.abspath(cand))
        break

try:
    from pyspark.sql import SparkSession, functions as F
except ImportError as missing:
    raise unittest.SkipTest(f"{missing}; run it in the Spark container")

import features as fx  # noqa: E402
from common import (PERCENTILES, aqi_expr, aqi_level_expr, by_source, forecast_expr,  # noqa: E402
                    interval_cols, model_path, p_exceed_expr, pick_fallback, scale_from_meta,
                    target_expr)

T0 = datetime(2024, 1, 1)
T0_H = int((T0 - datetime(1970, 1, 1)).total_seconds() // 3600)


def ts(h):
    return (T0 + timedelta(hours=h)).strftime("%Y-%m-%d %H:%M:%S")


class FeatureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("ml-tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def aq_frame(self, rows):
        """rows: (station_id, source, hour, pm25, lat, lon)."""
        values = ", ".join(
            f"('{s}', '{src}', 'VN', 'Hanoi', 'NORTH', {lat}, {lon}, timestamp'{ts(h)}', {pm})"
            for s, src, h, pm, lat, lon in rows)
        raw = self.spark.sql(
            f"SELECT * FROM VALUES {values} AS a(station_id, source, country, city, region, lat, lon, "
            f"event_time, pm25)")
        # same column types as the batch layer's Parquet (SQL literals like 10.0 are decimals)
        raw = raw.select("station_id", "source", "country", "city", "region",
                         *[F.col(c).cast("double").alias(c) for c in ("lat", "lon")], "event_time",
                         F.col("pm25").cast("double").alias("pm25"))
        for c in fx.POLLUTANTS:
            raw = raw.withColumn(c, F.lit(None).cast("double"))
        return raw

    def wx_frame(self, rows):
        """rows: (station_id, hour, temp, rh, wind speed, wind direction, precip)."""
        values = ", ".join(f"('{s}', timestamp'{ts(h)}', {a}D, {b}D, {c}D, {d}D, {e}D)" for s, h, a, b, c, d, e in rows)
        return self.spark.sql(f"SELECT * FROM VALUES {values} AS w(station_id, event_time, " + ", ".join(fx.WEATHER) + ")")

    def wxf_frame(self, rows):
        """rows: (station_id, VALID hour, 5 day1 values, 5 day2 values)."""
        names = [f"{c}_{lead}" for lead in fx.FC_LEADS for c in fx.FC_FIELDS]
        values = ", ".join(f"('{r[0]}', timestamp'{ts(r[1])}', " + ", ".join(f"{float(x)}D" for x in r[2] + r[3]) + ")"
                           for r in rows)
        return self.spark.sql(f"SELECT * FROM VALUES {values} AS f(station_id, event_time, {', '.join(names)})")

    CELLS = {"VN-A": (21.0, 105.0), "VN-B": (21.0, 106.0), "VN-C": (20.0, 105.0), "VN-D": (21.05, 105.05)}

    def network(self, rnd, hours, bump_after=None, gap=0.1):
        """A small random network (AQ, weather, forecasts); bump_after = t0 changes everything that
        was not yet known at t0: readings after t0 and forecasts published after t0."""
        aq, wx, wxf = [], [], []
        for s, (lat, lon) in self.CELLS.items():
            for h in range(hours):
                pm, keep = rnd.randint(5, 120), rnd.random() > gap
                w = [rnd.randint(10, 35), rnd.randint(30, 99), rnd.randint(1, 9), rnd.randint(0, 359), rnd.randint(0, 3)]
                f = [rnd.randint(1, 9) for _ in range(10)]
                late = bump_after is not None and h > bump_after
                if keep:
                    aq.append((s, "open_meteo", h, pm + (500 if late else 0), lat, lon))
                wx.append((s, h, *[x + (50 if late else 0) for x in w]))
                # day1 was made at h - 24 and day2 at h - 48; allow 6 h for publication
                d1 = [x + (900 if bump_after is not None and h - 24 + 6 > bump_after else 0) for x in f[:5]]
                d2 = [x + (900 if bump_after is not None and h - 48 + 6 > bump_after else 0) for x in f[5:]]
                wxf.append((s, h, d1, d2))
        return self.aq_frame(aq), self.wx_frame(wx), self.wxf_frame(wxf)

    def test_no_feature_sees_what_was_unknown_at_issue_time(self):
        hours, t0, hs = 300, 230, (1, 6, 12, 18, 24)
        got = []
        for bump in (None, t0):
            aq_raw, wx_raw, wxf_raw = self.network(random.Random(11), hours, bump, gap=0.0)
            aq = fx.prepare_aq(aq_raw)
            feat = fx.build_features(aq, fx.prepare_wx(wx_raw), None, hs, wxf=fx.prepare_wxf(wxf_raw),
                                     neighbours=fx.neighbour_table(aq, {}))
            cols = [c for c in fx.FEATURES if c != "station_idx"] + fx.FC_FEATURES
            got.append({(h, r["station_id"]): [r[c] for c in cols] for h in hs
                        for r in fx.finish_features(feat.where(F.col("t") == T0_H + t0), h).select("station_id", *cols).collect()})
        self.assertEqual(len(got[0]), len(hs) * len(self.CELLS))
        for key, a in got[0].items():
            for name, x, y in zip(cols, a, got[1][key]):
                self.assertIsNotNone(x, (key, name))
                self.assertAlmostEqual(x, y, places=9, msg=f"{name} at {key} changed when the future changed")

    def test_neighbours_match_a_hand_computation(self):
        aq_raw, wx_raw, _ = self.network(random.Random(5), 60)
        aq = fx.prepare_aq(aq_raw)
        nb = fx.neighbour_table(aq, {"VN-D": "VN-A"})       # D repeats another cell: never a neighbour
        self.assertEqual(nb["points"], ["VN-A", "VN-B", "VN-C"])
        feat = fx.build_features(aq, fx.prepare_wx(wx_raw), None, neighbours=nb)
        pm = {(r["station_id"], r["t"] - T0_H): r["pm25"] for r in aq.select("station_id", "t", "pm25").collect()}
        wx = {(r["station_id"], r["t"] - T0_H): r for r in fx.prepare_wx(wx_raw).withColumnRenamed("point_id", "station_id").collect()}
        checked = 0
        for r in feat.where(F.col("t") >= T0_H + 24).select("station_id", "t", "nb_near", "nb_near_3", "nb_near_dd", "nb_up").collect():
            st, h = r["station_id"], r["t"] - T0_H
            uv = [(-w["wind_speed_ms"] * math.sin(math.radians(w["wind_dir_deg"])),
                   -w["wind_speed_ms"] * math.cos(math.radians(w["wind_dir_deg"]))) for w in (wx[(st, h - k)] for k in range(3))]
            u, v = (sum(x[i] for x in uv) / 3 for i in (0, 1))
            sums = {k: [0.0, 0.0] for k in ("near", "3", "dd", "up")}
            for cell, (dx, dy) in zip(nb["points"], nb["stations"][st]):
                d = math.hypot(dx, dy)
                if d <= fx.NB_MIN_KM:
                    continue                                 # the station's own cell
                now, h3, h24 = (pm.get((cell, h - k)) for k in (0, 3, 24))
                w_near = math.exp(-d / 150)
                w_up = math.exp(-d / 250) * max(0.0, -(dx / d * u + dy / d * v) / math.hypot(u, v)) ** 2
                for key, val, w in (("near", now, w_near), ("3", h3, w_near), ("up", now, w_up),
                                    ("dd", None if now is None or h24 is None else now - h24, w_near)):
                    if val is not None:
                        sums[key][0] += val * w
                        sums[key][1] += w
            for key, col in (("near", "nb_near"), ("3", "nb_near_3"), ("dd", "nb_near_dd"), ("up", "nb_up")):
                a, b = sums[key]
                if b > 1e-6:
                    self.assertAlmostEqual(r[col], a / b, places=2, msg=(st, h, col))
                    checked += 1
                elif b == 0:
                    self.assertIsNone(r[col])
        self.assertGreater(checked, 300)

    def test_forecast_weather_is_for_the_target_hour_and_already_published(self):
        self.assertEqual([fx.fc_lead(h) for h in (1, 12, 18, 19, 24)], ["day1", "day1", "day1", "day2", "day2"])
        self.assertRaises(ValueError, fx.fc_lead, 48)
        # valid hour h: temperature h (day1) or 1000 + h (day2), 1 mm of rain an hour
        wxf = fx.prepare_wxf(self.wxf_frame([("VN-A", h, [h, 50, 2, 90, 1], [1000 + h, 50, 2, 90, 1]) for h in range(40, 100)]))
        fc = {r["t"] - T0_H: r for r in fx.forecast_weather(wxf, (6, 24)).collect()}
        self.assertEqual(fc[50]["fc_temp_h6"], 56.0)
        self.assertEqual(fc[50]["fc_temp_h24"], 1074.0)
        self.assertEqual(fc[50]["fc_precip_sum_h6"], 6.0)
        self.assertAlmostEqual(fc[50]["fc_u_h6"], -2.0)      # wind FROM the east moves air to the west
        self.assertEqual(fc[36]["fc_temp_h6"], 42.0)         # issue hours before the first valid hour count
        self.assertIsNone(fc[95]["fc_temp_h6"])

    def test_lags_use_exact_hour_across_gaps(self):
        # hour 5 missing: lag1 at hour 6 must be null (later imputed), never the value of hour 4
        rows = [("OAQ-1", "openaq", h, float(10 * h), 21.0, 105.8) for h in range(12) if h != 5]
        aq = fx.prepare_aq(self.aq_frame(rows))
        r = fx.build_features(aq).where(F.col("t") == T0_H + 6).select("pm25_lag1", "pm25_lag2").first()
        self.assertIsNone(r["pm25_lag1"])
        self.assertEqual(r["pm25_lag2"], 40.0)

    def test_window_lags_equal_exact_hour_join(self):
        # random gaps, two stations: every window lag and label equals a plain join on t - k / t + h
        rnd = random.Random(3)
        rows = [(s, "openaq", h, float(rnd.randint(1, 200)), 21.0, 105.8)
                for s in ("OAQ-1", "OAQ-2") for h in range(400) if rnd.random() > 0.15]
        aq = fx.prepare_aq(self.aq_frame(rows))
        feat = fx.build_features(aq, horizons=[3, 24])
        base = aq.select("station_id", "t", "pm25")
        ref = base
        for k in fx.LAGS:
            ref = ref.join(base.select("station_id", (F.col("t") + k).alias("t"), F.col("pm25").alias(f"j_lag{k}")),
                           ["station_id", "t"], "left")
        for h in (3, 24):
            ref = ref.join(base.select("station_id", (F.col("t") - h).alias("t"), F.col("pm25").alias(f"j_h{h}")),
                           ["station_id", "t"], "left")
        both = feat.join(ref, ["station_id", "t"])
        self.assertEqual(both.count(), aq.count())
        for k in fx.LAGS:
            self.assertEqual(both.where(~F.col(f"pm25_lag{k}").eqNullSafe(F.col(f"j_lag{k}"))).count(), 0, k)
        for h in (3, 24):
            self.assertEqual(both.where(~F.col(f"label_h{h}").eqNullSafe(F.col(f"j_h{h}"))).count(), 0, h)

    def test_samehour_offset_is_past_and_same_hour_of_day(self):
        for h in range(1, 73):
            off = fx.samehour_offset(h)
            self.assertTrue(-23 <= off <= 0, h)
            self.assertEqual((h - off) % 24, 0, h)

    def test_samehour_means_equal_brute_force(self):
        # random gaps: pm25_sh_h{h} = mean of the available hours t+off-24d (d = 0..6), all <= t;
        # pm25_typical_now = mean of t-24d (d = 1..7); a later value never changes either
        rnd = random.Random(5)
        rows = [(s, "openaq", h, float(rnd.randint(1, 300)), 21.0, 105.8)
                for s in ("OAQ-1", "OAQ-2") for h in range(500) if rnd.random() > 0.2]
        hs = [1, 6, 24]
        aq = fx.prepare_aq(self.aq_frame(rows))
        got = {(r["station_id"], r["t"]): r for r in fx.build_features(aq, horizons=hs, labels=False).collect()}
        val = {(s, T0_H + h): pm for s, _, h, pm, _, _ in rows}

        def mean_at(s, ts_):
            v = [val[(s, x)] for x in ts_ if (s, x) in val]
            return sum(v) / len(v) if v else None

        for (s, t), r in got.items():
            self.assertNotIn("label_h1", r.asDict())
            for h in hs:
                off = fx.samehour_offset(h)
                exp = mean_at(s, [t + off - 24 * d for d in range(fx.SAMEHOUR_DAYS)])
                if exp is None:
                    self.assertIsNone(r[f"pm25_sh_h{h}"])
                else:
                    self.assertAlmostEqual(r[f"pm25_sh_h{h}"], exp, places=6)
            exp_now = mean_at(s, [t - 24 * d for d in range(1, fx.SAMEHOUR_DAYS + 1)])
            if exp_now is None:
                self.assertIsNone(r["pm25_typical_now"])
            else:
                self.assertAlmostEqual(r["pm25_typical_now"], exp_now, places=6)

    def test_samehour_feature_falls_back_and_has_no_future(self):
        # first day: no same-hour history -> 24 h mean; values after t do not reach the feature
        rows = [("OAQ-1", "openaq", h, 10.0 if h <= 30 else 500.0, 21.0, 105.8) for h in range(60)]
        aq = fx.prepare_aq(self.aq_frame(rows))
        data = fx.finish_features(fx.build_features(aq, horizons=[12]), 12)
        r = data.where(F.col("t") == T0_H + 30).select("pm25_samehour", "samehour_lgap", "now_anomaly").first()
        self.assertEqual(r["pm25_samehour"], 10.0)
        self.assertAlmostEqual(r["samehour_lgap"], 0.0, places=9)
        self.assertAlmostEqual(r["now_anomaly"], 0.0, places=9)
        r0 = data.where(F.col("t") == T0_H + 2).select("pm25_samehour").first()
        self.assertEqual(r0["pm25_samehour"], 10.0)   # no history at all: falls back to the 24 h mean

    def test_fallback_only_when_a_baseline_is_better(self):
        self.assertEqual(pick_fallback(10.0, {"persistence": 12.0, "samehour": 9.0}), "samehour")
        self.assertIsNone(pick_fallback(8.0, {"persistence": 12.0, "samehour": 9.0}))
        self.assertIsNone(pick_fallback(8.0, {"persistence": None}))
        self.assertEqual(pick_fallback(10.0, {"persistence": 9.5, "samehour": None}), "persistence")

    def test_scale_reads_every_meta_generation(self):
        df = self.spark.sql("SELECT 40.0D AS pred, 6.0D AS pm25_std24, 30.0D AS pm25_mean24")
        def scale(meta):
            return df.select(scale_from_meta(meta).alias("s")).first()["s"]
        self.assertEqual(scale({"floor": 5.0}), 35.0)                                    # v2: 24 h mean
        self.assertEqual(scale({"column": "pred", "floor": 5.0}), 45.0)                  # v3: forecast
        self.assertEqual(scale({"column": "pred", "plus": ["pm25_std24"], "floor": 5.0}), 51.0)   # round 3

    def test_model_paths_relative_or_absolute(self):
        self.assertEqual(model_path("file:///opt/data/ml/models/", "real-2024", "h12/gbt"),
                         "file:///opt/data/ml/models/real-2024/h12/gbt")
        self.assertEqual(model_path("hdfs://namenode:9000/models/pm25_forecast", "v", "hdfs://x/y/h6"),
                         "hdfs://x/y/h6")
        self.assertEqual(model_path("file:///m", "v", "/abs/h6"), "/abs/h6")

    def test_label_is_exact_future_hour(self):
        rows = [("OAQ-1", "openaq", h, float(h), 21.0, 105.8) for h in range(30)]
        aq = fx.prepare_aq(self.aq_frame(rows))
        data = fx.finish_features(fx.build_features(aq, horizons=[6]), 6).where(F.col("label").isNotNull())
        self.assertEqual(data.where(F.col("label") != F.col("pm25") + 6).count(), 0)
        self.assertEqual(data.count(), 24)

    def test_rolling_windows_ignore_the_future(self):
        rows = [("OAQ-1", "openaq", h, 1.0 if h <= 23 else 999.0, 21.0, 105.8) for h in range(48)]
        aq = fx.prepare_aq(self.aq_frame(rows))
        r = fx.build_features(aq).where(F.col("t") == T0_H + 23).select("pm25_mean24", "pm25_max24").first()
        self.assertEqual(r["pm25_mean24"], 1.0)
        self.assertEqual(r["pm25_max24"], 1.0)

    def test_purged_split_keeps_labels_inside_their_period(self):
        rows = [("OAQ-1", "openaq", h, float(h % 24), 21.0, 105.8) for h in range(400)]
        aq = fx.prepare_aq(self.aq_frame(rows))
        h = 12
        data = fx.finish_features(fx.build_features(aq, horizons=[h]), h).where(F.col("label").isNotNull())
        train, cal, test, cal_start, test_start = fx.time_split(data, h, 0.15, 0.2)
        self.assertLess(train.agg(F.max(F.col("t") + h)).first()[0], cal_start)
        self.assertLess(cal.agg(F.max(F.col("t") + h)).first()[0], test_start)
        self.assertGreaterEqual(test.agg(F.min("t")).first()[0], test_start)

    def test_station_map_nearest_within_radius(self):
        rows = [("VN-HN-001", "open_meteo", 0, 10.0, 21.0285, 105.8542),
                ("VN-HCM-001", "open_meteo", 0, 10.0, 10.7769, 106.7009),
                ("OAQ-7441", "openaq", 0, 10.0, 21.0215, 105.8188),      # ~3.8 km from VN-HN-001
                ("OAQ-8118", "openaq", 0, 10.0, -6.1825, 106.8342)]      # Jakarta: no point within 30 km
        aq = fx.prepare_aq(self.aq_frame(rows))
        m = {r["station_id"]: r for r in fx.station_map(aq, None, 30.0).collect()}
        self.assertEqual(m["OAQ-7441"]["point_id"], "VN-HN-001")
        self.assertLess(m["OAQ-7441"]["map_dist_km"], 5.0)
        self.assertIsNone(m["OAQ-8118"]["point_id"])
        self.assertEqual(m["VN-HN-001"]["point_id"], "VN-HN-001")

    def test_duplicate_series_only_for_identical_series(self):
        base = [(h, 20.0 + (h * 7) % 13) for h in range(48)]
        rows = ([("VN-HCM-001", "open_meteo", h, v, 10.7769, 106.7009) for h, v in base]
                + [("VN-BD-001", "open_meteo", h, v, 10.9804, 106.6519) for h, v in base]      # same cell
                + [("VN-DNA-001", "open_meteo", h, v, 10.9574, 106.8427) for h, v in base]
                # same values but one hour missing, and one value off by 0.1: not duplicates
                + [("VN-VT-001", "open_meteo", h, v, 10.346, 107.0843) for h, v in base if h != 30]
                + [("VN-CT-001", "open_meteo", h, v + (0.1 if h == 5 else 0.0), 10.0452, 105.7469)
                   for h, v in base]
                # same values in another order (a shifted series): not a duplicate
                + [("VN-KH-001", "open_meteo", h, base[(h + 1) % 48][1], 12.2388, 109.1967) for h, _ in base])
        dups = fx.duplicate_series(fx.prepare_aq(self.aq_frame(rows)))
        self.assertEqual(dups, {"VN-DNA-001": "VN-BD-001", "VN-HCM-001": "VN-BD-001"})

    def test_copies_of_a_series_share_its_name_and_are_no_neighbours(self):
        base = [(h, 20.0 + (h * 7) % 13) for h in range(48)]
        rows = ([("VN-BD-001", "open_meteo", h, v, 10.98, 106.65) for h, v in base]
                + [("VN-HCM-001", "open_meteo", h, v, 10.60, 106.70) for h, v in base]     # 42 km away, same cell
                + [("VN-CT-001", "open_meteo", h, v + 5, 10.05, 105.75) for h, v in base])
        aq = fx.prepare_aq(self.aq_frame(rows))
        dups = fx.duplicate_series(aq)
        nb = fx.neighbour_table(aq, dups)
        feat = fx.build_features(aq, None, None, neighbours=nb, dups=dups).where(F.col("t") == T0_H + 30)
        got = {r["station_id"]: r for r in feat.select("station_id", "series_id", "nb_near").collect()}
        self.assertEqual(got["VN-HCM-001"]["series_id"], "VN-BD-001")
        self.assertEqual(got["VN-CT-001"]["series_id"], "VN-CT-001")
        ct = base[30][1] + 5
        self.assertAlmostEqual(got["VN-HCM-001"]["nb_near"], ct, places=6)   # not its own cell, only VN-CT-001
        self.assertAlmostEqual(got["VN-BD-001"]["nb_near"], ct, places=6)

    def test_split_at_given_days(self):
        df = self.spark.range(0, 1000).select(F.col("id").alias("t"))
        tr, cal, te, c0, t0 = fx.time_split(df, 24, 0.15, 0.2, 500, 800)
        self.assertEqual((c0, t0), (500, 800))
        self.assertEqual(tr.agg(F.max("t")).first()[0], 500 - 24 - 1)
        self.assertEqual(cal.agg(F.min("t"), F.max("t")).first()[:], (500, 800 - 24 - 1))
        self.assertEqual(te.agg(F.min("t")).first()[0], 800)

    def test_cams_features_come_from_the_mapped_point(self):
        rows = ([("VN-HN-001", "open_meteo", h, 50.0 + h, 21.0285, 105.8542) for h in range(10)]
                + [("OAQ-7441", "openaq", h, 80.0, 21.0215, 105.8188) for h in range(10)])
        aq = fx.prepare_aq(self.aq_frame(rows))
        feat = fx.build_features(aq, None, fx.station_map(aq, None, 30.0))
        r = feat.where((F.col("station_id") == "OAQ-7441") & (F.col("t") == T0_H + 5)).first()
        self.assertEqual(r["cams_pm25"], 55.0)
        self.assertEqual(r["cams_d3"], 3.0)

    def test_cams_at_the_target_hour_is_for_comparison_only(self):
        rows = ([("VN-HN-001", "open_meteo", h, 50.0 + h, 21.0285, 105.8542) for h in range(10) if h != 9]
                + [("OAQ-7441", "openaq", h, 80.0, 21.0215, 105.8188) for h in range(10)])
        aq = fx.prepare_aq(self.aq_frame(rows))
        data = fx.finish_features(fx.build_features(aq, None, fx.station_map(aq, None, 30.0), [3]), 3)
        got = {r["t"] - T0_H: r["cams_target"] for r in data.where(F.col("station_id") == "OAQ-7441").collect()}
        self.assertEqual((got[0], got[5]), (53.0, 58.0))
        self.assertIsNone(got[6])                                # CAMS has no value nine hours after the start
        self.assertNotIn("cams_target", fx.FEATURES + fx.FC_FEATURES)

    def test_calendar_uses_local_time_of_target_hour(self):
        rows = [("OAQ-1", "openaq", h, 5.0, 21.0, 105.8) for h in range(5)]
        aq = fx.prepare_aq(self.aq_frame(rows))
        data = fx.finish_features(fx.build_features(aq, horizons=[3]), 3).where(F.col("label").isNotNull())
        r = data.orderBy("t").select("hour_local", "dow").first()
        # issue 2024-01-01 00:00 UTC + 3 h = 03:00 UTC = 10:00 in Hanoi (UTC+7); Monday -> 0
        self.assertEqual(r["hour_local"], 10.0)
        self.assertEqual(r["dow"], 0.0)

    def test_targets_round_trip(self):
        df = self.spark.sql("SELECT * FROM VALUES (40.0D, 55.0D), (12.0D, 3.0D), (0.0D, 7.5D) AS x(pm25, label)")
        for target in ("delta", "logratio"):
            back = df.select("label", forecast_expr(target, F.col("pm25"),
                                                    target_expr(target, F.col("label"), F.col("pm25"))).alias("b"))
            for r in back.collect():
                self.assertAlmostEqual(r["b"], r["label"], places=6)

    def test_probability_and_interval_are_consistent(self):
        q = [round(-1.0 + 2.0 * i / 98, 4) for i in range(99)]  # symmetric scaled residuals
        df = self.spark.sql("SELECT * FROM VALUES (20.0D, 10.0D), (55.5D, 10.0D), (90.0D, 10.0D) AS x(pred, scale)")
        lo, hi = interval_cols(F.col("pred"), F.col("scale"), q, 0.8)
        out = df.select("pred", lo.alias("lo"), hi.alias("hi"),
                        p_exceed_expr(F.col("pred"), F.col("scale"), q, 35.5).alias("p35"),
                        p_exceed_expr(F.col("pred"), F.col("scale"), q, 55.5).alias("p55")).collect()
        for r in out:
            self.assertLessEqual(r["lo"], r["pred"])
            self.assertGreaterEqual(r["hi"], r["pred"])
            self.assertGreaterEqual(r["p35"], r["p55"])
            self.assertTrue(0.01 <= r["p55"] <= 0.99)
        self.assertAlmostEqual(out[1]["p55"], 0.5, delta=0.02)  # forecast on the threshold
        self.assertEqual(len(PERCENTILES), 99)

    def test_quantiles_follow_the_row_source(self):
        narrow = [round(-0.1 + 0.2 * i / 98, 4) for i in range(99)]
        wide = [round(-2.0 + 4.0 * i / 98, 4) for i in range(99)]
        qmap = {"all": narrow, "openaq": wide}
        df = self.spark.sql("SELECT * FROM VALUES ('openaq', 40.0D, 10.0D), ('open_meteo', 40.0D, 10.0D) "
                            "AS x(source, pred, scale)")
        out = {r["source"]: r for r in df.select(
            "source", by_source(qmap, lambda ql: interval_cols(F.col("pred"), F.col("scale"), ql, 0.8)[1]).alias("hi")
        ).collect()}
        # 90th percentile: wide 1.633 vs narrow 0.082, times scale 10 -> 56.3 vs 40.8
        self.assertAlmostEqual(out["openaq"]["hi"], 56.33, places=1)
        self.assertAlmostEqual(out["open_meteo"]["hi"], 40.82, places=1)

    def test_deployed_quantiles_come_from_the_last_days_only(self):
        try:
            from train_pm25 import recent_calibration      # needs pyspark.ml, hence numpy
        except ImportError:
            self.skipTest("numpy not installed here")
        # 60 days: residuals of +-20 in the first 30 days, +-2 in the last 30 (scale 10, so +-2.0 and +-0.2)
        df = self.spark.range(60 * 24).select(
            (F.lit(T0_H) + F.col("id")).alias("t"), F.lit("open_meteo").alias("source"), F.lit(50.0).alias("pred"),
            F.lit(10.0).alias("scale"),
            (50.0 + F.when(F.col("id") < 30 * 24, 20.0).otherwise(2.0)
             * F.when(F.col("id") % 2 == 0, 1).otherwise(-1)).alias("label"))
        q, th, info = recent_calibration(df, 30, 200, 1.0)
        self.assertEqual((q["all"][9], q["all"][89]), (-0.2, 0.2))
        self.assertEqual(info["rows_by_source"], {"open_meteo": 30 * 24})
        self.assertEqual(info["window"], ["2024-01-31T00:00:00Z", "2024-02-29T23:00:00Z"])
        self.assertEqual(info["threshold_window"][0], "2024-01-01T00:00:00Z")
        q_all, _, info = recent_calibration(df, 0, 200, 1.0)
        self.assertEqual((q_all["all"][9], q_all["all"][89]), (-2.0, 2.0))
        # too few fresh rows: back to the whole window
        self.assertEqual(recent_calibration(df, 5, 200, 1.0)[2]["window"][0], "2024-01-01T00:00:00Z")

    def test_aqi_matches_normalizer(self):
        # the folder that holds ingestion/: two levels up in the repo, one in the stand-alone package
        for up in ("..", os.path.join("..", "..")):
            root = os.path.abspath(os.path.join(HERE, up))
            if os.path.isfile(os.path.join(root, "ingestion", "normalizer.py")) and root not in sys.path:
                sys.path.insert(0, root)
        try:
            from ingestion.normalizer import pm25_to_us_epa_aqi
        except ImportError:
            self.skipTest("ingestion package not mounted here")
        vals = [0.0, 5.5, 9.05, 9.1, 12.0, 30.0, 35.4, 35.46, 35.5, 55.4, 55.5, 100.0, 125.4, 125.5, 225.4, 225.5, 325.4, 325.5, 600.0]
        df = self.spark.sql("SELECT * FROM VALUES " + ", ".join(f"({v}D)" for v in vals) + " AS x(pm25)")
        got = df.select("pm25", aqi_expr(F.col("pm25")).alias("aqi")).collect()
        for r in got:
            self.assertEqual(r["aqi"], pm25_to_us_epa_aqi(r["pm25"])[0], r["pm25"])
        lv = df.select(aqi_level_expr(aqi_expr(F.col("pm25"))).alias("lv")).collect()
        self.assertEqual([x["lv"] for x in lv][:3], ["GOOD", "GOOD", "GOOD"])


if __name__ == "__main__":
    unittest.main(verbosity=2)

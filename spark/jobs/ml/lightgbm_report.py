"""Từ bảng dự báo của model cuối ra những thứ người khác đọc: document cho Elasticsearch, meta.json, bảng tổng hợp, dashboard.

pm25_lightgbm.py dùng cho kỳ test, forecast_live.py dùng cho dự báo mỗi giờ. Các chỉ số cùng công thức với evaluate() trong
train_pm25.py, nên so được với bản Spark.
"""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parents[2])]
from ingestion.normalizer import pm25_to_us_epa_aqi  # noqa: E402
from ingestion.stations_catalog import VIETNAM_CITIES  # noqa: E402
from make_dashboard import history_of, read_replay, write_page  # noqa: E402
from pm25_model import ALERT_PM25, CORRECT_DAYS, RANGE_DAYS  # noqa: E402

EPOCH = pd.Timestamp("1970-01-01")
PLACES = {s["station_id"]: s for s in VIETNAM_CITIES}


def r4(x, nd=4):
    return None if x is None or not np.isfinite(x) else round(float(x), nd)


def ratio(a, b):
    return round(float(a) / float(b), 4) if b else None


def evaluate(d, thr):
    """Chỉ số của một mốc; d có label, pm25, samehour, pred, lo80, hi80, lo90, hi90, p."""
    y, err = d["label"], (d["label"] - d["pred"]).abs()
    high, alert, point = y >= ALERT_PM25, d["p"] >= thr - 1e-9, d["pred"] >= ALERT_PM25
    mae, per, same, base = err.mean(), (y - d["pm25"]).abs().mean(), (y - d["samehour"]).abs().mean(), high.mean()
    inside = lambda k: ((y >= d[f"lo{k}"]) & (y <= d[f"hi{k}"])).mean()
    return {
        "n": len(d), "mae": r4(mae), "rmse": r4(np.sqrt((err ** 2).mean())), "r2": r4(1 - (err ** 2).mean() / y.var(ddof=0)),
        "mae_persistence": r4(per), "mae_climatology": None, "mae_samehour": r4(same),
        "skill_vs_persistence": ratio(per - mae, per), "skill_vs_samehour": ratio(same - mae, same),
        "n_high": int(high.sum()), "mae_high": r4(err[high].mean()), "mae_high_persistence": r4((y - d["pm25"]).abs()[high].mean()),
        "coverage80": r4(inside(80)), "coverage90": r4(inside(90)), "width80": r4((d["hi80"] - d["lo80"]).mean(), 2),
        "brier_unhealthy": r4(((d["p"] - high) ** 2).mean()), "brier_climatology": round(base * (1 - base), 4), "base_rate_unhealthy": round(base, 4),
        "alert_point": {"precision": ratio((point & high).sum(), point.sum()), "recall": ratio((point & high).sum(), high.sum())},
        "alert_prob": {"threshold": float(thr), "precision": ratio((alert & high).sum(), alert.sum()), "recall": ratio((alert & high).sum(), high.sum())}}


def by(d, key, name):
    g = d.assign(e=(d["label"] - d["pred"]).abs(), p0=(d["label"] - d["pm25"]).abs(), s0=(d["label"] - d["samehour"]).abs(),
                 c=d["label"].between(d["lo80"], d["hi80"])).groupby(key)
    return [{name: k, "n": len(x), "mean_pm25": r4(x["label"].mean(), 1), "mae": r4(x["e"].mean()), "mae_persistence": r4(x["p0"].mean()),
             "mae_samehour": r4(x["s0"].mean()), "coverage80": r4(x["c"].mean())} for k, x in g]


def reliability(d):
    b = np.minimum(np.floor(d["p"] * 10 + 1e-9), 9) / 10
    return [{"bin": round(float(k), 1), "n": len(x), "p_mean": r4(x["p"].mean()), "observed": r4((x["label"] >= ALERT_PM25).mean())}
            for k, x in d.groupby(b)]


def hour(ts):
    return (ts - EPOCH) // pd.Timedelta(hours=1)


def iso(ts):
    return ts.strftime("%Y-%m-%dT%H:00:00Z")


def documents(rows, copies, thresholds, version):
    """Document của index aqi_forecast (docs/SCHEMA_CONTRACT.md, mục 6), một cho mỗi điểm × mốc × giờ phát hành.

    rows: bảng có h, station_id, issued, pm25, pred, lo80, hi80, lo90, hi90, p, p_usg; không bắt buộc: own (riêng model), cams (CAMS tự dự báo),
    share (phần của CAMS trong pred), label (thực tế), final (False: thực tế còn có thể đổi, nên chưa chấm sai số), replay, version.
    copies: {điểm có dự báo: [các điểm chung ô lưới, gồm cả nó]}."""
    docs = []
    for r in rows.to_dict("records"):
        h, target, actual = int(r["h"]), r["issued"] + pd.Timedelta(hours=int(r["h"])), r4(r.get("label", np.nan), 2)
        own, cams = r.get("own", r["pred"]), r.get("cams", np.nan)
        index, level = pm25_to_us_epa_aqi(r["pred"])
        scored = actual is not None and bool(r.get("final", True))
        error = lambda value: r4(abs(value - r["label"]), 2) if scored and value is not None and np.isfinite(value) else None
        for s in copies[r["station_id"]]:
            place = PLACES[s]
            docs.append({
                "forecast_id": f"{s}_{iso(r['issued'])}_h{h}", "station_id": s, "station_name": place["station_name"],
                "country": place["country"], "city": place["city"], "region": place["region"], "source": "open_meteo",
                "location": {"lat": place["lat"], "lon": place["lon"]},
                "issued_at": iso(r["issued"]), "target_time": iso(target), "horizon_h": h, "horizon": f"+{h:02d} giờ",
                "pm25_now": r4(r["pm25"], 2), "pm25_pred": r4(r["pred"], 2), **{f"pm25_{k}": r4(r[k], 2) for k in ("lo80", "hi80", "lo90", "hi90")},
                "pm25_model": r4(own, 2), "pm25_cams": r4(cams, 2), "cams_share": float(r.get("share", 0)),
                "p_usg": r4(r["p_usg"], 3), "p_unhealthy": r4(r["p"], 3),
                "alert_unhealthy": bool(r["p"] >= thresholds[h] - 1e-9), "aqi_pred": index, "aqi_level_pred": level,
                "pm25_actual": actual, "abs_error": error(r["pred"]), "abs_error_model": error(own), "abs_error_cams": error(cams),
                "abs_error_now": error(r["pm25"]),
                "in_range80": int(r["lo80"] <= r["label"] <= r["hi80"]) if scored else None,
                "model_version": r.get("version", version), "model_name": "lgbm/logratio", "is_replay": bool(r.get("replay", False)), "is_simulated": False})
    return sorted(docs, key=lambda x: (x["issued_at"], x["station_id"], x["horizon_h"]))


def write_jsonl(path, docs):
    Path(path).write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in docs), encoding="utf-8")


def as_replay(d, h):
    """Các cột mà màn đối chiếu của dashboard cần; giờ tính từ 1/1/1970."""
    return pd.DataFrame({"station_id": d["station_id"].astype(str), "source": "open_meteo", "t": hour(d["issued"]),
                         "target_t": hour(d["issued"]) + int(h), "horizon_h": int(h), "label": d["label"], "pm25": d["pm25"],
                         "pm25_samehour": d["samehour"], "pred": d["pred"], "scale": d["scale"], "lo80": d["lo80"], "hi80": d["hi80"],
                         "p_unhealthy": d["p"]})


def build(test, forecast, info, pm25, same_cell, out, compare=None):
    """Chấm điểm kỳ test, ghi <out>/meta.json, test_predictions/, forecast.jsonl, SUMMARY.md, CSV và dashboard.html.

    info: {mốc: {"thr", "importance"}, "cal_start", "test_start", "library"}.  pm25: bảng giờ × mọi điểm.
    same_cell: {điểm giữ lại: [các điểm trùng]}."""
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    meta = {
        "version": out.name, "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "spark_version": None, "library": info["library"],
        "data": {"aq": "dataset/", "since": f"{pm25.index[0]:%Y-%m-%d}", "until": f"{pm25.index[-1] + pd.Timedelta(hours=1):%Y-%m-%d}",
                 "aq_rows": int(pm25.notna().sum().sum()), "stations": pm25.shape[1], "duplicate_series": {k: v for k, v in same_cell.items() if v},
                 "eval_stations": len(same_cell)},
        "target": "log1p(pm25(t+h)) - log1p(pm25(t))", "scale": {"column": "pred", "plus": ["pm25_std24"], "floor": 5.0},
        "online": {"fix_days": CORRECT_DAYS, "range_days": RANGE_DAYS}, "horizons": {}}
    for h, d in test.groupby("h"):
        x, target = info[h], d["issued"] + pd.Timedelta(hours=int(h))
        folder = out / "test_predictions" / f"h{h}"
        folder.mkdir(parents=True, exist_ok=True)
        as_replay(d, h).to_parquet(folder / "part-0.parquet", index=False)
        meta["horizons"][str(h)] = {
            "model": "lgbm", "target": "logratio", "train_until": info["test_start"] + "T00:00:00Z", "cal_start": info["cal_start"] + "T00:00:00Z",
            "test_start": info["test_start"] + "T00:00:00Z", "test_end": iso(d["issued"].max()), "refit_all": False,
            "decision_threshold_unhealthy": float(x["thr"]), "decision_threshold_unhealthy_cal": float(x["thr"]),
            "metrics_test": evaluate(d, x["thr"]), "metrics_by_station": by(d, "station_id", "station_id"),
            "metrics_by_month": by(d.assign(month=(target + pd.Timedelta(hours=7)).dt.strftime("%Y-%m")), "month", "month"), "reliability": reliability(d),
            "feature_groups": {g: r4(sum(v.values())) for g, v in x["importance"].items()},
            "feature_importance": sorted(([k, r4(v)] for g in x["importance"].values() for k, v in g.items()), key=lambda r: -r[1])}
    (out / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")

    docs = documents(forecast, {k: [k, *v] for k, v in same_cell.items()}, {h: info[h]["thr"] for h in test["h"].unique()}, out.name)
    write_jsonl(out / "forecast.jsonl", docs)
    done = subprocess.run([sys.executable, str(HERE / "make_summary.py"), "--run", str(out), *(["--reference", str(compare)] if compare else [])],
                          capture_output=True, text=True, encoding="utf-8", errors="replace", env={**os.environ, "PYTHONUTF8": "1"})
    if done.returncode:
        raise RuntimeError(f"make_summary.py: {done.stderr[-1500:]}")
    write_page(out / "dashboard.html", meta, docs, lambda points, issued: history_of(pm25, points, issued),
               read_replay(out, [int(h) for h in meta["horizons"]]), str(compare or ""))
    return out / "dashboard.html"

"""Tạo dashboard.html từ kết quả của model: một file duy nhất, mở bằng trình duyệt, không cần mạng hay máy chủ.

    python make_dashboard.py --run data/ml/full --forecast data/ml/full/forecast.jsonl \
        --aq data/ml/parquet/aq --out data/ml/full/dashboard.html

Đầu vào (không có số nào gõ tay):
  <run>/meta.json            chỉ số trên kỳ test, ngưỡng cảnh báo, độ quan trọng của đặc trưng  (train_pm25.py)
  <run>/test_predictions/    dự báo và giá trị thật của từng giờ test                            (train_pm25.py)
  forecast.jsonl             các dự báo mới nhất, đúng các trường của index aqi_forecast         (score_pm25.py)
  parquet/aq                 PM2.5 của 72 giờ trước giờ phát hành
Giao diện nằm trong dashboard_template.html cạnh file này; dữ liệu được nhúng vào thẻ <script id="data">.
"""
import argparse
import base64
import gzip
import json
import re
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from stations_vi import STATIONS

EPOCH = datetime(1970, 1, 1)
HISTORY_H = 72
REPLAY_SCALE = 50      # lưu µg/m³ × 50 thành số nguyên 16 bit: bước 0,02, cao nhất 1310

SELF, NEAR, FC, WX, TIME, GAS = ("PM2.5 của chính điểm đó", "PM2.5 ở các ô lân cận", "Dự báo thời tiết cho giờ đích",
                                 "Thời tiết hiện tại", "Điểm nào, giờ nào", "Các chất khác")
FEATURES = {
    "pm25": ("PM2.5 hiện tại", SELF), "pm25_lag24": ("PM2.5 cùng giờ hôm qua", SELF),
    "pm25_lag168": ("PM2.5 cùng giờ tuần trước", SELF), "n_lag_missing": ("Số giờ thiếu số liệu", SELF),
    "pm25_mean6": ("Trung bình 6 giờ qua", SELF), "pm25_mean24": ("Trung bình 24 giờ qua", SELF),
    "pm25_max24": ("Cao nhất 24 giờ qua", SELF), "pm25_std24": ("Độ dao động 24 giờ qua", SELF),
    "pm25_d1": ("PM2.5 tăng giảm trong 1 giờ qua", SELF), "pm25_d3": ("PM2.5 tăng giảm trong 3 giờ qua", SELF),
    "pm25_samehour": ("Mức thường gặp ở giờ đích", SELF),
    "samehour_lgap": ("Mức thường gặp ở giờ đích, so với hiện tại", SELF),
    "now_anomaly": ("Hiện tại cao hay thấp hơn thường lệ", SELF),
    "anomaly6": ("6 giờ qua cao hay thấp hơn thường lệ", SELF),
    "anomaly24": ("24 giờ qua cao hay thấp hơn thường lệ", SELF),
    "level_24_168": ("24 giờ qua so với 7 ngày qua", SELF), "lgap_24h": ("Hiện tại so với cùng giờ hôm qua", SELF),
    "trend24": ("24 giờ qua so với ngày trước đó", SELF),
    "lgap_last_sameh": ("PM2.5 ở giờ đích của ngày gần nhất, so với hiện tại", SELF),
    "lgap_min24": ("Mức thấp nhất 24 giờ qua, so với hiện tại", SELF),
    "cams_pm25": ("PM2.5 của CAMS tại điểm gần nhất", SELF), "cams_d3": ("CAMS tăng giảm trong 3 giờ qua", SELF),
    "cams_minus_obs": ("CAMS so với số đo", SELF), "map_dist_km": ("Khoảng cách tới điểm CAMS", SELF),
    "is_model_point": ("Là điểm CAMS hay trạm đo", SELF),
    "nb_near_lgap": ("Ô gần nhất, so với tại chỗ", NEAR), "nb_near_d3": ("Ô gần tăng giảm trong 3 giờ qua", NEAR),
    "nb_near_d24": ("Ô gần tăng giảm trong 24 giờ qua", NEAR), "nb_region_lgap": ("Cả vùng, so với tại chỗ", NEAR),
    "nb_region_d24": ("Cả vùng tăng giảm trong 24 giờ qua", NEAR),
    "nb_up_lgap": ("Ô phía đầu gió, so với tại chỗ", NEAR), "nb_up_d6": ("Ô phía đầu gió tăng giảm 6 giờ qua", NEAR),
    "pm10": ("PM10", GAS), "no2": ("NO₂", GAS), "o3": ("O₃", GAS), "so2": ("SO₂", GAS), "co": ("CO", GAS),
    "pm_ratio": ("Tỉ lệ PM2.5 / PM10", GAS),
    "temp_c": ("Nhiệt độ", WX), "humidity_pct": ("Độ ẩm", WX), "wind_speed_ms": ("Tốc độ gió", WX),
    "wind_u": ("Gió theo chiều đông–tây", WX), "wind_v": ("Gió theo chiều bắc–nam", WX),
    "precip_mm": ("Mưa trong giờ", WX), "precip_6h": ("Mưa 6 giờ qua", WX), "wind_mean6": ("Gió trung bình 6 giờ qua", WX),
    "rh_growth": ("Hạt bụi hút ẩm", WX), "has_weather": ("Có số liệu thời tiết", WX),
    "hour_local": ("Giờ trong ngày của giờ đích", TIME), "hour_sin": ("Giờ trong ngày (sin)", TIME),
    "hour_cos": ("Giờ trong ngày (cos)", TIME), "dow": ("Thứ trong tuần", TIME), "is_weekend": ("Cuối tuần", TIME),
    "station_idx": ("Điểm nào", TIME),
    "fc_temp": ("Nhiệt độ dự báo", FC), "fc_rh": ("Độ ẩm dự báo", FC), "fc_wind": ("Gió dự báo", FC),
    "fc_u": ("Gió dự báo, chiều đông–tây", FC), "fc_v": ("Gió dự báo, chiều bắc–nam", FC),
    "fc_wind_mean": ("Gió dự báo, trung bình tới giờ đích", FC),
    "fc_u_mean": ("Gió dự báo đông–tây, trung bình", FC), "fc_v_mean": ("Gió dự báo bắc–nam, trung bình", FC),
    "fc_precip_sum": ("Mưa dự báo tới giờ đích", FC), "fc_dtemp": ("Nhiệt độ sẽ thay đổi", FC),
    "fc_dwind": ("Gió sẽ thay đổi", FC), "has_fc": ("Có dự báo thời tiết", FC),
}


WEATHER_VI = {"temp_c": "nhiệt độ", "humidity_pct": "độ ẩm", "wind_speed_ms": "tốc độ gió", "u": "gió đông–tây", "v": "gió bắc–nam"}
LGBM = {     # đặc trưng của pm25_lightgbm.py; nhóm của chúng nằm sẵn trong meta.json
    "max_24h": "Mức cao nhất 24 giờ qua, so với hiện tại", "min_24h": "Mức thấp nhất 24 giờ qua, so với hiện tại",
    "std_24h": "Độ dao động 24 giờ qua", "usual_at_target": "Mức quen ở giờ đích, so với hiện tại",
    "anomaly": "Hiện tại cao hay thấp hơn thường lệ", "anomaly_6h": "6 giờ qua cao hay thấp hơn thường lệ", "anomaly_24h": "24 giờ qua cao hay thấp hơn thường lệ",
    "near": "Các ô gần, so với tại chỗ", "near_3h": "Các ô gần tăng giảm 3 giờ qua", "near_24h": "Các ô gần tăng giảm 24 giờ qua",
    "region": "Cả vùng, so với tại chỗ", "region_24h": "Cả vùng tăng giảm 24 giờ qua",
    "upwind_1": "PM2.5 ở nơi khối khí sắp thổi tới đang đứng", "upwind_2": "PM2.5 ở nơi khối khí sắp thổi tới đang đứng, tính gió mạnh gấp đôi",
    "upwind_24h_1": "Nơi khối khí sắp thổi tới: tăng giảm 24 giờ qua", "upwind_24h_2": "Nơi khối khí sắp thổi tới: tăng giảm 24 giờ qua, tính gió mạnh gấp đôi",
    "fc_rain": "Mưa dự báo tới giờ đích", "rain_6h": "Mưa 6 giờ qua", "rain_24h": "Mưa 24 giờ qua", "wind_24h": "Gió trung bình 24 giờ qua",
    "humidity_24h": "Độ ẩm trung bình 24 giờ qua", "temp_24h": "Nhiệt độ so với hôm qua", "pm25_to_pm10": "Tỉ lệ PM2.5 / PM10",
    "station": "Điểm nào", "hour": "Giờ trong ngày của giờ đích", "weekday": "Thứ trong tuần",
    "window_1d_ago": "Hôm qua, PM2.5 tăng giảm bao nhiêu trong khung giờ này", "window_2d_ago": "Hôm kia, PM2.5 tăng giảm bao nhiêu trong khung giờ này",
    "window_3d": "3 ngày qua, PM2.5 thường tăng giảm bao nhiêu trong khung giờ này", "window_7d": "7 ngày qua, PM2.5 thường tăng giảm bao nhiêu trong khung giờ này",
    "newer_mean_precip_mm": "Mưa dự báo trong 18 giờ tới, theo bản tin mới nhất", "newer_change_precip_mm": "Bản tin mới sửa lượng mưa bao nhiêu",
}


def lgbm_name(f):
    if f in LGBM:
        return LGBM[f]
    for prefix, text in (("fc_mean_change_", "{} sắp tới so với 24 giờ qua"), ("fc_mean_", "Dự báo {} trung bình tới giờ đích"), ("fc_change_", "{} ở giờ đích so với cùng giờ hôm trước"),
                         ("fc_miss_", "{} thật lệch bản tin bao nhiêu trong 6 giờ qua"), ("fc_", "Dự báo {} ở giờ đích"), ("newer_mean_", "Dự báo {} 18 giờ tới, theo bản tin mới nhất"),
                         ("newer_change_", "Bản tin mới sửa {} bao nhiêu")):
        if f.startswith(prefix) and f[len(prefix):] in WEATHER_VI:
            name = text.format(WEATHER_VI[f[len(prefix):]])
            return name[0].upper() + name[1:]
    if f in WEATHER_VI:
        return WEATHER_VI[f].capitalize() + " hiện tại"
    m = re.fullmatch(r"(lag|mean)_(\d+)h", f)
    if m:
        return (f"PM2.5 {m[2]} giờ trước, so với hiện tại" if m[1] == "lag" else f"Trung bình {m[2]} giờ qua, so với hiện tại")
    m = re.fullmatch(r"target_hour_(\d)d_ago", f)
    if m:
        return f"PM2.5 cùng giờ đích, {m[1]} ngày trước"
    m = re.fullmatch(r"(pm10|no2|o3|so2|co)_(\d+h|week|usual|window)", f)
    if m:
        gas = FEATURES[m[1]][0]
        return {"week": f"{gas} so với trung bình 7 ngày qua", "usual": f"{gas} thường gặp ở giờ đích, so với hiện tại",
                "window": f"{gas} thường tăng giảm bao nhiêu trong khung giờ này"}.get(m[2], f"{gas} tăng giảm {m[2][:-1]} giờ qua")
    return FEATURES[f][0] if f in FEATURES else f


def feature_name(f):
    if f in FEATURES:
        return FEATURES[f]
    if f.startswith("pm25_lag"):
        return f"PM2.5 {f[8:]} giờ trước", SELF
    return f, GAS


def hour_index(iso):
    return int((datetime.strptime(iso[:13], "%Y-%m-%dT%H") - EPOCH).total_seconds() // 3600)


def read_forecast(docs):
    issued = max(d["issued_at"] for d in docs)
    out = {}
    for d in docs:
        out.setdefault(d["station_id"], []).append(
            [d["horizon_h"], hour_index(d["issued_at"]), d["pm25_now"], d["pm25_pred"], d["pm25_lo80"], d["pm25_hi80"],
             d["pm25_lo90"], d["pm25_hi90"], d["p_usg"], d["p_unhealthy"], int(d["alert_unhealthy"]), d["aqi_pred"]])
    for rows in out.values():
        rows.sort()
    return {"issued": hour_index(issued), "version": docs[0]["model_version"], "points": out}


def history_of(pm25, stations, issued):
    """PM2.5 từng giờ trong HISTORY_H giờ tới giờ phát hành, null khi thiếu. pm25: bảng giờ (UTC) × điểm."""
    hours = pd.date_range(EPOCH + timedelta(hours=issued - HISTORY_H), periods=HISTORY_H + 1, freq="h")
    part = pm25.reindex(index=hours, columns=stations)
    return {s: [None if np.isnan(v) else round(float(v), 1) for v in part[s]] for s in stations}


def read_history(aq_root, stations, issued):
    """Như history_of, đọc từ thư mục Parquet aq."""
    first, last = EPOCH + timedelta(hours=issued - HISTORY_H), EPOCH + timedelta(hours=issued)
    months = sorted({(d.year, d.month) for d in (first, last)})
    df = pd.concat([pd.read_parquet(aq_root, columns=["station_id", "event_time", "pm25"],
                                    filters=[("year", "=", y), ("month", "=", m)]) for y, m in months])
    t = (pd.to_datetime(df["event_time"], utc=True) - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta(hours=1)
    df = df.assign(k=t - (issued - HISTORY_H))
    df = df[df["k"].between(0, HISTORY_H) & df["station_id"].isin(stations)]
    out = {s: [None] * (HISTORY_H + 1) for s in stations}
    for s, k, v in zip(df["station_id"], df["k"], df["pm25"]):
        out[s][int(k)] = round(float(v), 1)
    return out


def read_replay(run, horizons):
    return {h: pd.read_parquet(run / "test_predictions" / f"h{h}") for h in horizons}


def pack_replay(frames, horizons):
    """Mọi dự báo của kỳ test, gói gọn: số nguyên 16 bit (µg/m³ × REPLAY_SCALE), xác suất 8 bit (%), nén gzip, base64.

    Thứ tự: thực tế, rồi với từng mốc: dự báo, cận dưới 80 %, cận trên 80 %; cuối cùng là xác suất của từng mốc.
    Mỗi mảng có (số điểm × số giờ) phần tử, xếp theo giờ ĐÍCH; 65535 và 255 là thiếu."""
    stations = sorted(set().union(*[f["station_id"].unique() for f in frames.values()]))
    row = {s: i for i, s in enumerate(stations)}
    t0 = min(int(f["t"].min()) for f in frames.values())
    n = max(int(f["target_t"].max()) for f in frames.values()) - t0 + 1
    shape = (len(stations), n)

    def u16(values):
        return np.minimum(65534, np.rint(np.asarray(values, float) * REPLAY_SCALE)).astype("<u2")
    actual = np.full(shape, 65535, "<u2")
    wide, narrow = [], []
    for h in horizons:
        f = frames[h]
        i, j = f["station_id"].map(row).to_numpy(), f["target_t"].to_numpy() - t0
        actual[i, j] = u16(f["label"])
        actual[i, f["t"].to_numpy() - t0] = u16(f["pm25"])
        for c in ("pred", "lo80", "hi80"):
            a = np.full(shape, 65535, "<u2")
            a[i, j] = u16(f[c])
            wide.append(a)
        p = np.full(shape, 255, "u1")
        p[i, j] = np.floor(f["p_unhealthy"].to_numpy() * 100 + 1e-6).astype("u1")   # làm tròn xuống: so ngưỡng không đổi
        narrow.append(p)
    raw = b"".join(a.tobytes() for a in [actual, *wide, *narrow])
    return {"t0": t0, "n": n, "scale": REPLAY_SCALE, "stations": stations}, base64.b64encode(gzip.compress(raw, 9, mtime=0)).decode("ascii")


def read_quality(meta):
    out = {}
    for h, z in meta["horizons"].items():
        groups, name = dict(z.get("feature_groups") or {}), lambda f: feature_name(f)[0]
        if groups:
            name = lgbm_name
        else:
            for f, v in z["feature_importance"]:
                groups[feature_name(f)[1]] = groups.get(feature_name(f)[1], 0) + v
        out[h] = {
            "model": z["model"], "thr": z["decision_threshold_unhealthy"], "thrCal": z["decision_threshold_unhealthy_cal"],
            "test": z["metrics_test"], "rel": [[r["p_mean"], r["observed"], r["n"]] for r in z["reliability"]],
            "points": {r["station_id"]: [r["mae"], r["mae_persistence"], r["mae_samehour"], r["coverage80"], r["mean_pm25"]]
                       for r in z["metrics_by_station"]},
            "imp": [[name(f), round(v, 4)] for f, v in z["feature_importance"][:10]],
            "impGroups": sorted(([g, round(v, 4)] for g, v in groups.items()), key=lambda x: -x[1]),
        }
    return out


def read_compare(path, meta):
    """Điểm của một lần chạy trước trên cùng kỳ test, để đặt cạnh lần này; None khi hai kỳ test khác nhau."""
    old = json.loads(Path(path).read_text(encoding="utf-8"))
    same = [h for h in meta["horizons"] if h in old["horizons"] and all(
        old["horizons"][h]["metrics_test"][k] == meta["horizons"][h]["metrics_test"][k] for k in ("n", "n_high"))]
    if len(same) < len(meta["horizons"]):
        print("Không so với lần chạy trước: hai lần không chấm trên cùng những giờ như nhau.")
        return None
    y, m, d = old["created_at"][:10].split("-")
    return {"name": f"bản {int(d)}/{int(m)}/{y}", "test": {h: old["horizons"][h]["metrics_test"] for h in same}}


def write_page(out, meta, docs, history, frames, compare="", split=False, live=None):
    """history: {điểm: PM2.5 72 giờ qua}, hoặc một hàm (các điểm, giờ phát hành) trả về nó.  frames: {mốc: dự báo và thực tế từng giờ}.
    live: {"days": số ngày đối chiếu} khi trang được làm lại mỗi giờ bởi forecast_live.py."""
    out = Path(out)
    horizons = [int(h) for h in meta["horizons"]]
    fc = read_forecast(docs)
    dups = {s: kept for kept, copies in (meta["data"].get("duplicate_series") or {}).items() for s in copies}
    known = {s for s, _, _ in STATIONS}
    names = [x for x in STATIONS if x[0] in fc["points"]] + [(s, s, "Khác") for s in sorted(fc["points"]) if s not in known]
    replay, packed = pack_replay(frames, horizons)
    z0 = next(iter(meta["horizons"].values()))
    data = {
        "stations": [{"id": s, "name": name, "region": region, "series": dups.get(s, s)} for s, name, region in names],
        "forecast": fc, "historyHours": HISTORY_H,
        "history": history(list(fc["points"]), fc["issued"]) if callable(history) else history,
        "quality": read_quality(meta), "replay": replay, "live": live,
        "run": {"version": meta["version"], "created": meta["created_at"], "spark": meta["spark_version"],
                "aqRows": meta["data"]["aq_rows"], "since": meta["data"]["since"], "until": meta["data"]["until"],
                "calStart": z0["cal_start"], "testStart": z0["test_start"], "testEnd": z0["test_end"], "trainUntil": z0["train_until"],
                "refit": all(z["refit_all"] for z in meta["horizons"].values()), "online": meta.get("online")},
    }
    if compare:
        data["compare"] = read_compare(compare, meta)
    out.parent.mkdir(parents=True, exist_ok=True)
    if split:
        (out.parent / "replay.json").write_text(json.dumps([{"b64": packed}]), encoding="utf-8")
    else:
        replay["b64"] = packed
    template = (Path(__file__).resolve().parent / "dashboard_template.html").read_text(encoding="utf-8")
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c")
    assert template.count("__DATA__") == 1
    part = out.with_suffix(".part")                      # ghi xong mới thay trang cũ: trang đang mở không bao giờ thấy file dở
    part.write_text(template.replace("__DATA__", text), encoding="utf-8")
    part.replace(out)
    return f"{out}: {len(names)} điểm, {len(horizons)} mốc, {replay['n']} giờ đối chiếu, {out.stat().st_size / 2**20:.1f} MB"


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--run", required=True, help="thư mục của lần chạy, có meta.json và test_predictions/")
    p.add_argument("--compare", default="", help="meta.json của lần chạy trước, để hiện bảng trước và sau")
    p.add_argument("--forecast", required=True, help="forecast.jsonl của score_pm25.py")
    p.add_argument("--aq", required=True, help="thư mục Parquet aq, để vẽ 72 giờ trước giờ phát hành")
    p.add_argument("--out", required=True)
    p.add_argument("--split", action="store_true", help="để dữ liệu đối chiếu ở file replay.json cạnh trang thay vì nhúng vào trang")
    args = p.parse_args()
    run = Path(args.run)
    meta = json.loads((run / "meta.json").read_text(encoding="utf-8"))
    docs = [json.loads(x) for x in open(args.forecast, encoding="utf-8") if x.strip()]
    print(write_page(args.out, meta, docs, lambda points, issued: read_history(args.aq, points, issued),
                     read_replay(run, [int(h) for h in meta["horizons"]]), args.compare, args.split))


if __name__ == "__main__":
    main()

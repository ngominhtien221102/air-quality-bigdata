"""Cho model cuối học và thi, rồi lưu lại để forecast_live.py dùng.

    python spark/jobs/ml/pm25_lightgbm.py                           # cả 5 mốc: khoảng 5 phút với 2 nhân, 1,4 GB RAM
    python spark/jobs/ml/pm25_lightgbm.py --horizons 24             # thử nhanh một mốc
    python spark/jobs/ml/pm25_lightgbm.py --save lgbm-2026-12-25    # lưu model vào models/pm25_forecast/lgbm-2026-12-25

Đọc dataset/ của repo, không cần Docker hay Internet. Cần: pip install -r spark/jobs/ml/requirements.txt
Học tới 6/2025 rồi tập dượt trên 7–12/2025 để có sai số và ngưỡng; học lại tới hết 2025, thi trên năm 2026 mà nó chưa hề thấy.
"""
import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE)]
from forecast_inputs import ROOT, from_dataset, places, short, wide  # noqa: E402
from lightgbm_report import build  # noqa: E402
from pm25_model import (ALERT_PM25, HORIZONS, USG_PM25, HorizonModel, HourlyData, bound, chance_above, distinct_series,  # noqa: E402
                        error_quantiles, error_scale, lag, load_lightgbm, mean_of, same_hour, self_correct)

REHEARSAL, TEST = pd.Timestamp("2025-07-01"), pd.Timestamp("2026-01-01")
SPARK = ROOT / "models" / "pm25_forecast" / "spark-2026-12-23.json"      # điểm của bản Spark trên cùng kỳ thi, để so


def read_data():
    """Trả về (số liệu của các chuỗi khác nhau, {điểm: [điểm trùng]}, PM2.5 của mọi điểm, giờ phát hành mới nhất)."""
    columns = wide(from_dataset())
    end = min(columns[c].dropna(how="all").index[-1] for c in ("pm25", "temp_c", "temp_c_day1"))      # giờ cuối cùng có đủ cả ba loại số liệu
    known = columns["pm25"].loc[:end].notna().mean()
    if (known < .5).any():
        print("Chưa đủ số liệu để học, bỏ qua:", ", ".join(known.index[known < .5]), flush=True)      # ví dụ điểm nhóm mới thêm
    columns = {name: table.loc[:end, known.index[known >= .5]] for name, table in columns.items()}
    same_cell = distinct_series(columns["pm25"])
    hours = pd.date_range(columns["pm25"].index[0], end + pd.Timedelta(hours=24), freq="h")
    return HourlyData(columns, columns, columns, places(same_cell), hours), same_cell, columns["pm25"], end - pd.Timedelta(hours=24)


def f1(alert, high):
    return 2 * (alert & high).sum() / max(1, alert.sum() + high.sum())


def learn_and_test(data, h, newest):
    """Trả về (model học tới hết 2025, dự báo của kỳ thi, dự báo mới nhất, {ngưỡng, phần đóng góp}, phân vị dự phòng)."""
    X, groups = data.matrix(h)
    actual, hours = lag(data.pm25, -h), data.hours
    target = hours + pd.Timedelta(hours=h)
    rehearsal = HorizonModel(h, list(groups)).fit(data, X, REHEARSAL)
    model = HorizonModel(h, list(groups))
    final = model.fit(data, X, TEST)
    del X
    raw = np.where((hours < TEST)[:, None], rehearsal, final)
    errors = np.where((hours >= REHEARSAL)[:, None], lag(data.log, -h) - data.log - raw, np.nan)
    pred = np.maximum(0, np.expm1(data.log + self_correct(raw, errors, h)))
    scale = error_scale(pred, data.pm25)
    scaled = np.where((hours >= REHEARSAL)[:, None], (actual - pred) / scale, np.nan)
    quantiles = error_quantiles(scaled, h)
    p = chance_above(pred, scale, quantiles, ALERT_PM25)
    period = (hours >= REHEARSAL + pd.Timedelta(days=30)) & (target < TEST)
    scores = {t: f1(p[period] >= t, actual[period] >= ALERT_PM25) for t in np.arange(2, 19) / 20}
    threshold = min(t for t in scores if scores[t] >= max(scores.values()) - .005)      # ngưỡng thấp nhất mà F1 gần như cao nhất: ưu tiên không bỏ sót
    table = {"h": h, "pm25": data.pm25, "samehour": mean_of(same_hour(data.pm25, h)), "label": actual, "pred": pred, "scale": scale, "p": p,
             "p_usg": chance_above(pred, scale, quantiles, USG_PM25),
             **{name: bound(pred, scale, quantiles, k) for name, k in (("lo80", 10), ("hi80", 90), ("lo90", 5), ("hi90", 95))}}
    table = pd.DataFrame({name: np.broadcast_to(a, data.pm25.shape).ravel() for name, a in table.items()}).assign(
        station_id=np.tile(data.stations, len(hours)), issued=np.repeat(hours, data.n))
    tested, forecast = table[(table.issued >= TEST) & table.label.notna() & table.pred.notna()], table[table.issued == newest]
    seen = scaled[hours >= TEST]
    fallback = np.quantile(seen[~np.isnan(seen)], np.arange(1, 100) / 100)
    info = {"thr": float(threshold), "importance": {
        group: {name: model.importance[name] for name in groups if groups[name] == group} for group in dict.fromkeys(groups.values())}}
    return model, tested, forecast, info, fallback


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--horizons", default=",".join(map(str, HORIZONS)), help="các mốc giờ, ví dụ 24 hoặc 1,24")
    p.add_argument("--out", type=Path, default=ROOT / "data" / "ml" / "lightgbm", help="nơi ghi kết quả và dashboard.html")
    p.add_argument("--save", default="", help="tên phiên bản: lưu model vào models/pm25_forecast/<tên>")
    args = p.parse_args()
    horizons = [int(h) for h in args.horizons.split(",")]
    if args.save and set(horizons) != set(HORIZONS):
        p.error("--save cần học đủ 5 mốc, vì forecast_live.py dùng cả 5")
    lightgbm = load_lightgbm()
    data, same_cell, pm25, newest = read_data()
    print(f"{data.n} chuỗi PM2.5, từ {pm25.index[0]:%d/%m/%Y} đến {pm25.index[-1]:%d/%m/%Y}", flush=True)
    models, tested, forecast, fallback = {}, [], [], {}
    info = {"cal_start": f"{REHEARSAL:%Y-%m-%d}", "test_start": f"{TEST:%Y-%m-%d}", "library": f"LightGBM {lightgbm.__version__}"}
    for h in horizons:
        start = time.time()
        models[h], a, b, info[h], fallback[h] = learn_and_test(data, h, newest)
        tested.append(a)
        forecast.append(b)
        error = f"{(a.label - a.pred).abs().mean():.2f}".replace(".", ",")
        print(f"mốc {h:>2} giờ: lệch trung bình {error} µg/m³, mất {time.time() - start:.0f} giây", flush=True)
    page = build(pd.concat(tested), pd.concat(forecast), info, pm25, same_cell, args.out, compare=SPARK if SPARK.is_file() else None)
    print("Dashboard:", short(page))
    if args.save:
        folder = ROOT / "models" / "pm25_forecast" / args.save
        for model in models.values():
            model.save(folder)
        meta = json.loads((args.out / "meta.json").read_text(encoding="utf-8"))
        meta.update(version=args.save, points=data.stations, same_cell=same_cell,
                    fallback_quantiles={str(h): [round(float(v), 5) for v in q] for h, q in fallback.items()})
        (folder / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf-8")
        print("Model:", short(folder))


if __name__ == "__main__":
    main()

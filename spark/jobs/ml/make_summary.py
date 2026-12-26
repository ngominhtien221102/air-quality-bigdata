"""Tổng hợp một lần chạy thành bảng đọc được: SUMMARY.md và ba file CSV. Mọi số lấy từ meta.json của lần chạy đó.

    python make_summary.py --run data/ml/full [--reference models/pm25_forecast/spark-2026-12-23.json]

Chỉ dùng thư viện chuẩn của Python.
"""
import argparse
import csv
import json
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from stations_vi import STATIONS, cell_name

ORDER = {s: i for i, (s, _, _) in enumerate(STATIONS)}      # từ Bắc vào Nam
MODEL_NAMES = {"gbt": "GBT", "rf": "Random Forest", "ens": "trung bình GBT + RF", "lgbm": "LightGBM + đường thẳng"}


def n(x, nd=2):
    """6.835 -> 6,84 (làm tròn nửa lên, dấu phẩy thập phân)."""
    if x is None:
        return "–"
    return str(Decimal(str(x)).quantize(Decimal(1).scaleb(-nd), ROUND_HALF_UP)).replace(".", ",")


def pct(x, nd=0):
    return "–" if x is None else n(100 * x, nd).replace("-", "−") + "%"


def thousands(x):
    return f"{x:,}".replace(",", ".")


def day(iso):
    y, m, d = iso[:10].split("-")
    return f"{int(d)}/{int(m)}/{y}"


def local_time(iso):
    """2026-12-23T12:48:27Z -> 19:48 ngày 23/12/2026"""
    t = datetime.strptime(iso, "%Y-%m-%dT%H:%M:%SZ") + timedelta(hours=7)
    return f"{t:%H:%M} ngày {t.day}/{t.month}/{t.year}"


def best_simple(t):
    return min(t["mae_persistence"], t["mae_samehour"])


def build(m, ref):
    hz, d = m["horizons"], m["data"]
    z0, online = next(iter(hz.values())), m.get("online")
    dups = d.get("duplicate_series") or {}
    skill = {h: 1 - z["metrics_test"]["mae"] / best_simple(z["metrics_test"]) for h, z in hz.items()}
    out = [f"# Kết quả model PM2.5: lần chạy `{m['version']}`", "",
           "Model sai ít hơn cách đoán đơn giản tốt nhất: "
           + ", ".join(f"**{pct(g)}** ở mốc {h} giờ" for h, g in skill.items()) + ".", "",
           f"{'Bắt đầu train' if m['spark_version'] else 'Tạo'} lúc {local_time(m['created_at'])}, giờ Việt Nam, bằng {'Spark ' + m['spark_version'] if m['spark_version'] else m['library']}. Mọi số lấy từ `meta.json` cùng thư mục.", "",
           "## Dữ liệu và cách chia", "",
           f"- Open-Meteo, {d['stations']} điểm ở Việt Nam, {thousands(d['aq_rows'])} giờ PM2.5, từ {day(d['since'])} đến trước {day(d['until'])}.",
           "- PM2.5 ở đây là đầu ra của mô hình CAMS (ô lưới khoảng 45 km), **không phải số đo của trạm**."]
    if dups:
        out.append(f"- {d['stations']} điểm nhưng chỉ có {d['eval_stations']} chuỗi PM2.5 khác nhau, vì có điểm nằm chung một ô lưới ("
                   + "; ".join(cell_name(k, dups) for k in dups) + "). Mỗi chuỗi chỉ tính một lần.")
    out += [f"- Train: mọi giờ trước {day(z0['train_until'])}. Hiệu chỉnh: từ {day(z0['cal_start'])} đến trước {day(z0['test_start'])}. Test: từ {day(z0['test_start'])} đến {day(z0['test_end'])}. "
            + ("" if z0["train_until"] == z0["cal_start"] else ("Ngưỡng cảnh báo" if online else "Ngưỡng và khoảng dự báo") + " lấy từ một bản chỉ học tới trước kỳ hiệu chỉnh; bản đem thi học thêm cả kỳ đó. ")
            + "Kỳ test không dùng để chọn đặc trưng, tham số hay ngưỡng.",
            *([f"- Tự sửa sai: mỗi dự báo được cộng thêm mức model hay lệch ở cùng giờ trong {online['fix_days']} ngày trước đó. Khoảng 80% lấy từ sai số ở cùng giờ trong {online['range_days']} ngày trước đó. "
               "Cả hai chỉ dùng các dự báo đã biết đúng sai vào lúc phát hành."] if online else []), "",
            "## Sai số trên kỳ test (MAE, µg/m³)", "",
            "“Giữ nguyên” là lấy luôn số hiện tại; “cùng giờ” là trung bình 7 ngày qua tại cùng giờ trong ngày.", "",
            "| Mốc | Model được chọn | MAE | Giữ nguyên | Cùng giờ | Tốt hơn cách đoán tốt nhất | Khoảng 80% chứa | Độ rộng khoảng |",
            "|---|---|---|---|---|---|---|---|"]
    for h, z in hz.items():
        t = z["metrics_test"]
        out.append(f"| {h} giờ | {MODEL_NAMES[z['model']]} | **{n(t['mae'])}** | {n(t['mae_persistence'])} | {n(t['mae_samehour'])} "
                   f"| {pct(skill[h])} | {pct(t['coverage80'], 1)} | {n(t['width80'], 1)} |")
    out += ["", "## Cảnh báo ô nhiễm: PM2.5 ≥ 55,5 µg/m³ (AQI ≥ 151)", "",
            "Precision: trong các lần model cảnh báo, bao nhiêu lần đúng. Recall: trong các giờ vượt ngưỡng thật, model báo trước được bao nhiêu.", "",
            "| Mốc | Số giờ vượt thật | Ngưỡng xác suất | Precision | Recall | Điểm Brier (đoán theo tần suất) | MAE lúc vượt ngưỡng (giữ nguyên) |",
            "|---|---|---|---|---|---|---|"]
    for h, z in hz.items():
        t = z["metrics_test"]
        a = t["alert_prob"]
        out.append(f"| {h} giờ | {thousands(t['n_high'])} / {thousands(t['n'])} | {pct(a['threshold'])} | {pct(a['precision'])} | {pct(a['recall'])} "
                   f"| {n(t['brier_unhealthy'], 3)} ({n(t['brier_climatology'], 3)}) | {n(t['mae_high'], 1)} ({n(t['mae_high_persistence'], 1)}) |")
    out.append("")
    if any(z["decision_threshold_unhealthy"] != z["decision_threshold_unhealthy_cal"] for z in hz.values()):
        out.append("Ngưỡng mà model triển khai dùng (tính lại từ các giờ gần nhất): "
                   + ", ".join(f"{h} giờ {pct(z['decision_threshold_unhealthy'])}" for h, z in hz.items()) + ".")
    if "6" in hz and "24" in hz:
        out += ["", "## Theo tháng", "",
                "| Tháng | PM2.5 trung bình | MAE 6 giờ (giữ nguyên) | Khoảng 80% chứa, 6 giờ | MAE 24 giờ (cùng giờ) | Khoảng 80% chứa, 24 giờ |",
                "|---|---|---|---|---|---|"]
        for a, b in zip(hz["6"]["metrics_by_month"], hz["24"]["metrics_by_month"]):
            out.append(f"| {a['month'][5:]}/{a['month'][:4]} | {n(a['mean_pm25'], 1)} | {n(a['mae'])} ({n(a['mae_persistence'])}) | {pct(a['coverage80'])} "
                       f"| {n(b['mae'])} ({n(b['mae_samehour'])}) | {pct(b['coverage80'])} |")
        out += ["", "## Theo điểm, mốc 6 giờ", "",
                "| Điểm | PM2.5 trung bình | MAE | Giữ nguyên | Cùng giờ | Khoảng 80% chứa |", "|---|---|---|---|---|---|"]
        out += [f"| {cell_name(r['station_id'], dups)} | {n(r['mean_pm25'], 1)} | {n(r['mae'])} | {n(r['mae_persistence'])} | {n(r['mae_samehour'])} | {pct(r['coverage80'])} |"
                for r in sorted(hz["6"]["metrics_by_station"], key=lambda r: ORDER.get(r["station_id"], 99))]
    if ref and ref.get("created_at") != m["created_at"]:
        same = all(hz[h]["model"] == ref["horizons"][h]["model"] for h in hz if h in ref["horizons"])
        name = "lần chạy mẫu" if same else "bản trước"
        out += ["", f"## So với {name} `{ref['version']}`", "",
                f"| Mốc | MAE lần này | MAE {name} | Lệch |", "|---|---|---|---|"]
        for h, z in hz.items():
            if h in ref["horizons"]:
                a, b = z["metrics_test"]["mae"], ref["horizons"][h]["metrics_test"]["mae"]
                diff = 100 * (a / b - 1)
                out.append(f"| {h} giờ | {n(a, 3)} | {n(b, 3)} | {'+' if diff >= 0 else '−'}{n(abs(diff), 1)}% |")
        if same:
            out += ["", "Lệch dưới 1% là bình thường: số nhân CPU làm đổi cách Spark chia và lấy mẫu dữ liệu khi train."]
    out += ["", "## Các file của lần chạy", "",
            "- `dashboard.html`: dashboard, mở bằng trình duyệt.",
            "- `meta.json`: mọi chỉ số, tham số, phân vị sai số, ngưỡng, độ quan trọng của đặc trưng.",
            "- `metrics.csv`, `metrics_by_station.csv`, `metrics_by_month.csv`: các bảng trên, đủ 5 mốc, mở bằng Excel.",
            "- `forecast.jsonl`: các dự báo mới nhất, đúng các trường của index `aqi_forecast`.",
            "- `test_predictions/`: dự báo và giá trị thật của từng giờ test (Parquet).",
            *(["- `h1` … `h24`: model Spark đã train.", "- `logs/`: log đầy đủ của từng bước."] if m["spark_version"] else []), ""]
    return "\n".join(out)


def write_csv(path, rows):
    # utf-8-sig: Excel nhận đúng tiếng Việt
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--run", required=True, help="thư mục của lần chạy, có meta.json")
    p.add_argument("--reference", default="", help="meta.json của một lần chạy khác để so sánh")
    args = p.parse_args()
    run = Path(args.run)
    m = json.loads((run / "meta.json").read_text(encoding="utf-8"))
    ref = json.loads(Path(args.reference).read_text(encoding="utf-8")) if args.reference else None
    (run / "SUMMARY.md").write_text(build(m, ref), encoding="utf-8")
    main_rows, stations, months = [], [], []
    for h, z in m["horizons"].items():
        t = z["metrics_test"]
        a = t["alert_prob"]
        main_rows.append({"horizon_h": h, "model": z["model"], "target": z["target"],
                          **{k: t[k] for k in ("n", "mae", "rmse", "r2", "mae_persistence", "mae_samehour", "mae_climatology",
                                               "coverage80", "coverage90", "width80", "n_high", "mae_high", "mae_high_persistence",
                                               "brier_unhealthy", "brier_climatology")},
                          "alert_threshold": a["threshold"], "alert_precision": a["precision"], "alert_recall": a["recall"]})
        stations += [{"horizon_h": h, **r} for r in z["metrics_by_station"]]
        months += [{"horizon_h": h, **r} for r in z["metrics_by_month"]]
    write_csv(run / "metrics.csv", main_rows)
    write_csv(run / "metrics_by_station.csv", stations)
    write_csv(run / "metrics_by_month.csv", months)
    print(f"SUMMARY.md, metrics.csv, metrics_by_station.csv, metrics_by_month.csv -> {run}")


if __name__ == "__main__":
    main()

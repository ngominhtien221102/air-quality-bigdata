import json
from pathlib import Path
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ingestion.stations_catalog import ASEAN_BENCHMARK_CITIES, OPENAQ_ASEAN_LOCATIONS, VIETNAM_CITIES

TABLE_COLUMNS = ("country", "city", "region", "lat", "lon")
REGIONS = {"NORTH": "Miền Bắc", "CENTRAL": "Miền Trung", "SOUTH": "Miền Nam"}
COLORS = {"NORTH": "#257de0", "CENTRAL": "#f47230", "SOUTH": "#00b894", "REAL": "#6a4ce2"}
INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"
WEATHER = ["temp_c", "humidity_pct", "wind_speed_ms", "precip_mm"]
DAYS = ["Thứ Hai", "Thứ Ba", "Thứ Tư", "Thứ Năm", "Thứ Sáu", "Thứ Bảy", "Chủ Nhật"]
MIN_HOURS_PER_DAY = 18


def read_tables(folder, kind, extra):
    catalog = {s["station_id"]: s for s in VIETNAM_CITIES + ASEAN_BENCHMARK_CITIES}
    frames = [pd.read_parquet(folder / kind), *(pd.read_parquet(folder / "model" / name) for name in extra)]
    table = pd.concat(frames, ignore_index=True)
    for column in TABLE_COLUMNS:
        table[column] = table["station_id"].map(lambda station: catalog[station][column])
    table["event_time"] = pd.to_datetime(table["event_time"], utc=True)
    return table.drop_duplicates(["station_id", "event_time"]).sort_values(["station_id", "event_time"])


def read_openaq(folder):
    stations = {s["station_id"]: s for s in OPENAQ_ASEAN_LOCATIONS.values() if s["country"] == "VN"}
    frames = []
    for path in sorted(folder.rglob("location-*.csv.gz")):
        if "OAQ-" + path.name.split("-")[1] not in stations or "-2024" not in path.name:
            continue
        rows = pd.read_csv(path, usecols=["location_id", "datetime", "parameter", "units", "value"])
        frames.append(rows[(rows["parameter"] == "pm25") & (rows["units"] != "mg/m³") & rows["value"].between(0, 1000)])
    rows = pd.concat(frames, ignore_index=True)
    rows["event_time"] = pd.to_datetime(rows["datetime"], utc=True).dt.floor("h")
    rows["station_id"] = "OAQ-" + rows["location_id"].astype(int).astype(str)
    hourly = rows.groupby(["station_id", "event_time"], as_index=False)["value"].mean().rename(columns={"value": "pm25"})
    hourly["city"] = hourly["station_id"].map(lambda station: stations[station]["city"])
    return hourly, stations


def add_local_time(table):
    local = table["event_time"] + pd.Timedelta(hours=7)
    return table.assign(hour=local.dt.hour, weekday=local.dt.dayofweek, day=local.dt.floor("D"),
                        month=local.dt.strftime("%Y-%m"), calendar_month=local.dt.month)


def distinct_series(table):
    wide = table.pivot(index="event_time", columns="station_id", values="pm25")
    kept, same = [], {}
    for station in wide.columns:
        twin = next((other for other in kept if wide[station].equals(wide[other])), None)
        if twin:
            same.setdefault(twin, []).append(station)
        else:
            kept.append(station)
    return table[table["station_id"].isin(kept)], same


def describe(table, label):
    values = table["pm25"].dropna()
    days = table.groupby(["station_id", "day"])["pm25"].agg(["mean", "count"])
    days = days[days["count"] >= MIN_HOURS_PER_DAY]["mean"]
    return {"group": label, "series": int(table["station_id"].nunique()), "hours": len(values),
            "first": str(table["event_time"].min()), "last": str(table["event_time"].max()),
            "mean": round(values.mean(), 1), "median": round(values.median(), 1), "std": round(values.std(), 1),
            "p95": round(values.quantile(0.95), 1), "max": round(values.max(), 1),
            "pct_hours_gt_15": round((values > 15).mean() * 100, 1),
            "pct_hours_ge_55_5": round((values >= 55.5).mean() * 100, 1),
            "days": len(days), "pct_days_gt_15": round((days > 15).mean() * 100, 1)}


def new_axes(width, height, columns=1, **options):
    figure, axes = plt.subplots(1, columns, figsize=(width, height), **options)
    for axis in np.atleast_1d(axes):
        axis.grid(axis="y", color=GRID, lw=0.8)
        axis.set_axisbelow(True)
        axis.tick_params(colors=MUTED, labelcolor=INK, length=3)
        for side in ("left", "bottom"):
            axis.spines[side].set_color("#b5b5b5")
    return figure, axes


def limit(axis, value, text, x, side="bottom"):
    axis.axhline(value, color=MUTED, ls=(0, (5, 3)), lw=1.2, zorder=1)
    axis.text(x, value, text, color=MUTED, fontsize=8, va=side, ha="right")


def save(figure, folder, name):
    figure.tight_layout()
    figure.savefig(folder / name, bbox_inches="tight", dpi=220)
    plt.close(figure)


def draw_diurnal(points, real, folder):
    figure, axis = new_axes(7.4, 3.7)
    for region in REGIONS:
        means = points[points["region"] == region].groupby("hour")["pm25"].mean()
        axis.plot(means.index, means, color=COLORS[region], lw=2, label=f"{REGIONS[region]} (CAMS)")
    means = real.groupby("hour")["pm25"].mean()
    axis.plot(means.index, means, color=COLORS["REAL"], lw=2, ls="--", label="Trạm đo thật, Hà Nội (OpenAQ, 2024)")
    limit(axis, 15, "WHO, trung bình 24 giờ: 15", 23.4)
    axis.set(xlim=(-0.4, 23.4), ylim=(0, 55), xticks=range(0, 24, 3), xlabel="Giờ Việt Nam (UTC+7)", ylabel="PM2.5 trung bình (µg/m³)")
    axis.legend(frameon=False, fontsize=8.5, ncol=2, loc="lower center", bbox_to_anchor=(0.5, 1))
    save(figure, folder, "pm25_diurnal.png")


def draw_heatmap(hanoi, folder):
    table = hanoi.pivot_table(index="weekday", columns="hour", values="pm25")
    figure, axis = plt.subplots(figsize=(7.4, 3))
    image = axis.imshow(table, aspect="auto", cmap="Blues")
    axis.set(yticks=range(7), yticklabels=DAYS, xticks=range(0, 24, 3), xlabel="Giờ Việt Nam (UTC+7)")
    figure.colorbar(image, ax=axis, pad=0.02).set_label("PM2.5 (µg/m³)")
    save(figure, folder, "pm25_heatmap_hanoi.png")
    return table


def draw_monthly(points, folder):
    monthly = points.groupby(["month", "region"])["pm25"].mean().unstack()
    figure, axis = new_axes(7.4, 3.7)
    for region in REGIONS:
        axis.plot(range(len(monthly)), monthly[region], color=COLORS[region], lw=2, label=REGIONS[region])
    limit(axis, 55.5, "AQI 151: 55,5", len(monthly) - 0.5)
    limit(axis, 15, "WHO, trung bình 24 giờ: 15", 24, "top")
    ticks = range(0, len(monthly), 3)
    axis.set(xlim=(-0.5, len(monthly) - 0.5), ylim=(0, 70), xticks=ticks, ylabel="PM2.5 trung bình tháng (µg/m³)")
    axis.set_xticklabels([f"{monthly.index[i][5:]}/{monthly.index[i][:4]}" for i in ticks], rotation=35, ha="right", fontsize=8.5)
    axis.legend(frameon=False, fontsize=8.5, ncol=3, loc="lower center", bbox_to_anchor=(0.5, 1))
    save(figure, folder, "pm25_monthly_trend.png")
    return monthly


def draw_weather(joined, folder):
    panels = [(joined, "wind_speed_ms", [-0.01, 1, 2, 3, 4, 6, 50], ["0–1", "1–2", "2–3", "3–4", "4–6", ">6"], "Tốc độ gió (m/s)", "Ba miền"),
              (joined, "precip_mm", [-0.01, 0, 0.5, 2, 5, 500], ["0", "0–0,5", "0,5–2", "2–5", ">5"], "Mưa trong giờ (mm)", "Ba miền"),
              (joined[joined["region"] == "NORTH"], "temp_c", [-20, 15, 20, 25, 30, 60], ["<15", "15–20", "20–25", "25–30", ">30"],
               "Nhiệt độ (°C)", "Miền Bắc")]
    figure, axes = new_axes(9.4, 3, 3, sharey=True)
    found = {}
    for axis, (table, column, edges, names, label, title) in zip(axes, panels):
        groups = table.groupby(pd.cut(table[column], edges, labels=names), observed=False)["pm25"]
        means = groups.mean()
        bars = axis.bar(names, means, color=COLORS["NORTH"], width=0.6)
        axis.bar_label(bars, [f"{v:.0f}" for v in means], fontsize=8, color=INK, padding=2)
        axis.set_xlabel(label)
        axis.set_title(title, fontsize=9.5)
        axis.tick_params(axis="x", labelsize=8)
        found[column] = {name: [round(mean, 1), int(n)] for name, mean, n in zip(names, means, groups.count())}
    axes[0].set_ylabel("PM2.5 trung bình (µg/m³)")
    save(figure, folder, "pm25_weather_corr.png")
    return found


def pair_with_grid(real, stations, points):
    catalog = pd.DataFrame(VIETNAM_CITIES).set_index("station_id")
    near = {}
    for name, s in stations.items():
        km = np.hypot((catalog["lon"] - s["lon"]) * 111.3 * np.cos(np.radians(s["lat"])), (catalog["lat"] - s["lat"]) * 110.6)
        near[name] = km.idxmin(), round(float(km.min()), 1)
    real = real.assign(point=real["station_id"].map(lambda station: near[station][0]))
    grid = points[["station_id", "event_time", "pm25"]].rename(columns={"station_id": "point", "pm25": "cams"})
    return real.merge(grid, on=["point", "event_time"]).dropna(subset=["pm25", "cams"]), near


def compare(pairs, label):
    gap = pairs["cams"] - pairs["pm25"]
    return {"group": label, "stations": int(pairs["station_id"].nunique()), "pairs": len(pairs), "measured": round(pairs["pm25"].mean(), 1),
            "cams": round(pairs["cams"].mean(), 1), "bias": round(gap.mean(), 1), "mae": round(gap.abs().mean(), 1),
            "pearson": round(pairs["pm25"].corr(pairs["cams"]), 2)}


def draw_pairs(pairs, folder):
    figure, (left, right) = new_axes(9.4, 3.6, 2, gridspec_kw={"width_ratios": [1.7, 1]})
    weekly = pairs.set_index("event_time")[["pm25", "cams"]].resample("7D").mean().dropna()
    left.plot(weekly.index, weekly["pm25"], color=COLORS["REAL"], lw=2, label="Trạm đo thật (OpenAQ)")
    left.plot(weekly.index, weekly["cams"], color=COLORS["NORTH"], lw=2, label="Điểm lưới CAMS gần nhất")
    left.xaxis.set_major_locator(mdates.MonthLocator(interval=2))
    left.xaxis.set_major_formatter(mdates.DateFormatter("%m/%Y"))
    left.set(ylim=(0, None), ylabel="PM2.5 trung bình tuần (µg/m³)")
    left.legend(frameon=False, fontsize=8.5, ncol=2, loc="lower center", bbox_to_anchor=(0.5, 1))
    sample = pairs.sample(4000, random_state=42)
    right.scatter(sample["pm25"], sample["cams"], s=5, alpha=0.25, color=COLORS["NORTH"], linewidths=0)
    right.plot([0, 180], [0, 180], ls=(0, (5, 3)), lw=1.2, color=MUTED)
    right.text(168, 176, "1:1", color=MUTED, fontsize=8, ha="right")
    right.set(xlim=(0, 180), ylim=(0, 180), xlabel="Trạm đo thật (µg/m³)", ylabel="CAMS (µg/m³)")
    save(figure, folder, "pm25_openaq_vs_cams.png")
    return len(weekly)


def main(dataset, openaq, out):
    out.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9.5, "text.color": INK, "axes.labelcolor": INK,
                         "axes.spines.top": False, "axes.spines.right": False})
    air = read_tables(dataset, "aq", ["aq-2024.parquet"])
    air = add_local_time(air[air["pm25"].between(0, 1000)])
    weather = read_tables(dataset, "wx", ["wx-2024.parquet", "wx-2026-12.parquet"])
    real, stations = read_openaq(openaq)
    real = add_local_time(real)
    everywhere = air[air["country"] == "VN"]
    vietnam, same = distinct_series(everywhere)
    abroad, _ = distinct_series(air[air["country"] != "VN"])
    hanoi_real = real[real["city"] == "Hanoi"]
    joined = vietnam.merge(weather[["station_id", "event_time", *WEATHER]], on=["station_id", "event_time"])
    hanoi = vietnam[vietnam["city"].isin(["Hanoi", "Bac Ninh"])] if "VN-BN-001" in same else vietnam[vietnam["city"] == "Hanoi"]
    pairs, near = pair_with_grid(real, stations, everywhere)
    by_city = {city: distinct_series(table)[0] for city, table in air.groupby("city")}

    draw_diurnal(vietnam, hanoi_real, out)
    heat = draw_heatmap(hanoi, out)
    monthly = draw_monthly(vietnam, out)
    bins = draw_weather(joined, out)
    weeks = draw_pairs(pairs[pairs["city"] == "Hanoi"], out)

    north = joined[joined["region"] == "NORTH"]
    days = vietnam.groupby(["region", "calendar_month"])["pm25"].mean().unstack("region")
    diurnal = vietnam.groupby(["region", "hour"])["pm25"].mean().unstack("region")
    diurnal["REAL_HANOI"] = hanoi_real.groupby("hour")["pm25"].mean()
    stats = {
        "same_series": same,
        "groups": [*(describe(vietnam[vietnam["region"] == r], name) for r, name in REGIONS.items()), describe(vietnam, "Việt Nam"),
                   describe(abroad, "Sáu thành phố khác"), describe(hanoi_real, "Trạm thật Hà Nội"),
                   describe(real[real["city"] == "Ho Chi Minh City"], "Trạm thật TP.HCM")],
        "cities": [describe(table, city) for city, table in by_city.items()],
        "diurnal": diurnal.round(1).to_dict(),
        "weekday_hanoi": {DAYS[i]: round(v, 1) for i, v in hanoi.groupby("weekday")["pm25"].mean().items()},
        "heatmap_hanoi": {"min": round(heat.min().min(), 1), "max": round(heat.max().max(), 1)},
        "monthly": monthly.round(1).to_dict(), "calendar_month": days.round(1).to_dict(),
        "yearly": vietnam.assign(year=vietnam["month"].str[:4]).groupby(["region", "year"])["pm25"].mean().unstack().round(1).to_dict(),
        "joined_rows": len(joined),
        "pearson": {n: t[["pm25", *WEATHER]].corr()["pm25"].round(2).to_dict() for n, t in (("VN", joined), ("NORTH", north))},
        "spearman": {n: t[["pm25", *WEATHER]].corr("spearman")["pm25"].round(2).to_dict() for n, t in (("VN", joined), ("NORTH", north))},
        "weather_bins": bins, "nearest": near, "weeks": weeks,
        "real_vs_cams": [compare(pairs[pairs["city"] == c], c) for c in ("Hanoi", "Ho Chi Minh City")],
    }
    (out / "stats.json").write_text(json.dumps(stats, indent=1, ensure_ascii=False), encoding="utf-8")
    print("saved", out)


if __name__ == "__main__":
    main(*(Path(p) for p in (sys.argv[1:] or [ROOT / "dataset", ROOT / "data" / "openaq" / "raw", ROOT / "data" / "report_figures"])))

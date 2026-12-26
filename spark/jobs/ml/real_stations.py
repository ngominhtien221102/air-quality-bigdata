"""Chấm model ở trạm đo thật: các trạm OpenAQ ở Việt Nam trong danh mục của nhóm, năm 2024.

    python spark/jobs/ml/real_stations.py                  # hoặc bấm đúp tram_that.bat; lần đầu tải số đo mất vài phút
    python spark/jobs/ml/real_stations.py --no-download    # dùng số đo đã tải trong data/openaq/raw

Ở 20 điểm Open-Meteo, "thực tế" cũng là số của CAMS. Ở đây thực tế là số đo của máy, nên trả lời được câu: đã có CAMS thì
model còn giúp gì. Học trên tháng 1-9, thi trên tháng 10-12, mọi cách đoán đều chấm trên cùng các giờ.

Ba cách không biết CAMS dự báo gì cho giờ đích:
  giữ nguyên      giờ sau bằng giờ này
  cùng giờ        trung bình 7 ngày qua ở đúng giờ đó
  model           cây quyết định của bản cuối, giữ nguyên cấu hình. Biết: số đo của trạm, bản tin thời tiết đã phát hành,
                  và số của CAMS từ 12 giờ trước trở về (CAMS công bố chậm)
Ba cách biết số của CAMS cho giờ đích. Số này lấy từ kho lưu trữ, nên tốt hơn dự báo CAMS có được lúc chạy thật:
  CAMS            nguyên số đó, ở ô lưới chứa trạm
  CAMS đã chỉnh   ... cộng mức mà trạm lệch so với CAMS trong 7 ngày qua
  model + CAMS    model ở trên, thêm số đó làm đầu vào

Cần: pip install -r spark/jobs/ml/requirements.txt. Không cần Docker.
"""
import argparse
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE)]
from forecast_inputs import COLUMNS, ROOT, from_dataset, places, short, wide  # noqa: E402
from ingestion.stations_catalog import OPENAQ_ASEAN_LOCATIONS  # noqa: E402
from pm25_model import HORIZONS, TREES, HourlyData, lag, load_lightgbm, mean_of, rolling, same_hour  # noqa: E402

FILES = ROOT / "data" / "openaq" / "raw"                 # cùng chỗ với ingestion/download_openaq_asean.py
OUT = ROOT / "data" / "ml" / "real_stations" / "SUMMARY.md"
CAMS_DELAY = 12                                          # giờ
MAX_KM = 30                                              # trạm xa điểm Open-Meteo hơn mức này thì bỏ, như bản Spark
WAYS = ("giữ nguyên", "cùng giờ", "model", "CAMS", "CAMS đã chỉnh", "model + CAMS")


def download():
    done = subprocess.run([sys.executable, str(ROOT / "ingestion" / "download_openaq_asean.py"), "--countries", "VN", "--years", "2024",
                           "--months", ",".join(map(str, range(1, 13)))])
    if done.returncode:
        sys.exit("Chưa tải được số đo của OpenAQ. Kiểm tra Internet rồi chạy lại; phần đã tải không phải tải lại.")


def measured(folder):
    """PM2.5 (µg/m³) theo giờ UTC × trạm. Luật như lớp Batch: từ 0 đến 1000, trùng giờ thì lấy trung bình."""
    ours = [i for i, s in OPENAQ_ASEAN_LOCATIONS.items() if s["country"] == "VN"]
    tables = []
    for file in sorted(Path(folder).rglob("*.csv.gz")):
        t = pd.read_csv(file, usecols=["location_id", "datetime", "parameter", "units", "value"])
        tables.append(t[(t["parameter"] == "pm25") & t["location_id"].isin(ours) & (t["units"] != "mg/m³") & t["value"].between(0, 1000)])
    if not sum(map(len, tables)):
        sys.exit(f"Không có số đo PM2.5 nào trong {short(folder)}")
    t = pd.concat(tables)
    hour = pd.to_datetime(t["datetime"], utc=True).dt.tz_localize(None).dt.floor("h").astype("datetime64[ns]")
    return t["value"].groupby([hour.rename("event_time"), "OAQ-" + t["location_id"].astype(str)]).mean().unstack()


def nearest(stations, points):
    """Với mỗi trạm: (điểm Open-Meteo gần nhất, cách bao nhiêu km)."""
    found = {}
    for name, s in stations.iterrows():
        km = np.hypot((points["lon"] - s["lon"]) * 111.3 * np.cos(np.radians(s["lat"])), (points["lat"] - s["lat"]) * 110.6)
        found[name] = km.idxmin(), km.min()
    return found


def prepare(folder):
    """Trả về (số đo ở trạm, số của mọi ô lưới, ô lưới của từng trạm, số CAMS chưa làm trễ), cùng dãy giờ."""
    pm25 = measured(folder)
    grid = wide(from_dataset(since=pd.Timestamp("2024-01-01"), until=pd.Timestamp("2024-12-31")))
    points = places(grid["pm25"].columns)
    stations = pd.DataFrame({s["station_id"]: s for s in OPENAQ_ASEAN_LOCATIONS.values() if s["station_id"] in pm25}).T
    near = {s: point for s, (point, km) in nearest(stations, points).items() if km <= MAX_KM}
    stations, hours = stations.loc[list(near)], pd.date_range("2024-01-01", "2024-12-31 23:00", freq="h")
    late = {c: grid[c].shift(CAMS_DELAY) if c in COLUMNS["aq"] else grid[c] for c in grid}
    here = {c: grid[c][list(near.values())].set_axis(stations.index, axis=1) for c in grid}
    return (HourlyData({**here, "pm25": pm25}, here, here, stations, hours), HourlyData(late, late, late, points, hours),
            [points.index.get_loc(p) for p in near.values()], here["pm25"].reindex(hours).to_numpy(float))


def inputs(h, data, grid, cell):
    """{tên: giờ × trạm}: mọi thông tin của cột "model", đều đã biết ở giờ phát hành."""
    X, groups = grid.matrix(h)
    with np.errstate(all="ignore"):
        _, own = next(data.features(h))                                          # nhóm đầu: bụi tại chính trạm
    gap = lag(data.pm25, CAMS_DELAY) - grid.pm25[:, cell]                        # trạm lệch so với CAMS, tính trên số CAMS đã có
    return {**{f"cell_{name}": X[j][:, cell] for j, name in enumerate(groups)}, **own, "gap": gap, "gap_24h": rolling(gap, 24),
            "gap_7d": rolling(gap, 168), "station": np.tile(np.arange(data.n, dtype=float), (len(data.hours), 1))}


def compare(h, data, grid, cell, cams, test):
    """PM2.5 của giờ đích theo từng cách đoán, thực tế, và những giờ thi mà cách nào cũng có số."""
    lgb = load_lightgbm()
    known, ahead = inputs(h, data, grid, cell), lag(cams, -h)
    fixed = np.maximum(0, ahead + known["gap_7d"])
    extra = {"cams": np.log1p(ahead) - data.log, "cams_fixed": np.log1p(fixed) - data.log, "cams_change": np.log1p(ahead) - np.log1p(cams)}
    actual, y = lag(data.pm25, -h), lag(data.log, -h) - data.log
    learn = ~np.isnan(y) & np.asarray(data.hours + pd.Timedelta(hours=h) < test)[:, None]

    def trees(columns):
        flat = np.stack([np.asarray(a, np.float32) for a in columns.values()]).reshape(len(columns), -1).T
        tree = lgb.train(TREES, lgb.Dataset(flat[learn.ravel()], y[learn]), 200)
        return np.maximum(0, np.expm1(data.log + tree.predict(flat).reshape(y.shape)))

    found = dict(zip(WAYS, (data.pm25, mean_of(same_hour(data.pm25, h)), trees(known), ahead, fixed, trees({**known, **extra}))))
    return found, actual, ~np.isnan(actual + sum(found.values())) & np.asarray(data.hours >= test)[:, None]


def number(x, digits=2):
    return f"{x:.{digits}f}".replace(".", ",")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--no-download", action="store_true", help="không tải, dùng số đo đã có trong --files")
    p.add_argument("--files", type=Path, default=FILES, help="thư mục chứa các file .csv.gz của OpenAQ")
    p.add_argument("--horizons", default=",".join(map(str, HORIZONS)))
    p.add_argument("--test", default="2024-10-01", help="ngày bắt đầu thi (UTC); học trên các giờ trước đó")
    p.add_argument("--out", type=Path, default=OUT)
    args = p.parse_args(argv)
    if not args.no_download:
        download()
    data, grid, cell, cams = prepare(args.files)
    test, lines, stations = pd.Timestamp(args.test), [], {}
    names = [OPENAQ_ASEAN_LOCATIONS[int(s[4:])]["station_name"] for s in data.stations]
    print(f"{data.n} trạm, {int((~np.isnan(data.pm25)).sum())} giờ đo. Học tới {test:%d/%m/%Y}, thi từ đó tới {data.hours[-1]:%d/%m/%Y}.")
    head = "| Dự báo trước | Số giờ thi | " + " | ".join(WAYS) + " |\n" + "|---" * (len(WAYS) + 2) + "|"
    print("\nĐộ lệch trung bình, µg/m³, càng thấp càng tốt:\n\n" + head, flush=True)
    for h in map(int, args.horizons.split(",")):
        found, actual, fair = compare(h, data, grid, cell, cams, test)
        if not fair.any():
            sys.exit("Không có giờ nào để thi: số đo không tới kỳ thi.")
        error = {way: np.abs(a - actual)[fair].mean() for way, a in found.items()}
        lines.append(f"| {h} giờ | {fair.sum()} | " + " | ".join(number(error[way]) for way in WAYS) + " |")
        print(lines[-1], flush=True)
        stations[h] = [(np.abs(found[way] - actual)[:, i][fair[:, i]].mean() if fair[:, i].any() else np.nan) for way in WAYS for i in range(data.n)]
    last = np.reshape(stations[h], (len(WAYS), data.n))
    detail = [f"| {name} | {int(fair[:, i].sum())} | {number(actual[:, i][fair[:, i]].mean(), 1)} | " + " | ".join(map(number, last[:, i])) + " |"
              for i, name in enumerate(names) if fair[:, i].any()]
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text("\n".join([
        "# Điểm ở trạm đo thật", "",
        f"{data.n} trạm OpenAQ ở Việt Nam, năm 2024. Học tới {test:%d/%m/%Y}, thi từ đó tới {data.hours[-1]:%d/%m/%Y}. "
        "Độ lệch trung bình, µg/m³, càng thấp càng tốt. Ba cột cuối biết số của CAMS cho giờ đích, ba cột đầu thì không; "
        "từng cách được giải thích ở đầu file `spark/jobs/ml/real_stations.py`.", "", head, *lines, "",
        f"## Từng trạm, dự báo trước {h} giờ", "", "| Trạm | Số giờ thi | PM2.5 trung bình | " + " | ".join(WAYS) + " |",
        "|---" * (len(WAYS) + 3) + "|", *detail, "",
        "Nguồn: OpenAQ (số đo), Open-Meteo.com và CAMS (ô lưới, thời tiết).", ""]), encoding="utf-8")
    print("\nĐã lưu:", short(args.out))


if __name__ == "__main__":
    main()

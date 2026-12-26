"""Model dự báo PM2.5 bản cuối: thông tin đầu vào, ba cách đoán, tự sửa sai và khoảng dự báo.

Dùng chung cho lúc học (pm25_lightgbm.py), lúc dự báo mỗi giờ (forecast_live.py) và notebook 03.
Giải thích từng phần: docs/model/MODEL.md, mục 14.
"""
import gzip
import math
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd

HORIZONS = (1, 3, 6, 12, 24)             # dự báo trước bao nhiêu giờ
ALERT_PM25, USG_PM25 = 55.5, 35.5        # µg/m³: AQI 151 (phát cảnh báo) và AQI 101
GASES = ["pm10", "no2", "o3", "so2", "co"]
WEATHER = ["temp_c", "humidity_pct", "wind_speed_ms", "wind_dir_deg", "precip_mm"]
CORRECT_DAYS, RANGE_DAYS = 60, 90        # tự sửa sai nhìn lại 60 ngày, khoảng dự báo nhìn lại 90 ngày
MIX_DAYS, MIX_MIN = 30, 300              # trộn với dự báo của CAMS theo kết quả thật 30 ngày qua, khi đã có ít nhất 300 kết quả


def load_lightgbm():
    """LightGBM. Trên Windows nạp scikit-learn trước, vì nó mang theo Visual C++ mới: máy còn bản cũ thì LightGBM dừng với lỗi "access violation"."""
    if sys.platform == "win32":
        import sklearn  # noqa: F401
    import lightgbm
    return lightgbm


def lag(a, hours):
    """Giá trị `hours` giờ trước (số âm: giờ sau)."""
    return pd.DataFrame(a).shift(hours).to_numpy()


def rolling(a, hours, how="mean"):
    """Trung bình (hoặc max, min, std, sum) của những giờ gần nhất."""
    return getattr(pd.DataFrame(a).rolling(hours, min_periods=1), how)().to_numpy()


def mean_of(tables):
    """Trung bình của nhiều bảng cùng cỡ, bỏ qua chỗ trống; chỗ nào trống hết thì vẫn trống."""
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", "Mean of empty slice")
        return np.nanmean(tables, axis=0)


def same_hour(a, h, days=7):
    """Các giá trị cùng giờ trong ngày với giờ đích, ở những ngày gần nhất đã qua."""
    back = 24 * math.ceil(h / 24) - h
    return [lag(a, back + 24 * d) for d in range(days)]


def same_window(a, h, days=7):
    """a đã tăng giảm bao nhiêu trong đúng khung giờ này (từ giờ phát hành tới giờ đích) ở những ngày trước."""
    first = math.ceil(h / 24)
    return [lag(a, 24 * d - h) - lag(a, 24 * d) for d in range(first, first + days)]


def distinct_series(pm25):
    """Các điểm chung một ô lưới CAMS có PM2.5 giống hệt nhau: chỉ giữ một điểm. Trả về {điểm giữ lại: [các điểm trùng]}."""
    kept = {}
    for station in pm25:
        twin = next((k for k in kept if pm25[k].equals(pm25[station])), None)
        kept.setdefault(twin or station, []).extend([station] if twin else [])
    return kept


class HourlyData:
    """Số liệu theo giờ (UTC) ở các điểm, và mọi thông tin đầu vào tính từ đó.

    aq, wx, wxf: {cột: bảng giờ × điểm}.  wxf là thời tiết đã được DỰ BÁO trước 24 giờ (_day1) và 48 giờ (_day2).
    places: bảng lat, lon, mỗi hàng một điểm.  hours: dãy giờ liên tục, gồm cả 24 giờ sắp tới."""

    def __init__(self, aq, wx, wxf, places, hours):
        self.stations, self.hours, self.n = list(places.index), hours, len(places)
        table = lambda columns, name: columns[name].reindex(index=hours, columns=self.stations).to_numpy(float)
        self.pm25 = table(aq, "pm25")
        self.log = np.log1p(self.pm25)
        self.gases = {c: np.log1p(table(aq, c)) for c in GASES}
        self.weather, self.day1, self.day2 = (self._wind_to_uv({c: table(columns, c + suffix) for c in WEATHER})
                                              for columns, suffix in ((wx, ""), (wxf, "_day1"), (wxf, "_day2")))
        lat, lon = places["lat"].to_numpy(float), places["lon"].to_numpy(float)
        self.east = (lon[None] - lon[:, None]) * 111.3 * np.cos(np.radians(lat))[:, None]    # điểm j cách điểm i bao nhiêu km về phía đông
        self.north = (lat[None] - lat[:, None]) * 110.6                                      # ... và về phía bắc

    @staticmethod
    def _wind_to_uv(w):
        angle = np.radians(w.pop("wind_dir_deg"))    # u, v: gió đẩy không khí về phía đông, phía bắc
        return {**w, "u": -w["wind_speed_ms"] * np.sin(angle), "v": -w["wind_speed_ms"] * np.cos(angle)}

    def nearby(self, a, km):
        """Trung bình các ô khác, ô càng gần càng nặng."""
        distance = np.hypot(self.east, self.north)
        w = np.where(distance > 30, np.exp(-distance / km), 0)
        return a @ w.T / w.sum(1)

    def upwind(self, a, u, v, h, speed):
        """Giá trị ở nơi mà khối khí sẽ tới đây sau h giờ đang đứng lúc này."""
        found, a = np.empty_like(a), np.nan_to_num(a)
        for i in range(self.n):
            d2 = (self.east[i] + 3.6 * h * speed * u[:, [i]]) ** 2 + (self.north[i] + 3.6 * h * speed * v[:, [i]]) ** 2
            w = np.exp(-d2 / (2 * 120 ** 2)) + 1e-9
            found[:, i] = (w * a).sum(1) / w.sum(1)
        return found

    def features(self, h):
        """Lần lượt từng nhóm (tên nhóm, {tên: ma trận giờ × điểm}) cho mốc h giờ. Mọi giá trị đều đã biết ở giờ phát hành."""
        L, w, f = self.log, self.weather, self.day1 if h <= 18 else self.day2    # bản tin phát hành trước giờ đích 24 hoặc 48 giờ
        at_target = {c: lag(a, -h) for c, a in f.items()}                        # dự báo thời tiết tại giờ đích
        on_the_way = {c: lag(rolling(a, h), -h) for c, a in f.items()}           # ... và trung bình từ giờ này tới giờ đích
        before, anomaly = same_hour(L, h), L - mean_of([lag(L, 24 * d) for d in range(1, 8)])
        near, region, L24, window = self.nearby(L, 150), self.nearby(L, 500), L - lag(L, 24), same_window(L, h)
        local = self.hours + pd.Timedelta(hours=h + 7)                           # giờ Việt Nam của giờ đích
        spread = lambda x: np.repeat(np.asarray(x, float)[:, None], self.n, 1)
        yield "Bụi tại chính điểm đó", {
            "pm25": L, **{f"lag_{k}h": lag(L, k) - L for k in (1, 2, 3, 6, 9, 12, 18, 24, 48, 168)},
            **{f"mean_{n}h": np.log1p(rolling(self.pm25, n)) - L for n in (6, 24, 72, 168)}, "std_24h": np.log1p(rolling(self.pm25, 24, "std")),
            "max_24h": np.log1p(rolling(self.pm25, 24, "max")) - L, "min_24h": np.log1p(rolling(self.pm25, 24, "min")) - L,
            "usual_at_target": mean_of(before) - L, **{f"target_hour_{d + 1}d_ago": before[d] - L for d in range(3)},
            "anomaly": anomaly, "anomaly_6h": rolling(anomaly, 6), "anomaly_24h": rolling(anomaly, 24),
            "window_1d_ago": window[0], "window_2d_ago": window[1], "window_3d": mean_of(window[:3]), "window_7d": mean_of(window)}
        yield "Bụi ở các ô lân cận", {
            "near": near - L, "near_3h": near - lag(near, 3), "near_24h": near - lag(near, 24),
            "region": region - L, "region_24h": region - lag(region, 24),
            **{f"{name}_{n}": self.upwind(a, on_the_way["u"], on_the_way["v"], h, n) - minus
               for n in (1, 2) for name, a, minus in (("upwind", L, L), ("upwind_24h", L24, 0))}}
        yield "Dự báo thời tiết cho giờ đích", {
            **{f"fc_{c}": at_target[c] for c in at_target if c != "precip_mm"}, "fc_rain": np.log1p(on_the_way["precip_mm"] * h),
            **{f"fc_mean_{c}": on_the_way[c] for c in ("humidity_pct", "wind_speed_ms", "u", "v")},
            **{f"fc_change_{c}": at_target[c] - same_hour(w[c], h, 1)[0] for c in at_target if c != "precip_mm"},
            **{f"fc_mean_change_{c}": on_the_way[c] - rolling(w[c], 24) for c in ("temp_c", "humidity_pct", "wind_speed_ms")}}
        if h > 18:                       # mốc 24 giờ: 18 giờ đầu đã có bản tin mới hơn một ngày, và bản tin đó sửa bản cũ bao nhiêu
            newer = self.day1
            first18 = {c: (lag(rolling(newer[c], 18), -18), lag(rolling(f[c], 18), -18)) for c in f}
            yield "Dự báo thời tiết cho giờ đích", {
                **{f"newer_mean_{c}": a for c, (a, b) in first18.items()}, **{f"newer_change_{c}": a - b for c, (a, b) in first18.items()},
                **{f"fc_miss_{c}": rolling(w[c] - newer[c], 6) for c in ("temp_c", "humidity_pct", "wind_speed_ms")}}
        yield "Thời tiết hiện tại", {
            **{c: w[c] for c in w if c != "precip_mm"}, "temp_24h": w["temp_c"] - lag(w["temp_c"], 24), "humidity_24h": rolling(w["humidity_pct"], 24),
            "wind_24h": rolling(w["wind_speed_ms"], 24), **{f"rain_{n}h": np.log1p(rolling(w["precip_mm"], n, "sum")) for n in (6, 24)}}
        yield "Các chất khác", {
            "pm25_to_pm10": L - self.gases["pm10"], **{name: a for c, x in self.gases.items() for name, a in (
                (c, x), (c + "_1h", x - lag(x, 1)), (c + "_3h", x - lag(x, 3)), (c + "_24h", x - lag(x, 24)), (c + "_week", x - rolling(x, 168)),
                (c + "_usual", mean_of(same_hour(x, h)) - x), (c + "_window", mean_of(same_window(x, h))))}}
        yield "Điểm nào, giờ nào", {
            "station": np.tile(np.arange(self.n, dtype=float), (len(self.hours), 1)), "hour": spread(local.hour), "weekday": spread(local.day_of_week)}

    def matrix(self, h):
        """Xếp mọi thông tin vào một khối thông tin × giờ × điểm (float32 cho nhẹ RAM), kèm {tên: nhóm}."""
        X, groups = np.empty((150, len(self.hours), self.n), np.float32), {}
        for group, columns in self.features(h):
            for name, a in columns.items():
                X[len(groups)] = a
                groups[name] = group
        return X[:len(groups)], groups


# --- cách 1: đường thẳng ---
def fit_ridge(M, y, rows, penalty):
    """Hồi quy tuyến tính (ridge) trên các hàng `rows`. Trả về (hệ số, dự báo cho mọi hàng)."""
    ok = rows & ~np.isnan(y)
    M = np.nan_to_num(M).astype(float)
    center = M[ok].mean(0)
    M -= center
    width = M[ok].std(0) + 1e-6
    M /= width
    A, middle = np.clip(M, -5, 5, out=M)[ok], y[ok].mean()
    weights = np.linalg.solve(A.T @ A + penalty * np.eye(A.shape[1]), A.T @ (y[ok] - middle))
    return (center, width, weights, middle), middle + M @ weights


def apply_ridge(M, fitted):
    center, width, weights, middle = fitted
    return middle + np.clip((np.nan_to_num(M).astype(float) - center) / width, -5, 5) @ weights


class StackedRidge:
    """Ba lớp chồng lên nhau, lớp sau sửa phần lớp trước còn sai: theo điểm, theo giờ trong ngày, theo từng điểm ở từng giờ."""
    SHARED = ("pm25", "lag_3h", "lag_24h", "mean_24h", "fc_u", "fc_v", "fc_humidity_pct", "fc_change_temp_c",
              "fc_mean_wind_speed_ms", "fc_mean_u", "fc_mean_v", "fc_rain")          # tình hình ở cả 15 ô

    def __init__(self, names, fitted=None):
        self.names, self.fitted = names, fitted or {}
        self.own = [j for j, name in enumerate(names) if name not in ("station", "hour", "weekday")]
        self.shared = [names.index(name) for name in self.SHARED]

    def _steps(self, X, hours):
        """Lần lượt từng phép hồi quy: (khóa, các hàng, điểm hoặc None nếu gộp mọi điểm, ma trận, mức phạt)."""
        angle = 2 * np.pi / 24 * X[self.names.index("hour"), :, 0].astype(float)[:, None] * [1, 2, 3]
        shared = X[self.shared].transpose(1, 0, 2).reshape(len(hours), -1)
        for i in range(X.shape[2]):
            yield (1, i), slice(None), i, np.c_[X[self.own, :, i].T, np.sin(angle), np.cos(angle), shared], 3000
        for g in range(24):
            k = np.flatnonzero(hours.hour == g)
            if not len(k):
                continue
            Xg = X[np.ix_(self.own, k)]
            yield (2, g), k, None, Xg.reshape(len(self.own), -1).T, 100
            for i in range(X.shape[2]):
                yield (3, g, i), k, i, Xg[:, :, i].T, 3000

    def fit(self, X, hours, y, rows):
        found = np.zeros_like(y)
        for key, k, i, M, penalty in self._steps(X, hours):
            if i is None:
                self.fitted[key], step = fit_ridge(M, (y - found)[k].ravel(), np.repeat(rows[k], y.shape[1]), penalty)
                found[k] += step.reshape(-1, y.shape[1])
            else:
                self.fitted[key], step = fit_ridge(M, (y - found)[k, i], rows[k], penalty)
                found[k, i] += step
        return found

    def predict(self, X, hours):
        found = np.zeros(X.shape[1:])
        for key, k, i, M, _ in self._steps(X, hours):
            step = apply_ridge(M, self.fitted[key])
            if i is None:
                found[k] += step.reshape(-1, X.shape[2])
            else:
                found[k, i] += step
        return found


# --- cách 2 và 3: cây quyết định (LightGBM); rồi lấy trung bình cả ba ---
TREES = dict(objective="l1", learning_rate=0.1, num_leaves=63, min_data_in_leaf=100, feature_fraction=0.35,
             bagging_fraction=0.8, bagging_freq=1, lambda_l2=5, seed=1, deterministic=True, force_row_wise=True, verbosity=-1)


class HorizonModel:
    """Model của một mốc. Mọi dự báo là mức thay đổi của log(1 + PM2.5) từ giờ phát hành tới giờ đích."""

    def __init__(self, h, names, ridge=None, trees=()):
        self.h, self.names, self.ridge, self.trees = h, names, ridge or StackedRidge(names), list(trees)
        self.importance = {}

    def fit(self, data, X, before, rounds=200):
        """Chỉ học các giờ đã có đáp án trước ngày `before`. Trả về dự báo cho mọi giờ."""
        lgb = load_lightgbm()
        hours, h = data.hours, self.h
        y = lag(data.log, -h) - data.log
        rows = np.asarray((hours >= hours[168]) & (hours + pd.Timedelta(hours=h) < before))
        known = np.repeat(rows, data.n) & ~np.isnan(y).ravel()
        flat, importance = X.reshape(len(self.names), -1).T, np.zeros(len(self.names))    # mỗi hàng một giờ ở một điểm, mỗi cột một thông tin
        line = self.ridge.fit(X, hours, y, rows)                                 # cách 1: đường thẳng
        found, self.trees = [line], []
        for base in (np.zeros_like(y), line):                                    # cách 2: cây học thẳng đáp án; cách 3: cây sửa chỗ đường thẳng sai
            tree = lgb.train(TREES, lgb.Dataset(flat[known], (y - base).ravel()[known], feature_name=self.names), rounds)
            self.trees.append(tree)
            found.append(base + tree.predict(flat).reshape(y.shape))
            gain = tree.feature_importance("gain")
            importance += gain / gain.sum() / 2
        self.importance = dict(zip(self.names, importance))
        return np.mean(found, axis=0)

    def predict(self, X, hours):
        line, flat = self.ridge.predict(X, hours), X.reshape(len(self.names), -1).T
        direct, rest = (tree.predict(flat).reshape(line.shape) for tree in self.trees)
        return np.mean([line, direct, line + rest], axis=0)

    def save(self, folder):
        """h{h}.npz: hệ số của đường thẳng (float32); h{h}_trees{1,2}.txt.gz: cây của LightGBM ở dạng chữ."""
        folder = Path(folder)
        folder.mkdir(parents=True, exist_ok=True)
        parts = {}
        for layer in (1, 2, 3):
            keys = sorted(k for k in self.ridge.fitted if k[0] == layer)
            parts[f"keys{layer}"] = np.array(keys, np.int16)
            for j, name in enumerate(("center", "width", "weights")):
                parts[f"{name}{layer}"] = np.stack([self.ridge.fitted[k][j] for k in keys]).astype(np.float32)
            parts[f"middle{layer}"] = np.array([self.ridge.fitted[k][3] for k in keys])
        np.savez_compressed(folder / f"h{self.h}.npz", names=np.array(self.names), **parts)
        for j, tree in enumerate(self.trees, 1):
            (folder / f"h{self.h}_trees{j}.txt.gz").write_bytes(gzip.compress(tree.model_to_string().encode(), 9, mtime=0))

    @classmethod
    def load(cls, folder, h):
        lgb = load_lightgbm()
        folder, fitted = Path(folder), {}
        with np.load(folder / f"h{h}.npz") as z:
            names = [str(name) for name in z["names"]]
            for layer in (1, 2, 3):
                tables = [z[f"{name}{layer}"].astype(float) for name in ("center", "width", "weights")]
                for j, key in enumerate(z[f"keys{layer}"].tolist()):
                    fitted[tuple(key)] = (*(t[j] for t in tables), float(z[f"middle{layer}"][j]))
        trees = [lgb.Booster(model_str=gzip.decompress((folder / f"h{h}_trees{j}.txt.gz").read_bytes()).decode()) for j in (1, 2)]
        return cls(h, names, StackedRidge(names, fitted), trees)


# --- tự sửa sai, khoảng dự báo và xác suất: chỉ dùng các dự báo đã biết đúng sai ---
def self_correct(pred, errors, h, days=CORRECT_DAYS):
    """Cộng vào pred mức mà model hay lệch trong những ngày qua ở đúng giờ này: phần chung của mọi điểm, rồi phần riêng của từng điểm.

    errors: đáp án trừ dự báo (giờ phát hành × điểm), NaN khi không dùng."""
    first, total, count = math.ceil(h / 24), np.zeros_like(pred), np.zeros_like(pred)
    for d in range(first, first + days):
        e = lag(errors, 24 * d)
        total += np.nan_to_num(e)
        count += ~np.isnan(e)
    shared = total.sum(1, keepdims=True) / (count.sum(1, keepdims=True) + 5 * pred.shape[1])
    return pred + shared + (total - count * shared) / (count + 40)


def best_cams_share(own, cams, actual):
    """Nên để dự báo của CAMS chiếm bao nhiêu phần (0; 0,1; …; 1) thì trung bình sai ít nhất, theo các kết quả thật đã có. Chưa đủ thì 0."""
    ok = ~np.isnan(own + cams + actual)
    if ok.sum() < MIX_MIN:
        return 0.0
    errors = [np.abs((1 - w) * own + w * cams - actual)[ok].mean() for w in np.arange(11) / 10]
    return int(np.argmin(errors)) / 10


def error_quantiles(errors, h, days=RANGE_DAYS, rows=None):
    """Với mỗi giờ: 99 mức sai số từ thấp tới cao (phân vị 1% đến 99%) ở đúng giờ này trong những ngày vừa qua, gộp mọi điểm."""
    found, first = np.full((len(errors), 99), np.nan), 24 * math.ceil(h / 24)
    for i in range(first, len(errors)) if rows is None else rows:
        e = errors[i - first::-24][:days]                                        # lùi từng ngày một, giữ nguyên giờ
        e = e[~np.isnan(e)]
        if len(e) >= 200:
            found[i] = np.quantile(e, np.arange(1, 100) / 100)
    return found


def error_scale(pred, pm25):
    """Dự báo càng cao, bụi càng dao động thì càng khó đoán."""
    return pred + rolling(pm25, 24, "std") + 5


def bound(pred, scale, quantiles, k):
    """Cận của khoảng dự báo ở phân vị k%."""
    return np.maximum(0, pred + scale * quantiles[:, [k - 1]])


def chance_above(pred, scale, quantiles, level):
    """P(PM2.5 ≥ level), từ 1% đến 99%; NaN khi chưa đủ sai số."""
    p = np.clip((quantiles[:, :, None] >= ((level - pred) / scale)[:, None]).mean(1), .01, .99)
    return np.where(np.isnan(quantiles[:, [0]]) | np.isnan(pred), np.nan, p)

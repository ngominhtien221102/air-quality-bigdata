"""Pure-Python alert rules for the Speed Layer (docs/SCHEMA_CONTRACT.md §3.3, §6, §7).

No Spark import here: the module runs on the Spark driver (Python 3.8 in apache/spark:3.5.3)
and is unit-tested on the host (tests/speed/test_rules.py).
"""
import datetime as dt
import math
from typing import Dict, List, Optional, Tuple

THRESHOLD_AQI = 151
THRESHOLD_PM25 = 55.5
ZSCORE_LIMIT = 3.0
MIN_BASELINE_SAMPLES = 30
MIN_BASELINE_STD = 1.0
STUCK_MIN_SAMPLES = 5
STUCK_MIN_HOURS = 8
PM25_MIN, PM25_MAX = 0.0, 1000.0

SEVERITY_RANK = {"MEDIUM": 1, "HIGH": 2, "CRITICAL": 3}

# US EPA PM2.5 breakpoints, identical to ingestion/normalizer.py
_PM25_BREAKPOINTS = [
    (0.0, 9.0, 0, 50),
    (9.1, 35.4, 51, 100),
    (35.5, 55.4, 101, 150),
    (55.5, 125.4, 151, 200),
    (125.5, 225.4, 201, 300),
    (225.5, 325.4, 301, 500),
]


def aqi_from_pm25(pm25: Optional[float]) -> Optional[int]:
    if pm25 is None or (isinstance(pm25, float) and math.isnan(pm25)) or pm25 < PM25_MIN or pm25 > PM25_MAX:
        return None
    c = math.floor(float(pm25) * 10 + 1e-6) / 10
    if c > 325.4:
        return 500
    for c_lo, c_hi, i_lo, i_hi in _PM25_BREAKPOINTS:
        if c_lo <= c <= c_hi:
            return int(round((i_hi - i_lo) / (c_hi - c_lo) * (c - c_lo) + i_lo))
    return 500


def aqi_level(aqi: Optional[int]) -> Optional[str]:
    if aqi is None:
        return None
    if aqi <= 50:
        return "GOOD"
    if aqi <= 100:
        return "MODERATE"
    if aqi <= 150:
        return "USG"
    if aqi <= 200:
        return "UNHEALTHY"
    if aqi <= 300:
        return "VERY_UNHEALTHY"
    return "HAZARDOUS"


def severity_from_aqi(aqi: Optional[int]) -> str:
    """151-200 MEDIUM, 201-300 HIGH, >300 CRITICAL (contract example: AQI 273 -> HIGH)."""
    if aqi is not None and aqi > 300:
        return "CRITICAL"
    if aqi is not None and aqi > 200:
        return "HIGH"
    return "MEDIUM"


def max_severity(*levels: str) -> str:
    return max(levels, key=lambda s: SEVERITY_RANK.get(s, 0))


def iso_z(ts: dt.datetime) -> str:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=dt.timezone.utc)
    return ts.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def compact_z(ts: dt.datetime) -> str:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=dt.timezone.utc)
    return ts.astimezone(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _suffix(is_simulated: bool, sim_suffix: str) -> str:
    return sim_suffix if is_simulated else ""


def window_doc_id(station_id: str, window_start: dt.datetime, is_simulated: bool, sim_suffix: str = "_SIM") -> str:
    """aqi_rt_5m `_id` = {station_id}_{window_start} (+ suffix for simulated windows)."""
    return f"{station_id}_{iso_z(window_start)}{_suffix(is_simulated, sim_suffix)}"


def build_alert_id(station_id: str, window_end: dt.datetime, alert_type: str, is_simulated: bool,
                   sim_suffix: str = "_SIM") -> str:
    """alert_id = {station_id}_{yyyyMMddTHHmmssZ of window_end}_{TYPE} (contract example uses window_end)."""
    return f"{station_id}_{compact_z(window_end)}_{alert_type}{_suffix(is_simulated, sim_suffix)}"


def baseline_usable(baseline: Optional[dict]) -> bool:
    if not baseline:
        return False
    n = baseline.get("sample_count") or 0
    std = baseline.get("std_pm25")
    return n >= MIN_BASELINE_SAMPLES and std is not None and std >= MIN_BASELINE_STD


def zscore(value: Optional[float], baseline: Optional[dict]) -> Optional[float]:
    if value is None or not baseline_usable(baseline):
        return None
    return (value - baseline["mean_pm25"]) / baseline["std_pm25"]


def window_aqi(pm25_avg: Optional[float], reported_aqi_avg: Optional[float]) -> Optional[int]:
    """Recompute AQI from the 5-minute mean PM2.5; fall back to the mean reported AQI (WAQI has pm25=null)."""
    aqi = aqi_from_pm25(pm25_avg)
    if aqi is None and reported_aqi_avg is not None:
        aqi = int(round(reported_aqi_avg))
    return aqi


def _base_alert(w: dict, alert_type: str, now: dt.datetime, sim_suffix: str) -> dict:
    return {
        "alert_id": build_alert_id(w["station_id"], w["window_end"], alert_type, w["is_simulated"], sim_suffix),
        "station_id": w["station_id"],
        "country": w.get("country"),
        "city": w.get("city"),
        "location": {"lat": w.get("lat"), "lon": w.get("lon")},
        "window_start": iso_z(w["window_start"]),
        "window_end": iso_z(w["window_end"]),
        "detected_at": iso_z(now),
        "alert_type": alert_type,
        "severity": "MEDIUM",
        "metric": "pm25",
        "observed_value": None,
        "baseline_mean": None,
        "baseline_std": None,
        "z_score": None,
        "aqi": None,
        "is_simulated": bool(w["is_simulated"]),
        "message": "",
    }


LEVEL_VI = {"GOOD": "TỐT", "MODERATE": "TRUNG BÌNH", "USG": "KÉM", "UNHEALTHY": "XẤU",
            "VERY_UNHEALTHY": "RẤT XẤU", "HAZARDOUS": "NGUY HẠI"}


def _where(w: dict) -> str:
    """'[VN-HN-001 · Hanoi]' prefix of every alert message."""
    city = w.get("city")
    return f"[{w['station_id']}" + (f" · {city}" if city else "") + "]"


def _window_label(w: dict) -> str:
    """'08:00–08:05 UTC'."""
    return f"{w['window_start']:%H:%M}–{w['window_end']:%H:%M} UTC"


def _r(x: Optional[float], nd: int = 2) -> Optional[float]:
    return None if x is None else round(float(x), nd)


def evaluate_window(w: dict, baseline: Optional[dict], now: dt.datetime, sim_suffix: str = "_SIM") -> List[dict]:
    """Alerts for one clean 5-minute station window.

    `w` keys: station_id, country, city, lat, lon, window_start, window_end, is_simulated,
              pm25 (mean), pm25_min, pm25_max, n_pm25, aqi (window AQI).
    """
    alerts = []
    pm25 = w.get("pm25")
    aqi = w.get("aqi")
    b_mean = baseline.get("mean_pm25") if baseline_usable(baseline) else None
    b_std = baseline.get("std_pm25") if baseline_usable(baseline) else None
    z = zscore(pm25, baseline)

    # Rule 1 - THRESHOLD_EXCEEDED: fixed health limit, the same for every station.
    # Fires when the air is bad in absolute terms (AQI >= 151 or mean PM2.5 >= 55.5 ug/m3).
    # severity comes from the AQI band: > 300 CRITICAL, > 200 HIGH, else MEDIUM.
    # metric/observed_value fall back to aqi when the source sent no pm25 (e.g. WAQI).
    if (aqi is not None and aqi >= THRESHOLD_AQI) or (pm25 is not None and pm25 >= THRESHOLD_PM25):
        a = _base_alert(w, "THRESHOLD_EXCEEDED", now, sim_suffix)
        a.update({
            "severity": severity_from_aqi(aqi),
            "metric": "pm25" if pm25 is not None else "aqi",
            "observed_value": _r(pm25) if pm25 is not None else aqi,
            "baseline_mean": _r(b_mean), "baseline_std": _r(b_std), "z_score": _r(z), "aqi": aqi,
            "message": f"{_where(w)} Chất lượng không khí {LEVEL_VI.get(aqi_level(aqi), aqi_level(aqi))} "
                       f"(AQI {aqi}) trong khoảng thời gian {_window_label(w)}"
                       + (f". PM2.5 trung bình 5 phút: {pm25:.1f} µg/m³ (ngưỡng cảnh báo {THRESHOLD_PM25} µg/m³)."
                          if pm25 is not None else "."),
        })
        alerts.append(a)

    # Rule 2 - ZSCORE_SPIKE: compared with this station's own normal level at this UTC hour (Batch baseline).
    # z = (pm25 - baseline mean) / baseline std; fires when z > 3 (very unusual for this station/hour).
    # Catches spikes below the fixed limit (a clean station jumping 10 -> 45). z is None when the
    # baseline is missing or unreliable (< 30 samples or std < 1), so the rule is skipped then.
    # severity = the higher of: by z (>= 6 HIGH, else MEDIUM) and by AQI band, so it is never lower than rule 1.
    if z is not None and z > ZSCORE_LIMIT:
        a = _base_alert(w, "ZSCORE_SPIKE", now, sim_suffix)
        a.update({
            "severity": max_severity("HIGH" if z >= 6.0 else "MEDIUM", severity_from_aqi(aqi)),
            "observed_value": _r(pm25), "baseline_mean": _r(b_mean), "baseline_std": _r(b_std),
            "z_score": _r(z), "aqi": aqi,
            "message": f"{_where(w)} PM2.5 tăng đột biến trong khoảng thời gian {_window_label(w)}: {pm25:.1f} µg/m³, "
                       f"cao hơn mức bình thường {b_mean:.1f} ± {b_std:.1f} µg/m³ của khung giờ này (z = {z:.2f}).",
        })
        alerts.append(a)

    # Flat-lined sensor: identical readings across >= STUCK_MIN_SAMPLES records in one window.
    # A constant value already in the alert range is reported by THRESHOLD/ZSCORE instead (team to confirm).
    n = w.get("n_pm25") or 0
    if (n >= STUCK_MIN_SAMPLES and pm25 is not None and w.get("pm25_min") == w.get("pm25_max")
            and pm25 < THRESHOLD_PM25):
        a = _base_alert(w, "SENSOR_FAULT", now, sim_suffix)
        a.update({
            "observed_value": _r(pm25), "baseline_mean": _r(b_mean), "baseline_std": _r(b_std),
            "z_score": _r(z), "aqi": aqi,
            "message": f"{_where(w)} Nghi ngờ cảm biến kẹt số trong khoảng thời gian {_window_label(w)}: {n} bản tin liên tiếp "
                       f"cùng giá trị PM2.5 = {pm25:.1f} µg/m³ (độ lệch chuẩn = 0).",
        })
        alerts.append(a)
    return alerts


def _constant_pm25(reading: Optional[dict]) -> Optional[float]:
    if not reading or reading.get("pm25") is None or reading.get("pm25_min") != reading.get("pm25_max"):
        return None
    return _r(reading["pm25"])


def previous_hour_ids(w: dict) -> List[str]:
    value = _constant_pm25(w)
    if w["is_simulated"] or value is None or value >= THRESHOLD_PM25:
        return []
    return [window_doc_id(w["station_id"], w["window_start"] - dt.timedelta(hours=n), False)
            for n in range(1, STUCK_MIN_HOURS)]


def stuck_hours_alert(w: dict, history: Dict[str, dict], now: dt.datetime) -> Optional[dict]:
    ids = previous_hour_ids(w)
    value = _constant_pm25(w)
    if not ids or any(_constant_pm25(history.get(i)) != value for i in ids):
        return None
    a = _base_alert(w, "SENSOR_FAULT", now, "")
    a.update({
        "observed_value": value, "aqi": w.get("aqi"),
        "message": f"{_where(w)} Nghi ngờ cảm biến kẹt số: PM2.5 = {value:.1f} µg/m³ không đổi trong "
                   f"{STUCK_MIN_HOURS} giờ liên tiếp, đến {_window_label(w)}.",
    })
    return a


def fault_alert(f: dict, now: dt.datetime, sim_suffix: str = "_SIM") -> dict:
    """SENSOR_FAULT for out-of-range readings (pm25 < 0 or > 1000) aggregated per station window.

    `f` keys: station_id, country, city, lat, lon, window_start, window_end, is_simulated,
              n_bad, bad_min, bad_max.
    """
    observed = f["bad_min"] if f["bad_min"] is not None and f["bad_min"] < PM25_MIN else f["bad_max"]
    a = _base_alert(f, "SENSOR_FAULT", now, sim_suffix)
    a.update({
        "observed_value": _r(observed),
        "message": f"{_where(f)} Cảm biến đo sai trong khoảng thời gian {_window_label(f)}: {f['n_bad']} bản tin PM2.5 "
                   f"ngoài khoảng hợp lệ 0–1000 µg/m³ (giá trị {observed:.1f} µg/m³).",
    })
    return a


def merge_with_existing(alerts: List[dict], existing: Dict[str, dict]) -> Tuple[List[dict], List[dict]]:
    """Keep the first detected_at of an alert seen earlier; return (all_to_upsert, to_publish_on_kafka).

    Update-mode streaming re-emits a window each time it changes; Kafka receives an alert only when it
    is new or its severity escalated, while ES/PostgreSQL are always upserted by alert_id.
    """
    upserts, publish = [], []
    for a in alerts:
        old = existing.get(a["alert_id"])
        if old:
            if old.get("detected_at"):
                a["detected_at"] = old["detected_at"]
            if SEVERITY_RANK.get(a["severity"], 0) > SEVERITY_RANK.get(old.get("severity"), 0):
                publish.append(a)
        else:
            publish.append(a)
        upserts.append(a)
    return upserts, publish


def dedupe_alerts(alerts: List[dict]) -> List[dict]:
    """One alert per alert_id in a micro-batch: keep the most severe (stuck + out-of-range share an id)."""
    best: Dict[str, dict] = {}
    for a in alerts:
        cur = best.get(a["alert_id"])
        if cur is None or SEVERITY_RANK.get(a["severity"], 0) > SEVERITY_RANK.get(cur["severity"], 0):
            best[a["alert_id"]] = a
    return list(best.values())


def to_pg_row(a: dict) -> tuple:
    """Flatten location -> lat/lon for PostgreSQL `alerts` (contract §5)."""
    loc = a.get("location") or {}
    return (
        a["alert_id"], a["station_id"], a.get("country") or "VN", a.get("city"),
        loc.get("lat"), loc.get("lon"), a["window_start"], a["window_end"], a["detected_at"],
        a["alert_type"], a["severity"], a.get("metric") or "pm25", a.get("observed_value"),
        a.get("baseline_mean"), a.get("baseline_std"), a.get("z_score"), a.get("aqi"),
        bool(a.get("is_simulated")), a.get("message"),
    )

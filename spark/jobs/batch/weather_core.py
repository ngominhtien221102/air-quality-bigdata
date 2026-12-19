"""Pure transformations for the historical Open-Meteo JSONL adapter."""
import json
import math
import re
from datetime import datetime, timezone

from ingestion.stations_catalog import VIETNAM_CITIES, ASEAN_BENCHMARK_CITIES

CATALOG = {s["station_id"]: s for s in VIETNAM_CITIES + ASEAN_BENCHMARK_CITIES}
FIELDS = ("temp_c", "humidity_pct", "wind_speed_ms", "wind_dir_deg", "precip_mm")
METADATA = ("country", "city", "lat", "lon")
ALLOWED = set(FIELDS + METADATA + ("station_id", "event_time", "source"))


def utc_hour(value):
    if not isinstance(value, str) or not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.0{1,6})?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)", value):
        raise ValueError("invalid_time")
    try:
        stamp = datetime.fromisoformat(re.sub(r"\.0+", "", value).replace("Z", "+00:00"))
        stamp = stamp.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        raise ValueError("invalid_time") from None
    if stamp.minute or stamp.second:
        raise ValueError("not_hourly")
    return stamp


def measurement(name, value):
    if value is None:
        return None
    if type(value) not in (int, float):
        raise ValueError("invalid_type")
    try:
        x = float(value)
    except OverflowError:
        raise ValueError("nonfinite") from None
    if not math.isfinite(x):
        raise ValueError("nonfinite")
    if ((name == "temp_c" and x < -273.15)
            or (name == "humidity_pct" and not 0 <= x <= 100)
            or (name == "wind_dir_deg" and not 0 <= x <= 360)
            or (name in ("precip_mm", "wind_speed_ms") and x < 0)):
        raise ValueError("invalid_range")
    return x


def unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate_json_field")
    return obj


def parse(raw, country, period):
    """Return key, nullable measurements and issues, or None outside this partition."""
    try:
        data = json.loads(raw, object_pairs_hook=unique_object)
    except (json.JSONDecodeError, RecursionError):
        raise ValueError("invalid_json") from None
    if not isinstance(data, dict):
        raise ValueError("invalid_record")
    if data.get("source") != "open_meteo":
        raise ValueError("invalid_source")
    sid = data.get("station_id")
    if not isinstance(sid, str) or sid not in CATALOG:
        raise ValueError("unknown_station")
    station = CATALOG[sid]
    stamp = utc_hour(data.get("event_time"))
    if station["country"] != country or stamp.strftime("%Y-%m") != period:
        return None
    for field in METADATA:
        if data.get(field) != station[field]:
            raise ValueError("metadata_mismatch:" + field)
    issues = ["unsupported:" + name for name in sorted(data.keys() - ALLOWED)]
    values = []
    for field in FIELDS:
        try:
            values.append(measurement(field, data.get(field)))
        except ValueError as error:
            issues.append(str(error) + ":" + field)
            values.append(None)
    if all(v is None for v in values):
        raise ValueError(",".join(issues + ["no_measurements"]))
    return (sid, stamp), tuple(values), issues


def resolve(observations):
    """Merge only compatible measurements. Count repeated normalized vectors separately."""
    distinct = set(observations)
    duplicates = len(observations) - len(distinct)
    merged, conflicts = [], []
    for i, name in enumerate(FIELDS):
        valid = {values[i] for values in distinct if values[i] is not None}
        if len(valid) > 1:
            conflicts.append(name)
        merged.append(next(iter(valid)) if len(valid) == 1 else None)
    return (None if conflicts else tuple(merged)), duplicates, conflicts


def classify(raw, country, period):
    try:
        result = parse(raw, country, period)
    except ValueError as error:
        return ("full", None, None, raw, str(error))
    if result is None:
        return ("outside", None, None, None, None)
    key, values, issues = result
    return ("partial" if issues else "ok", key, values, raw, ",".join(issues))


def consolidate(group):
    (sid, stamp), items = group
    rows = list(items)
    merged, duplicates, conflicts = resolve([r[2] for r in rows])
    if conflicts:
        return None, duplicates, [(r[3], "conflict:" + "+".join(conflicts)) for r in rows], 0
    station = CATALOG[sid]
    record = (sid, stamp, station["city"], station["lat"], station["lon"], "open_meteo", *merged)
    return record, duplicates, [], len(rows) - duplicates - 1

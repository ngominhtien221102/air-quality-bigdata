"""Shared validation of a complete, independently approved station/hour inventory."""
import csv
import hashlib
import io
import json
import math
import re
from datetime import date, datetime
from pathlib import Path

COLUMNS = "station_id hour_of_day mean_pm25 std_pm25 p95_pm25 sample_count updated_at".split()


def expected(scope):
    if set(scope) != {"start", "end", "counts"}:
        raise ValueError("independent scope approval required")
    start, end = date.fromisoformat(scope["start"]), date.fromisoformat(scope["end"])
    if start >= end or not scope["counts"]:
        raise ValueError("empty scope")
    keys = {}
    for station, hours in scope["counts"].items():
        if not re.fullmatch("[A-Za-z0-9_-]{1,64}", station) or len(hours) != 24:
            raise ValueError("invalid station coverage")
        for hour, count in enumerate(hours):
            if type(count) is not int or count < 0:
                raise ValueError("invalid count")
            if count:
                keys[station, hour] = count
        if not any(hours):
            raise ValueError("station has no history")
    return keys


def utc_stamp(value):
    # Spark emits 0-6 fractional digits. Python 3.10 fromisoformat accepts only 3 or 6.
    text = str(value)
    if not re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d{1,6})?", text):
        raise ValueError("invalid UTC timestamp")
    fmt = "%Y-%m-%d %H:%M:%S"
    return datetime.strptime(text, fmt + (".%f" if "." in text else "")).strftime(fmt + ".%f")


def validate(scope, rows):
    pending = expected(scope)
    timestamps = set()
    for station, hour, mean, std, p95, count, updated in rows:
        if pending.pop((station, int(hour)), None) != int(count):
            raise ValueError("unexpected key or sample count")
        if not (0 <= float(mean) <= 1000 and 0 <= float(p95) <= 1000
                and math.isfinite(float(std)) and float(std) >= 0):
            raise ValueError("invalid baseline")
        timestamps.add(utc_stamp(updated))
    if pending or len(timestamps) != 1:
        raise ValueError("incomplete snapshot or mixed timestamps")


def guard(old, new):
    coverage = expected(new)
    if (new["start"] > old["start"] or new["end"] < old["end"]
            or any(coverage.get(k, 0) < n for k, n in expected(old).items())):
        raise ValueError("historical scope or station coverage reduced")


def verify_export(directory, approval):
    folder = Path(directory)
    manifest = json.loads((folder / "manifest.json").read_text())
    payload = (folder / "baseline.csv").read_bytes()
    if manifest["scope"] != approval or manifest["sha256"] != hashlib.sha256(payload).hexdigest():
        raise ValueError("scope or checksum mismatch")
    rows = csv.reader(io.StringIO(payload.decode()))
    if next(rows) != COLUMNS:
        raise ValueError("invalid columns")
    validate(approval, rows)
    return payload

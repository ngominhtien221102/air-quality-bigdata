"""Prepare a bounded, immutable sandbox input bundle from local ingestion caches."""
import argparse
import calendar
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
import gzip
import hashlib
import json
from pathlib import Path
import sys
from time import perf_counter
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
import job
from weather_core import utc_hour
from baseline_scope import expected

FOLDERS = {"open_meteo":"openmeteo_aq", "weather":"openmeteo_wx", "openaq":"openaq"}
HEADER = b"location_id,sensors_id,location,datetime,lat,lon,parameter,units,value\n"


def months(start, end):
    day, stop = date.fromisoformat(start), date.fromisoformat(end)
    if day.day != 1 or stop.day != 1 or day >= stop:
        raise ValueError("whole UTC months with exclusive end required")
    while day < stop:
        yield day.strftime("%Y-%m")
        day += timedelta(days=calendar.monthrange(day.year,day.month)[1])


def identify(kind, line):
    if kind == "openaq":
        row = job.openaq(line.decode("utf8").strip())
        if not row:
            return None
        station, stamp, *_ = row
        if not station:
            raise ValueError("unknown OpenAQ station")
        t = datetime.fromisoformat(stamp.replace("Z","+00:00"))
        if t.tzinfo is None:
            raise ValueError("timezone required")
        return station, t.astimezone(timezone.utc)
    raw = json.loads(line)
    return job.CAT[raw["station_id"]], utc_hour(raw["event_time"])


def demo(folder):
    station = job.CAT["VN-HN-001"]
    for kind in ("aq","wx"):
        dest = folder / kind
        dest.mkdir(parents=True)
        with (dest / "synthetic.jsonl").open("w", encoding="utf8") as out:
            for i in range(744):
                d = {k:station[k] for k in ("country","station_id","city","lat","lon")}
                stamp = datetime(2024,1,1) + timedelta(hours=i)
                d.update(event_time=stamp.isoformat()+"Z",source="open_meteo")
                if kind == "aq":
                    d.update(pm25=10+i%17,pm10=15+i%20)
                else:
                    d.update(temp_c=15+i%8,humidity_pct=75,wind_speed_ms=1.2,wind_dir_deg=45,precip_mm=0)
                out.write(json.dumps(d)+"\n")
    return dict(start="2024-01-01",end="2024-02-01",countries=["VN"],sources=["open_meteo"],
                weather=["VN-HN-001"],counts={"VN-HN-001":[31]*24})


def build(directory, config, cache, archive, synthetic):
    start = perf_counter()
    spec = demo(directory) if synthetic else json.loads(config.read_text(encoding="utf-8-sig"))
    if synthetic:
        cache = directory
    if set(spec) != {"countries","sources","start","end","weather","counts"}:
        raise ValueError("invalid sandbox plan")
    periods = list(months(spec["start"],spec["end"]))
    countries = sorted(set(spec["countries"]))
    sources = set(spec["sources"])
    if not sources or not sources <= set(job.ADAPTERS) or not countries or len(periods)*len(countries)>12:
        raise ValueError("expected 1-12 country-month partitions and supported AQ sources")
    scope = {key:spec[key] for key in ("start","end","counts")}
    expected(scope)
    for sid in spec["counts"]:
        if any(n > 0 for n in spec["counts"][sid]) and job.STATIONS[sid]["country"] not in countries:
            raise ValueError("station outside approved inventory")
    if set(countries) != {job.CAT[s]["country"] for s in spec["weather"]}:
        raise ValueError("weather inventory must cover selected countries")
    paths = {"open_meteo":cache/"aq","weather":cache/"wx","openaq":archive}
    files, slices = [], []
    counts = Counter()
    rows = defaultdict(bytearray)
    volume = 0
    for kind in sorted(sources | {"weather"}):
        if paths[kind] is None:
            raise ValueError("missing source path")
        pattern = "*.csv.gz" if kind=="openaq" else "*.jsonl"
        for file in sorted(paths[kind].rglob(pattern)):
            digest = hashlib.sha256()
            n = selected = 0
            lo = hi = None
            opener = gzip.open if kind=="openaq" else open
            with opener(file, "rb") as f:
                for line in f:
                    digest.update(line)
                    volume += len(line)
                    if volume > 128*1024**2:
                        raise ValueError("sandbox packer limit: 128 MiB of expanded input")
                    item = identify(kind, line)
                    if not item:
                        continue
                    station, stamp = item
                    sid, country, period = station["station_id"], station["country"], stamp.strftime("%Y-%m")
                    n += 1
                    ts = stamp.isoformat()
                    lo, hi = min(lo or ts,ts), max(hi or ts,ts)
                    if period not in periods or country not in countries:
                        continue
                    inventory = spec["weather"] if kind=="weather" else spec["counts"]
                    if sid not in inventory:
                        raise ValueError("unexpected in-scope station: "+sid)
                    counts[kind,country,sid,period] += 1
                    rows[kind,country,period].extend(line.rstrip(b"\r\n")+b"\n")
                    selected += 1
            files.append(dict(source=kind,file=file.name,bytes=file.stat().st_size,rows=n,selected=selected,
                              first=lo,last=hi,expanded_sha256=digest.hexdigest()))
    if {k[0] for k in counts} != sources | {"weather"}:
        raise ValueError("a selected source has no records")
    with ZipFile(directory/"raw.zip","w") as z:
        for kind in sorted(sources | {"weather"}):
            for country in countries:
                for p in periods:
                    data = bytes(rows[kind,country,p])
                    ext = "jsonl"
                    if kind=="openaq":
                        ext = "csv.gz"
                        data = gzip.compress(HEADER+data, mtime=0)
                    name = f"{FOLDERS[kind]}/{country}_{p}/input.{ext}"
                    z.writestr(name,data)
                    slices.append(dict(name=name,bytes=len(data),sha256=hashlib.sha256(data).hexdigest()))
        manifest = dict(scope=scope,countries=countries,periods=periods,sources=sorted(sources),
                        weather=spec["weather"],synthetic=synthetic,files=files,slices=slices,
                        observations=[[*k,v] for k,v in sorted(counts.items())],
                        prepare_seconds=round(perf_counter()-start,4))
        z.writestr("manifest.json",json.dumps(manifest))
    (directory/"manifest.json").write_text(json.dumps(manifest,indent=2))
    print("bundle", "SYNTHETIC" if synthetic else "REAL", sum(counts.values()), "records", len(slices), "files")


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("directory", type=Path)
    cli.add_argument("--config", type=Path)
    cli.add_argument("--cache", type=Path, default=Path("data/openmeteo"))
    cli.add_argument("--archive", type=Path, default=Path("data/openaq/raw"))
    cli.add_argument("--synthetic", action="store_true")
    build(**vars(cli.parse_args()))

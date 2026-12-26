"""Download more real data for the PM2.5 model: extra years and archived weather FORECASTS.

Standard library only, no API key, no Docker. Run it in an ordinary terminal:

    python fetch_history.py              # 2024 to a few days ago, 20 to 40 minutes (rate limit)
    python fetch_history.py --live       # the last 12 days and the forecast for the next 2 (about a minute),
                                         # what score_pm25.py needs to forecast from this very hour

What it writes (JSON lines, one file per station and year; existing files are kept and skipped):
    data/openmeteo/aq/   PM2.5 and other pollutants  } by ingestion/fetch_openmeteo_asean.py's own
    data/openmeteo/wx/   weather that happened       } fetch_station, same files as before
    data/openmeteo/wxf/  weather as it was FORECAST: for each valid hour, the value predicted at
                         least 24 h before (day1) and at least 48 h before (day2)

Why forecasts and not the weather that happened: at issue time t nobody knows the weather at t + h.
Training on the observed value would leak the future and the model would do worse once deployed.
The Previous Runs API keeps what was really predicted, from January 2024 on. The last file runs two
days past --end, because the last issue hours need the forecast for the hours after them.

Open-Meteo's free tier counts a long request as several calls (one per 2 weeks and 10 variables) and
allows about 600 a minute, so the script paces itself and waits when the server answers 429.
Data: Open-Meteo.com, CC BY 4.0; PM2.5 from CAMS (Copernicus Atmosphere Monitoring Service).
"""
import argparse
import datetime as dt
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
# the folder that holds ingestion/ (the team's own fetcher and station list): the repo root, or this package
ROOT = next((p for p in HERE.parents if (p / "ingestion" / "fetch_openmeteo_asean.py").is_file()), HERE.parent)
sys.path.insert(0, str(ROOT))

PREV_RUNS_BASE = "https://previous-runs-api.open-meteo.com/v1/forecast"
FORECAST_BASE = "https://api.open-meteo.com/v1/forecast"
AQ_BASE = "https://air-quality-api.open-meteo.com/v1/air-quality"
# our name -> Open-Meteo name; the same five fields as parquet/wx
FIELDS = {"temp_c": "temperature_2m", "humidity_pct": "relative_humidity_2m",
          "wind_speed_ms": "wind_speed_10m", "wind_dir_deg": "wind_direction_10m",
          "precip_mm": "precipitation"}
POLLUTANTS = {"pm25": "pm2_5", "pm10": "pm10", "no2": "nitrogen_dioxide", "o3": "ozone",
              "so2": "sulphur_dioxide", "co": "carbon_monoxide"}
CALLS_PER_MINUTE = 500
LIVE_PAST_DAYS = 12      # the longest feature looks 9 days back


def with_retry(call, what, tries=8):
    """call() again after a pause when the server is busy (429, 5xx) or the network drops."""
    for i in range(tries):
        try:
            return call()
        except urllib.error.HTTPError as e:
            if e.code == 400:
                raise SystemExit(f"{what}: the server refused the request: {e.read().decode('utf-8', 'replace')[:300]}")
            wait = 65 if e.code == 429 else 5 * (i + 1)
            reason = f"HTTP {e.code}"
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            wait, reason = 5 * (i + 1), str(e)[:80]
        if i == tries - 1:
            raise SystemExit(f"{what}: gave up after {tries} tries ({reason}). Run the same command again: "
                             "finished files are skipped.")
        print(f"    {what}: {reason}, waiting {wait} s", flush=True)
        time.sleep(wait)


def get_json(url):
    with urllib.request.urlopen(url, timeout=60) as resp:
        return json.loads(resp.read().decode("utf-8"))


def write_jsonl(path, rows):
    tmp = path.with_suffix(".jsonl.part")
    with tmp.open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    os.replace(tmp, path)


def forecast_rows(station, hourly, suffixes):
    """One row per valid hour with every field for each lead, e.g. temp_c_day1, temp_c_day2."""
    base = {k: station[k] for k in ("station_id", "city", "country", "lat", "lon")}
    n = 0
    for i, t in enumerate(hourly.get("time", [])):
        row = dict(base, event_time=(t + ":00Z" if len(t) == 16 else t), source="open_meteo_forecast")
        filled = False
        for lead, suffix in suffixes.items():
            for ours, theirs in FIELDS.items():
                v = (hourly.get(theirs + suffix) or [None] * (i + 1))[i]
                row[f"{ours}_{lead}"] = v
                filled = filled or v is not None
        if filled:
            n += 1
            yield row


def fetch_forecast(station, start, end, path):
    leads = {"day1": "_previous_day1", "day2": "_previous_day2"}
    q = urllib.parse.urlencode({
        "latitude": station["lat"], "longitude": station["lon"], "start_date": start, "end_date": end,
        "hourly": ",".join(v + s for s in leads.values() for v in FIELDS.values()),
        "wind_speed_unit": "ms", "timezone": "UTC"}, safe=",")
    data = with_retry(lambda: get_json(f"{PREV_RUNS_BASE}?{q}"), f"{station['station_id']} forecast {start[:4]}")
    rows = list(forecast_rows(station, data.get("hourly", {}), leads))
    write_jsonl(path, rows)
    return len(rows)


def fetch_live(station, dirs, now):
    """PM2.5 and weather of the last days up to `now` (UTC hour), and the weather forecast after it.

    Both leads get the newest forecast run, which is at least as good as day1 / day2 of the archive."""
    base = {k: station[k] for k in ("station_id", "city", "country", "region", "lat", "lon")}
    where = {"latitude": station["lat"], "longitude": station["lon"], "timezone": "UTC", "past_days": LIVE_PAST_DAYS}
    name = f"{station['country']}_{station['station_id']}_live.jsonl"
    q = urllib.parse.urlencode({**where, "forecast_days": 1, "hourly": ",".join(POLLUTANTS.values())}, safe=",")
    hourly = with_retry(lambda: get_json(f"{AQ_BASE}?{q}"), f"{station['station_id']} live PM2.5").get("hourly", {})
    rows = []
    for i, t in enumerate(hourly.get("time", [])):
        v = {ours: (hourly.get(theirs) or [None] * (i + 1))[i] for ours, theirs in POLLUTANTS.items()}
        if v["pm25"] is None or t[:13] > now:
            continue
        v["co"] = round(v["co"] / 1000.0, 4) if v["co"] is not None else None     # µg/m³ -> mg/m³, as in aq/
        rows.append(dict(base, event_time=t[:13] + ":00:00Z", source="open_meteo", is_simulated=False, **v))
    write_jsonl(dirs["aq"] / name, rows)

    q = urllib.parse.urlencode({**where, "forecast_days": 3, "hourly": ",".join(FIELDS.values()),
                                "wind_speed_unit": "ms"}, safe=",")
    hourly = with_retry(lambda: get_json(f"{FORECAST_BASE}?{q}"), f"{station['station_id']} live weather").get("hourly", {})
    past = [dict(base, event_time=t[:13] + ":00:00Z", source="open_meteo",
                 **{ours: (hourly.get(theirs) or [None] * (i + 1))[i] for ours, theirs in FIELDS.items()})
            for i, t in enumerate(hourly.get("time", [])) if t[:13] <= now]
    write_jsonl(dirs["wx"] / name, past)
    ahead = list(forecast_rows(station, hourly, {"day1": "", "day2": ""}))
    write_jsonl(dirs["wxf"] / name, ahead)
    return rows[-1]["event_time"] if rows else None, len(rows), len(past), len(ahead)


def year_spans(start, end):
    s = dt.date.fromisoformat(start)
    e = dt.date.fromisoformat(end)
    while s <= e:
        stop = min(e, dt.date(s.year, 12, 31))
        yield s.isoformat(), stop.isoformat()
        s = stop + dt.timedelta(days=1)


def done(path):
    return path.exists() and path.stat().st_size > 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", default="2024-01-01")
    p.add_argument("--end", default=(dt.date.today() - dt.timedelta(days=4)).isoformat(),
                   help="default: 4 days ago, when the weather archive is complete")
    p.add_argument("--scope", choices=["vn", "asean", "all"], default="vn")
    p.add_argument("--only-forecast", action="store_true", help="skip aq/ and wx/, download wxf/ only")
    p.add_argument("--live", action="store_true",
                   help="only what a forecast from this very hour needs: the last days and the next 2 days")
    p.add_argument("--out-dir", default="", help="default: data/openmeteo, or data/live with --live")
    args = p.parse_args()

    from ingestion import fetch_openmeteo_asean as base     # the team's own fetcher and station list
    stations = []
    if args.scope in ("vn", "all"):
        stations += base.VIETNAM_CITIES
    if args.scope in ("asean", "all"):
        stations += base.ASEAN_BENCHMARK_CITIES
    out = Path(args.out_dir) if args.out_dir else ROOT / "data" / ("live" if args.live else "openmeteo")
    dirs = {k: out / k for k in ("aq", "wx", "wxf")}
    for d in dirs.values():
        d.mkdir(parents=True, exist_ok=True)

    if args.live:
        now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H")
        for s in stations:
            last, n_aq, n_wx, n_fc = fetch_live(s, dirs, now)
            print(f"  {s['station_id']:<11} PM2.5 up to {last}: {n_aq} h, weather {n_wx} h, forecast {n_fc} h", flush=True)
        print(f"Done -> {out}")
        return

    spans = list(year_spans(args.start, args.end))
    todo = len(spans) * len(stations)
    print(f"{len(stations)} stations, {args.start} to {args.end}: {todo} station-years. "
          "Finished files are skipped, so it is safe to stop and run again.", flush=True)
    i = 0
    for start, end in spans:
        weeks2 = ((dt.date.fromisoformat(end) - dt.date.fromisoformat(start)).days + 1) / 14
        for s in stations:
            i += 1
            t0, calls, msg = time.time(), 0.0, []
            name = f"{s['country']}_{s['station_id']}_{start}_{end}.jsonl"
            if not args.only_forecast:
                if done(dirs["aq"] / name) and done(dirs["wx"] / name):
                    msg.append("aq/wx already here")
                else:
                    a, w, _ = with_retry(lambda: base.fetch_station(s, start, end, dirs["aq"], dirs["wx"], True),
                                         f"{s['station_id']} {start[:4]}")
                    calls += 2 * weeks2
                    msg.append(f"aq {a}, wx {w}")
            fc_end = end if end != args.end else (dt.date.fromisoformat(end) + dt.timedelta(days=2)).isoformat()
            fc_name = f"{s['country']}_{s['station_id']}_{start}_{fc_end}.jsonl"
            if done(dirs["wxf"] / fc_name):
                msg.append("forecast already here")
            else:
                n = fetch_forecast(s, start, fc_end, dirs["wxf"] / fc_name)
                calls += weeks2
                msg.append(f"forecast {n}")
            print(f"  [{i}/{todo}] {s['station_id']:<11} {start[:4]}: " + "; ".join(msg), flush=True)
            time.sleep(max(0.0, 60 * calls / CALLS_PER_MINUTE - (time.time() - t0)))
    print(f"Done -> {out}")


if __name__ == "__main__":
    main()

"""Hourly inputs of the PM2.5 forecast, from four places that fill each other's gaps:

  1. dataset/            cleaned history in Git (dataset/model holds what only the forecast needs)
  2. HDFS                /data/parquet/aq and /data/parquet/wx, written by the batch layer
  3. data/forecast/      what earlier runs of the forecast already downloaded
  4. Open-Meteo          the newest hours, and the weather forecasts that the pipeline does not store

A later place wins over an earlier one. Open-Meteo is asked again for the last three days every time,
because CAMS runs twice a day and each run replaces the values of the hours it covers.

Every table here is one frame indexed by (event_time, station_id): naive UTC hours, contract units.
"""
import datetime as dt
import io
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path[:0] = [str(HERE.parent / "batch"), str(HERE.parent), str(ROOT)]
import webhdfs  # noqa: E402
from ingestion.stations_catalog import VIETNAM_CITIES  # noqa: E402

STATIONS = {s["station_id"]: s for s in VIETNAM_CITIES}
WEATHER = {"temp_c": "temperature_2m", "humidity_pct": "relative_humidity_2m", "wind_speed_ms": "wind_speed_10m",
           "wind_dir_deg": "wind_direction_10m", "precip_mm": "precipitation"}
COLUMNS = {"aq": {"pm25": "pm2_5", "pm10": "pm10", "no2": "nitrogen_dioxide", "o3": "ozone", "so2": "sulphur_dioxide",
                  "co": "carbon_monoxide"},
           "wx": WEATHER,
           "wxf": {f"{ours}_day{d}": f"{theirs}_previous_day{d}" for d in (1, 2) for ours, theirs in WEATHER.items()}}
URLS = {"aq": "https://air-quality-api.open-meteo.com/v1/air-quality",
        "wx": "https://api.open-meteo.com/v1/forecast",
        "wx_archive": "https://archive-api.open-meteo.com/v1/archive",
        "wxf": "https://previous-runs-api.open-meteo.com/v1/forecast"}
RECENT = pd.Timedelta(days=3)
ARCHIVE_AFTER = pd.Timedelta(days=90)
AHEAD = pd.Timedelta(hours=24)
KEY = ["event_time", "station_id"]


def clock():
    """The current time as naive UTC, like every time in these files."""
    return pd.Timestamp.now("UTC").tz_localize(None)


def log(text):
    now = dt.datetime.now(dt.timezone(dt.timedelta(hours=7)))
    print(f"[forecast {now:%Y-%m-%d %H:%M}] {text}", flush=True)


def short(path):
    """A path as seen from the project folder."""
    path = Path(path).resolve()
    return path.relative_to(ROOT) if path.is_relative_to(ROOT) else path


def tidy(table, columns):
    table = table[table["station_id"].isin(STATIONS)]
    if "source" in table:
        table = table[table["source"] == "open_meteo"]
    when = pd.to_datetime(table["event_time"], utc=True).dt.tz_localize(None).astype("datetime64[ns]")
    table = table.assign(event_time=when, station_id=table["station_id"].astype(str)).set_index(KEY)
    table = table[[c for c in columns if c in table]].astype(float)
    return table[~table.index.duplicated(keep="last")]


def merge(*tables):
    """Later tables win; what they do not have stays from the earlier ones."""
    found = None
    for table in tables:
        if table is not None and len(table):
            found = table if found is None else table.combine_first(found)
    return found


def months(since, until):
    return [str(p) for p in pd.period_range(since, until, freq="M")]


def from_dataset(folder=ROOT / "dataset", since=None, until=None):
    folder, wanted, found = Path(folder), since and set(months(since, until or clock())), []
    for kind, columns in COLUMNS.items():
        names = ["station_id", "event_time", *columns]
        files = [file for file in sorted((folder / kind).glob("*.parquet")) if not wanted or file.stem in wanted]
        for file in sorted((folder / "model").glob(f"{kind}-*.parquet")):        # wins where both have an hour: it is what the model was tested on
            period = file.stem.split("-", 1)[1]
            if not wanted or any(month.startswith(period) for month in wanted):
                files.append(file)
        found.append([tidy(pd.read_parquet(file, columns=names), columns) for file in files])
    return side_by_side(found)


def side_by_side(kinds):
    """One table from the files of each kind. Two files may hold the same hour: the later file wins."""
    joined = [pd.concat(tables) for tables in kinds if tables]
    joined = [table[~table.index.duplicated(keep="last")] for table in joined]
    return pd.concat(joined, axis=1).sort_index() if joined else None


def from_hdfs(since, until):
    found = []
    for kind in ("aq", "wx"):
        folders, tables = [f"/data/parquet/{kind}/country=VN/year={m[:4]}/month={m[5:]}" for m in months(since, until)], []
        for path in sorted(p for p in webhdfs.listing(folders) if p.endswith(".parquet")):
            with webhdfs.call(path, "OPEN") as response:
                tables.append(tidy(pd.read_parquet(io.BytesIO(response.read())), COLUMNS[kind]))
        found.append(tables)
    return side_by_side(found)


class Refused(RuntimeError):
    """HTTP 400: asking again would not help."""


def get_json(url, tries=6):
    for attempt in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                return json.load(response)
        except urllib.error.HTTPError as problem:
            if problem.code == 400 or attempt == tries - 1:
                kind = Refused if problem.code == 400 else RuntimeError
                raise kind(f"Open-Meteo answered HTTP {problem.code}: {problem.read().decode('utf-8', 'replace')[:200]}") from None
            wait = 65 if problem.code == 429 else 5 * (attempt + 1)
        except (OSError, ValueError) as problem:
            if attempt == tries - 1:
                raise RuntimeError(f"Open-Meteo cannot be reached: {problem}") from None
            wait = 5 * (attempt + 1)
        time.sleep(wait)


def from_api(kind, stations, start, end):
    """Whole UTC days from `start` to `end`."""
    border = clock().normalize() - ARCHIVE_AFTER                 # the forecast service keeps about three months of past weather
    if kind == "wx" and start < border:
        tables = [request("wx_archive", kind, stations, start, min(end, border - pd.Timedelta(days=1)))]
        if end >= border:
            tables.append(request(kind, kind, stations, border, end))
        return pd.concat(tables)
    return request(kind, kind, stations, start, end)


def request(url, kind, stations, start, end):
    names = COLUMNS[kind]

    def ask(places):
        query = {"latitude": ",".join(str(STATIONS[s]["lat"]) for s in places),
                 "longitude": ",".join(str(STATIONS[s]["lon"]) for s in places),
                 "start_date": f"{start:%Y-%m-%d}", "end_date": f"{end:%Y-%m-%d}", "hourly": ",".join(names.values()),
                 "timezone": "UTC", **({} if kind == "aq" else {"wind_speed_unit": "ms"})}
        found = get_json(f"{URLS[url]}?{urllib.parse.urlencode(query, safe=',')}")
        return found if isinstance(found, list) else [found]

    try:
        found = ask(stations)                                    # all places in one request
    except Refused:
        found = [ask([station])[0] for station in stations]      # or one by one, like the other scripts of the project
    if len(found) != len(stations):
        raise RuntimeError(f"Open-Meteo sent {len(found)} places, expected {len(stations)}")
    tables = []
    for station, place in zip(stations, found):
        hourly = place["hourly"]
        tables.append(pd.DataFrame({"event_time": hourly["time"], "station_id": station,
                                    **{ours: hourly[theirs] for ours, theirs in names.items()}}))
    table = tidy(pd.concat(tables), names)
    if kind == "aq":
        table["co"] = (table["co"] / 1000).round(4)
        table["pm25"] = table["pm25"].round(2)
    return table.dropna(how="all")


class Inputs:
    """The merged table, kept in <state>/inputs.parquet between runs."""

    def __init__(self, stations, state, days, dataset=ROOT / "dataset", hdfs=True, api=True):
        self.stations, self.file, self.days = list(stations), Path(state) / "inputs.parquet", days
        self.dataset, self.hdfs, self.api = dataset, hdfs, api
        self.table, self.asked = None, {}

    def history(self, since, now):
        places = [("dataset/", lambda: from_dataset(self.dataset, since, now))]
        if self.hdfs:
            places.append(("HDFS", lambda: from_hdfs(since, now)))
        if self.file.exists():
            places.append((self.file.name, lambda: pd.read_parquet(self.file)))
        tables = []
        for name, read in places:
            try:
                tables.append(read())
                log(f"read {0 if tables[-1] is None else len(tables[-1])} station hours from {name}")
            except (Exception, SystemExit) as problem:
                log(f"WARN {name} was not read, using the other places: {str(problem)[:200]}")
        return merge(*tables)

    def first_gap(self, kind, since, now):
        """The first hour that a station lacks, or `now` when nothing is missing."""
        wanted = pd.date_range(since, now, freq="h")
        columns = list(COLUMNS[kind])
        if self.table is None or not set(columns) <= set(self.table):
            return since
        have = self.table[columns].notna().all(axis=1).unstack("station_id", fill_value=False)
        have = have.reindex(index=wanted, columns=self.stations, fill_value=False).all(axis=1)
        return now if have.all() else have.index[~have.to_numpy()][0]

    def update(self, now):
        """Everything known at the hour `now`: (table up to now, CAMS's own forecast of the hours after it)."""
        since = now - pd.Timedelta(days=self.days)
        if self.table is None:
            self.table = self.history(since, now)
        ahead = None
        if self.api:
            for kind in COLUMNS:
                start = max(min(self.asked.get(kind) or self.first_gap(kind, since, now), now) - RECENT, since)
                fresh = from_api(kind, self.stations, start, now + AHEAD)
                if kind == "aq":
                    later = fresh.index.get_level_values(0) > now
                    if now > clock() - pd.Timedelta(hours=3):                    # for an old hour these are no forecasts any more
                        ahead = fresh.loc[later, "pm25"]
                    fresh = fresh[~later]
                elif kind == "wx":
                    fresh = fresh[fresh.index.get_level_values(0) <= now]
                self.table = merge(self.table, fresh)
                self.asked[kind] = now
        if self.table is None:
            raise RuntimeError("no input data: dataset/, HDFS and Open-Meteo are all missing")
        when = self.table.index.get_level_values(0)
        self.table = self.table[(when >= since) & (when <= now + AHEAD)]
        measured = [*COLUMNS["aq"], *COLUMNS["wx"]]
        known = self.table.copy()
        known.loc[known.index.get_level_values(0) > now, [c for c in measured if c in known]] = float("nan")
        return known, ahead

    def save(self):
        self.file.parent.mkdir(parents=True, exist_ok=True)
        part = self.file.with_suffix(".part")
        self.table.to_parquet(part, compression="zstd")
        os.replace(part, self.file)


def wide(table):
    """{column: hours × stations}, the shape that pm25_model.HourlyData reads."""
    return {column: table[column].unstack("station_id") for column in table}


def places(stations):
    return pd.DataFrame({s: {"lat": STATIONS[s]["lat"], "lon": STATIONS[s]["lon"]} for s in stations}).T

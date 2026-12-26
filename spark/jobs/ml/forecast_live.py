"""Every hour: forecast PM2.5 at 20 stations in Vietnam, 1, 3, 6, 12 and 24 hours ahead.

  inputs    dataset/, HDFS Parquet, Open-Meteo          forecast_inputs.py
  model     models/pm25_forecast/<version>              pm25_model.py, trained by pm25_lightgbm.py
  outputs   Elasticsearch aqi_forecast                  every forecast, and what really happened once that is known
            Elasticsearch aqi_forecast_latest           the newest forecast of every station
            HDFS /data/forecast/date=YYYY-MM-DD/        the forecasts exactly as they were issued
            data/forecast/dashboard.html                a page for the browser, no Docker needed

In Docker:         docker compose up -d forecast
Without Docker:    python spark/jobs/ml/forecast_live.py --once --local --open
Without Internet:  python spark/jobs/ml/forecast_live.py --offline --open        (the last complete hour of dataset/)
"""
import argparse
import json
import os
import subprocess
import sys
import time
import webbrowser
from pathlib import Path
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / "batch"), str(HERE.parent)]
import forecast_inputs  # noqa: E402
import webhdfs  # noqa: E402
from es_sink import _send_bulk_batch  # noqa: E402
from forecast_inputs import AHEAD, COLUMNS, ROOT, Inputs, from_dataset, log, places, short, wide  # noqa: E402
from lightgbm_report import as_replay, documents, history_of, hour, write_jsonl, write_page  # noqa: E402
from otel_lite import Telemetry  # noqa: E402
from pm25_model import (ALERT_PM25, HORIZONS, MIX_DAYS, RANGE_DAYS, USG_PM25, HorizonModel, HourlyData, best_cams_share,  # noqa: E402
                        bound, chance_above, error_quantiles, error_scale, lag, self_correct)
from speed.sinks import EsClient  # noqa: E402

MODELS = ROOT / "models" / "pm25_forecast"
STATE = ROOT / "data" / "forecast"
WINDOW_DAYS = 165                        # 90 days of errors, each corrected with the 60 days before it, and 9 days of lags
KEEP = pd.Timedelta(days=100)            # how long issued.parquet remembers a forecast
FILL = pd.Timedelta(days=7)              # hours without a forecast in the last week are computed afterwards (is_replay)
FINAL_AFTER = pd.Timedelta(hours=24)     # CAMS replaces its newest hours at most half a day later
PAGE = pd.Timedelta(days=21)
RETRY = 300
LATE = 2 * 3600

FORECASTS, LATEST = "aqi_forecast", "aqi_forecast_latest"
FIELDS = {
    "keyword": ["forecast_id", "station_id", "station_name", "country", "city", "region", "source", "horizon", "aqi_level_pred",
                "model_version", "model_name"],
    "date": ["issued_at", "target_time"], "geo_point": ["location"], "integer": ["horizon_h", "aqi_pred", "in_range80"],
    "double": ["pm25_now", "pm25_pred", "pm25_lo80", "pm25_hi80", "pm25_lo90", "pm25_hi90", "pm25_model", "pm25_cams", "cams_share",
               "p_usg", "p_unhealthy", "pm25_actual", "abs_error", "abs_error_model", "abs_error_cams", "abs_error_now"],
    "boolean": ["alert_unhealthy", "is_replay", "is_simulated"]}
MAPPING = {name: {"type": kind} for kind, names in FIELDS.items() for name in names}


class Forecaster:
    """The model, its inputs and every forecast it issued (issued.parquet)."""

    def __init__(self, folder, state, inputs):
        self.folder, self.state, self.inputs = folder, state, inputs
        self.meta = json.loads((folder / "meta.json").read_text(encoding="utf-8"))
        self.version, self.points = self.meta["version"], self.meta["points"]
        self.copies = {point: [point, *self.meta["same_cell"][point]] for point in self.points}
        self.thresholds = {h: self.meta["horizons"][str(h)]["decision_threshold_unhealthy"] for h in HORIZONS}
        self.models = {h: HorizonModel.load(folder, h) for h in HORIZONS}
        self.file, self.issued, self.pm25 = state / "issued.parquet", None, None
        if self.file.exists():
            self.issued = pd.read_parquet(self.file)

    def run(self, now):
        """Forecast from the hour `now`. Returns the forecasts that are new or whose outcome became known."""
        table, cams = self.inputs.update(now)
        columns = wide(table)
        self.pm25 = columns["pm25"].reindex(columns=self.points)
        if now not in self.pm25.index or self.pm25.loc[now].isna().all():
            raise RuntimeError(f"no PM2.5 for {now:%Y-%m-%d %H}:00 UTC")
        hours = pd.date_range(now - pd.Timedelta(days=WINDOW_DAYS), now + AHEAD, freq="h")
        data = HourlyData(columns, columns, columns, places(self.points), hours)
        wanted = self.missing(now)
        found = [part for part in (self.horizon(data, h, now, wanted, cams) for h in HORIZONS) if part is not None]
        if not found:
            raise RuntimeError("no horizon had enough inputs")
        new = pd.concat(found, ignore_index=True)
        everything = pd.concat([new, self.issued], ignore_index=True) if self.issued is not None else new
        everything = everything.drop_duplicates(["issued", "station_id", "h"], keep="last")          # an issued forecast is never replaced
        everything = everything[everything["issued"] > now - KEEP].sort_values(["issued", "station_id", "h"], ignore_index=True)
        changed = self.add_outcomes(everything, now) | everything["issued"].isin(wanted)
        self.issued = everything
        self.save()
        return everything[changed]

    def missing(self, now):
        week = pd.date_range(now - FILL, now, freq="h", inclusive="right")
        done = set() if self.issued is None else set(self.issued["issued"])
        return pd.DatetimeIndex([t for t in week if t == now or t not in done])

    def real(self, h, days=None, final=False):
        """Forecasts of one horizon that were really issued, not computed afterwards."""
        if self.issued is None:
            return pd.DataFrame(columns=["issued", "station_id", "raw", "own", "pred", "scale", "cams", "label"])
        keep = (self.issued["h"] == h) & ~self.issued["replay"]
        if days:
            keep &= self.issued["issued"] > self.issued["issued"].max() - pd.Timedelta(days=days)
        return self.issued[keep & self.issued["final"]] if final else self.issued[keep]

    def horizon(self, data, h, now, wanted, cams):
        hours, model = data.hours, self.models[h]
        X, _ = data.matrix(h)
        rows, last = hours.get_indexer(wanted), hours.get_loc(now)
        gaps = np.isnan(X[:, last]).mean()
        if gaps > 0.1:
            log(f"WARN +{h}h skipped, {gaps:.0%} of its inputs are missing")
            return None
        grid = lambda part, name: part.pivot(index="issued", columns="station_id", values=name).reindex(
            index=hours, columns=self.points).to_numpy(float)
        before, scored = self.real(h), self.real(h, RANGE_DAYS, final=True)
        issued = {name: grid(before, name) for name in ("raw", "own", "pred", "scale")}
        live = ~np.isnan(issued["raw"])
        raw = np.where(live, issued["raw"], data.log + model.predict(X, hours))      # log(1 + PM2.5) at the target hour
        own = np.where(live, issued["own"], np.maximum(0, np.expm1(self_correct(raw, lag(data.log, -h) - raw, h))))

        pred, theirs, share = own.copy(), np.full(own.shape, np.nan), 0.0
        if cams is not None:                                                     # mix with CAMS's own forecast, as the last real results advise
            theirs[last] = cams.unstack("station_id").reindex(index=[now + pd.Timedelta(hours=h)], columns=self.points).to_numpy(float)[0]
            recent = self.real(h, MIX_DAYS, final=True)
            share = best_cams_share(*(recent[name].to_numpy(float) for name in ("own", "cams", "label")))
            pred[last] = np.where(np.isnan(theirs[last]), own[last], (1 - share) * own[last] + share * theirs[last])
        pred = np.where(live, issued["pred"], pred)
        scale = np.where(live, issued["scale"], error_scale(pred, data.pm25))

        actual = lag(data.pm25, -h)
        results = (scored["label"] - scored["pred"]) / scored["scale"]            # errors of real forecasts, final outcomes only
        spread = error_quantiles(grid(scored.assign(error=results), "error"), h, rows=rows)                   # at this clock hour: two weeks of them
        if len(results) >= 200:                                                  # at any clock hour: two days
            spread = np.where(np.isnan(spread), np.quantile(results, np.arange(1, 100) / 100), spread)
        spread = np.where(np.isnan(spread), error_quantiles((actual - pred) / scale, h, rows=rows), spread)
        spread = np.where(np.isnan(spread), self.meta["fallback_quantiles"][str(h)], spread)
        chance = {name: chance_above(pred, scale, spread, level) for name, level in (("p", ALERT_PM25), ("p_usg", USG_PM25))}
        limits = {name: bound(pred, scale, spread, k) for name, k in (("lo80", 10), ("hi80", 90), ("lo90", 5), ("hi90", 95))}
        values = {"pm25": data.pm25, "raw": raw, "own": own, "cams": theirs, "pred": pred, "scale": scale, **limits, **chance, "label": actual}
        found = pd.DataFrame({name: value[rows].ravel() for name, value in values.items()})
        found.insert(0, "issued", np.repeat(wanted, data.n))
        found.insert(1, "station_id", np.tile(self.points, len(rows)))
        found.insert(2, "h", h)
        found["share"] = np.where(found["cams"].notna(), share, 0.0)
        return found.assign(replay=found["issued"] != now, final=False, version=self.version).dropna(subset=["pred"])

    def add_outcomes(self, table, now):
        """Fill in what happened. A value can still change until FINAL_AFTER, so it is read again every hour until then."""
        target = table["issued"] + pd.to_timedelta(table["h"], unit="h")
        due = ((target <= now) & ~table["final"]).to_numpy()
        known = self.pm25.unstack().reindex(pd.MultiIndex.from_arrays([table.loc[due, "station_id"], target[due]])).to_numpy()
        table.loc[due, "label"] = np.where(np.isnan(known), table.loc[due, "label"], known)
        table.loc[due, "final"] = (target[due] <= now - FINAL_AFTER).to_numpy() & table.loc[due, "label"].notna().to_numpy()
        return due

    def save(self):
        self.state.mkdir(parents=True, exist_ok=True)
        part = self.file.with_suffix(".part")
        self.issued.to_parquet(part, compression="zstd", index=False)
        os.replace(part, self.file)
        self.inputs.save()

    def documents(self, rows):
        return documents(rows, self.copies, self.thresholds, self.version)

    def page(self, now, newest):
        """data/forecast/dashboard.html: the newest forecast, and the last three weeks next to what happened."""
        table = self.issued[(self.issued["issued"] > now - PAGE) & self.issued["label"].notna()].assign(samehour=np.nan)
        frames = {h: as_replay(table[table["h"] == h], h) for h in HORIZONS}
        every = pd.DataFrame({copy: self.pm25[point] for point, group in self.copies.items() for copy in group})
        real = self.issued[~self.issued["replay"]]
        live = {"days": round((now - table["issued"].min()) / pd.Timedelta(days=1)), "since": hour(real["issued"].min()), "scores": scores(real),
                "past": bool(now < forecast_inputs.clock() - pd.Timedelta(hours=3))}
        compare = MODELS / "spark-2026-12-23.json"
        return write_page(self.state / "dashboard.html", self.meta, newest, lambda points, issued: history_of(every, points, issued),
                          frames, str(compare) if compare.is_file() else "", live=live)


def scores(real):
    """{horizon: [forecasts, mean error of what was issued, of the model alone, of CAMS alone, of "no change"]}, final outcomes only."""
    found = {}
    for h, part in real[real["final"]].groupby("h"):
        error = lambda name: round(float((part[name] - part["label"]).abs().mean()), 2) if part[name].notna().any() else None
        found[str(h)] = [len(part), *(error(name) for name in ("pred", "own", "cams", "pm25"))]
    return found


class Elasticsearch:
    def __init__(self):
        self.client, self.first = EsClient(
            os.environ.get("ES_URL", "http://elasticsearch:9200"), os.environ.get("ELASTIC_PASSWORD", "changeme"),
            on_wait=lambda waited, problem: log(f"waiting for Elasticsearch ({waited:.0f}s): {str(problem)[:150]}")), True

    def write(self, index, pairs):
        for start in range(0, len(pairs), 500):
            self.client.patiently(lambda: _send_bulk_batch(pairs[start:start + 500], index, self.client.url, self.client.auth))

    def publish(self, newest, changed, since):
        """Send the forecasts of this hour and those whose outcome became known. `since(age)` gives older ones too."""
        for index in (FORECASTS, LATEST):
            state = self.client.ensure_mapping(index, MAPPING)
            if state.startswith("conflict"):
                raise RuntimeError(f"index {index} has other field types, rename or delete it: {state}")
            if index == FORECASTS and (self.first or state == "created"):
                changed = since(KEEP if state == "created" else FILL)            # a new index, or a run that may have stopped halfway
        self.write(FORECASTS, [(d["forecast_id"], d) for d in changed])
        self.write(LATEST, [(f"{d['station_id']}_h{d['horizon_h']}", d) for d in newest])
        self.first = False
        return len(changed)


def put(path, body):
    query = urlencode({"op": "CREATE", "user.name": "spark", "overwrite": "true", "noredirect": "true"})
    with urlopen(Request(f"{webhdfs.NAMENODE}/webhdfs/v1{quote(path)}?{query}", method="PUT"), timeout=60) as response:
        place = json.load(response)["Location"]
    urlopen(Request(place, body, {"Content-Type": "application/octet-stream"}, method="PUT"), timeout=300).close()


class Hdfs:
    def __init__(self, forecaster):
        self.folder, self.copied = forecaster.folder, False

    def publish(self, now, newest):
        if not self.copied:
            target = f"/models/pm25_forecast/{self.folder.name}"
            there = webhdfs.listing([target])
            for file in sorted(self.folder.iterdir()):
                if there.get(f"{target}/{file.name}") != file.stat().st_size:
                    put(f"{target}/{file.name}", file.read_bytes())
            self.copied = True
        lines = "".join(json.dumps(d, ensure_ascii=False) + "\n" for d in newest)
        put(f"/data/forecast/date={now:%Y-%m-%d}/{now:%H}.jsonl", lines.encode())


def attempt(name, action):
    try:
        return action()
    except (Exception, SystemExit) as problem:
        log(f"WARN {name}: {type(problem).__name__}: {str(problem)[:300]}")
        return None


def forecast_hour(forecaster, now, search=None, hdfs=None):
    start = time.monotonic()
    changed = forecaster.run(now)
    newest = forecaster.documents(changed[changed["issued"] == now])
    if search:
        sent = search.publish(newest, forecaster.documents(changed), lambda age: forecaster.documents(
            forecaster.issued[forecaster.issued["issued"] > now - age]))
        log(f"wrote {sent} documents to {FORECASTS}, {len(newest)} to {LATEST}")
    if hdfs:
        attempt("HDFS was not updated", lambda: hdfs.publish(now, newest))
    write_jsonl(forecaster.state / "forecast.jsonl", newest)
    attempt("dashboard.html was not updated", lambda: forecaster.page(now, newest))
    top, shares = max(newest, key=lambda d: d["pm25_pred"]), {d["horizon_h"]: d["cams_share"] for d in newest}
    log(f"{now:%Y-%m-%d %H}:00 UTC: {len(newest)} forecasts, {sum(d['alert_unhealthy'] for d in newest)} alerts, highest "
        f"{top['pm25_pred']:.0f} µg/m³ at {top['station_id']} +{top['horizon_h']}h, CAMS counts for "
        f"{'/'.join(f'{100 * share:.0f}' for _, share in sorted(shares.items()))}%, took {time.monotonic() - start:.0f}s")
    return newest


def serve(forecaster, search, hdfs, minute):
    telemetry, done, good_at = Telemetry("batch"), None, time.monotonic()
    log(f"runs every hour at minute {minute}, model {forecaster.version}")
    while True:
        now = (forecast_inputs.clock() - pd.Timedelta(minutes=minute)).floor("h")
        pause = 30
        if now != done:
            start = time.monotonic()
            if attempt(f"no forecast yet, trying again in {RETRY // 60} minutes", lambda: forecast_hour(forecaster, now, search, hdfs)):
                done, good_at = now, time.monotonic()
            else:
                pause = RETRY
            telemetry.metrics([("aq.batch.success", int(time.monotonic() - good_at < LATE), {"job": "forecast"}),
                               ("aq.batch.seconds", round(time.monotonic() - start, 1), {"job": "forecast"})])
        time.sleep(pause)


def last_complete_hour():
    """The newest hour of dataset/ that has PM2.5, weather and the weather forecasts for the 24 hours after it."""
    recent = from_dataset(since=forecast_inputs.clock() - pd.Timedelta(days=400))
    ends = {kind: recent[list(columns)].dropna(how="all").index.get_level_values(0).max() for kind, columns in COLUMNS.items()}
    return min(ends["aq"], ends["wx"], ends["wxf"] - AHEAD)


def open_page(page):
    """Show the page in the web browser. On Windows .html files may belong to a text editor, so ask which program opens https."""
    address = page.resolve().as_uri()
    if sys.platform == "win32":
        import ctypes
        size, program = ctypes.c_ulong(1024), ctypes.create_unicode_buffer(1024)
        ctypes.windll.shlwapi.AssocQueryStringW(0, 2, "https", "open", program, ctypes.byref(size))      # 2: the path of the program
        if Path(program.value).name.lower() not in ("", "openwith.exe"):
            try:
                subprocess.Popen([program.value, address], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                return
            except OSError:                                                      # removed since, or a Microsoft Store app
                pass
    webbrowser.open(address)


def utc_hour(text):
    when = pd.Timestamp(text)
    return (when.tz_convert("UTC").tz_localize(None) if when.tzinfo else when).floor("h")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--once", action="store_true", help="one forecast, then stop")
    parser.add_argument("--local", action="store_true", help="files only: no Elasticsearch, HDFS or monitoring")
    parser.add_argument("--offline", action="store_true", help="only dataset/, no Internet; implies --once --local")
    parser.add_argument("--as-of", type=utc_hour, metavar="HOUR", help="pretend that it is this hour (UTC), e.g. 2026-12-17T23; implies --once --local")
    parser.add_argument("--open", action="store_true", help="show the page in the browser")
    parser.add_argument("--model", default="", help="folder name in models/pm25_forecast, default: the newest lgbm-*")
    args = parser.parse_args()
    past = args.offline or args.as_of is not None
    local = args.local or past
    now = args.as_of or (last_complete_hour() if args.offline else None)
    state = STATE / f"as-of-{now:%Y-%m-%dT%H}" if past else STATE
    folder = MODELS / args.model if args.model else max(MODELS.glob("lgbm-*/meta.json")).parent      # meta.json is saved last
    forecaster = Forecaster(folder, state, Inputs(json.loads((folder / "meta.json").read_text(encoding="utf-8"))["points"], state, WINDOW_DAYS,
                                                  hdfs=not local, api=not args.offline))
    if args.once or past:
        now = now if past else forecast_inputs.clock().floor("h")
        forecast_hour(forecaster, now, *(() if local else (Elasticsearch(), Hdfs(forecaster))))
        log(f"page: {short(state / 'dashboard.html')}")
        if args.open:
            open_page(state / "dashboard.html")
        return
    serve(forecaster, None if local else Elasticsearch(), None if local else Hdfs(forecaster), int(os.environ.get("FORECAST_MINUTE") or 5))


if __name__ == "__main__":
    main()

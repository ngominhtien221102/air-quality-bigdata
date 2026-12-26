"""The hourly PM2.5 forecast against small stand-ins for Open-Meteo, HDFS and Elasticsearch.

    pip install -r spark/jobs/ml/requirements.txt
    python -m unittest tests/ml/test_forecast.py          (about two minutes, no Docker and no Internet)

fixtures/forecast-2026-12-17T23.json was written by pm25_lightgbm.py, the script that learned and tested the model.
fixtures/inputs-2026-12-17T23.json has the sum of every column that those numbers came from: once dataset/ is exported
with other values for these hours, the two no longer belong together and the numbers are not compared.
"""
import gzip
import importlib.util
import json
import re
import shutil
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, unquote, urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "spark" / "jobs" / "ml"))
try:
    import numpy as np
    import pandas as pd
    import pyarrow  # noqa: F401
    import pm25_model
    pm25_model.load_lightgbm()
except ImportError as missing:
    raise unittest.SkipTest(f"{missing}; pip install -r spark/jobs/ml/requirements.txt")

import forecast_inputs as inputs  # noqa: E402
import forecast_live as live  # noqa: E402
import pm25_lightgbm as train  # noqa: E402
import real_stations as real  # noqa: E402

HOUR = pd.Timestamp("2026-12-17 23:00")
EXPECTED = json.loads((Path(__file__).parent / "fixtures" / "forecast-2026-12-17T23.json").read_text(encoding="utf-8"))
MODEL = live.MODELS / "lgbm-2026-12-25"                                          # the model behind the stored numbers
POINTS = json.loads((MODEL / "meta.json").read_text(encoding="utf-8"))["points"]
TRUTH = inputs.from_dataset(since=HOUR - pd.Timedelta(days=200), until=HOUR + pd.Timedelta(days=2))


def input_sums():
    """The inputs of the forecast at HOUR, one number per column."""
    when = TRUTH.index.get_level_values(0)
    since = when >= HOUR - pd.Timedelta(days=live.WINDOW_DAYS)
    ends = {name: HOUR + live.AHEAD if kind == "wxf" else HOUR for kind, names in inputs.COLUMNS.items() for name in names}
    return {name: round(float(TRUTH.loc[since & (when <= end), name].sum()), 1) for name, end in ends.items()}


SUMS = json.loads((Path(__file__).parent / "fixtures" / "inputs-2026-12-17T23.json").read_text(encoding="utf-8"))
SAME_INPUTS = all(abs(value - SUMS[name]) < 0.2 for name, value in input_sums().items())


class Server:
    """An HTTP server on this computer; `answer(method, path, query, body)` returns (status, content)."""

    def __init__(self, answer):
        self.requests = requests = []

        class Handler(BaseHTTPRequestHandler):
            def handle_any(self):
                url = urlsplit(self.path)
                query = {name: values[0] for name, values in parse_qs(url.query).items()}
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                path = unquote(url.path)
                requests.append((self.command, path, query))
                status, content = answer(self.command, path, query, body)
                content = content if isinstance(content, bytes) else json.dumps(content).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            do_GET = do_PUT = do_POST = handle_any

            def log_message(self, *_):
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.http.server_port}"
        threading.Thread(target=self.http.serve_forever, daemon=True).start()

    def close(self):
        self.http.shutdown()
        self.http.server_close()


class OpenMeteo:
    """Answers like Open-Meteo from the cleaned data in dataset/. `change` may alter a value before it is sent."""

    def __init__(self, change=lambda name, when, values: values):
        self.change, self.fail, self.one_by_one = change, [], False
        self.places = {(s["lat"], s["lon"]): name for name, s in inputs.STATIONS.items()}

    def answer(self, method, path, query, body):
        if self.fail:
            return self.fail.pop(), {"error": True}
        if self.one_by_one and "," in query["latitude"]:
            return 400, {"error": True, "reason": "one place, please"}
        kind = path.strip("/")
        names = inputs.COLUMNS["wx" if kind == "wx_archive" else kind]
        hours = pd.date_range(query["start_date"], pd.Timestamp(query["end_date"]) + pd.Timedelta(hours=23), freq="h")
        found = []
        for lat, lon in zip(query["latitude"].split(","), query["longitude"].split(",")):
            table = TRUTH.xs(self.places[float(lat), float(lon)], level="station_id").reindex(hours)
            hourly = {"time": [f"{t:%Y-%m-%dT%H:%M}" for t in hours]}
            for ours, theirs in names.items():
                values = self.change(ours, hours, table[ours].to_numpy(float) * (1000 if ours == "co" else 1))
                hourly[theirs] = [None if np.isnan(v) else float(v) for v in values]
            found.append({"hourly": hourly})
        return 200, found


class Search:
    """The few Elasticsearch calls that the forecast uses."""

    def __init__(self):
        self.indices = {}

    def answer(self, method, path, query, body):
        name = path.strip("/")
        if method == "PUT" and "/" not in name:
            if name in self.indices:
                return 400, {"error": {"type": "resource_already_exists_exception"}}
            self.indices[name] = {}
        elif name == "_bulk":
            lines = [json.loads(line) for line in body.decode().splitlines()]
            for action, document in zip(lines[::2], lines[1::2]):
                self.indices[action["index"]["_index"]][action["index"]["_id"]] = document
        return 200, {"errors": False, "items": []}


class Hdfs:
    """WebHDFS: the namenode names a datanode, the datanode takes the file."""

    def __init__(self):
        self.files, self.url = {}, None

    def answer(self, method, path, query, body):
        path = path.removeprefix("/webhdfs/v1")
        if path == "/jmx":
            return 200, {"beans": [{"FSState": "Operational", "NumLiveDataNodes": 1}]}
        if query["op"] == "LISTSTATUS":
            found = [{"pathSuffix": name.rsplit("/", 1)[1], "type": "FILE", "length": len(content)}
                     for name, content in self.files.items() if name.rsplit("/", 1)[0] == path]
            return (200, {"FileStatuses": {"FileStatus": found}}) if found else (404, {})
        if query["op"] == "CREATE" and query.get("noredirect") == "true":
            return 200, {"Location": f"{self.url}/webhdfs/v1{path}?op=CREATE&datanode=true"}
        self.files[path] = body
        return 201, b""


class ForecastTest(unittest.TestCase):
    def setUp(self):
        self.state = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.state)
        self.at(HOUR)

    def at(self, hour):
        patch = mock.patch.object(inputs, "clock", lambda: hour + pd.Timedelta(minutes=5))
        patch.start()
        self.addCleanup(patch.stop)

    def serve(self, stand_in):
        server = Server(stand_in.answer)
        self.addCleanup(server.close)
        return server

    def open_meteo(self, **options):
        meteo = OpenMeteo(**options)
        server = self.serve(meteo)
        patch = mock.patch.dict(inputs.URLS, {kind: f"{server.url}/{kind}" for kind in inputs.URLS})
        patch.start()
        self.addCleanup(patch.stop)
        return meteo, server

    def old_dataset(self, until):
        """dataset/ as it was on the day `until`."""
        folder = self.state / "dataset"
        for kind, columns in inputs.COLUMNS.items():
            (folder / kind).mkdir(parents=True)
            part = TRUTH[list(columns)][TRUTH.index.get_level_values(0) < until].reset_index()
            for month, rows in part.groupby(part["event_time"].dt.strftime("%Y-%m")):
                rows.to_parquet(folder / kind / f"{month}.parquet", index=False)
        return folder

    def forecaster(self, dataset=live.ROOT / "dataset", api=False):
        return live.Forecaster(MODEL, self.state, inputs.Inputs(POINTS, self.state, live.WINDOW_DAYS, dataset, hdfs=False, api=api))

    def assert_expected(self, docs):
        self.assertEqual({d["forecast_id"] for d in docs}, set(EXPECTED))
        for d in docs if SAME_INPUTS else ():
            found = [d[k] for k in ("pm25_now", "pm25_pred", "pm25_lo80", "pm25_hi80", "p_unhealthy")]
            np.testing.assert_allclose(found, EXPECTED[d["forecast_id"]], atol=0.02, err_msg=d["forecast_id"])

    @unittest.skipUnless(SAME_INPUTS, "dataset/ has other values for these hours than when the model was tested")
    def test_same_as_the_model_that_was_tested(self):
        docs = live.forecast_hour(self.forecaster(), HOUR)
        self.assert_expected(docs)
        self.assertEqual(len((self.state / "forecast.jsonl").read_text(encoding="utf-8").splitlines()), 100)
        self.assertIn("lgbm-", (self.state / "dashboard.html").read_text(encoding="utf-8"))

    def test_a_month_that_two_files_hold(self):
        folder = self.old_dataset(HOUR)                                          # the team exports a month that dataset/model has too
        (folder / "model").mkdir()
        rows = pd.read_parquet(folder / "wx" / "2026-12.parquet")
        half = rows["event_time"] < pd.Timestamp("2026-12-10")
        rows[half].assign(temp_c=rows["temp_c"] + 1).to_parquet(folder / "model" / "wx-2026-12.parquet", index=False)
        table = inputs.from_dataset(folder)
        self.assertTrue(table.index.is_unique)
        added = (table["temp_c"] - TRUTH["temp_c"].reindex(table.index)).unstack().loc["2026-12-01":]
        np.testing.assert_allclose(added.loc[:"2026-12-09"], 1)
        np.testing.assert_allclose(added.loc["2026-12-10":], 0)

    def test_open_meteo_fills_what_the_dataset_lacks(self):
        meteo, server = self.open_meteo(change=lambda name, when, v: np.where((when > HOUR) & (name == "pm25"), 10.0, v))
        meteo.fail = [500]
        with mock.patch("time.sleep"):
            docs = live.forecast_hour(self.forecaster(self.old_dataset(pd.Timestamp("2026-12-09")), api=True), HOUR)
        self.assert_expected(docs)
        self.assertEqual({d["pm25_cams"] for d in docs}, {10.0})                 # CAMS's own forecast is kept next to ours
        asked = {path: query["start_date"] for _, path, query in server.requests}
        self.assertEqual(asked, {"/aq": "2026-12-06", "/wx": "2026-12-06", "/wxf": "2026-12-06"})

    def test_places_are_asked_one_by_one_when_a_list_is_refused(self):
        meteo, server = self.open_meteo()
        both = inputs.from_api("aq", POINTS, HOUR, HOUR)
        meteo.one_by_one = True
        pd.testing.assert_frame_equal(inputs.from_api("aq", POINTS, HOUR, HOUR), both)
        self.assertEqual(len(server.requests), 1 + 1 + len(POINTS))

    def test_an_issued_forecast_stays_and_its_outcome_is_added(self):
        new_run = {"add": 0.0}

        def change(name, when, values):                                          # the newest hours are provisional
            return values + new_run["add"] * ((when > HOUR - pd.Timedelta(hours=6)) & (name == "pm25"))
        self.open_meteo(change=change)
        search, hdfs = Search(), Hdfs()
        hdfs.url = self.serve(hdfs).url
        forecaster = self.forecaster(api=True)
        with mock.patch.dict("os.environ", ES_URL=self.serve(search).url), mock.patch.object(live.webhdfs, "NAMENODE", hdfs.url):
            sinks = live.Elasticsearch(), live.Hdfs(forecaster)
            first = live.forecast_hour(forecaster, HOUR, *sinks)
            new_run["add"] = 5.0
            later = HOUR + pd.Timedelta(hours=1)
            self.at(later)
            search.indices[live.FORECASTS].popitem()                             # a document that got lost comes back after a restart
            sinks = live.Elasticsearch(), sinks[1]
            second = live.forecast_hour(forecaster, later, *sinks)

        stored, latest = search.indices[live.FORECASTS], search.indices[live.LATEST]
        self.assertEqual(len(stored), 100 * (7 * 24 + 1))                        # a week of replays, then one hour more
        self.assertEqual(sum(not d["is_replay"] for d in stored.values()), 200)
        self.assertEqual({d["issued_at"] for d in latest.values()}, {"2026-12-18T00:00:00Z"})
        self.assertEqual(sorted(latest)[0], "VN-BD-001_h1")
        for before in first:
            after = stored[before["forecast_id"]]
            for field in ("pm25_now", "pm25_pred", "pm25_lo80", "pm25_hi80", "p_unhealthy", "pm25_cams"):
                self.assertEqual(before[field], after[field])
            if before["horizon_h"] == 1:                                         # the hour has passed: outcome known, not final
                truth = TRUTH.loc[(later, before["station_id"]), "pm25"] if before["station_id"] in POINTS else None
                self.assertIsNotNone(after["pm25_actual"])
                self.assertIsNone(after["abs_error"])
                if truth is not None:
                    self.assertAlmostEqual(after["pm25_actual"], truth + 5, places=1)
        past = [d for d in stored.values() if d["target_time"] <= "2026-12-16T23:00:00Z"]
        self.assertTrue(all(d["abs_error"] is not None and d["in_range80"] in (0, 1) for d in past))

        kept = sorted(name for name in hdfs.files if name.startswith("/data/forecast/"))
        self.assertEqual(kept, ["/data/forecast/date=2026-12-17/23.jsonl", "/data/forecast/date=2026-12-18/00.jsonl"])
        self.assertEqual([json.loads(line) for line in hdfs.files[kept[1]].decode().splitlines()], second)
        self.assertEqual(hdfs.files[f"/models/pm25_forecast/{MODEL.name}/h1.npz"], (MODEL / "h1.npz").read_bytes())

    def test_real_results_decide_the_mix_and_the_range(self):
        self.open_meteo(change=lambda name, when, v: np.where((when > HOUR) & (name == "pm25"), 10.0, v))
        forecaster = self.forecaster(api=True)
        hours = pd.date_range(HOUR - pd.Timedelta(days=4), periods=40, freq="h")
        past = pd.MultiIndex.from_product([hours, POINTS, live.HORIZONS], names=["issued", "station_id", "h"]).to_frame(index=False)
        target = past["issued"] + pd.to_timedelta(past["h"], unit="h")
        truth = TRUTH["pm25"].reindex(pd.MultiIndex.from_arrays([target, past["station_id"]])).to_numpy()
        columns = {name: truth for name in ("pm25", "label", "lo80", "hi80", "lo90", "hi90")}
        forecaster.issued = past.assign(**columns, own=truth + 8, cams=truth + 2, pred=truth + 8, raw=np.log1p(truth + 8), scale=10.0,
                                        p=0.5, p_usg=0.5, share=0.0, replay=False, final=True, version="test")
        for d in live.forecast_hour(forecaster, HOUR):
            self.assertEqual((d["cams_share"], d["pm25_pred"], d["pm25_cams"]), (1.0, 10.0, 10.0))      # CAMS was always closer
            self.assertNotEqual(d["pm25_model"], 10.0)
            self.assertLess(d["pm25_hi90"], 10.0)                                # every real forecast was too high by 80% of its scale

    def test_a_restart_in_the_same_hour_repeats_the_forecast(self):
        first = live.forecast_hour(self.forecaster(), HOUR)
        again = live.forecast_hour(self.forecaster(), HOUR)
        self.assertEqual(first, again)

    def test_a_station_without_data_is_left_out(self):
        forecaster = self.forecaster()
        forecaster.inputs.table = TRUTH.drop(index=(HOUR, "VN-DN-001"))
        docs = live.forecast_hour(forecaster, HOUR)
        self.assertEqual({d["station_id"] for d in docs}, {name.split("_")[0] for name in EXPECTED} - {"VN-DN-001"})

    def test_missing_inputs_are_an_error(self):
        forecaster = self.forecaster()
        forecaster.inputs.table = TRUTH[TRUTH.index.get_level_values(0) <= HOUR]
        with self.assertRaisesRegex(RuntimeError, "no PM2.5 for 2026-12-18 05:00 UTC"):
            forecaster.run(HOUR + pd.Timedelta(hours=6))
        forecaster.inputs.table = TRUTH.assign(**{name: np.nan for name in inputs.COLUMNS["wxf"]})
        with self.assertRaisesRegex(RuntimeError, "no horizon had enough inputs"):
            forecaster.run(HOUR)


class TrainingTest(unittest.TestCase):
    def test_a_station_that_is_too_new_is_left_out(self):
        new = TRUTH.xs("VN-LD-001", level="station_id").loc[HOUR - pd.Timedelta(days=20):].assign(station_id="VN-NEW-001")
        grown = pd.concat([TRUTH, new.set_index("station_id", append=True)])
        with mock.patch.object(train, "from_dataset", lambda: grown):
            data, same_cell, pm25, _ = train.read_data()
        self.assertEqual(data.stations, POINTS)
        self.assertEqual({s for point in same_cell for s in (point, *same_cell[point])}, set(pm25))
        self.assertNotIn("VN-NEW-001", pm25)


class RealStationTest(unittest.TestCase):
    """The check at real monitors, with stand-in OpenAQ files."""

    def setUp(self):
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)

    def write(self, location, rows):
        head = "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value"
        lines = [f"{location},1,name,{when},21.0,105.8,{parameter},{unit},{value}" for when, parameter, unit, value in rows]
        (self.folder / f"location-{location}.csv.gz").write_bytes(gzip.compress("\n".join([head, *lines]).encode()))

    def test_measurements_are_cleaned_and_in_utc(self):
        self.write(7441, [("2024-01-02T07:00:00+07:00", "pm25", "µg/m³", 30), ("2024-01-02T07:00:00+07:00", "pm25", "µg/m³", 40),
                          ("2024-01-02T08:00:00+07:00", "pm25", "µg/m³", -999), ("2024-01-02T09:00:00+07:00", "pm10", "µg/m³", 80),
                          ("2024-01-02T10:00:00+07:00", "pm25", "µg/m³", 5000), ("2024-01-02T11:00:00+07:00", "pm25", "µg/m³", 12.5)])
        self.write(225580, [("2024-01-02T07:00:00+07:00", "pm25", "µg/m³", 20)])                    # Bangkok
        table = real.measured(self.folder)
        self.assertEqual(table.to_dict(), {"OAQ-7441": {pd.Timestamp("2024-01-02 00:00"): 35.0, pd.Timestamp("2024-01-02 04:00"): 12.5}})

    def test_the_model_sees_only_what_was_known(self):
        history = inputs.from_dataset(since=pd.Timestamp("2024-01-01"), until=pd.Timestamp("2024-12-31"))
        now, when, seen = pd.Timestamp("2024-06-01 05:00"), history.index.get_level_values(0), {}
        stations = history["pm25"].unstack()[["VN-HN-002", "VN-HCM-001"]].set_axis(["OAQ-7441", "OAQ-3276359"], axis=1) * 1.3
        for bump in (0, 700):
            grid, own = history.copy(), stations.copy()
            grid.loc[when > now - pd.Timedelta(hours=real.CAMS_DELAY), list(inputs.COLUMNS["aq"])] += bump
            own.loc[own.index > now] += bump
            with mock.patch.object(real, "from_dataset", lambda **_: grid), mock.patch.object(real, "measured", lambda _: own):
                data, cells, cell, cams = real.prepare(self.folder)
            row = data.hours.get_loc(now)
            seen[bump] = {(h, name): a[row] for h in (1, 24) for name, a in real.inputs(h, data, cells, cell).items()}
            self.assertEqual(cams[row, 0], grid["pm25"][now, "VN-HN-002"])
        for key, before in seen[0].items():
            np.testing.assert_array_equal(before, seen[700][key], err_msg=str(key))

    def test_a_whole_run(self):
        pm25 = inputs.from_dataset(since=pd.Timestamp("2024-01-01"), until=pd.Timestamp("2024-04-30"))["pm25"].unstack().loc[:"2024-04-30"]
        for location, point, factor in ((7441, "VN-HN-002", 1.4), (3276359, "VN-HCM-001", 0.7)):
            self.write(location, [(f"{hour + pd.Timedelta(hours=7):%Y-%m-%dT%H:%M:%S}+07:00", "pm25", "µg/m³", round(value * factor, 1))
                                  for hour, value in pm25[point].items()])
        out = self.folder / "SUMMARY.md"
        real.main(["--no-download", "--files", str(self.folder), "--horizons", "3", "--test", "2024-04-01", "--out", str(out)])
        row = next(line for line in out.read_text(encoding="utf-8").splitlines() if line.startswith("| 3 giờ"))
        hours, *errors = [float(cell.replace(",", ".")) for cell in row.split("|")[2:-1]]
        self.assertEqual((hours, len(errors)), (2 * (30 * 24 - 3), len(real.WAYS)))
        error = dict(zip(real.WAYS, errors))
        self.assertLess(error["model + CAMS"], error["giữ nguyên"])                # the stand-in stations follow CAMS exactly


class KibanaTest(unittest.TestCase):
    FOLDER = ROOT / "kibana"

    def test_the_dashboard_uses_fields_that_exist(self):
        objects = [json.loads(line) for line in (self.FOLDER / "forecast.ndjson").read_text(encoding="utf-8").splitlines()]
        text = json.dumps(objects).replace("\\", "")
        used = set(re.findall(r'"(?:sourceField|fieldName|timeFieldName|sortField|geoField|topHitsSplitField)": "(\w+)"', text))
        used |= {name for query in re.findall(r'"query": "([^"{}]+)"', text) for name in re.findall(r"(\w+) :", query)}
        used |= {name for names in re.findall(r'"(?:columns|tooltipProperties)": (\[[^\]{}]+\])', text) for name in json.loads(names)}
        self.assertGreater(len(used), 20)
        self.assertEqual(used - set(live.MAPPING), set())
        known = {o["id"] for o in objects}
        self.assertEqual({r["id"] for o in objects for r in o["references"]} - known, set())

    def test_import_keeps_a_dashboard_that_is_already_there(self):
        sent = []

        def answer(method, path, query, body):
            if path.endswith("/_find"):
                return 200, {"saved_objects": [{"id": "aq-dashboard"}]}
            if path.endswith("/_import"):
                sent.append(re.findall(rb'"type":"dashboard","id":"([\w-]+)"', body)[0].decode())
            return 200, {"success": True, "successCount": 5}

        server = Server(answer)
        self.addCleanup(server.close)
        with mock.patch.dict("os.environ", KIBANA_URL=server.url, ELASTIC_PASSWORD="x"):
            spec = importlib.util.spec_from_file_location("import_dashboard", self.FOLDER / "import_dashboard.py")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            module.main()
            self.assertEqual(sent, ["aq-forecast-dashboard"])
            with mock.patch.dict("os.environ", KIBANA_OVERWRITE="1"):
                module.main()
        self.assertEqual(sent[1:], ["aq-dashboard", "aq-forecast-dashboard"])


if __name__ == "__main__":
    unittest.main()

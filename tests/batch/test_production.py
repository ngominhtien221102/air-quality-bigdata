import argparse
import datetime as dt
import gzip
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest import mock
from urllib.error import HTTPError

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "spark/jobs/batch"))
import daily
import export_dataset
import iceberg_sync
import publish_production as production
import recent
import webhdfs


def write(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == ".gz":
        text = "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value\n" + "\n".join(rows)
        path.write_bytes(gzip.compress(text.encode()))
    else:
        path.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")


def oaq(stamp, value, sensor=1, location=7441):
    return f'{location},{sensor},x,{stamp},0,0,pm25,µg/m³,{value}'


class PlanTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.data = Path(tmp.name)
        hours = [f"2024-02-{d:02}T{h:02}:00:00Z" for d in range(1, 30) for h in range(24)]
        base = dict(station_id="VN-HN-001", country="VN", source="open_meteo")
        write(self.data / "openmeteo/aq/VN_a.jsonl",
              [dict(base, event_time=t, pm25=20) for t in hours[:-1]] + [dict(base, event_time=hours[-1], no2=1)])
        write(self.data / "openmeteo/aq/VN_b.jsonl", [dict(base, event_time=hours[0], pm25=20)])
        write(self.data / "openmeteo/wx/VN_a.jsonl", [dict(base, event_time=t) for t in hours])

    def plan(self, *live):
        files = {f"/data/raw/live_aq/{i}/part-0": [json.dumps(r) for r in rows] for i, rows in enumerate(live)}
        return production.make_plan(lambda kind: production.read_local(self.data, kind), files)

    def openaq(self, *rows, location=7441):
        write(self.data / f"openaq/raw/country=VN/locationid={location}/location-{location}-20240201.csv.gz", rows)

    def test_counts_and_months(self):
        self.openaq(oaq("2024-02-01T06:00:00+07:00", 5),
                    oaq("2024-02-01T07:00:00+07:00", 5), oaq("2024-02-01T07:00:00+07:00", 9, sensor=2),
                    oaq("2024-02-01T08:00:00+07:00", -999))
        self.openaq(oaq("2024-02-01T07:00:00+07:00", 5, location=8118), location=8118)
        plan = self.plan()
        self.assertEqual(plan["partitions"], [["VN", "2024-02", []]])
        self.assertEqual(plan["rows"], {"VN 2024-02": {"open_meteo": 696, "openaq": 1}})
        self.assertEqual(plan["live"], {})
        self.assertEqual(plan["weather"], {"VN 2024-02": ["VN-HN-001"]})
        scope = plan["scope"]
        self.assertEqual((scope["start"], scope["end"]), ("2024-02-01", "2024-03-01"))
        self.assertEqual(scope["counts"], {"OAQ-7441": [1] + [0] * 23, "VN-HN-001": [29] * 23 + [28]})

    def test_missing_source_and_incomplete_weather(self):
        write(self.data / "openmeteo/wx/VN_a.jsonl",
              [dict(station_id="VN-HN-001", country="VN", event_time="2024-02-01T00:00:00Z")])
        plan = self.plan()
        self.assertEqual(plan["partitions"], [["VN", "2024-02", ["openaq"]]])
        self.assertEqual(plan["weather"], {})

    def test_live_readings(self):
        reading = dict(station_id="VN-HN-001", country="VN", source="open_meteo", is_simulated=False, pm25=30)
        march = dict(reading, event_time="2024-03-01T00:00:00Z")
        plan = self.plan(
            [march, dict(march, pm25=None, no2=4), dict(reading, event_time="2024-03-01T01:00:00Z", pm25=None, no2=4)],
            [dict(reading, event_time="2024-03-01T02:00:00Z", is_simulated=True),
             dict(reading, event_time="2024-03-01T03:00:00Z", source="waqi_api", station_id="VN-HN-001-WAQI")],
            [dict(march, pm25=None, no2=4), dict(reading, event_time="2024-02-29T23:00:00Z")])
        self.assertEqual(plan["partitions"], [["VN", "2024-02", ["openaq"]], ["VN", "2024-03", ["openaq"]]])
        self.assertEqual(plan["rows"], {"VN 2024-02": {"open_meteo": 696}, "VN 2024-03": {"open_meteo": 2}})
        first, _, third = (f"hdfs://namenode:9000/data/raw/live_aq/{i}/part-0" for i in range(3))
        self.assertEqual(plan["live"], {"VN 2024-02": [third], "VN 2024-03": [first, third]})
        self.assertEqual(plan["scope"]["end"], "2024-04-01")
        self.assertEqual(plan["scope"]["counts"], {"VN-HN-001": [30] + [29] * 22 + [28]})


class MemoryTests(unittest.TestCase):
    def test_a_full_computer_is_refused(self):
        meminfo = "MemTotal:        8004000 kB\nMemAvailable:     512000 kB\n"
        with mock.patch.object(production, "docker", return_value=meminfo), \
                mock.patch.object(production, "INSIDE", False), \
                self.assertRaisesRegex(SystemExit, "Only 500 MB"):
            production.free_resources(1)


class HdfsTests(unittest.TestCase):
    def test_files_by_kind(self):
        live = "/data/raw/live_aq/date=2026-12-25/0.1-9/part-00000-x-c000.txt"
        openaq = "/data/raw/openaq/country=VN/location-7441-20240201.csv.gz"
        remote = dict.fromkeys([live, openaq, "/data/raw/openaq/country=VN/location-1-20240201.csv.gz",
                                "/data/raw/openmeteo_aq/VN_a.jsonl", "/data/raw/openmeteo_aq/notes.txt"], 1)
        self.assertEqual(production.hdfs_files(remote, "live"), [live])
        self.assertEqual(production.hdfs_files(remote, "openaq"), [openaq])
        self.assertEqual(production.hdfs_files(remote, "open_meteo"), ["/data/raw/openmeteo_aq/VN_a.jsonl"])

    def test_listing_skips_unfinished_files(self):
        folders = {"/a": [("DIRECTORY", "x"), ("DIRECTORY", "_temporary")],
                   "/a/x": [("FILE", "part-0"), ("FILE", "_SUCCESS"), ("FILE", ".part-0.crc")]}

        def call(path, _op):
            if path not in folders:
                raise HTTPError(path, 404, "not found", None, None)
            items = [{"type": kind, "pathSuffix": name, "length": 5} for kind, name in folders[path]]
            return io.BytesIO(json.dumps({"FileStatuses": {"FileStatus": items}}).encode())

        with mock.patch.object(webhdfs, "wait_ready"), mock.patch.object(webhdfs, "call", call):
            self.assertEqual(webhdfs.listing(["/a", "/missing"]), {"/a/x/part-0": 5})

    def test_read(self):
        content = {"/a.jsonl": "một\r\nhai\u2028ba\n".encode(), "/b.csv.gz": gzip.compress(b"1\n2")}
        with mock.patch.object(webhdfs, "call", lambda path, _op: io.BytesIO(content[path])):
            self.assertEqual(list(webhdfs.read(content)), ["một", "hai\u2028ba", "1", "2"])
            self.assertEqual(webhdfs.read_each(["/b.csv.gz"]), {"/b.csv.gz": ["1", "2"]})


class RecentTests(unittest.TestCase):
    def test_documents(self):
        reading = dict(station_id="VN-HN-001", country="VN", source="open_meteo", is_simulated=False,
                       event_time="2026-12-25T09:00:00Z", pm25=30, pm10=40)
        rows = [reading, dict(reading, event_time="2026-12-25T09:30:00Z", pm25=10, pm10=None),
                dict(reading, station_id="VN-HP-001", is_simulated=True), dict(reading, station_id="VN-CT-001", pm25=None),
                dict(reading, station_id="VN-DN-001", source="waqi_api"), dict(reading, station_id="VN-X"), {}, 5]
        found = recent.documents([json.dumps(r) for r in rows] + ["broken"])
        self.assertEqual(list(found), ["VN-HN-001_2026-12-25T09:00:00Z"])
        document, = found.values()
        self.assertEqual((document["pm25"], document["pm10"], document["country"]), (20, 40, "VN"))

    def test_only_missing_hours_are_added(self):
        def answer(*statuses):
            return {"items": [{"create": {"_id": str(i), "status": s}} for i, s in enumerate(statuses)]}

        with mock.patch.object(recent.hourly_es, "request", return_value=answer(201, 409)) as request:
            self.assertEqual(recent.add({"a": {}, "b": {}}), 1)
            self.assertIn("require_alias=true", request.call_args[0][1])
            self.assertIn(b'{"create": {"_id": "a"}}', request.call_args[0][2])
            self.assertEqual(recent.add({}), 0)
        with mock.patch.object(recent.hourly_es, "request", return_value=answer(404)):
            with self.assertRaises(RuntimeError):
                recent.add({"a": {}})

    def test_a_failure_does_not_stop_the_daily_loop(self):
        with mock.patch("builtins.print"):
            for problem in (OSError("down"), SystemExit("HDFS is not ready")):
                with mock.patch.object(recent, "publish", side_effect=problem):
                    self.assertFalse(daily.add_recent())
            with mock.patch.object(recent, "publish", return_value=3):
                self.assertTrue(daily.add_recent())


class ExportTests(unittest.TestCase):
    def test_only_changed_data_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            def pages(data, footer):
                path = Path(tmp, "x.parquet")
                path.write_bytes(data + footer + len(footer).to_bytes(4, "little") + b"PAR1")
                return export_dataset.pages(path)

            self.assertEqual(pages(b"PAR1data", b"plain,rle"), pages(b"PAR1data", b"rle,plain"))
            self.assertNotEqual(pages(b"PAR1data", b"plain,rle"), pages(b"PAR1more", b"plain,rle"))


class IcebergTests(unittest.TestCase):
    def test_each_computer_needs_its_own_catalog_name(self):
        for name in ("", "x", "Lake-1", "lake; DROP"):
            with self.subTest(name=name), mock.patch.dict(os.environ, {"ICEBERG_CATALOG": name}), \
                    mock.patch.object(iceberg_sync.subprocess, "run") as run:
                with self.assertRaisesRegex(SystemExit, "ICEBERG_CATALOG"):
                    iceberg_sync.launch(argparse.Namespace(catalog=None))
                run.assert_not_called()


class DailyTests(unittest.TestCase):
    def test_due_once_a_day_and_after_a_missed_run(self):
        at = dt.time(7, 30)

        def moment(day, hour, minute=0):
            return dt.datetime(2026, 12, day, hour, minute, tzinfo=daily.VIETNAM)

        self.assertTrue(daily.due(None, moment(25, 15), at))
        self.assertFalse(daily.due(moment(25, 7, 30), moment(25, 23), at))
        self.assertFalse(daily.due(moment(25, 15), moment(26, 7, 29), at))
        self.assertTrue(daily.due(moment(25, 15), moment(26, 7, 30), at))
        self.assertTrue(daily.due(moment(20, 7, 30), moment(25, 6), at))

    def test_retries(self):
        for results, expected, pauses in (([True], True, []), ([False, True], True, [600]),
                                          ([False] * 3, False, [600, 1800])):
            with self.subTest(results=results), mock.patch("builtins.print"):
                slept, left = [], iter(results)
                self.assertEqual(daily.run_with_retries(lambda: next(left), slept.append), expected)
                self.assertEqual((slept, list(left)), (pauses, []))

    @unittest.skipIf(os.name == "nt", "needs Linux")
    def test_a_run_that_hangs_is_stopped(self):
        start = time.monotonic()
        with mock.patch("builtins.print"), mock.patch.object(daily, "LIMIT", 1), \
                mock.patch.object(daily, "COMMAND", ["sh", "-c", "sleep 60 & sleep 60"]):
            self.assertFalse(daily.publish())
        self.assertLess(time.monotonic() - start, 10)


if __name__ == "__main__":
    unittest.main()

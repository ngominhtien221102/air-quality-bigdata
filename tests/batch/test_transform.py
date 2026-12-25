import json
import unittest

from spark.jobs.batch import job


class TransformTests(unittest.TestCase):
    def meteo(self, **changes):
        d = dict(source="open_meteo", station_id="VN-HN-001",
                 event_time="2024-01-01T00:00:00Z", pm25=10)
        d.update(changes)
        return list(job.parse("open_meteo", json.dumps(d), "VN", "2024-01"))

    def test_units(self):
        for p, v, unit, expected in [("co", 320, "µg/m³", .32), ("co", 1, "mg/m3", 1),
                                     ("pm25", .02, "mg/m³", 20), ("o3", 3, "μg/m³", 3)]:
            self.assertEqual(job.measure(p, v, unit), expected)
        for unit in ("ppm", "ppb"):
            with self.assertRaisesRegex(ValueError, "unsupported_unit"):
                job.measure("co", 1, unit)

    def test_invalid_values(self):
        for value in (-1, "NaN", "inf", "-Infinity", 1001, "bad"):
            with self.assertRaisesRegex(ValueError, "invalid_value"):
                job.measure("pm25", value, "ug/m3")
        self.assertEqual(job.measure("pm25", 1000, "ug/m3"), 1000)

    def test_time(self):
        for stamp in ("broken", "2024-01-02T12:00:00", "2024-02-30T00:00:00Z"):
            self.assertEqual(self.meteo(event_time=stamp)[0][-1], "invalid_time")
        self.assertEqual(self.meteo(event_time="2024-01-01T00:00:00+07:00"), [])
        self.assertEqual(self.meteo(event_time="2024-02-01T01:00:00+07:00")[0][1][2].day, 31)

    def test_missing(self):
        self.assertEqual(self.meteo(station_id="OAQ-7441")[0][-1], "unknown_station")
        self.assertEqual(self.meteo(pm25=None)[0][-1], "no_measurements")
        partial, valid = self.meteo(pm25=-1, pm10=42)
        self.assertEqual(partial[0], "partial")
        result, _ = job.resolve((valid[1], [valid[2]]))
        self.assertEqual((result[8], result[9], result[-2]), (None, 42, None))

    def test_live(self):
        reading = dict(source="open_meteo", station_id="VN-HN-001", event_time="2024-01-01T00:00:00Z", pm25=30,
                       is_simulated=False)

        def live(**changes):
            return list(job.parse("open_meteo", json.dumps(dict(reading, **changes)), "VN", "2024-01", job.live_meteo))

        (status, key, row), = live()
        self.assertEqual((status, key[0], row), ("ok", "open_meteo", ("live", {"pm25": 30.0})))
        self.assertEqual(live(source="waqi_api"), [])
        self.assertEqual(live(is_simulated=True)[0][-1], "invalid_source")
        (_, _, downloaded), = self.meteo()
        result, duplicates = job.resolve((key, iter([row, downloaded, row])))
        self.assertEqual((result[8], result[-1], duplicates), (10, 0, 0))
        result, duplicates = job.resolve((key, iter([row, row])))
        self.assertEqual((result[8], result[-1], duplicates), (30, 0, 1))

    def test_sensors(self):
        rows = []
        for sensor, value in [(1, 10), (1, 10), (1, 30), (2, 10), (3, 10)]:
            raw = f"7441,{sensor},HN,2024-01-01T07:00:00+07:00,21,105,pm25,ug/m3,{value}"
            event, = job.parse("openaq", raw, "VN", "2024-01")
            self.assertEqual(event[2][0], str(sensor))
            rows.append(event[2])
        result, duplicates = job.resolve((event[1], reversed(rows)))
        self.assertEqual((result[8], result[-1], duplicates), (40/3, 1, 1))

    def test_publication(self):
        with self.assertRaisesRegex(ValueError, "confirm-complete"):
            job.run(None, "VN", "2024-01", "all", None, shrink=True)
        with self.assertRaisesRegex(ValueError, "sandbox required"):
            job.run(None, "VN", "2024-01", "openaq", None, confirm_complete=True)
        job.require_confirmation(None, True)
        with self.assertRaises(ValueError):
            job.check_counts({}, {}, True)


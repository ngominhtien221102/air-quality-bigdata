import json
import math
import unittest

from spark.jobs.batch.weather_core import FIELDS, classify, measurement, parse, resolve, utc_hour


def raw(**changes):
    data = dict(city="Hanoi", station_id="VN-HN-001", country="VN", lat=21.0285, lon=105.8542,
                event_time="2024-02-01T06:00:00+07:00", temp_c=18.0, humidity_pct=97,
                wind_speed_ms=1.3611, wind_dir_deg=73, precip_mm=0.0, source="open_meteo")
    data.update(changes)
    return json.dumps(data)


class WeatherTests(unittest.TestCase):
    def test_boundary(self):
        key, _, _ = parse(raw(), "VN", "2024-01")
        self.assertEqual(key[1].isoformat(), "2024-01-31T23:00:00+00:00")
        self.assertIsNone(parse(raw(), "VN", "2024-02"))
        for stamp in ("2024-01-01", "2024-01-01T00:00:00", "2024-02-30T00:00:00Z",
                      "2024-01-01T00:01:00Z", "2024-01-01T00:00:00+29:00"):
            with self.assertRaises(ValueError):
                utc_hour(stamp)

    def test_wind_and_partial(self):
        values = parse(raw(temp_c=None, humidity_pct=101, pressure=1), "VN", "2024-01")
        self.assertEqual(values[1], (None,None,1.3611,73.,0.))
        self.assertEqual(values[2], ["unsupported:pressure","invalid_range:humidity_pct"])
        self.assertEqual(measurement("wind_dir_deg", 360), 360.)
        self.assertEqual(measurement("temp_c", -45), -45.)
        for name in FIELDS:
            for v in (math.nan, math.inf, -math.inf, True, "3"):
                with self.assertRaises(ValueError):
                    measurement(name, v)
        for name, v in zip(FIELDS, [-274,-1,-2,361,-1]):
            with self.assertRaises(ValueError):
                measurement(name, v)

    def test_bad_rows(self):
        for line, reason in [("{", "invalid_json"), ('{"a":1,"a":2}', "duplicate_json_field"),
                             ("[]", "invalid_record"), (raw(source="simulator"), "invalid_source"),
                             (raw(station_id="OAQ-7441"), "unknown_station"),
                             (raw(country="TH"), "metadata_mismatch:country"),
                             (raw(city="Other"), "metadata_mismatch:city"),
                             (raw(lat=20.), "metadata_mismatch:lat"),
                             (raw(**dict.fromkeys(FIELDS)), "no_measurements")]:
            row = classify(line, "VN", "2024-01")
            self.assertEqual((row[0],row[-1]), ("full",reason))

    def test_overlap(self):
        first = [raw(), raw(event_time="2024-01-30T01:00:00Z")]
        second = [raw(event_time="2024-01-31T23:00:00Z"), raw(temp_c=None)]
        by_key = {}
        for line in first + second:
            key, values, _ = parse(line, "VN", "2024-01")
            by_key.setdefault(key, []).append(values)
        self.assertEqual(len(by_key), 2)
        overlap = next(rows for rows in by_key.values() if len(rows)==3)
        self.assertEqual(resolve(overlap), (overlap[0], 1, []))
        overlap.append(parse(raw(temp_c=20), "VN", "2024-01")[1])
        self.assertEqual(resolve(overlap), (None, 1, ["temp_c"]))
        self.assertEqual(resolve(overlap[::-1]), resolve(overlap))

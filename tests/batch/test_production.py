"""The production plan is counted from local files, without Spark or Docker."""
import gzip
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "spark/jobs/batch"))
import publish_production as production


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
        write(self.data / "openmeteo/aq/VN_b.jsonl", [dict(base, event_time=hours[0], pm25=20)])  # duplicate
        write(self.data / "openmeteo/wx/VN_a.jsonl", [dict(base, event_time=t) for t in hours])

    def openaq(self, *rows, location=7441):
        write(self.data / f"openaq/raw/country=VN/locationid={location}/location-{location}-20240201.csv.gz", rows)

    def test_counts_and_months(self):
        self.openaq(oaq("2024-02-01T06:00:00+07:00", 5),   # still January in UTC
                    oaq("2024-02-01T07:00:00+07:00", 5), oaq("2024-02-01T07:00:00+07:00", 9, sensor=2),
                    oaq("2024-02-01T08:00:00+07:00", -999))
        self.openaq(oaq("2024-02-01T07:00:00+07:00", 5, location=8118), location=8118)  # retired station
        plan = production.make_plan(self.data)
        self.assertEqual(plan["partitions"], [["VN", "2024-02", []]])
        self.assertEqual(plan["weather"], {"VN 2024-02": ["VN-HN-001"]})
        scope = plan["scope"]
        self.assertEqual((scope["start"], scope["end"]), ("2024-02-01", "2024-03-01"))
        self.assertEqual(scope["counts"], {"OAQ-7441": [1] + [0] * 23, "VN-HN-001": [29] * 23 + [28]})

    def test_missing_source_and_incomplete_weather(self):
        write(self.data / "openmeteo/wx/VN_a.jsonl",
              [dict(station_id="VN-HN-001", country="VN", event_time="2024-02-01T00:00:00Z")])
        plan = production.make_plan(self.data)
        self.assertEqual(plan["partitions"], [["VN", "2024-02", ["openaq"]]])
        self.assertEqual(plan["weather"], {})


if __name__ == "__main__":
    unittest.main()

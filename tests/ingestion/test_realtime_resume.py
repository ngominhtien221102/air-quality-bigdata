import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from ingestion import fetch_realtime_api as live

STATION = {"station_id": "VN-HN-001", "country": "VN", "city": "Hanoi", "lat": 21.0285, "lon": 105.8542}
AQ, WX = ("open_meteo_rt_aq", "VN-HN-001"), ("open_meteo_rt_wx", "VN-HN-001")
UNITS = {"wind_speed_10m": "km/h"}


def at(hour):
    return f"2026-12-26T{hour:02}:00:00Z"


class Api:
    def __init__(self, now, history=True):
        self.now, self.history, self.history_calls = now, history, 0

    def __call__(self, url):
        fields = live.AQ_FIELDS if "air-quality" in url else live.WX_FIELDS
        if "hourly=" not in url:
            return {"current": {"time": f"2026-12-26T{self.now:02}:00", **{f: self.now for f in fields.split(",")}},
                    "current_units": UNITS}
        self.history_calls += 1
        if not self.history:
            raise OSError("no network")
        hours = range(24)
        return {"hourly": {"time": [f"2026-12-26T{h:02}:00" for h in hours],
                           **{f: list(hours) for f in fields.split(",")}}, "hourly_units": UNITS}


class Producer:
    def __init__(self, refuse=()):
        self.refuse, self.sent = refuse, []

    def send(self, topic, key, value):
        self.sent.append((topic, value["event_time"]))
        failed = value["event_time"] in self.refuse
        return mock.Mock(get=mock.Mock(side_effect=OSError("not acknowledged") if failed else None))

    def flush(self):
        pass

    def hours(self, topic):
        return [time for name, time in self.sent if name == topic]


class ResumeTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.state = Path(folder.name) / "state" / "live.json"
        for target in (mock.patch.object(live, "Telemetry"), mock.patch.object(live.time, "sleep"),
                       mock.patch("builtins.print")):
            target.start()
            self.addCleanup(target.stop)

    def cycle(self, api, producer):
        """One cycle of a freshly started process: only the file carries over."""
        cursors = live.load_cursors_file(self.state)
        with mock.patch.object(live, "fetch_json", api):
            failures = live.run_cycle([STATION], producer, "", False, False, cursors, self.state)
        return failures, live.load_cursors_file(self.state)

    def test_first_start_sends_only_the_current_hour(self):
        api, producer = Api(8), Producer()
        self.assertEqual(self.cycle(api, producer), (0, {AQ: at(8), WX: at(8)}))
        self.assertEqual(producer.sent, [("raw.aq", at(8)), ("raw.wx", at(8))])
        self.assertEqual(api.history_calls, 0)

    def test_restart_sends_the_missed_hours_in_order_and_no_forecast(self):
        self.cycle(Api(8), Producer())
        producer = Producer()
        self.assertEqual(self.cycle(Api(11), producer), (0, {AQ: at(11), WX: at(11)}))
        for topic in ("raw.aq", "raw.wx"):
            self.assertEqual(producer.hours(topic), [at(9), at(10), at(11)])

    def test_missed_hours_of_all_stations_are_sent_oldest_first(self):
        other = {**STATION, "station_id": "VN-HCM-001", "city": "Ho Chi Minh City"}
        cursors = {("open_meteo_rt_aq", s["station_id"]): at(8) for s in (STATION, other)}
        producer = Producer()
        with mock.patch.object(live, "fetch_json", Api(11)):
            live.run_cycle([STATION, other], producer, "", False, False, cursors, self.state)
        self.assertEqual(producer.hours("raw.aq"), [at(h) for h in (9, 9, 10, 10, 11, 11)])

    def test_same_or_next_hour_needs_no_history(self):
        self.cycle(Api(8), Producer())
        same, following, api = Producer(), Producer(), Api(9)
        self.cycle(Api(8), same)
        self.cycle(api, following)
        self.assertEqual(same.sent, [])
        self.assertEqual(following.hours("raw.aq"), [at(9)])
        self.assertEqual(api.history_calls, 0)

    def test_history_failure_sends_the_current_hour_and_retries(self):
        self.cycle(Api(8), Producer())
        producer = Producer()
        failures, cursors = self.cycle(Api(11, history=False), producer)
        self.assertEqual((failures, cursors), (2, {AQ: at(8), WX: at(8)}))
        self.assertEqual(producer.hours("raw.aq"), [at(11)])
        producer = Producer()
        self.assertEqual(self.cycle(Api(11), producer), (0, {AQ: at(11), WX: at(11)}))
        self.assertEqual(producer.hours("raw.aq"), [at(9), at(10), at(11)])

    def test_cursor_stops_before_an_undelivered_hour(self):
        self.cycle(Api(8), Producer())
        self.assertEqual(self.cycle(Api(11), Producer(refuse=[at(10)]))[1], {AQ: at(9), WX: at(9)})

    def test_backfill_is_limited(self):
        with mock.patch.object(live, "fetch_json", Api(11)), mock.patch.object(live, "MAX_BACKFILL", live.dt.timedelta(hours=3)):
            found = live.fetch_openmeteo_missed_aq(STATION, "2025-01-01T00:00:00Z", at(11))
        self.assertEqual([rec["event_time"] for rec in found], [at(9), at(10)])


if __name__ == "__main__":
    unittest.main()

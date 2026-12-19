import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path("spark/jobs").resolve()))
from batch import hourly_es as es
from batch.hourly_document import serialize


class HourlyTests(unittest.TestCase):
    def test_shape_and_id(self):
        row = dict(source="open_meteo", station_id="VN-HN-001", city="Hanoi", region="NORTH",
                   country="VN", lat=21., lon=105., hour_ts="2024-01-31T23:00:00Z",
                   pm25=12., pm10=None, aqi=400)
        key, doc = serialize(row)
        self.assertEqual(key, "VN-HN-001_2024-01-31T23:00:00Z")
        self.assertEqual(set(doc), set(es.FIELDS))
        self.assertEqual(doc["location"], {"lat":21., "lon":105.})
        self.assertIsNone(doc["pm10"])
        self.assertEqual(doc["aqi"], 50)
        self.assertEqual(serialize(row), (key, doc))
        self.assertNotEqual(serialize(dict(row, station_id="OAQ-7441"))[0], key)
        self.assertNotEqual(serialize(dict(row, hour_ts="2024-02-01T00:00:00Z"))[0], key)

    def test_target_and_bounds(self):
        with self.assertRaises(ValueError):
            es.send_batch("aqi_batch_hourly", [("x", {})])
        with self.assertRaises(ValueError):
            es.send_batch(es.Sandbox().name, [("x", {})]*501)
        with self.assertRaises(RuntimeError):
            es.Sandbox().publish([])

    def test_partial_bulk(self):
        name = es.Sandbox().name
        pairs = [("a", {}), ("b", {})]

        def item(key, status):
            return {"index":{"_index":name, "_id":key, "status":status}}

        ok = item("a", 201)
        for items in ([ok], [ok, item("b", 400)], [ok, item("a", 200)]):
            with self.assertRaises(RuntimeError):
                es.inspect_items({"errors":False, "items":items}, pairs, name)
        partial = {"errors":True, "items":[ok, item("b", 429)]}
        with patch.object(es.time, "sleep"), patch.object(es, "request", side_effect=[
                partial, {"errors":False, "items":[item("b", 200)]}]) as request:
            es.send_batch(name, pairs)
            lines = request.call_args.args[2].splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(json.loads(lines[0])["index"]["_id"], "b")
        with patch.object(es.time, "sleep"), patch.object(es, "request", return_value={
                "errors":True, "items":[item("a", 503)]}) as request:
            with self.assertRaisesRegex(RuntimeError, "exhausted"):
                es.send_batch(name, pairs[:1])
            self.assertEqual(request.call_count, 5)

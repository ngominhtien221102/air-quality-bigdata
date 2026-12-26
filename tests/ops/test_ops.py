import datetime as dt
import json
import os
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
for folder in ("spark/jobs", "monitoring", "backup"):
    sys.path.insert(0, str(ROOT / folder))

import backup
import monitor
from otel_lite import Telemetry
from speed import telemetry as speed

NOW = dt.datetime(2026, 12, 23, 8, 0, tzinfo=dt.timezone.utc)


class Server:

    def __init__(self, status=200):
        self.requests = requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                requests.append((self.path, json.loads(body)))
                self.send_response(status)
                self.end_headers()
                self.wfile.write(b"{}")

            def log_message(self, *_):
                pass

        self.http = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.http.server_port}"

    def __enter__(self):
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *_):
        self.http.shutdown()
        self.http.server_close()


class TelemetryTest(unittest.TestCase):
    def test_payload(self):
        with Server() as server:
            self.assertTrue(Telemetry("t", server.url).metrics([("a", 1, {"q": "x"}), ("b", None, {})]))
        path, body = server.requests[0]
        self.assertEqual(path, "/v1/metrics")
        metrics = body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
        self.assertEqual([m["name"] for m in metrics], ["a"])
        self.assertEqual(metrics[0]["gauge"]["dataPoints"][0]["asDouble"], 1.0)

    def test_never_raises(self):
        with mock.patch("sys.stderr"):
            self.assertFalse(Telemetry("t", "http://127.0.0.1:1").metrics([("a", 1, {})]))
        self.assertFalse(Telemetry("t", "").log("ERROR", "x"))


class StreamTest(unittest.TestCase):
    def test_no_progress_yet(self):
        self.assertEqual(speed.query_points("q", None, NOW), [("aq.stream.running", 1, {"query": "q"})])

    def test_progress(self):
        points = {name: value for name, value, _ in speed.query_points("q", {
            "timestamp": "2026-12-23T07:59:30.000Z", "inputRowsPerSecond": float("nan"),
            "sources": [{"metrics": {"maxOffsetsBehindLatest": "42"}}], "durationMs": {"triggerExecution": 1500},
            "eventTime": {"watermark": "1970-01-01T00:00:00.000Z"}}, NOW)}
        self.assertEqual(points["aq.stream.offsets_behind"], 42)
        self.assertEqual(points["aq.stream.batch_seconds"], 1.5)
        self.assertEqual(points["aq.stream.progress_age_seconds"], 30)
        self.assertIsNone(points["aq.stream.watermark_age_seconds"])
        self.assertIsNone(points["aq.stream.input_rate"])

    def test_counts_are_not_lost_when_a_send_fails(self):
        sender, totals = mock.Mock(), {"ok": 10}
        reporter = speed.StreamReporter(sender, totals)

        def sent(success):
            sender.metrics.return_value = success
            reporter.report([])
            return sender.metrics.call_args[0][0][0][1]

        self.assertEqual(sent(False), 10)
        totals["ok"] = 15
        self.assertEqual(sent(True), 15)
        totals["ok"] = 18
        self.assertEqual(sent(True), 3)


class WarningTest(unittest.TestCase):
    def play(self, *rounds, ok=True, step=60):
        sent, active = [], {}

        def send(rule, state, _message):
            sent.append((rule, state))
            return ok

        for i, problems in enumerate(rounds):
            active = monitor.update(active, problems, 1000 + i * step, send)
        return sent

    def test_one_bad_round_is_ignored(self):
        self.assertEqual(self.play({"disk": "x"}, {}), [])

    def test_sent_once_then_cleared(self):
        bad = {"disk": "x"}
        self.assertEqual(self.play(bad, bad, bad, bad, {}, {}), [("disk", "warning"), ("disk", "cleared")])

    def test_repeats_after_twelve_hours(self):
        bad = {"disk": "x"}
        self.assertEqual(len(self.play(bad, bad, bad, step=12 * 3600)), 2)

    def test_retried_when_delivery_fails(self):
        bad = {"disk": "x"}
        self.assertEqual(len(self.play(bad, bad, bad, ok=False)), 2)

    def test_losing_elasticsearch_clears_nothing(self):
        bad, blind = {"disk": "x"}, {"elasticsearch": "down"}
        self.assertEqual(self.play(bad, bad, blind, bad), [("disk", "warning")])

    def test_telegram(self):
        with Server() as server, mock.patch.object(monitor, "TELEGRAM", server.url), \
                mock.patch.dict(os.environ, TELEGRAM_BOT_TOKEN="123:abc", TELEGRAM_CHAT_ID="7"):
            self.assertEqual(list(monitor.channels()), ["telegram"])
            monitor.send_telegram("hello")
        self.assertEqual(server.requests, [("/bot123:abc/sendMessage", {"chat_id": "7", "text": "hello"})])

    def test_telegram_error_hides_the_token(self):
        with Server(status=401) as server, mock.patch.object(monitor, "TELEGRAM", server.url), \
                mock.patch.dict(os.environ, TELEGRAM_BOT_TOKEN="123:abc", TELEGRAM_CHAT_ID="7"):
            with self.assertRaises(RuntimeError) as caught:
                monitor.send_telegram("hello")
        self.assertNotIn("123:abc", str(caught.exception))


class DailyBatchTest(unittest.TestCase):
    def problem(self, last_good_hours, monitor_up_hours=2, failed=False):
        def latest(metric, group=None, within=monitor.FRESH, value=None, where=None):
            if metric == "httpcheck.status":
                return {"": (1, 0)}
            if metric != "aq.batch.success":
                return {}
            if failed and value is None:
                return {"batch-daily": (0, 60)}
            return {"batch-daily": (1, last_good_hours * 3600)} if last_good_hours * 3600 < within else {}

        with mock.patch.object(monitor, "latest", latest), \
                mock.patch.object(monitor, "STARTED", time.time() - monitor_up_hours * 3600):
            return monitor.evaluate().get("batch")

    def test_late_or_failed(self):
        self.assertIsNone(self.problem(25))
        self.assertIn("27 hours old", self.problem(27))
        self.assertIsNone(self.problem(27, monitor_up_hours=0.5))
        self.assertIsNone(self.problem(24 * 15))
        self.assertEqual(self.problem(1, failed=True), "The last run failed: batch-daily")


class ForecastTest(unittest.TestCase):
    def problems(self, last_good_hours, failed=False):
        def latest(metric, group=None, within=monitor.FRESH, value=None, where=None):
            if metric == "httpcheck.status":
                return {"": (1, 0)}
            if metric != "aq.batch.success":
                return {}
            if failed and value is None:
                return {"forecast": (0, 60)}
            return {"forecast": (1, last_good_hours * 3600)} if last_good_hours * 3600 < within else {}

        with mock.patch.object(monitor, "latest", latest), mock.patch.object(monitor, "STARTED", time.time() - 7200):
            return monitor.evaluate()

    def test_late_or_failed(self):
        self.assertNotIn("forecast", self.problems(2))
        self.assertIn("4 hours old", self.problems(4)["forecast"])
        self.assertNotIn("forecast", self.problems(24 * 15))
        failing = self.problems(4, failed=True)
        self.assertEqual(failing["batch"], "The last run failed: forecast")
        self.assertNotIn("forecast", failing)


class RepositoryTest(unittest.TestCase):
    def repository(self, repo, password="p"):
        with mock.patch.dict(os.environ, BACKUP_REPOSITORY=repo, RESTIC_PASSWORD=password):
            return backup.repository()

    def test_cloud(self):
        self.assertEqual(self.repository("s3:https://host/bucket"), ("s3:https://host/bucket", []))

    def test_folder(self):
        self.assertEqual(self.repository(str(ROOT)), ("/repository", ["-v", f"{ROOT}:/repository"]))

    def test_refused(self):
        for repo, password in (("", "p"), ("s3:x", ""), ("relative/folder", "p"), (str(ROOT / "missing"), "p")):
            with self.subTest(repo=repo), self.assertRaises(backup.BackupError):
                self.repository(repo, password)


if __name__ == "__main__":
    unittest.main()

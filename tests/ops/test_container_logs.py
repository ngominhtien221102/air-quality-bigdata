"""Reading container logs through the Docker API. No Docker needed."""
import json
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
for folder in ("monitoring", "spark/jobs"):
    sys.path.insert(0, str(ROOT / folder))

import container_logs as logs  # noqa: E402


def chunk(text, stream=1):
    data = text.encode()
    return bytes([stream, 0, 0, 0]) + len(data).to_bytes(4, "big") + data


class ContainerLogTests(unittest.TestCase):
    def test_lines_with_and_without_headers(self):
        self.assertEqual(logs.lines(chunk("một\n") + chunk("two\n", 2)), ["một", "two"])
        self.assertEqual(logs.lines(b"plain\nterminal\n"), ["plain", "terminal"])
        self.assertEqual(logs.lines(b""), [])
        self.assertEqual(logs.lines(chunk("cut off here")[:-5]), ["cut off"])

    def test_only_problems_and_a_limit(self):
        raw = chunk("INFO fine\n12:00 WARN slow\nFATAL gone\njava.io.IOException: x\nno WARNING level\n")
        self.assertEqual([level for level, _ in logs.problems(raw)], ["WARN", "ERROR", "ERROR", "WARN"])
        self.assertEqual(len(logs.problems(chunk("ERROR x\n" * 500))), logs.MAX_LINES)

    def test_one_unreadable_container_does_not_stop_the_others(self):
        sent = []
        telemetry = mock.Mock(log=lambda level, text, attributes: sent.append((attributes["container.name"], text)))

        def get(path):
            if path == "/containers/json":
                return json.dumps([{"Id": i, "Names": ["/" + name]} for i, name in enumerate(
                    ["aq-gone", "aq-kafka", "aq-otel-collector", "someone-else"])]).encode()
            if path.startswith("/containers/0/"):
                raise RuntimeError("HTTP 404")
            return chunk("ERROR broken\n")

        with mock.patch.object(logs, "docker_get", side_effect=get), mock.patch("builtins.print"):
            logs.collect(telemetry, 1, 2)
        self.assertEqual(sent, [("aq-kafka", "ERROR broken")])


if __name__ == "__main__":
    unittest.main()

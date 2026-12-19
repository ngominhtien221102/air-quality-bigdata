import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "spark/jobs/batch"))
import load_baseline as loader
from baseline_scope import guard, expected, utc_stamp


class HardeningTests(unittest.TestCase):
    def test_preflight_fraction_and_offset(self):
        for fraction in ("", ".1", ".01", ".012", ".1234", ".12340", ".123400"):
            stamp = "2024-01-01T00:00:00" + fraction + "+07:00"
            schema = {"columns": {"updated_at": "timestamp with time zone"}, "primary_key": None}
            report = loader.report(json.dumps(schema) + "\n" + json.dumps(
                {"rows": [["station", "0", "1", stamp]]}), None)
            self.assertEqual(report["min_updated_at"].utcoffset().total_seconds(), 25200)
            self.assertEqual(report["max_updated_at"].microsecond, int(fraction[1:].ljust(6, "0")))
        self.assertEqual(loader.parse_pg_timestamp("2024-01-01T00:00:00.10Z").microsecond, 100000)

    def test_fractional_precision(self):
        prefix = "2024-01-01 00:00:00"
        for fraction in ("", "1", "01", "100", "1000", "12340", "123400", "000001", "000000"):
            stamp = prefix + ("." + fraction if fraction else "")
            self.assertEqual(utc_stamp(stamp), prefix + "." + fraction.ljust(6, "0"))
        with self.assertRaises(ValueError):
            utc_stamp(prefix + ".1234567")

    def test_scope(self):
        prior = dict(start="2024-01-01", end="2024-04-01", counts={"VN-HN-001":[91]*24})
        with self.assertRaisesRegex(ValueError, "reduced"):
            guard(prior, dict(prior, start="2024-02-01", end="2024-05-02"))
        with self.assertRaisesRegex(ValueError, "independent"):
            expected(dict(status="PROPOSED", scope=prior))
        guard(prior, dict(prior, start="2023-12-01"))

    def test_container_environment_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            cert = Path(tmp, "test.crt")
            cert.touch()
            settings = dict(PG_URI="postgresql://test:dummy%21@invalid.test:5432/db?sslmode=require",
                            PGSSLROOTCERT=str(cert))
            with patch.dict(os.environ, settings, clear=True), patch.object(loader.subprocess, "run") as run:
                run.return_value.returncode = 0
                run.return_value.stdout = json.dumps(dict(columns=None, primary_key=None))
                with patch("builtins.print"):
                    loader.execute(Path(tmp), True)
                args = run.call_args.args[0]
                env = run.call_args.kwargs["env"]
                self.assertEqual(args[-1], "preflight.sql")
                self.assertEqual(args[args.index("-v", args.index("psql"))+1], "ON_ERROR_STOP=1")
                with patch("builtins.print"):
                    loader.execute(Path(tmp), False)
                self.assertIn("ON_ERROR_STOP=1", run.call_args.args[0])
                self.assertIn("postgres:16-alpine", args)
                self.assertTrue("dummy" not in str(args) and "PG_URI" not in env)
                self.assertEqual(env["PGSSLMODE"], "verify-full")
                self.assertEqual(env["PGPASSWORD"], "dummy!")
                os.environ["PG_URI"] = settings["PG_URI"].replace("require", "disable")
                with self.assertRaises(ValueError):
                    loader.connection()

    def test_incompatible_schema(self):
        report = loader.report('{"columns":null,"primary_key":null}', None)
        self.assertFalse(report["compatible"])
        self.assertIsNone(report["row_count"])

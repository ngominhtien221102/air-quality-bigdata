import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark" / "jobs"))
from otel_lite import Telemetry


def main():
    parser = argparse.ArgumentParser(
        description="Run any job and report its success and duration to the OpenTelemetry Collector.")
    parser.add_argument("--job", required=True, help="name shown in the dashboard and in warnings")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="-- followed by the command to run")
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("give the command after --")
    start = time.monotonic()
    code = 1
    try:
        code = subprocess.run(command).returncode
    finally:
        telemetry = Telemetry("batch", os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318"))
        attributes = {"job": args.job}
        telemetry.metrics([("aq.batch.success", int(code == 0), attributes),
                           ("aq.batch.seconds", time.monotonic() - start, attributes)])
        if code:
            telemetry.log("ERROR", f"job {args.job} failed with exit code {code}", attributes)
    sys.exit(code)


if __name__ == "__main__":
    main()

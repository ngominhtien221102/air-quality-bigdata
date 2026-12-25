import datetime as dt
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]
from otel_lite import Telemetry
import recent

VIETNAM = dt.timezone(dt.timedelta(hours=7))
DONE = Path("/tmp/batch-daily-done")
COMMAND = [sys.executable, str(HERE / "publish_production.py"), "--confirm-complete", "--only-changed", "--cores", "1"]
SETTLE = 180
RETRY_PAUSES = (600, 1800)
LIMIT = 2 * 3600
RECENT_EVERY = 900
RECENT_LATE = 3600


def due(last, now, at):
    slot = dt.datetime.combine(now.date(), at, now.tzinfo)
    if now < slot:
        slot -= dt.timedelta(days=1)
    return last is None or last < slot


def log(text):
    print(f"[daily {dt.datetime.now(VIETNAM):%Y-%m-%d %H:%M}] {text}", flush=True)


def publish():
    process = subprocess.Popen(COMMAND, env={**os.environ, "OTEL_EXPORTER_OTLP_ENDPOINT": ""}, start_new_session=True)
    try:
        return process.wait(LIMIT) == 0
    except subprocess.TimeoutExpired:
        log(f"stopping a run that took over {LIMIT // 3600} hours")
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        return False


def run_with_retries(publish=publish, sleep=time.sleep):
    for pause in (*RETRY_PAUSES, None):
        if publish():
            return True
        if pause is not None:
            log(f"failed, trying again in {pause // 60} minutes")
            sleep(pause)
    return False


def add_recent():
    try:
        added = recent.publish()
    except (Exception, SystemExit) as problem:
        log(f"new readings not added, trying again in {RECENT_EVERY // 60} minutes: {problem}")
        return False
    if added:
        log(f"added {added} station hours to the history")
    return True


def main():
    at = dt.time.fromisoformat(os.environ.get("BATCH_DAILY_AT") or "07:30")
    telemetry = Telemetry("batch")
    last = dt.datetime.fromisoformat(DONE.read_text()) if DONE.exists() else None
    log(f"runs every day at {at:%H:%M} Vietnam time, last good run: {f'{last:%Y-%m-%d %H:%M}' if last else 'none'}")
    time.sleep(SETTLE)
    added_at, next_recent = time.monotonic(), 0
    while True:
        now = dt.datetime.now(VIETNAM)
        if due(last, now, at):
            log("starting")
            start = time.monotonic()
            good = run_with_retries()
            telemetry.metrics([("aq.batch.success", int(good), {"job": "batch-daily"}),
                               ("aq.batch.seconds", round(time.monotonic() - start, 1), {"job": "batch-daily"})])
            last = now
            if good:
                DONE.write_text(last.isoformat())
            log("finished" if good else f"gave up until {at:%H:%M}, the reason is in the lines above")
        if time.monotonic() >= next_recent:
            next_recent = time.monotonic() + RECENT_EVERY
            if add_recent():
                added_at = time.monotonic()
            telemetry.metrics([("aq.batch.success", int(time.monotonic() - added_at < RECENT_LATE),
                                {"job": "batch-recent"})])
        time.sleep(30)


if __name__ == "__main__":
    main()

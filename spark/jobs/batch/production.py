"""Publish the whole batch layer from the shared raw data. Started by publish_production.py, which makes the plan.

    AQ Parquet -> weather Parquet -> baseline (read by the speed layer) -> hourly averages (read by Kibana)

Each step checks its result before replacing the previous version, and keeps that version as a backup.
Running it again with the same data is safe. There is no transaction around all steps: after a failure, fix the
cause and run it again.
"""
import argparse
from datetime import date, timedelta
import json
from pathlib import Path
from time import perf_counter

import hourly
import job
import weather_job
from hourly_document import serialize
from hourly_es import Production, preflight
from publish_baseline import Publisher


def raw_files(country, period):
    """File name patterns that can hold this partition's rows (see ingestion/ for the names)."""
    locations = [str(i) for i, s in job.OPENAQ_ASEAN_LOCATIONS.items() if s["country"] == country]
    # OpenAQ files hold one local day, so the first and last UTC hours are in the neighbouring months' files.
    first = date.fromisoformat(period + "-01")
    after = (first + timedelta(days=31)).replace(day=1)
    days = [f"{d:%Y%m%d}" for d in (first - timedelta(days=1), after)] + [f"{first:%Y%m}*"]
    return {"open_meteo": country + "_*.jsonl",
            "openaq": "location-{" + ",".join(locations or ["none"]) + "}-{" + ",".join(days) + "}.csv.gz"}


def publish_hourly(spark, allow_shrink):
    groups = hourly.aggregate(spark.read.parquet(job.ROOT + "/parquet/aq")).persist()
    index = Production()
    try:
        stats = hourly.validate(groups)
        print("quality", stats, flush=True)
        index.create()
        index.publish(serialize(row) for row in groups.where("pm25 is not null").toLocalIterator())
        index.activate(stats["eligible"], allow_shrink)
    finally:
        index.cleanup()
        groups.unpersist()


def run(spark, plan, allow_shrink=False):
    times = {}

    def step(name, call):
        print("START", name, flush=True)
        start = perf_counter()
        call()
        times[name] = round(perf_counter() - start, 1)
        print("DONE", name, times[name], "s", flush=True)

    for country, period, missing in plan["partitions"]:
        files = raw_files(country, period)
        step(f"aq {country} {period}", lambda: job.run(
            spark, country, period, "all", None, shrink=allow_shrink, confirm_complete=True, files=files,
            may_be_missing=missing))
        stations = plan["weather"].get(country + " " + period)
        if stations:
            step(f"weather {country} {period}", lambda: weather_job.run(
                spark, None, country, period, stations, allow_shrink, confirm_complete=True,
                files=files["open_meteo"]))
    step("baseline", lambda: Publisher(spark).publish(plan["scope"], confirm=True))
    step("hourly", lambda: publish_hourly(spark, allow_shrink))
    print("PASS batch published in", round(sum(times.values()), 1), "s", flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("plan", type=Path)
    cli.add_argument("--allow-shrink", action="store_true")
    cli.add_argument("--confirm-complete", action="store_true", required=True)
    args = cli.parse_args()
    preflight()
    session = weather_job.session()
    try:
        run(session, json.loads(args.plan.read_text()), args.allow_shrink)
    finally:
        session.stop()

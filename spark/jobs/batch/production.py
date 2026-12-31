import argparse
import calendar
from datetime import date, timedelta
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql.utils import AnalysisException

import hourly
import job
import weather_job
from hourly_document import serialize
from hourly_es import Production, preflight
from publish_baseline import Publisher


def raw_files(country, period):
    locations = [str(i) for i, s in job.OPENAQ_ASEAN_LOCATIONS.items() if s["country"] == country]
    first = date.fromisoformat(period + "-01")
    after = (first + timedelta(days=31)).replace(day=1)
    days = [f"{d:%Y%m%d}" for d in (first - timedelta(days=1), after)] + [f"{first:%Y%m}*"]
    return {"open_meteo": country + "_*.jsonl",
            "openaq": "location-{" + ",".join(locations or ["none"]) + "}-{" + ",".join(days) + "}.csv.gz"}


def published(spark, table):
    try:
        frame = spark.read.parquet(f"{job.ROOT}/parquet/{table}")
    except AnalysisException:
        return {}
    found = {}
    for r in frame.groupBy("country", "year", "month", "source").count().collect():
        found.setdefault(f"{r.country} {r.year}-{r.month:02}", {})[r.source] = r["count"]
    return found


def publish_hourly(spark, allow_shrink, keep_versions=False):
    groups = hourly.aggregate(spark.read.parquet(job.ROOT + "/parquet/aq")).persist()
    index = Production(keep_versions=keep_versions)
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

    aq, wx = (published(spark, "aq"), published(spark, "wx")) if plan["only_changed"] else ({}, {})
    unchanged = 0
    for country, period, missing in plan["partitions"]:
        name = country + " " + period
        files = raw_files(country, period)
        if aq.get(name) == plan["rows"][name]:
            unchanged += 1
        else:
            step(f"aq {name}", lambda: job.run(
                spark, country, period, "all", None, shrink=allow_shrink, confirm_complete=True, files=files,
                may_be_missing=missing, live=plan["live"].get(name, ())))
        stations = plan["weather"].get(name)
        hours = 24 * calendar.monthrange(*map(int, period.split("-")))[1]
        if stations and sum(wx.get(name, {}).values()) != hours * len(stations):
            step(f"weather {name}", lambda: weather_job.run(
                spark, None, country, period, stations, allow_shrink, confirm_complete=True,
                files=files["open_meteo"]))
    if unchanged:
        print("SKIP", unchanged, "months without new rows", flush=True)
    step("baseline", lambda: Publisher(spark).publish(plan["scope"], confirm=True))
    step("hourly", lambda: publish_hourly(spark, allow_shrink, plan.get("keep_es_versions", False)))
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

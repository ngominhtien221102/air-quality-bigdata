"""Publish the batch layer to the shared paths: Parquet, baseline and the Kibana hourly index.

    python spark/jobs/batch/publish_production.py                       # show the plan, change nothing
    python spark/jobs/batch/publish_production.py --confirm-complete    # publish

The plan comes from the files in data/, counted here without Spark. Spark must then find exactly the same number of
samples per station and hour in HDFS, so a lost or half-uploaded file stops the baseline instead of shifting it.
Run ingestion/upload_to_hdfs.py first.
"""
import argparse
import calendar
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
import gzip
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from urllib.request import urlopen
import uuid
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path[:0] = [str(HERE), str(HERE.parent), str(ROOT)]
import job  # noqa: E402
from ingestion.fetch_realtime_api import load_env_file  # noqa: E402
from ingestion.stations_catalog import OPENAQ_ASEAN_LOCATIONS  # noqa: E402
from otel_lite import Telemetry  # noqa: E402

MASTER = "aq-spark-master"
MODULES = ("job", "weather_core", "weather_job", "baseline", "baseline_scope", "publish_baseline",
           "hourly", "hourly_document", "hourly_es")
# local folder under data/, HDFS folder under /data/raw/, file names
RAW = {"open_meteo": ("openmeteo/aq", "openmeteo_aq", "*.jsonl"),
       "weather": ("openmeteo/wx", "openmeteo_wx", "*.jsonl"),
       "openaq": ("openaq/raw", "openaq", "location-*.csv.gz")}


def local_files(data, kind):
    folder, _, pattern = RAW[kind]
    files = sorted((data / folder).rglob(pattern))
    if kind == "openaq":  # leftovers of retired stations are never read
        files = [f for f in files if int(f.name.split("-")[1]) in OPENAQ_ASEAN_LOCATIONS]
    return files


def lines(path):
    with (gzip.open if path.suffix == ".gz" else open)(path, "rt", encoding="utf-8") as stream:
        yield from (line.rstrip("\n") for line in stream)


def samples(data, source):
    """Distinct (country, station, UTC time) in the raw files, mapped to whether PM2.5 is usable."""
    seen = {}
    for path in local_files(data, source):
        for raw in lines(path):
            try:
                row = job.ADAPTERS[source][0](raw)
                if row is None or not row[0]:
                    continue
                station, stamp, items, _ = row
                when = datetime.fromisoformat(str(stamp).replace("Z", "+00:00")).astimezone(timezone.utc)
            except ValueError:
                continue
            good = set()
            for name, value, unit in items:
                try:
                    job.measure(name, value, unit)
                    good.add(name)
                except ValueError:
                    pass
            if good:
                key = station["country"], station["station_id"], when
                seen[key] = seen.get(key, False) or "pm25" in good
    return seen


def make_plan(data):
    present, counts = defaultdict(set), defaultdict(Counter)
    periods = set()
    found = {source: samples(data, source) for source in job.ADAPTERS}
    for source, seen in found.items():
        for (country, _, when) in seen:
            present[country, f"{when:%Y-%m}"].add(source)
            if source == "open_meteo":
                periods.add(f"{when:%Y-%m}")
    if not periods:
        raise SystemExit("No Open-Meteo data in data/openmeteo/aq. Run ingestion/fetch_openmeteo_asean.py first.")
    # Open-Meteo decides which months are published: OpenAQ files reach a few hours into the month before.
    partitions = sorted(key for key in present if key[1] in periods)
    for seen in found.values():
        for (country, station, when), usable in seen.items():
            if usable and f"{when:%Y-%m}" in periods:
                counts[station][when.hour] += 1
    has = {"open_meteo": {s["country"] for s in job.CAT.values()},
           "openaq": {s["country"] for s in OPENAQ_ASEAN_LOCATIONS.values()}}
    last = date.fromisoformat(max(periods) + "-01") + timedelta(days=31)
    return dict(
        partitions=[[c, p, sorted(s for s in has if c in has[s] and s not in present[c, p])] for c, p in partitions],
        weather=weather_months(data, set(partitions)),
        scope=dict(start=min(periods) + "-01", end=last.replace(day=1).isoformat(),
                   counts={s: [hours[h] for h in range(24)] for s, hours in sorted(counts.items())}))


def weather_months(data, partitions):
    """Stations per "country period", only for months that every station covers completely."""
    hours = defaultdict(lambda: defaultdict(set))
    for path in local_files(data, "weather"):
        for raw in lines(path):
            row = json.loads(raw)
            hours[row["country"], row["event_time"][:7]][row["station_id"]].add(row["event_time"])
    out = {}
    for (country, period), stations in sorted(hours.items()):
        full = 24 * calendar.monthrange(*map(int, period.split("-")))[1]
        if (country, period) in partitions and all(len(times) == full for times in stations.values()):
            out[country + " " + period] = sorted(stations)
    return out


def compare_hdfs(data):
    """The files Spark will read must be the ones that were counted."""
    # HDFS is read-only for about half a minute after it starts.
    docker("exec", "aq-namenode", "timeout", "120", "hdfs", "dfsadmin", "-safemode", "wait")
    docker("exec", "aq-namenode", "hdfs", "dfs", "-mkdir", "-p", *("/data/raw/" + r[1] for r in RAW.values()))
    listing = docker("exec", "aq-namenode", "hdfs", "dfs", "-ls", "-R", "/data/raw")
    remote = {}
    for line in listing.splitlines():
        parts = line.split(None, 7)
        if len(parts) == 8 and not parts[0].startswith("d"):
            remote[parts[7]] = int(parts[4])
    problems = []
    for kind, (folder, target, pattern) in RAW.items():
        root = f"/data/raw/{target}/"
        local = {root + (f.relative_to(data / folder).as_posix() if kind == "openaq" else f.name): f.stat().st_size
                 for f in local_files(data, kind)}
        there = {p: size for p, size in remote.items() if p.startswith(root) and Path(p).match(pattern)
                 and (kind != "openaq" or int(Path(p).name.split("-")[1]) in OPENAQ_ASEAN_LOCATIONS)}
        problems += [f"{p}: {local.get(p, 'not here')} bytes in data/, {there.get(p, 'not there')} in HDFS"
                     for p in sorted(local.keys() | there.keys()) if local.get(p) != there.get(p)]
    if problems:
        print("\n".join(problems[:10]), file=sys.stderr)
        raise SystemExit(f"{len(problems)} files differ between data/ and HDFS. Run ingestion/upload_to_hdfs.py. "
                         "Files that are only in HDFS must be copied to data/ or removed from HDFS by hand.")


def docker(*args):
    result = subprocess.run(["docker", *args], capture_output=True, text=True, encoding="utf-8")
    if result.returncode:
        raise SystemExit(f"docker {args[0]} {args[1]} failed:\n{result.stderr[-2000:]}")
    return result.stdout


def free_resources(cores):
    with urlopen("http://127.0.0.1:8080/json/", timeout=10) as response:
        state = json.load(response)
    names = [app["name"] for app in state["activeapps"]]
    if "StationBaseline" in names or any(name.startswith(("Batch", "Weather")) for name in names):
        raise SystemExit(f"Another batch job is running: {names}. Only one may write.")
    if state["cores"] - state["coresused"] < cores or state["memory"] - state["memoryused"] < 1024:
        raise SystemExit(f"Spark has {state['cores'] - state['coresused']} free cores and "
                         f"{state['memory'] - state['memoryused']} MB; running: {names}. "
                         "Raise SPARK_WORKER_CORES / SPARK_WORKER_MEMORY in .env, or stop the speed layer meanwhile.")


def submit(plan, cores, allow_shrink):
    name = "batch-" + uuid.uuid4().hex
    remote = "/tmp/" + name
    with TemporaryDirectory() as tmp:
        work = Path(tmp) / name
        work.mkdir()
        (work / "plan.json").write_text(json.dumps(plan), encoding="utf-8")
        with ZipFile(work / "code.zip", "w") as z:
            for module in ("__init__", "normalizer", "stations_catalog"):
                z.write(ROOT / "ingestion" / (module + ".py"), f"ingestion/{module}.py")
            z.write(HERE.parent / "es_sink.py", "es_sink.py")
            for module in MODULES:
                z.write(HERE / (module + ".py"), module + ".py")
        docker("cp", str(work), MASTER + ":/tmp/")
    log = ROOT / "data" / "batch-logs" / (name + ".log")
    log.parent.mkdir(parents=True, exist_ok=True)
    print("Spark log:", log, flush=True)
    command = ["docker", "exec", MASTER, "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
               "--name", "BatchProduction", "--total-executor-cores", str(cores), "--executor-cores", str(cores),
               "--executor-memory", "1g", "--py-files", remote + "/code.zip", "/opt/spark-jobs/batch/production.py",
               remote + "/plan.json", "--confirm-complete"] + (["--allow-shrink"] if allow_shrink else [])
    with log.open("w", encoding="utf-8") as errors:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=errors, text=True, encoding="utf-8")
        for line in process.stdout:
            errors.write(line)
            if re.match("START|DONE|PASS|published|activated|quality|ES ", line):
                print(line, end="", flush=True)
    if process.wait():
        raise SystemExit("Publication stopped. What was already published stays; the cause is at the end of the log.")
    # The copied files belong to root. Leaving them behind would not matter, so this must not fail the run.
    subprocess.run(["docker", "exec", "-u", "0", MASTER, "rm", "-r", remote], capture_output=True)


def main():
    cli = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    cli.add_argument("--data", type=Path, default=ROOT / "data")
    cli.add_argument("--confirm-complete", action="store_true", help="the plan is right, publish it")
    cli.add_argument("--periods", help="publish only these months, e.g. 2024-11,2024-12 (baseline and hourly always "
                                       "use everything published)")
    cli.add_argument("--allow-missing-source", action="store_true",
                     help="publish months where a source has no data at all, e.g. a station that did not exist yet")
    cli.add_argument("--allow-shrink", action="store_true", help="accept fewer rows than the published version")
    cli.add_argument("--cores", type=int, choices=[1, 2], default=2)
    args = cli.parse_args()

    plan = make_plan(args.data)
    if args.periods:
        chosen = set(args.periods.split(","))
        unknown = chosen - {p for _, p, _ in plan["partitions"]}
        if unknown:
            raise SystemExit(f"No data for {sorted(unknown)}")
        plan["partitions"] = [part for part in plan["partitions"] if part[1] in chosen]
    scope = plan["scope"]
    by_country = defaultdict(list)
    with_weather = {s["country"] for s in job.CAT.values()}
    for country, period, missing in plan["partitions"]:
        notes = ["no " + source for source in missing]
        if country in with_weather and country + " " + period not in plan["weather"]:
            notes.append("weather incomplete, skipped")
        by_country[country].append(period + (f" ({', '.join(notes)})" if notes else ""))
    for country, periods in by_country.items():
        print(country, "; ".join(periods))
    print(f"Baseline {scope['start']} to {scope['end']}: {len(scope['counts'])} stations, "
          f"{sum(map(sum, scope['counts'].values()))} PM2.5 samples")
    gaps = [f"{c} {p}: {', '.join(m)}" for c, p, m in plan["partitions"] if m]
    if gaps and not args.allow_missing_source:
        print("Missing sources. Download them, or add --allow-missing-source if they do not exist.")
    if not args.confirm_complete:
        print("Plan only, nothing changed. Publish with --confirm-complete.")
        return
    if gaps and not args.allow_missing_source:
        raise SystemExit(1)
    load_env_file(ROOT / ".env")  # for OTEL_EXPORTER_OTLP_ENDPOINT
    start, code = perf_counter(), 1
    try:
        free_resources(args.cores)
        compare_hdfs(args.data)
        submit(plan, args.cores, args.allow_shrink)
        code = 0
    finally:
        attributes = {"job": "batch-production"}
        Telemetry("batch").metrics([("aq.batch.success", int(code == 0), attributes),
                                    ("aq.batch.seconds", round(perf_counter() - start, 1), attributes)])


if __name__ == "__main__":
    main()

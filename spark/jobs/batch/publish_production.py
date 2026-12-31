import argparse
import calendar
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from fnmatch import fnmatch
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
import job
import webhdfs
from ingestion.fetch_realtime_api import load_env_file
from ingestion.stations_catalog import OPENAQ_ASEAN_LOCATIONS
from otel_lite import Telemetry

MASTER = "aq-spark-master"
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
INSIDE = Path(SPARK_SUBMIT).exists()
MODULES = ("job", "weather_core", "weather_job", "baseline", "baseline_scope", "publish_baseline",
           "hourly", "hourly_document", "hourly_es")
RAW = {"open_meteo": ("openmeteo/aq", "openmeteo_aq", "*.jsonl"),
       "weather": ("openmeteo/wx", "openmeteo_wx", "*.jsonl"),
       "openaq": ("openaq/raw", "openaq", "location-*.csv.gz"),
       "live": (None, "live_aq", "part-*")}
EXECUTOR_MB = 640
NEEDED_MB = 1800
LEAN = ["--driver-memory", "640m", "--executor-memory", f"{EXECUTOR_MB}m", "--conf", "spark.ui.retainedJobs=100",
        "--conf", "spark.ui.retainedStages=100", "--conf", "spark.sql.ui.retainedExecutions=20"]
HDFS = "hdfs://namenode:9000"
HDFS_FOLDERS = [f"/data/raw/{folder}" for _, folder, _ in RAW.values()]


def wanted(kind, name):
    return fnmatch(name, RAW[kind][2]) and (kind != "openaq" or int(name.split("-")[1]) in OPENAQ_ASEAN_LOCATIONS)


def local_files(data, kind):
    return sorted(f for f in (data / RAW[kind][0]).rglob("*") if wanted(kind, f.name))


def hdfs_files(remote, kind):
    root = f"/data/raw/{RAW[kind][1]}/"
    return sorted(p for p in remote if p.startswith(root) and wanted(kind, p.rsplit("/", 1)[1]))


def read_local(data, kind):
    for path in local_files(data, kind):
        yield from webhdfs.lines(path.name, path.open("rb"))


def samples(raws, adapter):
    seen = {}
    for raw in raws:
        try:
            row = adapter(raw)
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


def make_plan(read, live_files):
    rows, counts, live, with_live = defaultdict(Counter), defaultdict(Counter), {}, defaultdict(list)
    found = {source: samples(read(source), adapter) for source, (adapter, _, _) in job.ADAPTERS.items()}
    for path, raws in sorted(live_files.items()):
        seen = samples(raws, job.live_meteo)
        for key, usable in seen.items():
            live[key] = live.get(key, False) or usable
        for name in {f"{country} {when:%Y-%m}" for country, _, when in seen}:
            with_live[name].append(HDFS + path)
    found["open_meteo"] = {**live, **found["open_meteo"]}
    for source, seen in found.items():
        for country, _, when in seen:
            rows[country, f"{when:%Y-%m}"][source] += 1
    periods = {period for (_, period), sources in rows.items() if sources["open_meteo"]}
    if not periods:
        raise SystemExit("No Open-Meteo data. Run ingestion/fetch_openmeteo_asean.py, or start the live-fetcher container.")
    partitions = sorted(key for key in rows if key[1] in periods)
    for seen in found.values():
        for (country, station, when), usable in seen.items():
            if usable and f"{when:%Y-%m}" in periods:
                counts[station][when.hour] += 1
    has = {"open_meteo": {s["country"] for s in job.CAT.values()},
           "openaq": {s["country"] for s in OPENAQ_ASEAN_LOCATIONS.values()}}
    last = date.fromisoformat(max(periods) + "-01") + timedelta(days=31)
    return dict(
        partitions=[[c, p, sorted(s for s in has if c in has[s] and not rows[c, p][s])] for c, p in partitions],
        rows={f"{c} {p}": dict(rows[c, p]) for c, p in partitions},
        live=dict(with_live),
        weather=weather_months(read("weather"), set(partitions)),
        scope=dict(start=min(periods) + "-01", end=last.replace(day=1).isoformat(),
                   counts={s: [hours[h] for h in range(24)] for s, hours in sorted(counts.items())}))


def weather_months(raws, partitions):
    hours = defaultdict(lambda: defaultdict(set))
    for raw in raws:
        row = json.loads(raw)
        hours[row["country"], row["event_time"][:7]][row["station_id"]].add(row["event_time"])
    out = {}
    for (country, period), stations in sorted(hours.items()):
        full = 24 * calendar.monthrange(*map(int, period.split("-")))[1]
        if (country, period) in partitions and all(len(times) == full for times in stations.values()):
            out[country + " " + period] = sorted(stations)
    return out


def load_plan(data, need_hdfs):
    remote, live = {}, {}
    try:
        remote = hdfs("listing", HDFS_FOLDERS)
        live = hdfs("read_each", hdfs_files(remote, "live"))
    except (SystemExit, OSError) as problem:
        if need_hdfs:
            raise
        print("HDFS cannot be read, so live readings are missing from this plan:", str(problem).strip())

    def read(kind):
        return webhdfs.read(hdfs_files(remote, kind)) if INSIDE else read_local(data, kind)

    return make_plan(read, live), remote


def compare_hdfs(data, remote):
    problems = []
    for kind, (folder, target, _) in RAW.items():
        if folder is None:
            continue
        root = f"/data/raw/{target}/"
        local = {root + (f.relative_to(data / folder).as_posix() if kind == "openaq" else f.name): f.stat().st_size
                 for f in local_files(data, kind)}
        there = {p: remote[p] for p in hdfs_files(remote, kind)}
        problems += [f"{p}: {local.get(p, 'not here')} bytes in data/, {there.get(p, 'not there')} in HDFS"
                     for p in sorted(local.keys() | there.keys()) if local.get(p) != there.get(p)]
    if problems:
        print("\n".join(problems[:10]), file=sys.stderr)
        raise SystemExit(f"{len(problems)} files differ between data/ and HDFS. Run ingestion/upload_to_hdfs.py. "
                         "Files that are only in HDFS must be copied to data/ or removed from HDFS by hand.")


def docker(*args, stdin=None):
    result = subprocess.run(["docker", *args], input=stdin, capture_output=True, text=True, encoding="utf-8")
    if result.returncode:
        raise SystemExit(f"docker {args[0]} {args[1]} failed:\n{result.stderr[-2000:]}")
    return result.stdout


def hdfs(action, paths):
    if INSIDE:
        return getattr(webhdfs, action)(paths)
    return json.loads(docker("exec", "-i", MASTER, "python3", "/opt/spark-jobs/batch/webhdfs.py", action,
                             stdin=json.dumps(paths)))


def free_memory_mb():
    text = Path("/proc/meminfo").read_text() if INSIDE else docker("exec", MASTER, "cat", "/proc/meminfo")
    return int(re.search(r"MemAvailable:\s+(\d+)", text)[1]) // 1024


def require_memory(needed):
    free = free_memory_mb()
    if free < needed:
        raise SystemExit(f"Only {free} MB of memory is free, and this can need {needed} MB. "
                         "Stop other containers, then run it again.")


def free_resources(cores):
    require_memory(NEEDED_MB)
    with urlopen(f"http://{'spark-master' if INSIDE else '127.0.0.1'}:8080/json/", timeout=10) as response:
        state = json.load(response)
    names = [app["name"] for app in state["activeapps"]]
    if "StationBaseline" in names or any(name.startswith(("Batch", "Weather")) for name in names):
        raise SystemExit(f"Another batch job is running: {names}. Only one may write.")
    if state["cores"] - state["coresused"] < cores or state["memory"] - state["memoryused"] < EXECUTOR_MB:
        raise SystemExit(f"Spark has {state['cores'] - state['coresused']} free cores and "
                         f"{state['memory'] - state['memoryused']} MB; running: {names}. "
                         "Raise SPARK_WORKER_CORES / SPARK_WORKER_MEMORY in .env, or stop the speed layer meanwhile.")


def submit(plan, cores, allow_shrink):
    name = "batch-" + uuid.uuid4().hex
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
        folder, runner, script = work.as_posix(), [], str(HERE / "production.py")
        if not INSIDE:
            docker("cp", str(work), MASTER + ":/tmp/")
            folder, runner = "/tmp/" + name, ["docker", "exec", MASTER]
            script = "/opt/spark-jobs/batch/production.py"
        log = ROOT / "data" / "batch-logs" / (name + ".log")
        log.parent.mkdir(parents=True, exist_ok=True)
        print("Spark log:", log, flush=True)
        command = [*runner, SPARK_SUBMIT, "--master", "spark://spark-master:7077", "--name", "BatchProduction",
                   "--total-executor-cores", str(cores), "--executor-cores", str(cores), *LEAN,
                   "--py-files", folder + "/code.zip", script, folder + "/plan.json", "--confirm-complete"]
        with log.open("w", encoding="utf-8") as errors:
            process = subprocess.Popen(command + (["--allow-shrink"] if allow_shrink else []),
                                       stdout=subprocess.PIPE, stderr=errors, text=True, encoding="utf-8")
            for line in process.stdout:
                errors.write(line)
                if re.match("START|DONE|SKIP|PASS|published|activated|quality|ES ", line):
                    print(line, end="", flush=True)
        if process.wait():
            raise SystemExit("Publication stopped. What was already published stays; the cause is at the end of the log.")
        if not INSIDE:
            subprocess.run(["docker", "exec", "-u", "0", MASTER, "rm", "-r", folder], capture_output=True)


def main():
    cli = argparse.ArgumentParser(
        description="Publish Parquet, baseline and the Kibana hourly index. Shows the plan only, unless --confirm-complete is given.")
    cli.add_argument("--data", type=Path, default=ROOT / "data")
    cli.add_argument("--confirm-complete", action="store_true", help="the plan is right, publish it")
    cli.add_argument("--periods", help="publish only these months, e.g. 2024-11,2024-12 (baseline and hourly always "
                                       "use everything published)")
    cli.add_argument("--only-changed", action="store_true",
                     help="skip months whose published row counts already match the raw data")
    cli.add_argument("--allow-missing-source", action="store_true",
                     help="publish months where a source has no data at all, e.g. a station that did not exist yet")
    cli.add_argument("--allow-shrink", action="store_true", help="accept fewer rows than the published version")
    cli.add_argument("--keep-es-versions", action="store_true", help="retain all ES versions, including failed builds")
    cli.add_argument("--cores", type=int, choices=[1, 2], default=2)
    args = cli.parse_args()

    plan, remote = load_plan(args.data, INSIDE or args.confirm_complete)
    plan["only_changed"] = args.only_changed
    plan["keep_es_versions"] = args.keep_es_versions or (ROOT / "data/state/keep-es-versions").is_file()
    if plan["keep_es_versions"]:
        print("ES retention: keep all versions", flush=True)
    if args.periods:
        chosen = set(args.periods.split(","))
        unknown = chosen - {p for _, p, _ in plan["partitions"]}
        if unknown:
            raise SystemExit(f"No data for {sorted(unknown)}")
        plan["partitions"] = [part for part in plan["partitions"] if part[1] in chosen]
    scope = plan["scope"]
    by_country = defaultdict(list)
    with_weather = {s["country"] for s in job.CAT.values()}
    gaps = []
    for part in plan["partitions"]:
        country, period, missing = part
        name = f"{country} {period}"
        notes = ["no " + source for source in missing]
        if country in with_weather and name not in plan["weather"]:
            notes.append("weather incomplete, skipped")
        if name in plan["live"]:
            notes.insert(0, "with live readings")
        elif missing:
            gaps.append(name)
            if args.only_changed and not args.allow_missing_source:
                part[2] = []
        by_country[country].append(period + (f" ({', '.join(notes)})" if notes else ""))
    for country, periods in by_country.items():
        print(country, "; ".join(periods))
    print(f"Baseline {scope['start']} to {scope['end']}: {len(scope['counts'])} stations, "
          f"{sum(map(sum, scope['counts'].values()))} PM2.5 samples")
    if gaps and not args.allow_missing_source:
        print("Missing sources. Download them, or add --allow-missing-source if they do not exist.")
    if not args.confirm_complete:
        print("Plan only, nothing changed. Publish with --confirm-complete.")
        return
    if gaps and not args.allow_missing_source and not args.only_changed:
        raise SystemExit(1)
    load_env_file(ROOT / ".env")
    start, code = perf_counter(), 1
    try:
        free_resources(args.cores)
        if not INSIDE:
            compare_hdfs(args.data, remote)
        hdfs("mkdirs", HDFS_FOLDERS)
        submit(plan, args.cores, args.allow_shrink)
        code = 0
    finally:
        attributes = {"job": "batch-production"}
        Telemetry("batch").metrics([("aq.batch.success", int(code == 0), attributes),
                                    ("aq.batch.seconds", round(perf_counter() - start, 1), attributes)])


if __name__ == "__main__":
    main()

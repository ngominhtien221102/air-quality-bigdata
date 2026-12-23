"""Probe what the collector cannot see, check the rules below, and send warnings.

Probes: HDFS (NameNode JMX), free space on the project drive, age of the newest reading per station.
Rules read the latest metrics from Elasticsearch. A rule must fail twice in a row before a warning goes out;
it is repeated every MONITOR_REPEAT_HOURS while it keeps failing, and a "cleared" message follows when it stops.
Warnings always go to the log and the `ops-alerts` index, and to Telegram and/or email when configured.
"""
import base64
import datetime as dt
import json
import os
import shutil
import smtplib
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from email.message import EmailMessage
from pathlib import Path

import container_logs
from otel_lite import Telemetry

ENV = os.environ
ES = ENV.get("ES_URL", "http://elasticsearch:9200")
NAMENODE = ENV.get("NAMENODE_URL", "http://namenode:9870")
TELEGRAM = "https://api.telegram.org"
STATE = Path(ENV.get("MONITOR_STATE", "/state/alerts.json"))
FAILS_BEFORE_ALERT = 2
FRESH = 200       # seconds: a 60 s scrape seen within this window counts as current
DAY = 86400


def setting(name, default):
    return float(ENV.get(name) or default)


def get_json(url, body=None, auth=False, method=None):
    headers = {"Content-Type": "application/json"}
    if auth:
        headers["Authorization"] = "Basic " + base64.b64encode(
            ("elastic:" + ENV.get("ELASTIC_PASSWORD", "")).encode()).decode()
    request = urllib.request.Request(url, None if body is None else json.dumps(body).encode(), headers, method=method)
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.load(response)


def seconds_since(stamp, now):
    return now - dt.datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()


# ---------------------------------------------------------------- probes
def probe_hdfs():
    beans = {}
    for name in ("FSNamesystem", "FSNamesystemState"):
        beans.update(get_json(f"{NAMENODE}/jmx?qry=Hadoop:service=NameNode,name={name}")["beans"][0])
    total = beans["CapacityTotal"]
    return [("aq.hdfs.free_percent", 100 * beans["CapacityRemaining"] / total if total else None, {}),
            ("aq.hdfs.used_bytes", beans["CapacityUsed"], {}),
            ("aq.hdfs.files", beans["FilesTotal"], {}),
            ("aq.hdfs.live_datanodes", beans["NumLiveDataNodes"], {}),
            ("aq.hdfs.missing_blocks", beans["MissingBlocks"], {})]


def probe_drive():
    usage = shutil.disk_usage("/hostdisk")
    return [("aq.host.disk_free_percent", 100 * usage.free / usage.total, {})]


def probe_stations(now):
    """Age of the newest real (not simulated) reading, for stations seen in the last 7 days."""
    try:
        result = get_json(f"{ES}/aqi_rt_5m/_search", {
            "size": 0,
            "query": {"bool": {"filter": [{"term": {"is_simulated": False}},
                                          {"range": {"last_event_time": {"gte": "now-7d"}}}]}},
            "aggs": {"station": {"terms": {"field": "station_id", "size": 500},
                                 "aggs": {"newest": {"max": {"field": "last_event_time"}}}}}}, auth=True)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:  # speed layer has never run
            return []
        raise
    return [("aq.station.data_age_hours", (now - b["newest"]["value"] / 1000) / 3600, {"station": b["key"]})
            for b in result["aggregations"]["station"]["buckets"]]


def run_probes(telemetry, now):
    points = []
    for probe in (probe_hdfs, probe_drive, lambda: probe_stations(now)):
        try:
            points += probe()
        except Exception as exc:
            print(f"probe failed: {exc}", flush=True)
    telemetry.metrics(points)


# ---------------------------------------------------------------- rules
def latest(metric, group=None, within=FRESH, value=None, where=None):
    """Newest value of a metric per group: {group value: (value, age in seconds)}."""
    filters = [{"exists": {"field": f"metrics.{metric}"}}, {"range": {"@timestamp": {"gte": f"now-{int(within)}s"}}}]
    if value is not None:
        filters.append({"term": {f"metrics.{metric}": value}})
    filters += [{"term": {f"attributes.{key}": val}} for key, val in (where or {}).items()]
    body = {"size": 500 if group else 1, "query": {"bool": {"filter": filters}}, "sort": [{"@timestamp": "desc"}],
            "_source": False, "fields": [f"metrics.{metric}", {"field": "@timestamp", "format": "epoch_millis"}]}
    if group:
        body["collapse"] = {"field": f"attributes.{group}"}
        body["fields"].append(f"attributes.{group}")
    now = time.time()
    found = {}
    for hit in get_json(f"{ES}/metrics-*/_search?ignore_unavailable=true", body, auth=True)["hits"]["hits"]:
        fields = hit["fields"]
        key = fields[f"attributes.{group}"][0] if group else ""
        found[key] = (fields[f"metrics.{metric}"][0], now - float(fields["@timestamp"][0]) / 1000)
    return found


def evaluate():
    """Return {rule: message} for everything that is wrong right now."""
    try:
        up_urls = latest("httpcheck.status", "http.url", value=1, where={"http.status_class": "2xx"})
        any_check = latest("httpcheck.status")
    except Exception as exc:
        return {"elasticsearch": f"Elasticsearch does not answer, so no other check can run: {exc}"}
    if not any_check:
        return {"collector": "No monitoring data is arriving. Check the aq-otel-collector container."}

    problems = {}
    up = {urllib.parse.urlsplit(url).hostname for url in up_urls}
    if latest("kafka.brokers"):
        up.add("kafka")
    expected = {name.strip() for name in ENV.get("MONITOR_SERVICES", "").split(",") if name.strip()}
    if expected - up:
        problems["services"] = "Not answering: " + ", ".join(sorted(expected - up))

    silent_limit = setting("ALERT_STREAM_SILENT_SEC", 180)
    stream = latest("aq.stream.running", "query", DAY)
    failed = sorted(q for q, (state, _) in stream.items() if state < 0)
    silent = sorted(q for q, (state, age) in stream.items() if state > 0 and age > silent_limit)
    if failed:
        problems["stream"] = "The speed layer failed: " + ", ".join(failed)
    elif silent:
        problems["stream"] = "The speed layer stopped reporting: " + ", ".join(silent)
    else:
        stuck = sorted(q for q, (age, _) in latest("aq.stream.progress_age_seconds", "query").items() if age > 600)
        failing = sorted(q for q, (count, _) in latest("aq.stream.recent_failures", "query").items() if count >= 3)
        if stuck:
            problems["stream"] = "The speed layer has finished no batch for over 10 minutes: " + ", ".join(stuck)
        elif failing:
            problems["stream"] = "The speed layer keeps failing and restarting: " + ", ".join(failing)
    lag = {q: n for q, (n, _) in latest("aq.stream.offsets_behind", "query").items()
           if n > setting("ALERT_LAG_MESSAGES", 20000)}
    if lag:
        problems["stream_lag"] = "The speed layer is behind Kafka: " + ", ".join(
            f"{q} by {n:.0f} messages" for q, n in sorted(lag.items()))

    limit = setting("ALERT_STATION_AGE_HOURS", 3)
    ages = latest("aq.station.data_age_hours", "station")
    stale = sorted(s for s, (age, _) in ages.items() if age > limit)
    if stale:
        shown = ", ".join(stale[:8]) + (f" and {len(stale) - 8} more" if len(stale) > 8 else "")
        problems["stations"] = f"No new reading for over {limit:g} hours from {len(stale)} of {len(ages)} stations: {shown}"

    free_limit = setting("ALERT_DISK_FREE_PERCENT", 10)
    for metric, label in (("aq.hdfs.free_percent", "HDFS"), ("aq.host.disk_free_percent", "The project drive")):
        for free, _ in latest(metric).values():
            if free < free_limit:
                problems["disk_" + metric.split(".")[1]] = f"{label} has only {free:.1f}% free space"
    for missing, _ in latest("aq.hdfs.missing_blocks").values():
        if missing > 0:
            problems["hdfs_blocks"] = f"HDFS has lost {missing:.0f} blocks. Some files cannot be read; restore from backup."

    broken = sorted(job for job, (ok, _) in latest("aq.batch.success", "job", DAY).items() if ok == 0)
    if broken:
        problems["batch"] = "The last run failed: " + ", ".join(broken)

    last_backup = latest("aq.backup.success", within=14 * DAY).get("")
    if last_backup:
        good = latest("aq.backup.success", within=14 * DAY, value=1).get("")
        if last_backup[0] == 0:
            problems["backup"] = "The last backup failed. See backup/logs."
        elif good[1] > setting("ALERT_BACKUP_AGE_HOURS", 26) * 3600:
            problems["backup"] = f"The last good backup is {good[1] / 3600:.0f} hours old"
    return problems


# ---------------------------------------------------------------- warnings
def send_telegram(text):
    body = {"chat_id": ENV["TELEGRAM_CHAT_ID"], "text": text}
    try:
        get_json(f"{TELEGRAM}/bot{ENV['TELEGRAM_BOT_TOKEN']}/sendMessage", body)
    except urllib.error.HTTPError as exc:  # never print the URL: it holds the token
        raise RuntimeError(f"Telegram answered HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')[:200]}") from None


def send_email(text):
    message = EmailMessage()
    message["Subject"] = text.splitlines()[0][:120]
    message["From"] = ENV.get("SMTP_USER") or "aq-monitor@localhost"
    message["To"] = ENV["ALERT_EMAIL_TO"]
    message.set_content(text)
    with smtplib.SMTP(ENV["SMTP_HOST"], int(ENV.get("SMTP_PORT") or 587), timeout=20) as server:
        if ENV.get("SMTP_USER"):
            server.starttls()
            server.login(ENV["SMTP_USER"], ENV["SMTP_PASSWORD"])
        server.send_message(message)


def channels():
    found = {}
    if ENV.get("TELEGRAM_BOT_TOKEN") and ENV.get("TELEGRAM_CHAT_ID"):
        found["telegram"] = send_telegram
    if ENV.get("SMTP_HOST") and ENV.get("ALERT_EMAIL_TO"):
        found["email"] = send_email
    return found


def deliver(rule, state, message):
    """Send one message. False only if channels are configured and every one of them failed."""
    print(f"{state.upper()} {rule}: {message}", flush=True)
    sent = []
    for name, send in channels().items():
        try:
            send(f"[Air quality] {state}: {rule}\n{message}")
            sent.append(name)
        except Exception as exc:
            print(f"{name} delivery failed: {exc}", flush=True)
    try:
        get_json(f"{ES}/ops-alerts/_doc", {
            "@timestamp": dt.datetime.now(dt.timezone.utc).isoformat(), "rule": rule, "state": state,
            "message": message, "delivered": sent}, auth=True)
    except Exception as exc:
        print(f"could not store the warning in Elasticsearch: {exc}", flush=True)
    return bool(sent) or not channels()


def update(active, problems, now, send=deliver):
    """Compare with the previous round, send what is new, repeated or cleared, and return the new state."""
    repeat = setting("MONITOR_REPEAT_HOURS", 12) * 3600
    # If metrics cannot be read, keep other warnings as they are instead of "clearing" them.
    blind = "elasticsearch" in problems or "collector" in problems
    result = {}
    for rule, message in problems.items():
        entry = dict(active.get(rule) or {"count": 0, "sent_at": None})
        entry.update(count=entry["count"] + 1, message=message)
        due = entry["sent_at"] is None or now - entry["sent_at"] >= repeat
        if entry["count"] >= FAILS_BEFORE_ALERT and due and send(rule, "warning", message):
            entry["sent_at"] = now
        result[rule] = entry
    for rule, entry in active.items():
        if rule in problems:
            continue
        if blind:
            result[rule] = entry
        elif entry["sent_at"] is not None and not send(rule, "cleared", "No longer failing. It was: " + entry["message"]):
            result[rule] = entry
    return result


def main():
    telemetry = Telemetry("ops-monitor")
    interval = setting("MONITOR_INTERVAL_SEC", 60)
    started = time.time()
    threading.Thread(target=container_logs.run, args=(interval,), daemon=True).start()
    active = json.loads(STATE.read_text()) if STATE.exists() else {}
    print(f"monitor started; channels: {', '.join(channels()) or 'log only'}", flush=True)
    while True:
        now = time.time()
        run_probes(telemetry, now)
        if now - started >= setting("MONITOR_GRACE_SEC", 300):  # give a fresh stack time to come up
            try:
                active = update(active, evaluate(), now)
                temporary = STATE.with_suffix(".tmp")
                temporary.write_text(json.dumps(active))
                temporary.replace(STATE)
            except Exception as exc:
                print(f"check failed: {type(exc).__name__}: {exc}", flush=True)
        time.sleep(max(1, interval - (time.time() - now)))


if __name__ == "__main__":
    main()

from collections import defaultdict
import datetime as dt
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent), str(HERE.parents[2])]
import hourly_es
import job
import webhdfs
from hourly_document import serialize

COLUMNS = [column.split()[0] for column in job.SCHEMA.split(", ")]
DAYS = 3


def documents(lines):
    readings = defaultdict(list)
    for raw in lines:
        try:
            message = json.loads(raw)
            country, period = message["country"], message["event_time"][:7]
        except (ValueError, KeyError, TypeError):
            continue
        for found in job.parse("open_meteo", raw, country, period, job.live_meteo):
            if found[0] == "ok":
                readings[found[1]].append(found[2])
    hours = defaultdict(list)
    for group in readings.items():
        row = dict(zip(COLUMNS, job.resolve(group)[0]))
        if row["pm25"] is not None:
            hours[row["station_id"], f"{row['event_time']:%Y-%m-%dT%H:00:00Z}"].append(row)
    found = {}
    for (station, hour), rows in hours.items():
        means = {}
        for name in ("pm25", "pm10"):
            values = sorted(row[name] for row in rows if row[name] is not None)
            means[name] = sum(values) / len(values) if values else None
        key, document = serialize({**rows[0], **means, "country": job.STATIONS[station]["country"], "hour_ts": hour})
        found[key] = document
    return found


def add(found):
    added, pairs = 0, sorted(found.items())
    for start in range(0, len(pairs), 500):
        lines = []
        for key, document in pairs[start:start + 500]:
            lines += [json.dumps({"create": {"_id": key}}), json.dumps(document, allow_nan=False)]
        result = hourly_es.request("POST", f"/{hourly_es.ALIAS}/_bulk?require_alias=true&refresh=true",
                                   ("\n".join(lines) + "\n").encode())
        for item in result["items"]:
            status = item["create"]["status"]
            if status == 201:
                added += 1
            elif status != 409:
                raise RuntimeError(f"Elasticsearch refused {item['create']['_id']}: {item['create'].get('error')}")
    return added


def publish():
    today = dt.datetime.now(dt.timezone.utc).date()
    folders = [f"/data/raw/live_aq/date={today - dt.timedelta(days=n)}" for n in range(DAYS)]
    return add(documents(webhdfs.read(sorted(webhdfs.listing(folders)))))


if __name__ == "__main__":
    print("added", publish(), "station hours")

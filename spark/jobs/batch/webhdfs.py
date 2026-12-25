import gzip
import io
import json
import sys
import time
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

NAMENODE = "http://namenode:9870"


def call(path, op, method="GET"):
    query = urlencode({"op": op, "user.name": "spark"})
    return urlopen(Request(f"{NAMENODE}/webhdfs/v1{quote(path)}?{query}", method=method), timeout=60)


def wait_ready(limit=120):
    deadline = time.monotonic() + limit
    while True:
        try:
            with urlopen(NAMENODE + "/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState", timeout=10) as response:
                state = json.load(response)["beans"][0]
            if state["FSState"] == "Operational" and state["NumLiveDataNodes"]:
                return
            reason = f"{state['FSState']}, {state['NumLiveDataNodes']} datanodes"
        except (OSError, LookupError) as exc:
            reason = str(exc)
        if time.monotonic() >= deadline:
            raise SystemExit("HDFS is not ready: " + reason)
        time.sleep(5)


def listing(folders):
    wait_ready()
    found, pending = {}, list(folders)
    while pending:
        folder = pending.pop()
        try:
            with call(folder, "LISTSTATUS") as response:
                items = json.load(response)["FileStatuses"]["FileStatus"]
        except HTTPError as exc:
            if exc.code != 404:
                raise
            continue
        for item in items:
            path = f"{folder}/{item['pathSuffix']}"
            if item["pathSuffix"].startswith(("_", ".")):
                continue
            if item["type"] == "DIRECTORY":
                pending.append(path)
            else:
                found[path] = item["length"]
    return found


def mkdirs(folders):
    for folder in folders:
        call(folder, "MKDIRS", "PUT").close()


def lines(name, stream):
    with stream:
        text = io.TextIOWrapper(gzip.GzipFile(fileobj=stream) if name.endswith(".gz") else stream, encoding="utf-8")
        yield from (line.rstrip("\n") for line in text)


def read(files):
    for path in files:
        yield from lines(path, call(path, "OPEN"))


def read_each(files):
    return {path: list(read([path])) for path in files}


if __name__ == "__main__":
    action = {"listing": listing, "mkdirs": mkdirs, "read_each": read_each}[sys.argv[1]]
    json.dump(action(json.load(sys.stdin)), sys.stdout)

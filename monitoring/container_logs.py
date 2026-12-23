"""Send warnings and errors from container logs to the collector, read through the Docker API.

Log files on disk differ per Docker engine (location and format), the API does not. Runs as a thread of monitor.py.
"""
import http.client
import json
import os
import re
import socket
import time

from otel_lite import Telemetry

SOCKET = "/var/run/docker.sock"
LEVEL = re.compile(r"\b(WARN|ERROR|FATAL)|Exception|Traceback")
# The monitor repeats what it reports elsewhere, and the collector's own complaints would feed themselves.
IGNORED = {"aq-otel-collector", "aq-ops-monitor"}
MAX_LINES = 50     # per container and round, so that a crash loop cannot flood Elasticsearch
MAX_BYTES = 2_000_000


class DockerConnection(http.client.HTTPConnection):
    def __init__(self):
        super().__init__("docker", timeout=20)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(SOCKET)


def docker_get(path):
    connection = DockerConnection()
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        body = response.read(MAX_BYTES)
        if response.status != 200:
            raise RuntimeError(f"Docker API {path.split('?')[0]}: HTTP {response.status}")
        return body
    finally:
        connection.close()


def lines(raw):
    """Split a log answer into text lines. Without a terminal, each chunk has an 8-byte header with its length."""
    chunks, position = [], 0
    while position + 8 <= len(raw) and raw[position] in (0, 1, 2) and raw[position + 1:position + 4] == b"\0\0\0":
        size = int.from_bytes(raw[position + 4:position + 8], "big")
        chunks.append(raw[position + 8:position + 8 + size])
        position += 8 + size
    text = b"".join(chunks) if chunks else raw
    return text.decode("utf-8", "replace").splitlines()


def problems(raw):
    """[(severity, text)] of the lines worth keeping, newest last."""
    found = []
    for line in lines(raw):
        match = LEVEL.search(line)
        if match:
            level = match.group(1) or "ERROR"
            found.append(("ERROR" if level == "FATAL" else level, line[:2000]))
    return found[-MAX_LINES:]


def collect(telemetry, since, until):
    for item in json.loads(docker_get("/containers/json")):
        name = item["Names"][0].lstrip("/")
        if not name.startswith("aq-") or name in IGNORED:
            continue
        try:
            raw = docker_get(f"/containers/{item['Id']}/logs?stdout=1&stderr=1&since={since}&until={until}")
        except Exception as exc:  # the container was removed in the meantime
            print(f"cannot read the log of {name}: {exc}", flush=True)
            continue
        for severity, text in problems(raw):
            telemetry.log(severity, text, {"container.name": name})


def run(interval=60):
    if not os.path.exists(SOCKET):
        print("container logs are not collected: the Docker socket is not mounted", flush=True)
        return
    telemetry = Telemetry("containers")
    since = int(time.time())
    while True:
        time.sleep(interval)
        until = int(time.time())
        try:
            collect(telemetry, since, until)
            since = until
        except Exception as exc:
            print(f"container logs: {type(exc).__name__}: {exc}", flush=True)

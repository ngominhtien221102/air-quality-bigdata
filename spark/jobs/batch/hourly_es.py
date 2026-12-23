"""Elasticsearch client restricted to hourly indices that this run creates itself.

Sandbox: a throwaway index. Production: a new version behind the alias `aqi_batch_hourly`, which moves in one step
after the new version is complete, so dashboards never see a half-written index.
"""
import base64
import json
import os
from datetime import datetime, timezone
import re
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from es_sink import _RETRYABLE_HTTP

TEMPLATE = "aqi_batch_hourly_tpl"
ALIAS = "aqi_batch_hourly"
VERSION = ALIAS + r"_v\d{14}_[0-9a-f]{8}"
OWNED = r"aqi_batch_sandbox_[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}|" + VERSION
FIELDS = dict(station_id="keyword", country="keyword", city="keyword", region="keyword",
              location="geo_point", hour_ts="date", pm25="double", pm10="double", aqi="integer")


def request(method, path, body=None):
    auth = base64.b64encode(("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()).decode()
    bulk = isinstance(body, bytes)
    headers = {"Authorization": "Basic " + auth,
               "Content-Type": "application/x-ndjson" if bulk else "application/json"}
    if body is not None and not bulk:
        body = json.dumps(body, allow_nan=False).encode()
    req = Request("http://elasticsearch:9200" + path, body, headers, method=method)
    with urlopen(req, timeout=45) as response:
        return json.load(response)


def check_mapping(properties):
    if {k:v.get("type") for k,v in properties.items()} != FIELDS:
        raise ValueError("unexpected hourly mapping")


def preflight():
    health = request("GET", "/_cluster/health")
    nodes = request("GET", "/_nodes/stats/jvm?filter_path=nodes.*.jvm.mem")["nodes"]
    print("ES", health["status"], "nodes", len(nodes))
    for node in nodes.values():
        mem = node["jvm"]["mem"]
        print("heap used percent", mem["heap_used_percent"], "max bytes", mem["heap_max_in_bytes"])
        if mem["heap_used_percent"] >= 90:
            raise RuntimeError("ES heap pressure")
    if not nodes or health["status"] not in ("green", "yellow") or health["timed_out"]:
        raise RuntimeError("ES unavailable")
    template, = request("GET", "/_index_template/" + TEMPLATE)["index_templates"]
    definition = template["index_template"]
    if template["name"] != TEMPLATE or "aqi_batch_*" not in definition["index_patterns"]:
        raise RuntimeError("missing batch template")
    check_mapping(definition["template"]["mappings"]["properties"])
    print("template", TEMPLATE, definition["index_patterns"])


def inspect_items(result, pending, index):
    items = result.get("items")
    if not isinstance(items, list) or len(items) != len(pending):
        raise RuntimeError("incomplete bulk item response")
    retry = []
    for pair, item in zip(pending, items):
        response = item.get("index", {})
        status = response.get("status")
        if response.get("_id") != pair[0] or response.get("_index") != index:
            raise RuntimeError("unexpected bulk item identity")
        if status in _RETRYABLE_HTTP:
            retry.append(pair)
        elif status not in (200, 201) or "error" in response:
            raise RuntimeError(f"permanent bulk failure id={pair[0]} status={status}")
    if not retry and result.get("errors") is not False:
        raise RuntimeError("inconsistent bulk response")
    return retry


def send_batch(index, pairs):
    if not re.fullmatch(OWNED, index):
        raise ValueError("an index created by this run is required")
    if not 1 <= len(pairs) <= 500:
        raise ValueError("invalid bulk size")
    pending = pairs
    for attempt in range(5):
        lines = []
        for key, doc in pending:
            lines.extend([json.dumps({"index":{"_id":key}}), json.dumps(doc, allow_nan=False)])
        try:
            result = request("POST", "/" + index + "/_bulk", ("\n".join(lines)+"\n").encode())
        except HTTPError as error:
            if error.code not in _RETRYABLE_HTTP:
                raise RuntimeError(f"bulk HTTP {error.code}") from None
        except (URLError, TimeoutError, ConnectionError):
            pass
        else:
            pending = inspect_items(result, pending, index)
            if not pending:
                return
        if attempt < 4:
            time.sleep(0.5 * 2**attempt)
    raise RuntimeError(f"bulk retries exhausted for {len(pending)} documents")


class Sandbox:
    def __init__(self):
        self._name = "aqi_batch_sandbox_" + str(uuid.uuid4())
        self._owner = None

    @property
    def name(self):
        return self._name

    def identity(self):
        info = request("GET", "/" + self.name + "/_settings")
        return info[self.name]["settings"]["index"]["uuid"]

    def create(self):
        if self._owner is not None:
            raise RuntimeError("already created")
        result = request("PUT", "/" + self.name, {})
        if not result.get("acknowledged") or result.get("index") != self.name:
            raise RuntimeError("unconfirmed sandbox creation")
        self._owner = self.identity()
        print("created", self.name, flush=True)
        properties = request("GET", "/" + self.name + "/_mapping")[self.name]["mappings"]["properties"]
        check_mapping(properties)
        print("mapping", {k:v["type"] for k,v in properties.items()})

    def verify_owner(self):
        if not self._owner or self._owner != self.identity():
            raise RuntimeError("sandbox ownership mismatch")

    def publish(self, documents):
        self.verify_owner()
        batch = []
        for pair in documents:
            batch.append(pair)
            if len(batch) == 500:
                send_batch(self.name, batch)
                batch = []
        if batch:
            send_batch(self.name, batch)
        if request("POST", "/" + self.name + "/_refresh")["_shards"]["failed"]:
            raise RuntimeError("refresh failed")

    def cleanup(self):
        if self._owner:
            self.verify_owner()
            if not request("DELETE", "/" + self.name)["acknowledged"]:
                raise RuntimeError("unconfirmed cleanup")
            self._owner = None
            print("removed", self.name)


class Production(Sandbox):
    def __init__(self):
        super().__init__()
        self._name = f"{ALIAS}_v{datetime.now(timezone.utc):%Y%m%d%H%M%S}_{uuid.uuid4().hex[:8]}"

    @staticmethod
    def current():
        """Name of the version in use, or None before the first publication."""
        try:
            names = list(request("GET", "/_alias/" + ALIAS))
        except HTTPError as error:
            if error.code != 404:
                raise
            try:
                request("GET", "/" + ALIAS)
            except HTTPError as missing:
                if missing.code == 404:
                    return None
                raise
            raise RuntimeError(f"{ALIAS} is a plain index, not an alias. Rename or delete it before publishing")
        if len(names) != 1 or not re.fullmatch(VERSION, names[0]):
            raise RuntimeError(f"alias {ALIAS} points to unexpected indices: {names}")
        return names[0]

    def activate(self, documents, allow_shrink=False):
        """Check the document count, move the alias here, and keep only the previous version for a rollback."""
        self.verify_owner()
        count = request("GET", "/" + self.name + "/_count")["count"]
        if not documents or count != documents:
            raise RuntimeError(f"expected {documents} documents, the new version has {count}")
        old = self.current()
        if old and not allow_shrink:
            before = request("GET", "/" + old + "/_count")["count"]
            if count < before:
                raise RuntimeError(f"the new version has {count} documents, the current one {before}")
        actions = [{"add": {"index": self.name, "alias": ALIAS}}]
        if old:
            actions.insert(0, {"remove": {"index": old, "alias": ALIAS}})
        if not request("POST", "/_aliases", {"actions": actions}).get("acknowledged"):
            raise RuntimeError("alias change not confirmed")
        self._owner = None  # in use now: cleanup() must not delete it
        print("activated", self.name, count, "documents, previous", old, flush=True)
        for name in request("GET", "/" + ALIAS + "_v*/_settings"):
            if re.fullmatch(VERSION, name) and name not in (self.name, old):
                request("DELETE", "/" + name)
                print("removed old version", name)


if __name__ == "__main__":
    preflight()

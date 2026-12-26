#!/usr/bin/env python3
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

KIBANA = os.environ.get("KIBANA_URL", "http://kibana:5601").rstrip("/")
AUTH = "Basic " + base64.b64encode(("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()).decode()
DASHBOARDS = {"aq-dashboard": "dashboard.ndjson", "aq-forecast-dashboard": "forecast.ndjson"}


def call(method, path, body=None, content_type="application/json"):
    request = urllib.request.Request(KIBANA + path, body, {
        "Authorization": AUTH, "Content-Type": content_type, "kbn-xsrf": "aq"}, method=method)
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)


def wait_until_ready(url, seconds=300):
    deadline = time.monotonic() + seconds
    while True:
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"Authorization": AUTH}), timeout=15):
                return
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(3)


def main():
    wait_until_ready(KIBANA + "/api/status")
    overwrite = os.environ.get("KIBANA_OVERWRITE") == "1"
    found = [] if overwrite else call(
        "GET", "/api/saved_objects/_find?type=dashboard&per_page=1000&fields=title")["saved_objects"]
    for identifier, name in DASHBOARDS.items():
        if any(item["id"] == identifier for item in found):
            print(f"Dashboard {identifier} đã có, giữ nguyên. Ghi đè bằng bản trong Git: KIBANA_OVERWRITE=1")
        else:
            import_file(identifier, Path(__file__).with_name(name))


def import_file(identifier, file):
    boundary = uuid.uuid4().hex
    body = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="dashboard.ndjson"\r\n'
            "Content-Type: application/ndjson\r\n\r\n").encode() + file.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
    result = call("POST", "/api/saved_objects/_import?overwrite=true", body, f"multipart/form-data; boundary={boundary}")
    if not result["success"]:
        sys.exit(f"Import lỗi: {json.dumps(result.get('errors'), ensure_ascii=False)[:2000]}")
    print(f"Đã nhập dashboard ({result['successCount']} đối tượng): http://localhost:5601/app/dashboards#/view/{identifier}")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.HTTPError as error:
        sys.exit(f"Kibana trả HTTP {error.code}: {error.read().decode('utf-8', 'replace')[:1000]}")

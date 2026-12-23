import base64
import json
import os
import time
import urllib.request
import uuid
from pathlib import Path

ES = os.environ.get("ES_URL", "http://elasticsearch:9200")
KIBANA = os.environ.get("KIBANA_URL", "http://kibana:5601")
AUTH = "Basic " + base64.b64encode(("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()).decode()
DASHBOARD = Path(__file__).parent / "kibana" / "dashboard.ndjson"


def call(method, url, body, content_type="application/json"):
    data = body if isinstance(body, bytes) else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Authorization": AUTH, "Content-Type": content_type,
                                                 "kbn-xsrf": "ops"}, method=method)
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
    wait_until_ready(f"{ES}/_cluster/health?wait_for_status=yellow&timeout=10s")
    wait_until_ready(f"{KIBANA}/api/status")
    days = int(os.environ.get("OPS_RETENTION_DAYS", "14"))
    for kind in ("metrics", "logs"):
        call("PUT", f"{ES}/_component_template/{kind}-otel@custom",
             {"template": {"lifecycle": {"data_retention": f"{days}d"},
                           "settings": {"index.number_of_replicas": 0, "index.lifecycle.prefer_ilm": False}}})
    print(f"monitoring data is kept for {days} days")
    call("PUT", f"{ES}/_index_template/ops_alerts_tpl", {
        "index_patterns": ["ops-alerts"],
        "template": {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
                     "mappings": {"properties": {
                         "@timestamp": {"type": "date"}, "rule": {"type": "keyword"}, "state": {"type": "keyword"},
                         "message": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
                         "delivered": {"type": "keyword"}}}}})
    print("ops-alerts template ready")
    try:
        import_dashboard()
    except Exception as exc:
        print(f"WARNING: dashboard import failed: {exc}")


def import_dashboard():
    if DASHBOARD.exists():
        boundary = uuid.uuid4().hex
        body = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="dashboard.ndjson"\r\n'
                "Content-Type: application/ndjson\r\n\r\n").encode() + DASHBOARD.read_bytes() \
            + f"\r\n--{boundary}--\r\n".encode()
        result = call("POST", f"{KIBANA}/api/saved_objects/_import?overwrite=true", body,
                      f"multipart/form-data; boundary={boundary}")
        if not result["success"]:
            raise RuntimeError(result.get("errors"))
        print(f"dashboard imported ({result['successCount']} objects)")


if __name__ == "__main__":
    main()

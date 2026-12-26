#!/usr/bin/env python3
"""Idempotent Elasticsearch initializer:
1. Sets kibana_system password using RFC-8259 JSON serialization (safe for any special chars).
2. Installs geo_point & date index templates for aqi_batch_*, aqi_rt_*, alerts/alerts-*, aqi_forecast(_latest).
3. Inspects existing indices per-index for incompatible 'location' mappings.
"""

import base64
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ES_URL = os.environ.get("ES_URL", "http://elasticsearch:9200").rstrip("/")
ELASTIC_PASSWORD = os.environ.get("ELASTIC_PASSWORD", "")
KIBANA_SYSTEM_PASSWORD = os.environ.get("KIBANA_SYSTEM_PASSWORD", "")

if not ELASTIC_PASSWORD or not KIBANA_SYSTEM_PASSWORD:
    print("ERROR: ELASTIC_PASSWORD and KIBANA_SYSTEM_PASSWORD must be non-empty.", file=sys.stderr)
    sys.exit(1)

AUTH_HEADER = "Basic " + base64.b64encode(f"elastic:{ELASTIC_PASSWORD}".encode("utf-8")).decode("ascii")


def es_request(method: str, path: str, payload=None, allow_404: bool = False):
    url = f"{ES_URL}{path}"
    data = None
    headers = {"Authorization": AUTH_HEADER}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = resp.read().decode("utf-8")
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if allow_404 and exc.code == 404:
            return 404, None
        print(f"ERROR: {method} {path} returned HTTP {exc.code}: {body}", file=sys.stderr)
        sys.exit(1)
    except Exception as exc:
        print(f"ERROR: {method} {path} failed: {exc}", file=sys.stderr)
        sys.exit(1)


def wait_until_ready(url, seconds=300):
    deadline = time.monotonic() + seconds
    while True:
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"Authorization": AUTH_HEADER}), timeout=15):
                return
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(3)


def main():
    wait_until_ready(f"{ES_URL}/_cluster/health?wait_for_status=yellow&timeout=10s")
    print("1. Configuring kibana_system password in Elasticsearch...")
    es_request(
        "POST",
        "/_security/user/kibana_system/_password",
        payload={"password": KIBANA_SYSTEM_PASSWORD},
    )
    print("   kibana_system password updated.")

    print("2. Installing Elasticsearch index templates (geo_point & date mappings)...")
    templates = {
        "aqi_batch_hourly_tpl": {
            "index_patterns": ["aqi_batch_*"],
            "template": {
                "settings": {
                    "number_of_shards": 1,
                    "number_of_replicas": 0,
                },
                "mappings": {
                    "properties": {
                        "station_id": {"type": "keyword"},
                        "country": {"type": "keyword"},
                        "city": {"type": "keyword"},
                        "region": {"type": "keyword"},
                        "location": {"type": "geo_point"},
                        "hour_ts": {"type": "date"},
                        "pm25": {"type": "double"},
                        "pm10": {"type": "double"},
                        "aqi": {"type": "integer"},
                    }
                }
            },
        },
        "aqi_rt_5m_tpl": {
            "index_patterns": ["aqi_rt_*"],
            "template": {
                "settings": {
                    "number_of_shards": 1,
                    "number_of_replicas": 0,
                },
                "mappings": {
                    "properties": {
                        "station_id": {"type": "keyword"},
                        "country": {"type": "keyword"},
                        "city": {"type": "keyword"},
                        "location": {"type": "geo_point"},
                        "window_start": {"type": "date"},
                        "window_end": {"type": "date"},
                        "pm25": {"type": "double"},
                        "pm10": {"type": "double"},
                        "aqi": {"type": "integer"},
                    }
                }
            },
        },
        "alerts_tpl": {
            "index_patterns": ["alerts", "alerts-*"],
            "template": {
                "settings": {
                    "number_of_shards": 1,
                    "number_of_replicas": 0,
                },
                "mappings": {
                    "properties": {
                        "alert_id": {"type": "keyword"},
                        "station_id": {"type": "keyword"},
                        "country": {"type": "keyword"},
                        "city": {"type": "keyword"},
                        "location": {"type": "geo_point"},
                        "window_start": {"type": "date"},
                        "window_end": {"type": "date"},
                        "detected_at": {"type": "date"},
                        "alert_type": {"type": "keyword"},
                        "severity": {"type": "keyword"},
                        "metric": {"type": "keyword"},
                        "observed_value": {"type": "double"},
                        "baseline_mean": {"type": "double"},
                        "baseline_std": {"type": "double"},
                        "z_score": {"type": "double"},
                        "aqi": {"type": "integer"},
                        "is_simulated": {"type": "boolean"},
                        "message": {"type": "text"},
                    }
                }
            },
        },
        # forecast_live.py adds the other fields when it creates the two indices
        "aqi_forecast_tpl": {
            "index_patterns": ["aqi_forecast", "aqi_forecast_latest"],
            "template": {
                "settings": {
                    "number_of_shards": 1,
                    "number_of_replicas": 0,
                },
                "mappings": {
                    "properties": {
                        "forecast_id": {"type": "keyword"},
                        "station_id": {"type": "keyword"},
                        "country": {"type": "keyword"},
                        "city": {"type": "keyword"},
                        "location": {"type": "geo_point"},
                        "issued_at": {"type": "date"},
                        "target_time": {"type": "date"},
                        "horizon_h": {"type": "integer"},
                        "pm25_pred": {"type": "double"},
                        "pm25_actual": {"type": "double"},
                        "is_simulated": {"type": "boolean"},
                    }
                }
            },
        },
    }

    for name, body in templates.items():
        es_request("PUT", f"/_index_template/{name}", payload=body)
        print(f"   Template '{name}' acknowledged.")

    print("3. Checking existing indices for incompatible 'location' mappings...")
    for pattern in ("aqi_batch_*", "aqi_rt_*", "alerts", "alerts-*"):
        encoded = urllib.parse.quote(pattern, safe="")
        status, data = es_request("GET", f"/{encoded}/_mapping/field/location", allow_404=True)
        if status == 404 or not isinstance(data, dict):
            continue
        for idx_name, idx_info in data.items():
            loc_entry = idx_info.get("mappings", {}).get("location")
            if not loc_entry:
                continue
            mapping_def = loc_entry.get("mapping", {}).get("location", {})
            loc_type = mapping_def.get("type")
            if loc_type != "geo_point":
                print(
                    f"WARNING: Index '{idx_name}' has incompatible 'location' mapping "
                    f"(type={loc_type!r}, expected 'geo_point'). Inspect _mapping and reindex.",
                    file=sys.stderr,
                )

    print("Elasticsearch Basic Auth & index templates setup completed.")


if __name__ == "__main__":
    main()

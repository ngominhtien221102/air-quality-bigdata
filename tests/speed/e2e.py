"""Targeted E2E scenarios for a running Speed job (spark/jobs/speed/speed_layer.py) (host side, Kafka at 127.0.0.1:29092).

  stuck     : VN-HUE-001 sends 8 identical pm25=20.0 readings          -> SENSOR_FAULT (stddev=0)
  escalate  : VN-HP-001 sends pm25=100 (MEDIUM), waits, then 400s      -> same alert_id re-published as HIGH/CRITICAL
  late      : VN-CT-001 readings 20 minutes old                         -> dropped by the 10-minute watermark

All records carry is_simulated=true and source='e2e_test'.
    .venv/bin/python tests/speed/e2e.py --wait 45
"""
import argparse
import datetime as dt
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from kafka import KafkaProducer  # noqa: E402

from ingestion.normalizer import build_event_id, pm25_to_us_epa_aqi  # noqa: E402
from ingestion.stations_catalog import VIETNAM_CITIES  # noqa: E402

STATIONS = {s["station_id"]: s for s in VIETNAM_CITIES}


def event(sid, pm25, when):
    s = STATIONS[sid]
    iso = when.strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"event_id": build_event_id(sid, iso), "station_id": sid, "country": "VN", "city": s["city"],
            "lat": s["lat"], "lon": s["lon"], "event_time": iso, "pm25": pm25, "pm10": None, "no2": None,
            "o3": None, "so2": None, "co": None, "aqi": pm25_to_us_epa_aqi(pm25)[0], "raw_value": pm25,
            "raw_unit": "ug/m3", "source": "e2e_test", "is_simulated": True}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="127.0.0.1:29092")
    ap.add_argument("--wait", type=int, default=45, help="seconds between escalation phases (> 1 trigger)")
    a = ap.parse_args()
    p = KafkaProducer(bootstrap_servers=a.bootstrap, key_serializer=str.encode,
                      value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)

    def send(evts, label):
        for e in evts:
            p.send("raw.aq", key=e["station_id"], value=e)
        p.flush()
        print(f"[{dt.datetime.now(dt.timezone.utc):%H:%M:%S}Z] {label}: sent {len(evts)}")

    send([event("VN-HUE-001", 20.0, now - dt.timedelta(seconds=i)) for i in range(8)], "stuck VN-HUE-001 x8 pm25=20.0")
    send([event("VN-CT-001", 300.0, now - dt.timedelta(minutes=20, seconds=i)) for i in range(5)],
         "late VN-CT-001 x5 (20 min old, pm25=300)")
    send([event("VN-HP-001", 100.0 + i, now - dt.timedelta(seconds=i)) for i in range(3)], "escalate phase 1 VN-HP-001 ~100")
    time.sleep(a.wait)
    later = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    if later.minute // 5 != now.minute // 5:
        print("WARN: crossed a 5-minute boundary, phase 2 lands in a new window; rerun for the escalation check")
    send([event("VN-HP-001", 400.0 + i, later - dt.timedelta(seconds=i)) for i in range(6)], "escalate phase 2 VN-HP-001 ~400")
    p.close()


if __name__ == "__main__":
    main()

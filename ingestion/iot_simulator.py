"""IoT Sensor Replay Simulator -> Kafka topic `raw.aq` (Velocity + Demo Alerts).
Replays real Vietnam Air Quality records (from data/openmeteo/aq or tests/fixtures/sample_aq.jsonl)
with configurable throughput (--rate msg/s) and optional anomaly injection:
  --inject-spike : injects PM2.5=245.0 on VN-HN-001 (tests THRESHOLD_EXCEEDED + ZSCORE_SPIKE)
  --inject-fault : injects PM2.5=-5.0 on VN-DN-001 (tests SENSOR_FAULT)

Requires: pip install kafka-python-ng   (or kafka-python)

Examples:
    python ingestion/iot_simulator.py --rate 20 --max-events 100 --inject-spike --inject-fault
"""

import argparse
import datetime as dt
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from ingestion.normalizer import build_event_id, pm25_to_us_epa_aqi  # noqa: E402


def load_source_records(source_dir: Path) -> list:
    records = []
    files = sorted(source_dir.glob("VN_*.jsonl")) if source_dir.exists() else []
    if not files:
        fallback = ROOT / "tests" / "fixtures" / "sample_aq.jsonl"
        files = [fallback] if fallback.exists() else []
    for fp in files:
        with fp.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description="IoT Replay Simulator pushing JSON events into Kafka raw.aq")
    parser.add_argument("--bootstrap", default="127.0.0.1:29092", help="Kafka bootstrap server")
    parser.add_argument("--topic", default="raw.aq", help="Target Kafka topic")
    parser.add_argument("--rate", type=float, default=10.0, help="Messages per second")
    parser.add_argument("--max-events", type=int, default=100, help="Max events to send (0 = infinite loop)")
    parser.add_argument("--inject-spike", action="store_true", help="Inject pollution spike every 25 events")
    parser.add_argument("--inject-fault", action="store_true", help="Inject sensor fault (-5.0) every 40 events")
    parser.add_argument("--source-dir", default=str(ROOT / "data" / "openmeteo" / "aq"), help="JSONL source directory")
    args = parser.parse_args()

    try:
        from kafka import KafkaProducer
    except ImportError:
        print("ERROR: Missing Kafka Python client. Install with: pip install kafka-python-ng", file=sys.stderr)
        sys.exit(1)

    records = load_source_records(Path(args.source_dir))
    if not records:
        print("ERROR: No source records found to replay.", file=sys.stderr)
        sys.exit(1)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )

    interval = 1.0 / max(args.rate, 0.1)
    sent = 0
    idx = 0
    print(f"Replaying {len(records)} base records -> {args.bootstrap} [{args.topic}] at {args.rate} msg/s")
    try:
        while args.max_events == 0 or sent < args.max_events:
            base = dict(records[idx % len(records)])
            now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            base["event_time"] = now_iso
            base["source"] = "simulator"
            base["is_simulated"] = True

            if args.inject_spike and sent > 0 and sent % 25 == 0:
                base["station_id"] = "VN-HN-001"
                base["city"] = "Hanoi"
                base["country"] = "VN"
                base["lat"], base["lon"] = 21.0285, 105.8542
                base["pm25"] = 245.0
                base["aqi"], _ = pm25_to_us_epa_aqi(245.0)
                print(f"  [INJECT SPIKE] VN-HN-001 pm25=245.0 aqi={base['aqi']}")
            elif args.inject_fault and sent > 0 and sent % 40 == 0:
                base["station_id"] = "VN-DN-001"
                base["city"] = "Da Nang"
                base["country"] = "VN"
                base["lat"], base["lon"] = 16.0544, 108.2022
                base["pm25"] = -5.0
                base["aqi"] = None
                print("  [INJECT FAULT] VN-DN-001 pm25=-5.0")

            base["event_id"] = build_event_id(base["station_id"], now_iso)
            producer.send(args.topic, key=base["station_id"], value=base)
            sent += 1
            idx += 1
            if sent % 20 == 0:
                producer.flush()
                print(f"  Sent {sent} events...")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush()
        producer.close()
        print(f"Finished! Total events sent to '{args.topic}': {sent}")


if __name__ == "__main__":
    main()

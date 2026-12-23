"""Fetch real-time Weather & Air Quality from public APIs and push to Kafka:
  - `raw.wx` (key=city): Open-Meteo Current Weather API (free, no key; km/h -> m/s).
  - `raw.aq` (key=station_id):
      * WAQI / AQICN API if WAQI_TOKEN is set in .env (preserves raw_unit='us_epa_aqi', never fakes pm25).
      * Open-Meteo Current Air Quality API (free, no key) for full 20 VN + 6 ASEAN coverage.

Delivery & dedup rules (SCHEMA_CONTRACT section 7):
  - A record is sent only if its event_time is newer than the cursor of (source, station);
    Open-Meteo "current" changes hourly, so polling more often does not resend the same hour.
  - The cursor (in memory, and in PostgreSQL `ingest_state` with --record-state) advances
    ONLY for records Kafka acknowledged (future.get() succeeded).
  - A failing station/API is logged and skipped; it never stops the polling loop.
    With --once the exit code is 1 if anything failed.

Examples:
    # Run once for Vietnam (20 cities -> raw.aq + raw.wx)
    python ingestion/fetch_realtime_api.py --scope vn --once --record-state

    # Poll every 30 minutes (1800s) for all 26 cities
    python ingestion/fetch_realtime_api.py --scope all --interval 1800 --record-state
"""

import argparse
import datetime as dt
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from ingestion.normalizer import (  # noqa: E402
    build_event_id,
    kmh_to_ms,
    normalize_waqi_aqi,
    pm25_to_us_epa_aqi,
)
from ingestion.stations_catalog import ASEAN_BENCHMARK_CITIES, VIETNAM_CITIES  # noqa: E402
from spark.jobs.otel_lite import Telemetry  # noqa: E402

AQ_CURRENT_BASE = "https://air-quality-api.open-meteo.com/v1/air-quality"
WX_CURRENT_BASE = "https://api.open-meteo.com/v1/forecast"
WAQI_GEO_BASE = "https://api.waqi.info/feed"


def load_env_file(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
            v = v[1:-1]
        os.environ.setdefault(k, v)


def fetch_json(url: str, tries: int = 3) -> dict:
    for i in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=20) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception:
            if i == tries - 1:
                raise
            time.sleep(1.0 * (2 ** i))
    return {}


def to_utc_iso(ts_str: str) -> str:
    if not ts_str:
        return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if ts_str.endswith("Z"):
        return ts_str
    if len(ts_str) == 16:
        return ts_str + ":00Z"
    return dt.datetime.fromisoformat(ts_str).astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fetch_openmeteo_current_aq(station: dict) -> dict:
    params = urllib.parse.urlencode({
        "latitude": station["lat"],
        "longitude": station["lon"],
        "current": "pm2_5,pm10,nitrogen_dioxide,ozone,sulphur_dioxide,carbon_monoxide",
        "timezone": "UTC",
    })
    resp = fetch_json(f"{AQ_CURRENT_BASE}?{params}")
    cur = resp.get("current", {})
    pm25 = cur.get("pm2_5")
    if pm25 is None:
        return {}
    event_time = to_utc_iso(cur.get("time", ""))
    co_ug = cur.get("carbon_monoxide")
    co_mg = round(co_ug / 1000.0, 4) if co_ug is not None else None
    aqi, _ = pm25_to_us_epa_aqi(pm25)
    return {
        "event_id": build_event_id(station["station_id"], event_time),
        "station_id": station["station_id"],
        "country": station["country"],
        "city": station["city"],
        "lat": station["lat"],
        "lon": station["lon"],
        "event_time": event_time,
        "pm25": round(float(pm25), 2),
        "pm10": cur.get("pm10"),
        "no2": cur.get("nitrogen_dioxide"),
        "o3": cur.get("ozone"),
        "so2": cur.get("sulphur_dioxide"),
        "co": co_mg,
        "aqi": aqi,
        "raw_value": round(float(pm25), 2),
        "raw_unit": "ug/m3",
        "source": "open_meteo",
        "is_simulated": False,
    }


def fetch_openmeteo_current_wx(station: dict) -> dict:
    params = urllib.parse.urlencode({
        "latitude": station["lat"],
        "longitude": station["lon"],
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,wind_direction_10m,precipitation",
        "timezone": "UTC",
    })
    resp = fetch_json(f"{WX_CURRENT_BASE}?{params}")
    cur = resp.get("current", {})
    if not cur:
        return {}
    units = resp.get("current_units", {})
    wind_is_kmh = units.get("wind_speed_10m", "km/h").lower() in ("km/h", "kmh")
    raw_wind = cur.get("wind_speed_10m")
    wind_ms = kmh_to_ms(raw_wind) if wind_is_kmh else raw_wind
    return {
        "city": station["city"],
        "station_id": station["station_id"],
        "country": station["country"],
        "lat": station["lat"],
        "lon": station["lon"],
        "event_time": to_utc_iso(cur.get("time", "")),
        "temp_c": cur.get("temperature_2m"),
        "humidity_pct": cur.get("relative_humidity_2m"),
        "wind_speed_ms": wind_ms,
        "wind_dir_deg": cur.get("wind_direction_10m"),
        "precip_mm": cur.get("precipitation"),
        "source": "open_meteo",
    }


def fetch_waqi_aq(station: dict, token: str) -> dict:
    url = f"{WAQI_GEO_BASE}/geo:{station['lat']};{station['lon']}/?token={urllib.parse.quote(token)}"
    resp = fetch_json(url)
    if resp.get("status") != "ok":
        return {}
    data = resp.get("data", {})
    iaqi = data.get("iaqi", {})
    pm25_aqi = iaqi.get("pm25", {}).get("v")
    if pm25_aqi is None:
        return {}
    norm = normalize_waqi_aqi(pm25_aqi)
    iso_raw = data.get("time", {}).get("iso", "")
    event_time = to_utc_iso(iso_raw)
    sid = f"{station['station_id']}-WAQI"
    return {
        "event_id": build_event_id(sid, event_time),
        "station_id": sid,
        "country": station["country"],
        "city": station["city"],
        "lat": station["lat"],
        "lon": station["lon"],
        "event_time": event_time,
        "pm25": norm["pm25"],
        "pm10": None,
        "no2": None,
        "o3": None,
        "so2": None,
        "co": None,
        "aqi": norm["aqi"],
        "raw_value": norm["raw_value"],
        "raw_unit": norm["raw_unit"],
        "source": "waqi_api",
        "is_simulated": False,
    }


def record_cursor_pg(rows: list) -> None:
    import psycopg2

    pg_uri = os.environ.get("PG_URI", "").strip()
    if not pg_uri:
        print("WARNING: PG_URI not set, skipping ingest_state update.", file=sys.stderr)
        return
    sql = """
    INSERT INTO ingest_state (source_name, scope_key, last_fetched_at, records_count, updated_at)
    VALUES (%s, %s, %s, %s, NOW())
    ON CONFLICT (source_name, scope_key) DO UPDATE SET
        last_fetched_at = GREATEST(ingest_state.last_fetched_at, EXCLUDED.last_fetched_at),
        records_count   = ingest_state.records_count + EXCLUDED.records_count,
        updated_at      = NOW();
    """
    conn = psycopg2.connect(pg_uri, connect_timeout=15)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.executemany(sql, rows)
    finally:
        conn.close()


def load_cursors_pg() -> dict:
    """Read last delivered event_time per (source_name, scope_key) from ingest_state."""
    import psycopg2

    pg_uri = os.environ.get("PG_URI", "").strip()
    if not pg_uri:
        print("WARNING: PG_URI not set, starting with empty cursors.", file=sys.stderr)
        return {}
    conn = psycopg2.connect(pg_uri, connect_timeout=15)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT source_name, scope_key, last_fetched_at FROM ingest_state "
                "WHERE source_name = ANY(%s)",
                (list(REALTIME_SOURCES),),
            )
            return {
                (src, scope): ts.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                for src, scope, ts in cur.fetchall()
            }
    finally:
        conn.close()


# Cursor source names written to ingest_state (one cursor per source x station).
REALTIME_SOURCES = ("open_meteo_rt_aq", "open_meteo_rt_wx", "waqi_rt_aq")

# Fetchers per cursor source: (cursor source, topic, fetch function, Kafka key field).
FETCHERS = (
    ("open_meteo_rt_aq", "raw.aq", fetch_openmeteo_current_aq, "station_id"),
    ("open_meteo_rt_wx", "raw.wx", fetch_openmeteo_current_wx, "city"),
)


def run_cycle(stations: list, producer, waqi_token: str, dry_run: bool, record_state: bool, cursors: dict) -> int:
    """Fetch every station once, send only records newer than the cursor, advance the
    cursor only for records Kafka acknowledged. `cursors` is updated in place.
    Returns the number of failures (fetch errors + undelivered messages)."""
    counts = {"raw.aq": 0, "raw.wx": 0}
    skipped = 0
    failures = 0
    pending = []  # (future, topic, cursor_key, event_time)

    for s in stations:
        jobs = list(FETCHERS)
        if waqi_token and s["country"] == "VN":
            jobs.append(("waqi_rt_aq", "raw.aq", lambda st: fetch_waqi_aq(st, waqi_token), "station_id"))

        for source, topic, fetch, key_field in jobs:
            try:
                rec = fetch(s)
            except Exception as exc:
                failures += 1
                print(f"  [WARN] {source} fetch failed for {s['station_id']}: {exc}", file=sys.stderr)
                continue
            if not rec:
                continue
            cursor_key = (source, s["station_id"])
            last = cursors.get(cursor_key)
            if last is not None and rec["event_time"] <= last:
                skipped += 1  # same hour already delivered -> do not resend
                continue
            if dry_run:
                counts[topic] += 1
                continue
            try:
                future = producer.send(topic, key=rec[key_field], value=rec)
            except Exception as exc:
                failures += 1
                print(f"  [WARN] send to {topic} failed for {s['station_id']}: {exc}", file=sys.stderr)
                continue
            pending.append((future, topic, cursor_key, rec["event_time"]))

        time.sleep(0.1)

    delivered_rows = []
    if pending:
        producer.flush()
        for future, topic, cursor_key, event_time in pending:
            try:
                future.get(timeout=30)
            except Exception as exc:
                failures += 1
                print(f"  [WARN] delivery to {topic} failed for {cursor_key[1]}: {exc}", file=sys.stderr)
                continue
            counts[topic] += 1
            if event_time > cursors.get(cursor_key, ""):
                cursors[cursor_key] = event_time
            delivered_rows.append((cursor_key[0], cursor_key[1], event_time, 1))

    if record_state and delivered_rows:
        try:
            record_cursor_pg(delivered_rows)
        except Exception as exc:
            failures += 1
            print(f"  [WARN] ingest_state update failed (Kafka data is delivered): {exc}", file=sys.stderr)

    now_lbl = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(
        f"[{now_lbl}] Realtime cycle done: raw.aq={counts['raw.aq']}, raw.wx={counts['raw.wx']}, "
        f"skipped_unchanged={skipped}, failures={failures}" + (" (dry-run)" if dry_run else "")
    )
    if not dry_run:
        telemetry = Telemetry("live-fetcher")
        telemetry.metrics([("aq.fetch.delivered", n, {"topic": topic}) for topic, n in counts.items()]
                          + [("aq.fetch.unchanged", skipped, {}), ("aq.fetch.failures", failures, {})])
    return failures


def main() -> None:
    load_env_file(ROOT / ".env")

    parser = argparse.ArgumentParser(description="Fetch real-time AQ + Weather APIs -> Kafka raw.aq / raw.wx")
    parser.add_argument("--bootstrap", default="127.0.0.1:29092", help="Kafka bootstrap server")
    parser.add_argument("--scope", choices=["vn", "asean", "all"], default="vn", help="vn (20), asean (6), all (26)")
    parser.add_argument("--once", action="store_true", help="Run a single fetch cycle and exit")
    parser.add_argument("--interval", type=int, default=1800, help="Polling interval in seconds (default: 1800s)")
    parser.add_argument("--dry-run", action="store_true", help="Fetch APIs without sending to Kafka or DB")
    parser.add_argument("--record-state", action="store_true", help="Update PostgreSQL ingest_state after flush")
    args = parser.parse_args()

    stations = []
    if args.scope in ("vn", "all"):
        stations.extend(VIETNAM_CITIES)
    if args.scope in ("asean", "all"):
        stations.extend(ASEAN_BENCHMARK_CITIES)

    waqi_token = os.environ.get("WAQI_TOKEN", "").strip()
    producer = None
    if not args.dry_run:
        try:
            from kafka import KafkaProducer
        except ImportError:
            print("ERROR: Missing Kafka Python client. Install with: pip install -r requirements.txt", file=sys.stderr)
            sys.exit(1)
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks="all",
            retries=5,
        )

    # Cursors live in memory across cycles; with --record-state they are also seeded from
    # and persisted to PostgreSQL so a restarted process does not resend the same hour.
    cursors = {}
    if args.record_state and not args.dry_run:
        try:
            cursors = load_cursors_pg()
            print(f"Loaded {len(cursors)} cursors from ingest_state.")
        except Exception as exc:
            print(f"WARNING: could not read ingest_state, starting with empty cursors: {exc}", file=sys.stderr)

    exit_code = 0
    try:
        while True:
            try:
                failures = run_cycle(stations, producer, waqi_token, args.dry_run, args.record_state, cursors)
            except Exception as exc:  # keep polling even if a whole cycle breaks
                failures = 1
                print(f"[ERROR] Realtime cycle aborted: {exc}", file=sys.stderr)
            if args.once:
                exit_code = 1 if failures else 0
                break
            time.sleep(max(30, args.interval))
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        if producer is not None:
            producer.flush()
            producer.close()
    sys.exit(exit_code)


if __name__ == "__main__":
    main()

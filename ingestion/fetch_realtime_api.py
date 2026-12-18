"""Fetch real-time Weather & Air Quality from public APIs and push to Kafka:
  - `raw.wx` (key=city): Open-Meteo Current Weather API (free, no key; km/h -> m/s).
  - `raw.aq` (key=station_id):
      * WAQI / AQICN API if WAQI_TOKEN is set in .env (preserves raw_unit='us_epa_aqi', never fakes pm25).
      * Open-Meteo Current Air Quality API (free, no key) for full 20 VN + 6 ASEAN coverage.

Updates PostgreSQL `ingest_state` ONLY after Kafka producer.flush() succeeds.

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


def run_cycle(stations: list, producer, waqi_token: str, dry_run: bool, record_state: bool) -> None:
    aq_sent = 0
    wx_sent = 0
    cursor_rows = []

    for s in stations:
        aq_rec = fetch_openmeteo_current_aq(s)
        if aq_rec:
            if not dry_run:
                producer.send("raw.aq", key=aq_rec["station_id"], value=aq_rec)
            aq_sent += 1
            cursor_rows.append(("open_meteo_rt_aq", s["station_id"], aq_rec["event_time"], 1))

        wx_rec = fetch_openmeteo_current_wx(s)
        if wx_rec:
            if not dry_run:
                producer.send("raw.wx", key=wx_rec["city"], value=wx_rec)
            wx_sent += 1
            cursor_rows.append(("open_meteo_rt_wx", s["station_id"], wx_rec["event_time"], 1))

        if waqi_token and s["country"] == "VN":
            try:
                waqi_rec = fetch_waqi_aq(s, waqi_token)
                if waqi_rec:
                    if not dry_run:
                        producer.send("raw.aq", key=waqi_rec["station_id"], value=waqi_rec)
                    aq_sent += 1
                    cursor_rows.append(("waqi_rt_aq", s["station_id"], waqi_rec["event_time"], 1))
            except Exception as exc:
                print(f"  [WARN] WAQI skipped for {s['station_id']}: {exc}", file=sys.stderr)

        time.sleep(0.1)

    if not dry_run and producer is not None:
        producer.flush()

    if record_state and not dry_run and cursor_rows:
        record_cursor_pg(cursor_rows)

    now_lbl = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{now_lbl}] Realtime cycle done: raw.aq={aq_sent}, raw.wx={wx_sent}" + (" (dry-run)" if dry_run else ""))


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
        )

    try:
        while True:
            run_cycle(stations, producer, waqi_token, args.dry_run, args.record_state)
            if args.once:
                break
            time.sleep(max(30, args.interval))
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        if producer is not None:
            producer.flush()
            producer.close()


if __name__ == "__main__":
    main()

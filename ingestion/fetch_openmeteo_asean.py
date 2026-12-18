"""Fetch real hourly Air Quality + Weather from Open-Meteo (free, no API key)
for 20 Vietnam cities (North/Central/South) + 6 ASEAN benchmark cities.
Outputs JSONL files strictly matching docs/SCHEMA_CONTRACT.md:
  - UTC ISO-8601 timestamps
  - wind_speed_ms converted from km/h -> m/s (divide by 3.6)
  - co converted from ug/m3 -> mg/m3 (divide by 1000)
  - US EPA AQI computed from PM2.5

Examples:
    # Fast 7-day sample for all 26 cities (20 VN + 6 ASEAN)
    python ingestion/fetch_openmeteo_asean.py --days 7

    # 1-year historical dataset (2024-01-01 to 2024-12-31) + record cursor in PostgreSQL
    python ingestion/fetch_openmeteo_asean.py --start 2024-01-01 --end 2024-12-31 --record-state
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

from ingestion.normalizer import build_event_id, kmh_to_ms, pm25_to_us_epa_aqi  # noqa: E402
from ingestion.stations_catalog import ASEAN_BENCHMARK_CITIES, VIETNAM_CITIES  # noqa: E402

AQ_BASE = "https://air-quality-api.open-meteo.com/v1/air-quality"
WX_ARCHIVE_BASE = "https://archive-api.open-meteo.com/v1/archive"
WX_FORECAST_BASE = "https://api.open-meteo.com/v1/forecast"


def fetch_json(url: str, tries: int = 4) -> dict:
    for i in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception:
            if i == tries - 1:
                raise
            time.sleep(1.5 * (2 ** i))
    return {}


def load_env_file(env_path: Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def fetch_station(station: dict, start_date: str, end_date: str, aq_dir: Path, wx_dir: Path, use_archive_wx: bool) -> tuple:
    lat, lon = station["lat"], station["lon"]
    sid = station["station_id"]
    country = station["country"]
    city = station["city"]

    # 1. Air Quality hourly
    aq_params = urllib.parse.urlencode({
        "latitude": lat,
        "longitude": lon,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": "pm2_5,pm10,nitrogen_dioxide,ozone,sulphur_dioxide,carbon_monoxide",
        "timezone": "UTC",
    })
    aq_resp = fetch_json(f"{AQ_BASE}?{aq_params}")
    aq_h = aq_resp.get("hourly", {})
    aq_times = aq_h.get("time", [])

    aq_file = aq_dir / f"{country}_{sid}_{start_date}_{end_date}.jsonl"
    aq_tmp = aq_file.with_suffix(".jsonl.part")
    aq_count = 0
    last_ts = None
    with aq_tmp.open("w", encoding="utf-8") as f:
        for idx, t in enumerate(aq_times):
            pm25 = aq_h.get("pm2_5", [None])[idx]
            if pm25 is None:
                continue
            event_time = t + ":00Z" if len(t) == 16 else t
            co_ug = aq_h.get("carbon_monoxide", [None])[idx]
            co_mg = round(co_ug / 1000.0, 4) if co_ug is not None else None
            aqi, _ = pm25_to_us_epa_aqi(pm25)
            rec = {
                "event_id": build_event_id(sid, event_time),
                "station_id": sid,
                "country": country,
                "city": city,
                "lat": lat,
                "lon": lon,
                "event_time": event_time,
                "pm25": round(float(pm25), 2),
                "pm10": aq_h.get("pm10", [None])[idx],
                "no2": aq_h.get("nitrogen_dioxide", [None])[idx],
                "o3": aq_h.get("ozone", [None])[idx],
                "so2": aq_h.get("sulphur_dioxide", [None])[idx],
                "co": co_mg,
                "aqi": aqi,
                "raw_value": round(float(pm25), 2),
                "raw_unit": "ug/m3",
                "source": "open_meteo",
                "is_simulated": False,
            }
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            aq_count += 1
            last_ts = event_time
    os.replace(aq_tmp, aq_file)

    # 2. Weather hourly (Open-Meteo defaults wind_speed_10m to km/h -> explicitly convert via kmh_to_ms!)
    wx_base = WX_ARCHIVE_BASE if use_archive_wx else WX_FORECAST_BASE
    wx_params = urllib.parse.urlencode({
        "latitude": lat,
        "longitude": lon,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m,wind_direction_10m,precipitation",
        "timezone": "UTC",
    })
    wx_resp = fetch_json(f"{wx_base}?{wx_params}")
    wx_h = wx_resp.get("hourly", {})
    wx_units = wx_resp.get("hourly_units", {})
    wind_is_kmh = wx_units.get("wind_speed_10m", "km/h").lower() in ("km/h", "kmh")
    wx_times = wx_h.get("time", [])

    wx_file = wx_dir / f"{country}_{sid}_{start_date}_{end_date}.jsonl"
    wx_tmp = wx_file.with_suffix(".jsonl.part")
    wx_count = 0
    with wx_tmp.open("w", encoding="utf-8") as f:
        for idx, t in enumerate(wx_times):
            event_time = t + ":00Z" if len(t) == 16 else t
            raw_wind = wx_h.get("wind_speed_10m", [None])[idx]
            wind_ms = kmh_to_ms(raw_wind) if wind_is_kmh else raw_wind
            rec = {
                "city": city,
                "station_id": sid,
                "country": country,
                "lat": lat,
                "lon": lon,
                "event_time": event_time,
                "temp_c": wx_h.get("temperature_2m", [None])[idx],
                "humidity_pct": wx_h.get("relative_humidity_2m", [None])[idx],
                "wind_speed_ms": wind_ms,
                "wind_dir_deg": wx_h.get("wind_direction_10m", [None])[idx],
                "precip_mm": wx_h.get("precipitation", [None])[idx],
                "source": "open_meteo",
            }
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            wx_count += 1
    os.replace(wx_tmp, wx_file)

    return aq_count, wx_count, last_ts


def record_cursor_pg(records: list) -> None:
    import psycopg2

    load_env_file(ROOT / ".env")
    pg_uri = os.environ.get("PG_URI")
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
                cur.executemany(sql, records)
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch Open-Meteo AQ + Weather for Vietnam & ASEAN")
    parser.add_argument("--scope", choices=["vn", "asean", "all"], default="all", help="vn (20 cities), asean (6), all (26)")
    parser.add_argument("--days", type=int, default=7, help="Number of past days ending 2 days ago (ignored if --start/--end set)")
    parser.add_argument("--start", default="", help="Start date YYYY-MM-DD")
    parser.add_argument("--end", default="", help="End date YYYY-MM-DD")
    parser.add_argument("--record-state", action="store_true", help="Record cursor in PostgreSQL ingest_state after write")
    parser.add_argument("--out-dir", default=str(ROOT / "data" / "openmeteo"), help="Output root directory")
    args = parser.parse_args()

    if args.start and args.end:
        start_date, end_date = args.start, args.end
        use_archive_wx = True
    else:
        today = dt.date.today()
        # Use 2024-12 window if system clock is ahead of real-world archive, or past N days
        ref_end = min(today - dt.timedelta(days=2), dt.date(2025, 12, 31))
        end_date = ref_end.isoformat()
        start_date = (ref_end - dt.timedelta(days=max(1, args.days - 1))).isoformat()
        use_archive_wx = True

    stations = []
    if args.scope in ("vn", "all"):
        stations.extend(VIETNAM_CITIES)
    if args.scope in ("asean", "all"):
        stations.extend(ASEAN_BENCHMARK_CITIES)

    aq_dir = Path(args.out_dir) / "aq"
    wx_dir = Path(args.out_dir) / "wx"
    aq_dir.mkdir(parents=True, exist_ok=True)
    wx_dir.mkdir(parents=True, exist_ok=True)

    print(f"Fetching Open-Meteo AQ + Weather: {len(stations)} stations | {start_date} -> {end_date}")
    total_aq = 0
    total_wx = 0
    cursor_rows = []
    for s in stations:
        aq_c, wx_c, last_ts = fetch_station(s, start_date, end_date, aq_dir, wx_dir, use_archive_wx)
        total_aq += aq_c
        total_wx += wx_c
        if last_ts:
            cursor_rows.append(("open_meteo_aq", s["station_id"], last_ts, aq_c))
        print(f"  [OK] {s['station_id']:<10} ({s['city']:<16}) -> AQ={aq_c}, WX={wx_c}")
        time.sleep(0.15)  # polite pacing

    if args.record_state and cursor_rows:
        record_cursor_pg(cursor_rows)
        print(f"Updated ingest_state cursor for {len(cursor_rows)} stations in PostgreSQL.")

    print(f"Done! Total AQ records={total_aq}, Total WX records={total_wx} -> {args.out_dir}")


if __name__ == "__main__":
    main()

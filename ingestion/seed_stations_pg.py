"""Seed Vietnam (20 stations across 3 regions) + ASEAN stations into PostgreSQL `stations` table.
Idempotent UPSERT (ON CONFLICT (station_id) DO UPDATE).

Usage:
    python ingestion/seed_stations_pg.py
"""

import os
import sys
from pathlib import Path

import psycopg2

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from ingestion.stations_catalog import (  # noqa: E402
    ASEAN_BENCHMARK_CITIES,
    OPENAQ_ASEAN_LOCATIONS,
    RETIRED_STATION_IDS,
    VIETNAM_CITIES,
)


def load_env_file(env_path: Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def main() -> None:
    load_env_file(ROOT / ".env")
    pg_uri = os.environ.get("PG_URI")
    if not pg_uri:
        print("ERROR: PG_URI is not set in environment or .env", file=sys.stderr)
        sys.exit(1)

    rows = []
    for s in VIETNAM_CITIES + ASEAN_BENCHMARK_CITIES:
        rows.append((s["station_id"], s["station_name"], s["country"], s["city"], s["region"], s["lat"], s["lon"], "open_meteo"))
    for s in OPENAQ_ASEAN_LOCATIONS.values():
        rows.append((s["station_id"], s["station_name"], s["country"], s["city"], s["region"], s["lat"], s["lon"], "openaq"))

    sql = """
    INSERT INTO stations (station_id, station_name, country, city, region, lat, lon, source, is_active, updated_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, TRUE, NOW())
    ON CONFLICT (station_id) DO UPDATE SET
        station_name = EXCLUDED.station_name,
        country      = EXCLUDED.country,
        city         = EXCLUDED.city,
        region       = EXCLUDED.region,
        lat          = EXCLUDED.lat,
        lon          = EXCLUDED.lon,
        source       = EXCLUDED.source,
        is_active    = TRUE,
        updated_at   = NOW();
    """

    conn = psycopg2.connect(pg_uri, connect_timeout=15)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.executemany(sql, rows)
                # Keep the rows (old alerts may refer to them) but stop showing them as active stations.
                cur.execute("UPDATE stations SET is_active = FALSE, updated_at = NOW() "
                            "WHERE station_id = ANY(%s) AND is_active", (RETIRED_STATION_IDS,))
                retired = cur.rowcount
                cur.execute("SELECT country, region, COUNT(*) FROM stations WHERE is_active GROUP BY country, region ORDER BY country, region;")
                summary = cur.fetchall()
        print(f"Upserted {len(rows)} stations into PostgreSQL successfully! Retired: {retired}")
        for country, region, cnt in summary:
            print(f"  {country:<4} | {region:<8} | {cnt} stations")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

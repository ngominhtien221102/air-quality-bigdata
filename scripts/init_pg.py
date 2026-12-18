#!/usr/bin/env python3
"""Initialize / migrate PostgreSQL schema from sql/init_tables.sql.
Safely parses .env (handles single/double-quoted values) and prints applied migrations.

Usage:
    python scripts/init_pg.py
"""

import os
import sys
from pathlib import Path

import psycopg2

ROOT = Path(__file__).resolve().parent.parent


def load_env_file(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        os.environ.setdefault(key, val)


def main() -> None:
    load_env_file(ROOT / ".env")
    pg_uri = os.environ.get("PG_URI", "").strip()
    if not pg_uri:
        print("ERROR: PG_URI is not set in environment or .env", file=sys.stderr)
        sys.exit(1)

    sql_file = ROOT / "sql" / "init_tables.sql"
    sql_text = sql_file.read_text(encoding="utf-8")

    conn = psycopg2.connect(pg_uri, connect_timeout=15)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(sql_text)
            cur.execute("SELECT version, applied_at FROM schema_migrations ORDER BY version;")
            migrations = cur.fetchall()
            cur.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public' ORDER BY table_name;"
            )
            tables = [r[0] for r in cur.fetchall()]
        print("PostgreSQL schema initialized successfully!")
        print("Tables:", ", ".join(tables))
        print("Applied migrations:", ", ".join(m[0] for m in migrations))
    finally:
        conn.close()


if __name__ == "__main__":
    main()

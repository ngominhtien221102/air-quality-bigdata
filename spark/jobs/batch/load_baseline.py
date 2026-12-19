"""Offline by default. Separate read-only preflight and guarded publication."""
import argparse
import csv
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import urlsplit, parse_qs, unquote

from baseline_scope import COLUMNS, guard, verify_export

SQL = Path(__file__).with_name("baseline_upsert.sql")


def prepare(directory, approved, work, previous=None, previous_scope=None):
    payload = verify_export(directory, approved)
    prior = (",".join(COLUMNS) + "\n").encode()
    dates = ["", ""]
    if previous is not None:
        prior = verify_export(previous, previous_scope)
        guard(previous_scope, approved)
        dates = [previous_scope["start"], previous_scope["end"]]
    (work / "baseline.csv").write_bytes(payload)
    (work / "previous.csv").write_bytes(prior)
    (work / "scope.csv").write_text(",".join([approved["start"], approved["end"], *dates]) + "\n", encoding="ascii")
    (work / "load.sql").write_bytes(SQL.read_bytes())
    (work / "preflight.sql").write_bytes(SQL.with_name("baseline_preflight.sql").read_bytes())


def parse_pg_timestamp(value):
    fmt = "%Y-%m-%dT%H:%M:%S" + (".%f" if "." in value else "") + "%z"
    return datetime.strptime(value.replace(" ", "T"), fmt)


def report(output, work):
    schema, *data = [json.loads(line) for line in output.splitlines() if line.strip()]
    required = dict(zip(COLUMNS, ["character varying(64)", "smallint", "double precision",
                                  "double precision", "double precision", "integer",
                                  "timestamp with time zone"]))
    compatible = (schema["columns"] == required and schema["primary_key"] == COLUMNS[:2])
    rows = data[0]["rows"] if data else []
    stamps = [parse_pg_timestamp(r[3]) for r in rows
              if r[3] and (schema["columns"] or {}).get("updated_at") == required["updated_at"]]
    result = dict(required_columns=required, actual_schema=schema, compatible=compatible,
                  row_count=len(rows) if data else None, min_updated_at=min(stamps, default=None),
                  max_updated_at=max(stamps, default=None), missing=None, smaller=None)
    if compatible:
        with (work / "baseline.csv").open() as stream:
            counts = {(r["station_id"], r["hour_of_day"]): int(r["sample_count"]) for r in csv.DictReader(stream)}
        existing = {(r[0], r[1]): int(r[2]) for r in rows}
        result.update(missing=sorted(existing.keys() - counts.keys()),
                      smaller=sorted(k for k in existing.keys() & counts.keys() if counts[k] < existing[k]))
    return result


def connection():
    env = {k:v for k,v in os.environ.items() if not k.startswith("PG")}
    names = ["PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD"]
    if os.getenv("PG_URI"):
        try:
            uri = urlsplit(os.environ["PG_URI"])
            opts = parse_qs(uri.query, strict_parsing=True)
            if (uri.scheme not in ("postgres", "postgresql") or uri.fragment or
                    set(opts) - {"sslmode"} or opts.get("sslmode", ["require"]) not in
                    (["require"], ["verify-full"], ["verify-ca"])):
                raise ValueError()
            values = [uri.hostname, str(uri.port or 5432), unquote(uri.path[1:]),
                      unquote(uri.username or ""), unquote(uri.password or "")]
        except ValueError:
            raise ValueError("invalid or unsupported PG_URI settings") from None
    else:
        values = [os.getenv(k) for k in names]
    if not all(values):
        raise ValueError("missing libpq environment settings")
    env.update(zip(names, values))
    env.update(PGSSLMODE="verify-full", PGCONNECT_TIMEOUT="15", PGSSLROOTCERT="/tmp/root.crt")
    return env, names + ["PGSSLMODE", "PGCONNECT_TIMEOUT", "PGSSLROOTCERT"]


def execute(work, preflight):
    env, names = connection()
    cert = Path(os.environ.get("PGSSLROOTCERT", ""))
    if not cert.is_file():
        raise ValueError("approved PGSSLROOTCERT required")
    args = ["docker", "run", "--rm", "-v", f"{work}:/work:ro", "-w", "/work",
            "-v", f"{cert.resolve()}:/tmp/root.crt:ro"]
    for name in names:
        args.extend(["-e", name])
    args.extend(["postgres:16-alpine", "psql", "-X", "-w", "-v", "ON_ERROR_STOP=1", "-qAt", "-f",
                 "preflight.sql" if preflight else "load.sql"])
    proc = subprocess.run(args, env=env, capture_output=True, text=True)
    if proc.returncode:
        raise RuntimeError("PostgreSQL operation failed, verify TLS, schema and snapshot state")
    if preflight:
        print(json.dumps(report(proc.stdout, work), default=str, indent=2))
    else:
        print("PostgreSQL publication committed")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--approved-scope", type=Path, required=True)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--previous-approved-scope", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--confirm-production", action="store_true")
    mode.add_argument("--preflight", action="store_true")
    args = parser.parse_args()
    scope = json.loads(args.approved_scope.read_text(encoding="utf-8-sig"))
    with tempfile.TemporaryDirectory() as tmp:
        if bool(args.previous) != bool(args.previous_approved_scope):
            parser.error("provide both prior export and prior approval")
        prior = json.loads(args.previous_approved_scope.read_text(encoding="utf-8-sig")) if args.previous else None
        prepare(args.directory, scope, Path(tmp), args.previous, prior)
        if not (args.confirm_production or args.preflight):
            print("PASS offline validation only, no database connection")
            return
        if args.confirm_production:
            for folder in filter(None, [args.directory, args.previous]):
                if json.loads((folder / "manifest.json").read_text())["origin"] != "hdfs://namenode:9000/data":
                    raise ValueError("sandbox exports cannot be loaded into production")
        execute(Path(tmp), args.preflight)


if __name__ == "__main__":
    main()

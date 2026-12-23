"""Encrypted backup and restore of the project's data. Uses Docker only; settings come from .env.

    python backup/backup.py run          back up everything, then apply the retention policy
    python backup/backup.py list         list the backups
    python backup/backup.py drill        restore the latest backup into throwaway places and compare it
    python backup/backup.py restore ...  restore one part for real (see --help)

What is saved: HDFS folders, PostgreSQL, the project's Elasticsearch indices, Kibana dashboards.
Not saved: .env, Kafka topics, streaming checkpoints and monitoring data. See docs/OPERATIONS.md.
"""
import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "spark" / "jobs"))
from ingestion.fetch_realtime_api import load_env_file  # noqa: E402
from otel_lite import Telemetry  # noqa: E402

NETWORK = "airquality-bigdata-net"
STAGING = "aq_backup_staging"      # Docker volume: working copy, refreshed by every run
SNAPSHOTS = "aq_es_snapshots"      # Docker volume: Elasticsearch writes its snapshots here
PYTHON_IMAGE = "python:3.12-alpine"
LOGS = ROOT / "backup" / "logs"
TAG = "airquality"


class BackupError(Exception):
    pass


def setting(name, default=""):
    return os.environ.get(name, "").strip() or default


def docker(*args, check=True, capture=False, env=None):
    """Run docker. Secrets go through the environment (-e NAME), never on the command line."""
    result = subprocess.run(["docker", *args], text=True, encoding="utf-8", errors="replace",
                            stdout=subprocess.PIPE if capture else None, stderr=subprocess.PIPE if capture else None,
                            env={**os.environ, **(env or {})})
    if check and result.returncode:
        detail = (result.stderr or "").strip()[-1500:] if capture else "The reason is in the lines above."
        raise BackupError(f"stopped, a step ended with exit code {result.returncode}. {detail}")
    return result


def worker(*args, volumes=(), capture=False):
    """Run backup/worker.py inside the project's Docker network."""
    mounts = [part for volume in volumes for part in ("-v", volume)]
    return docker("run", "--rm", "--network", NETWORK, "-e", "ELASTIC_PASSWORD", "-e", "BACKUP_ALLOW_SHRINK",
                  "-v", f"{ROOT / 'backup' / 'worker.py'}:/worker.py:ro", "-v", f"{STAGING}:/staging", *mounts,
                  PYTHON_IMAGE, "python3", "-u", "/worker.py", *args, capture=capture,
                  env={"ELASTIC_PASSWORD": setting("ELASTIC_PASSWORD", "changeme")})


# ---------------------------------------------------------------- restic
def repository():
    """Return (repository as restic sees it, docker arguments that make it reachable)."""
    repo = setting("BACKUP_REPOSITORY")
    if not repo:
        raise BackupError("BACKUP_REPOSITORY is not set in .env. Example: E:/aq-backup or s3:https://.../bucket")
    if not setting("RESTIC_PASSWORD"):
        raise BackupError("RESTIC_PASSWORD is not set in .env. Keep a copy elsewhere: without it backups are unreadable.")
    if re.match(r"^(s3|b2|azure|gs|swift|rest|sftp|rclone):", repo):
        extra = ["-v", f"{ROOT / 'backup' / 'rclone'}:/root/.config/rclone"] if repo.startswith("rclone:") else []
        return repo, extra
    folder = Path(repo)
    if not folder.is_absolute():
        raise BackupError(f"BACKUP_REPOSITORY must be a full path or a cloud address, not {repo!r}")
    if not Path(folder.anchor).exists():
        raise BackupError(f"Drive {folder.anchor} is not connected")
    if not folder.exists():
        # Creating it silently would write to the wrong disk when an external drive is unplugged.
        raise BackupError(f"Folder {folder} does not exist. Create it once, or connect the backup drive.")
    return "/repository", ["-v", f"{folder}:/repository"]


CLOUD_KEYS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION", "B2_ACCOUNT_ID", "B2_ACCOUNT_KEY",
              "AZURE_ACCOUNT_NAME", "AZURE_ACCOUNT_KEY", "GOOGLE_PROJECT_ID")


def restic(*args, volumes=(), capture=False, check=True):
    repo, extra = repository()
    keys = [part for key in CLOUD_KEYS if setting(key) for part in ("-e", key)]
    mounts = [part for volume in volumes for part in ("-v", volume)]
    return docker("run", "--rm", "--hostname", TAG, "-e", "RESTIC_PASSWORD", "-e", "RESTIC_REPOSITORY", *keys, *extra,
                  *mounts, "-v", "aq_backup_cache:/root/.cache/restic",
                  "restic/restic:" + setting("RESTIC_VERSION", "0.20.0"), *args, capture=capture, check=check,
                  env={"RESTIC_REPOSITORY": repo})


# ---------------------------------------------------------------- PostgreSQL
def pg_environment():
    """Connection settings for libpq, from PG_HOST and friends. None when PostgreSQL is not configured."""
    if not setting("PG_HOST") or not setting("PG_USER"):
        return None
    return {"PGHOST": setting("PG_HOST"), "PGPORT": setting("PG_PORT", "11818"), "PGUSER": setting("PG_USER"),
            "PGPASSWORD": setting("PG_PASSWORD"), "PGDATABASE": setting("PG_DB", "defaultdb"),
            "PGSSLMODE": setting("PG_SSLMODE", "require"), "PGCONNECT_TIMEOUT": "20"}


def pg_docker(image, script, env, capture=False, network=NETWORK):
    names = [part for key in env for part in ("-e", key)]
    return docker("run", "--rm", "--network", network, *names, "-v", f"{STAGING}:/staging", image,
                  "sh", "-euc", script, capture=capture, env=env)


COUNTS_SQL = ("select format('%I.%I', schemaname, relname) || '|' || "
              "(xpath('/row/n/text()', query_to_xml(format('select count(*) as n from %I.%I', schemaname, relname), "
              "false, true, '')))[1]::text from pg_stat_user_tables order by 1")


def pg_counts(image, env):
    lines = pg_docker(image, f'psql -XAt -c "{COUNTS_SQL}"', env, capture=True).stdout.splitlines()
    return {name: int(count) for name, count in (line.rsplit("|", 1) for line in lines if line)}


def backup_postgres():
    env = pg_environment()
    if env is None:
        print("PostgreSQL: skipped, PG_HOST and PG_USER are not set")
        return None
    version = pg_docker("postgres:16-alpine", "psql -XAtc 'show server_version_num'", env, capture=True).stdout.strip()
    image = f"postgres:{int(version) // 10000}-alpine"  # pg_dump must not be older than the server
    before = pg_counts(image, env)
    pg_docker(image, "mkdir -p /staging/postgres && rm -f /staging/postgres/* && "
                     "pg_dump -Fc --no-owner --no-privileges -n public -f /staging/postgres/database.dump", env)
    after = pg_counts(image, env)
    tables = {name: [before.get(name, 0), after.get(name, 0)] for name in {**before, **after}}
    print(f"PostgreSQL: {len(tables)} tables, {sum(after.values())} rows")
    return {"image": image, "tables": tables}


# ---------------------------------------------------------------- commands
def command_run(_args):
    started = time.monotonic()
    telemetry = Telemetry("backup", setting("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318"))
    try:
        repository()  # fail before doing any work if the destination is missing
        manifest = {"created_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
        paths = setting("BACKUP_HDFS_PATHS", "/data,/models")
        exclude = setting("BACKUP_HDFS_EXCLUDE", "/data/batch-tests")
        worker("pull-hdfs", "--paths", paths, "--exclude", exclude)
        manifest["postgres"] = backup_postgres()
        worker("dump-elastic", "--indices", setting("BACKUP_ES_INDICES", "aqi_*,alerts,ops-alerts"),
               "--id", uuid.uuid4().hex[:12])
        docker("run", "--rm", "-i", "-e", "MANIFEST", "-v", f"{STAGING}:/staging", PYTHON_IMAGE, "sh", "-c",
               'printf %s "$MANIFEST" > /staging/manifest.json', env={"MANIFEST": json.dumps(manifest)})

        if restic("cat", "config", capture=True, check=False).returncode:
            print("Creating a new encrypted repository")
            restic("init")
        restic("backup", "--tag", TAG, "--group-by", "host,tags", "/staging", "/es-snapshots",
               volumes=(f"{STAGING}:/staging:ro", f"{SNAPSHOTS}:/es-snapshots:ro"))
        restic("forget", "--tag", TAG, "--group-by", "host,tags", "--prune",
               "--keep-daily", setting("BACKUP_KEEP_DAILY", "7"), "--keep-weekly", setting("BACKUP_KEEP_WEEKLY", "4"),
               "--keep-monthly", setting("BACKUP_KEEP_MONTHLY", "6"))
        restic("check", "--read-data-subset", setting("BACKUP_CHECK_SUBSET", "5%"))
        size = json.loads(restic("stats", "--mode", "raw-data", "--json", capture=True).stdout.splitlines()[-1])
    except Exception as exc:
        telemetry.metrics([("aq.backup.success", 0, {})])
        telemetry.log("ERROR", f"backup failed: {exc}")
        raise
    seconds = time.monotonic() - started
    telemetry.metrics([("aq.backup.success", 1, {}), ("aq.backup.seconds", seconds, {}),
                       ("aq.backup.repository_bytes", size["total_size"], {})])
    print(f"Backup finished in {seconds:.0f} s. Repository size: {size['total_size'] / 1e6:.1f} MB")


def command_list(_args):
    restic("snapshots", "--tag", TAG)


class Restored:
    """A backup unpacked into its own temporary Docker volume, removed on exit."""

    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.volume = "aq_restore_" + uuid.uuid4().hex[:8]

    def __enter__(self):
        docker("volume", "create", self.volume, capture=True)
        try:
            restic("restore", self.snapshot, "--tag", TAG, "--target", "/restore", "--verify",
                   volumes=(f"{self.volume}:/restore",))
            text = docker("run", "--rm", "-v", f"{self.volume}:/r:ro", PYTHON_IMAGE, "cat", "/r/staging/manifest.json",
                          capture=True).stdout
            self.manifest = json.loads(text)
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *_exc):
        docker("volume", "rm", "-f", self.volume, capture=True, check=False)


def restore_elastic(restored, prefix, indices="*"):
    worker("restore-elastic", "--prefix", prefix, "--indices", indices,
           volumes=(f"{restored.volume}:/restored:ro", f"{SNAPSHOTS}:/es-snapshots"))


def pg_restore(volume, image, env, network, options=""):
    names = [part for key in env for part in ("-e", key)]
    docker("run", "--rm", "--network", network, *names, "-v", f"{volume}:/restored:ro", image, "sh", "-euc",
           # Every database already has the public schema, so leave it out of the restore.
           "dump=/restored/staging/postgres/database.dump; "
           "pg_restore -l $dump | grep -vE ' (SCHEMA - public|COMMENT - SCHEMA public) ' > /tmp/list; "
           f"pg_restore --exit-on-error --no-owner --no-privileges {options} -L /tmp/list -d \"$PGDATABASE\" $dump",
           env=env)


def drill_postgres(restored):
    saved = restored.manifest["postgres"]
    if saved is None:
        print("PostgreSQL: not in this backup")
        return
    name = "aq-restore-pg-" + uuid.uuid4().hex[:8]
    docker("run", "-d", "--rm", "--name", name, "--network", NETWORK, "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
           saved["image"], capture=True)
    try:
        env = {"PGHOST": name, "PGUSER": "postgres", "PGDATABASE": "postgres", "PGSSLMODE": "disable"}
        pg_docker(saved["image"], "for i in $(seq 60); do pg_isready -q && exit 0; sleep 1; done; exit 1", env)
        pg_restore(restored.volume, saved["image"], env, NETWORK, "--clean --if-exists")
        got = pg_counts(saved["image"], env)
        wrong = {name: got.get(name) for name, (low, high) in saved["tables"].items()
                 if name not in got or not min(low, high) <= got[name] <= max(low, high)}
        if wrong:
            raise BackupError(f"PostgreSQL tables differ from the backup: {wrong}, expected {saved['tables']}")
        print(f"PostgreSQL: OK, {len(got)} tables, {sum(got.values())} rows")
    finally:
        docker("rm", "-f", name, capture=True, check=False)


def command_drill(args):
    started = time.monotonic()
    with Restored(args.snapshot) as restored:
        print(f"Checking the backup made at {restored.manifest['created_at']}")
        target = "/restore-drill-" + uuid.uuid4().hex[:8]
        worker("push-hdfs", "--target", target, "--verify-and-delete", volumes=(f"{restored.volume}:/restored:ro",))
        drill_postgres(restored)
        worker("drill-elastic", volumes=(f"{restored.volume}:/restored:ro", f"{SNAPSHOTS}:/es-snapshots"))
    print(f"Restore drill passed in {time.monotonic() - started:.0f} s")


def command_restore(args):
    if not args.yes:
        raise BackupError("This writes to the real system. Read the plan in docs/OPERATIONS.md, then add --yes.")
    with Restored(args.snapshot) as restored:
        mount = (f"{restored.volume}:/restored:ro",)
        if args.part == "hdfs":
            worker("push-hdfs", "--target", args.target or "/", *(["--overwrite"] if args.overwrite else []),
                   volumes=mount)
        elif args.part == "postgres":
            env = pg_environment()
            if env is None or restored.manifest["postgres"] is None:
                raise BackupError("PostgreSQL is not configured in .env, or is not in this backup")
            pg_restore(restored.volume, restored.manifest["postgres"]["image"], env, NETWORK,
                       "--single-transaction" + (" --clean --if-exists" if args.overwrite else ""))
        elif args.part == "elastic":
            restore_elastic(restored, args.target or "")
        elif args.part == "kibana":
            worker("restore-kibana", *(["--overwrite"] if args.overwrite else []), volumes=mount)
    print(f"{args.part}: restored from the backup made at {restored.manifest['created_at']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("run").set_defaults(handler=command_run)
    sub.add_parser("list").set_defaults(handler=command_list)
    drill = sub.add_parser("drill")
    drill.set_defaults(handler=command_drill)
    restore = sub.add_parser("restore")
    restore.set_defaults(handler=command_restore)
    restore.add_argument("part", choices=["hdfs", "postgres", "elastic", "kibana"])
    restore.add_argument("--target", help="hdfs: folder to restore into (default /). elastic: prefix for index names")
    restore.add_argument("--overwrite", action="store_true", help="replace files, tables or dashboards that exist")
    restore.add_argument("--yes", action="store_true", help="confirm writing to the real system")
    for command in (drill, restore):
        command.add_argument("--snapshot", default="latest", help="backup ID from `list` (default: latest)")
    args = parser.parse_args()
    load_env_file(ROOT / ".env")
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)
    try:
        args.handler(args)
    except BackupError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

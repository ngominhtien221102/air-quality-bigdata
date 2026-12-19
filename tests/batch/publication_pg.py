"""Exercise the production staging files only in a disposable offline PostgreSQL."""
import json
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path("spark/jobs/batch").resolve()))
from load_baseline import prepare, report

directory = Path(sys.argv[1])
approved = json.loads((directory / "approved.json").read_text())
name = "baseline-" + uuid.uuid4().hex


def docker(*args, check=True):
    return subprocess.run(["docker", *args], check=check, capture_output=True, text=True)


def sql(*args, check=True):
    return docker("exec", "-w", "/tmp", name, "psql", "-X", "-U", "postgres", "-At",
                  "-v", "ON_ERROR_STOP=1", *args, check=check)


def load(block=False):
    result = sql("-f", "load.sql", check=False)
    if block:
        assert result.returncode and "reduced baseline coverage" in result.stderr, result.stderr
    else:
        assert not result.returncode, result.stderr
        print(result.stdout.strip())


docker("run", "--rm", "-d", "--network", "none", "--name", name,
       "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:16-alpine")
try:
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        try:
            prepare(directory, dict(approved, start="2024-02-01"), work)
            raise AssertionError("wrong approval accepted")
        except ValueError as error:
            assert "mismatch" in str(error)
        prepare(directory, approved, work)
        for file in work.iterdir():
            docker("cp", str(file), name + ":/tmp/" + file.name)
        (work / "manifest.json").write_bytes((directory / "manifest.json").read_bytes())
        with (work / "baseline.csv").open("ab") as handle:
            handle.write(b"tampered")
        try:
            prepare(work, approved, work)
            raise AssertionError("modified export accepted")
        except ValueError as error:
            assert "mismatch" in str(error)
        print("PASS offline wrong scope and modified CSV rejected")
    docker("cp", "sql/init_tables.sql", name + ":/tmp/init.sql")
    for _ in range(60):
        if not docker("exec", name, "sh", "-c",
                      "grep -qx postgres /proc/1/comm && pg_isready -q -U postgres", check=False).returncode:
            break
        time.sleep(1)
    sql("-f", "init.sql")
    objects = "select relname,relkind from pg_class where relnamespace='public'::regnamespace order by 1"
    before = sql("-c", objects).stdout
    load()
    load(True)
    print("PASS unknown previous scope blocked")
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        prepare(directory, approved, work, directory, approved)
        for file in work.iterdir():
            docker("cp", str(file), name + ":/tmp/" + file.name)
        summary = report(sql("-q", "-f", "preflight.sql").stdout, work)
        assert summary["compatible"] and summary["row_count"] == 120
        assert summary["missing"] == summary["smaller"] == []
        print("READ ONLY", json.dumps(summary, default=str))
    load()
    docker("exec", name, "sh", "-c", "echo 2024-02-01,2024-05-02,2024-01-01,2024-04-01 > /tmp/scope.csv")
    load(True)
    print("PASS equal counts shifted history rejected")
    docker("exec", name, "sh", "-c", "echo 2024-01-01,2024-04-01,2024-01-01,2024-04-01 > /tmp/scope.csv")
    assert sql("-c", "select count(*),sum(sample_count) from station_baseline").stdout.strip() == "120|10920"
    sql("-c", "update station_baseline set updated_at='2000-01-01', sample_count=92 where hour_of_day=1")
    load(True)
    print("PASS changed prior rows rejected under lock")
    sql("-c", "\\copy station_baseline to '/tmp/previous.csv' csv header")
    load(True)
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        prepare(directory, approved, work)
        csv = work / "baseline.csv"
        lines = csv.read_bytes().splitlines(keepends=True)
        csv.write_bytes(b"".join(lines[:1] + lines[2:]))
        summary = report(sql("-q", "-f", "preflight.sql").stdout, work)
        assert len(summary["missing"]) == 1 and len(summary["smaller"]) == 5
        print("PASS preflight missing", summary["missing"], "smaller", summary["smaller"])
    assert sql("-c", "select count(*) from station_baseline where sample_count=92").stdout.strip() == "5"
    sql("-c", "update station_baseline set sample_count=91 where hour_of_day=1")
    sql("-c", "\\copy station_baseline to '/tmp/previous.csv' csv header")
    docker("exec", name, "sh", "-c", "echo 2024-02-01,2024-04-01,2024-01-01,2024-04-01 > /tmp/scope.csv")
    load(True)
    assert sql("-c", objects).stdout == before
    print("PASS public tables and indexes unchanged")
    print("PASS PostgreSQL 120 keys 10920 samples, replay, newer but smaller rejected, shorter history rejected")
finally:
    docker("stop", "-t", "5", name)

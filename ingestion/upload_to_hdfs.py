"""Upload local staging datasets (data/openmeteo, data/openaq) into HDFS /data/raw/.
Cross-platform replacement for long docker exec shell commands.

Usage:
    python ingestion/upload_to_hdfs.py
    python ingestion/upload_to_hdfs.py --skip-openaq
"""

import argparse
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def run_cmd(cmd: list, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, text=True, capture_output=True, check=check)


def upload_openaq(container: str, local: Path) -> None:
    """Upload only new or changed files: there is one small file per station and day, so a full copy takes minutes."""
    target = "/data/raw/openaq"
    run_cmd(["docker", "exec", container, "hdfs", "dfs", "-mkdir", "-p", target])
    listing = run_cmd(["docker", "exec", container, "hdfs", "dfs", "-ls", "-R", target]).stdout
    sizes = {}
    for line in listing.splitlines():
        parts = line.split(None, 7)
        if len(parts) == 8:
            sizes[parts[7]] = parts[4]
    folders = defaultdict(list)
    for f in sorted(local.rglob("*.csv.gz")):
        name = f.relative_to(local).as_posix()
        if sizes.get(f"{target}/{name}") != str(f.stat().st_size):
            folders[name.rsplit("/", 1)[0]].append(f"/opt/data/openaq/raw/{name}")
    print(f"Uploading {sum(map(len, folders.values()))} new OpenAQ files -> hdfs://namenode:9000{target}/")

    def put(item: tuple) -> subprocess.CompletedProcess:
        folder, files = item
        dest = f"{target}/{folder}"
        script = f"hdfs dfs -mkdir -p '{dest}' && xargs sh -c 'hdfs dfs -put -f \"$@\" \"{dest}\"' put"
        return subprocess.run(["docker", "exec", "-i", container, "sh", "-c", script],
                              input="\n".join(files).encode(), capture_output=True)

    with ThreadPoolExecutor(max_workers=4) as ex:
        for result in ex.map(put, folders.items()):
            if result.returncode != 0:
                print(f"ERROR uploading OpenAQ:\n{result.stderr.decode('utf-8', 'replace')}", file=sys.stderr)
                sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Upload local data/ files into HDFS /data/raw/")
    parser.add_argument("--container", default="aq-namenode", help="HDFS NameNode container name")
    parser.add_argument("--skip-openaq", action="store_true", help="Do not upload data/openaq/raw")
    parser.add_argument("--include-openaq", action="store_true", help=argparse.SUPPRESS)  # old option, now the default
    args = parser.parse_args()

    # 1. Verify namenode container is running
    res = run_cmd(["docker", "inspect", "-f", "{{.State.Status}}", args.container], check=False)
    if res.returncode != 0 or res.stdout.strip() != "running":
        print(f"ERROR: Container '{args.container}' is not running. Start with: docker compose up -d", file=sys.stderr)
        sys.exit(1)

    aq_local = ROOT / "data" / "openmeteo" / "aq"
    wx_local = ROOT / "data" / "openmeteo" / "wx"
    aq_files = list(aq_local.glob("*.jsonl")) if aq_local.exists() else []
    wx_files = list(wx_local.glob("*.jsonl")) if wx_local.exists() else []

    if not aq_files and not wx_files:
        print("ERROR: No JSONL files found in data/openmeteo/aq or wx. Run fetch_openmeteo_asean.py first.", file=sys.stderr)
        sys.exit(1)

    hdfs_cmds = [
        "hdfs dfs -mkdir -p /data/raw/openmeteo_aq /data/raw/openmeteo_wx",
    ]
    if aq_files:
        print(f"Uploading {len(aq_files)} Open-Meteo AQ files -> hdfs://namenode:9000/data/raw/openmeteo_aq/")
        hdfs_cmds.append("hdfs dfs -put -f /opt/data/openmeteo/aq/*.jsonl /data/raw/openmeteo_aq/")
    if wx_files:
        print(f"Uploading {len(wx_files)} Open-Meteo WX files -> hdfs://namenode:9000/data/raw/openmeteo_wx/")
        hdfs_cmds.append("hdfs dfs -put -f /opt/data/openmeteo/wx/*.jsonl /data/raw/openmeteo_wx/")

    openaq_local = ROOT / "data" / "openaq" / "raw"

    full_shell = " && ".join(hdfs_cmds)
    up = run_cmd(["docker", "exec", args.container, "sh", "-c", full_shell], check=False)
    if up.returncode != 0:
        print(f"ERROR uploading to HDFS:\n{up.stderr}", file=sys.stderr)
        sys.exit(1)

    if not args.skip_openaq and openaq_local.exists():
        upload_openaq(args.container, openaq_local)

    # Report sizes & under-replicated blocks
    du = run_cmd(["docker", "exec", args.container, "hdfs", "dfs", "-du", "-h", "/data/raw"], check=False)
    print("\n=== HDFS /data/raw ===")
    print(du.stdout.strip())

    rep = run_cmd(["docker", "exec", args.container, "hdfs", "dfsadmin", "-report"], check=False)
    for line in rep.stdout.splitlines():
        if "Under replicated blocks" in line or "Live datanodes" in line:
            print(line.strip())


if __name__ == "__main__":
    main()

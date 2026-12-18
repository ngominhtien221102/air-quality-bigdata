"""Upload local staging datasets (data/openmeteo, data/openaq) into HDFS /data/raw/.
Cross-platform replacement for long docker exec shell commands.

Usage:
    python ingestion/upload_to_hdfs.py
    python ingestion/upload_to_hdfs.py --include-openaq
"""

import argparse
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def run_cmd(cmd: list, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, text=True, capture_output=True, check=check)


def main() -> None:
    parser = argparse.ArgumentParser(description="Upload local data/ files into HDFS /data/raw/")
    parser.add_argument("--container", default="aq-namenode", help="HDFS NameNode container name")
    parser.add_argument("--include-openaq", action="store_true", help="Also upload data/openaq/raw if present")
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
    if args.include_openaq and openaq_local.exists() and any(openaq_local.rglob("*.csv.gz")):
        print("Uploading OpenAQ S3 CSV.gz files -> hdfs://namenode:9000/data/raw/openaq/")
        hdfs_cmds.append("hdfs dfs -mkdir -p /data/raw/openaq")
        hdfs_cmds.append("hdfs dfs -put -f /opt/data/openaq/raw/* /data/raw/openaq/")

    full_shell = " && ".join(hdfs_cmds)
    up = run_cmd(["docker", "exec", args.container, "sh", "-c", full_shell], check=False)
    if up.returncode != 0:
        print(f"ERROR uploading to HDFS:\n{up.stderr}", file=sys.stderr)
        sys.exit(1)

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

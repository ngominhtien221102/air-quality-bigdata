"""Download real historical CSV.gz files from public OpenAQ S3 archive for ASEAN stations.
No AWS account or API key required (plain HTTPS, atomic writes, idempotent skip).

Examples:
    # Fast dev sample (VN + TH + ID + SG, Dec 2024, max 30 files)
    python ingestion/download_openaq_asean.py --years 2024 --months 12 --max-files 30

    # Full ASEAN multi-year batch (2022-2024)
    python ingestion/download_openaq_asean.py --years 2022,2023,2024 --months 1,2,3,4,5,6,7,8,9,10,11,12

    # Check that every catalogued ID really is that place (exit 1 if not)
    python ingestion/download_openaq_asean.py --verify
"""

import argparse
import csv
import gzip
import io
import math
import os
import re
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from ingestion.stations_catalog import OPENAQ_ASEAN_LOCATIONS  # noqa: E402

BUCKET = "https://openaq-data-archive.s3.amazonaws.com"


def http_get(url: str, tries: int = 5) -> bytes:
    for i in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=30) as resp:
                return resp.read()
        except Exception:
            if i == tries - 1:
                raise
            time.sleep(1.2 * (2 ** i))
    return b""


def list_keys(loc_id: int, year: int, month: int) -> list:
    prefix = f"records/csv.gz/locationid={loc_id}/year={year}/month={month:02d}/"
    xml_text = http_get(f"{BUCKET}/?list-type=2&prefix={prefix}").decode("utf-8", errors="replace")
    return re.findall(r"<Key>([^<]+)</Key>", xml_text)


def download_one(item: tuple, out_root: Path) -> tuple:
    loc_id, country, key = item
    dest_dir = out_root / f"country={country}" / f"locationid={loc_id}"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / key.split("/")[-1]
    if dest.exists() and dest.stat().st_size > 0:
        return dest, False
    tmp = dest.with_suffix(dest.suffix + ".part")
    data = http_get(f"{BUCKET}/{key}")
    tmp.write_bytes(data)
    os.replace(tmp, dest)
    return dest, True


def verify(locations: dict, year: int, workers: int) -> int:
    """Compare the catalogue with one archive file per location. Returns the number of problems."""
    def check(item: tuple) -> tuple:
        loc_id, meta = item
        prefix = f"records/csv.gz/locationid={loc_id}/year={year}/"
        keys = re.findall(r"<Key>([^<]+)</Key>", http_get(f"{BUCKET}/?list-type=2&prefix={prefix}").decode("utf-8"))
        if not keys:
            return loc_id, f"no files in {year}"
        rows = list(csv.DictReader(io.StringIO(gzip.decompress(http_get(f"{BUCKET}/{keys[-1]}")).decode("utf-8"))))
        lat, lon = float(rows[0]["lat"]), float(rows[0]["lon"])
        km = math.hypot(lat - meta["lat"], (lon - meta["lon"]) * math.cos(math.radians(lat))) * 111.2
        if km > 1:
            return loc_id, f"is {rows[0]['location']} at {lat}, {lon}: {km:.0f} km from the catalogue"
        if not any(r["parameter"] == "pm25" for r in rows):
            return loc_id, "has no pm25"
        return loc_id, ""

    problems = 0
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for loc_id, problem in ex.map(check, locations.items()):
            problems += bool(problem)
            print(f"  [{'WRONG' if problem else 'OK'}] {loc_id} {locations[loc_id]['station_name']} {problem}")
    return problems


def main() -> None:
    parser = argparse.ArgumentParser(description="Download OpenAQ S3 archive CSV.gz for ASEAN")
    parser.add_argument("--countries", default="VN,TH,ID,SG,LA,PH", help="Comma-separated country codes")
    parser.add_argument("--years", default="2024", help="Comma-separated years, e.g. 2023,2024")
    parser.add_argument("--months", default="12", help="Comma-separated months 1-12")
    parser.add_argument("--max-files", type=int, default=0, help="Limit total files (0 = unlimited)")
    parser.add_argument("--workers", type=int, default=8, help="Parallel download threads")
    parser.add_argument("--out-dir", default=str(ROOT / "data" / "openaq" / "raw"), help="Output directory")
    parser.add_argument("--verify", action="store_true", help="Check the catalogue against the archive, download nothing")
    args = parser.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace")  # station names on a Windows console

    countries = {c.strip().upper() for c in args.countries.split(",") if c.strip()}
    years = [int(y.strip()) for y in args.years.split(",") if y.strip()]
    months = [int(m.strip()) for m in args.months.split(",") if m.strip()]
    out_root = Path(args.out_dir)

    selected = {lid: meta for lid, meta in OPENAQ_ASEAN_LOCATIONS.items() if meta["country"] in countries}
    if args.verify:
        sys.exit(1 if verify(selected, years[0], args.workers) else 0)
    print(f"Listing OpenAQ S3 archive: {len(selected)} locations | countries={sorted(countries)} | years={years} | months={months}")

    tasks = [(lid, meta["country"], y, m) for lid, meta in selected.items() for y in years for m in months]
    all_items = []
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        for (lid, country, _, _), keys in zip(tasks, ex.map(lambda t: list_keys(t[0], t[2], t[3]), tasks)):
            for k in keys:
                all_items.append((lid, country, k))

    if args.max_files > 0:
        all_items = all_items[: args.max_files]

    print(f"Found {len(all_items)} daily CSV.gz files to sync into {out_root}")
    if not all_items:
        return

    downloaded = 0
    skipped = 0
    total_bytes = 0
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        for dest, was_new in ex.map(lambda item: download_one(item, out_root), all_items):
            if was_new:
                downloaded += 1
            else:
                skipped += 1
            total_bytes += dest.stat().st_size

    print(f"Done! Downloaded={downloaded}, Skipped(cached)={skipped}, TotalSize={total_bytes / (1024 * 1024):.2f} MB")


if __name__ == "__main__":
    main()

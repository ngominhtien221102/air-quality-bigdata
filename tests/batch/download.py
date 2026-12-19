"""Use existing ingestion routines without recording database state."""
import sys
from pathlib import Path
from zipfile import ZipFile

from ingestion.fetch_openmeteo_asean import fetch_station, VIETNAM_CITIES
from ingestion.download_openaq_asean import download_one, list_keys

root = Path(sys.argv[1])
aq = root / "openmeteo_aq"
wx = root / "wx"
aq.mkdir(parents=True)
wx.mkdir()
for key in list_keys(7441, 2024, 1)[:3]:
    print(download_one((7441, "VN", key), root / "openaq"))
try:
    print(fetch_station(VIETNAM_CITIES[0], "2024-01-01", "2024-01-31", aq, wx, True))
finally:
    with ZipFile(root / "sample.zip", "w") as z:
        for pattern in ("openmeteo_aq/*.jsonl", "openaq/**/*.csv.gz"):
            for file in root.glob(pattern):
                z.write(file, file.relative_to(root))

import sys
from pathlib import Path
from zipfile import ZipFile

from ingestion.fetch_openmeteo_asean import VIETNAM_CITIES, fetch_station

root = Path(sys.argv[1])
aq, wx = root / "aq", root / "wx"
aq.mkdir(parents=True, exist_ok=True)
wx.mkdir(exist_ok=True)
catalog = {s["station_id"]: s for s in VIETNAM_CITIES}
with ZipFile(root / "quarter.zip", "w") as archive:
    for sid in ("VN-HN-001", "VN-DN-001", "VN-HCM-001", "VN-HP-001", "VN-CT-001"):
        file = aq / f"VN_{sid}_2024-01-01_2024-03-31.jsonl"
        if not file.exists():
            fetch_station(catalog[sid], "2024-01-01", "2024-03-31", aq, wx, True)
        print(sid, len(file.read_bytes().splitlines()), flush=True)
        archive.write(file, file.name)

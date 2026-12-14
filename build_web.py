"""Refresh the browser's private virtual filesystem image from the scanner source."""

import csv
import json
from pathlib import Path
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED


ROOT = Path(__file__).resolve().parent


def build():
    sources = sorted(ROOT.glob("all_planet_scan_v2*.py"))
    sources.remove(ROOT / "all_planet_scan_v2_app_worker.py")
    history = ROOT / "Historic_data/SOXX_Historical_full_history.csv"
    sources.extend([history, ROOT / "browser_scan.py"])
    with history.open(encoding="utf-8-sig", newline="") as stream:
        prices = sorted((row["Date"], float(row["Price"])) for row in csv.DictReader(stream))
    (ROOT / "docs/close.json").write_text(json.dumps(prices, separators=(",", ":")), encoding="utf-8")
    with ZipFile(ROOT / "docs/engine.zip", "w") as archive:
        for path in sources:
            info = ZipInfo(path.relative_to(ROOT).as_posix())
            archive.writestr(info, path.read_bytes(), compress_type=ZIP_DEFLATED)


if __name__ == "__main__":
    build()

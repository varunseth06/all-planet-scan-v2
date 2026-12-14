"""Run the same package pipeline in a single-use WebAssembly worker."""

import csv
from datetime import date
from pathlib import Path
import json

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package


OUTPUTS = {
    "rule": "receiver_matrix_actuals_csv_path",
    "matrix": "full_matrix_target_soxx_12pm_csv_path",
    "intraday": "intraday_event_reaction_csv_path",
}


def scan(start, end, mode, upload, report):
    start_date, end_date = date.fromisoformat(start), date.fromisoformat(end)
    limit = 31 if mode == "intraday" else 366
    if not 0 <= (end_date - start_date).days < limit:
        raise ValueError(f"Select between 1 and {limit} days.")
    if mode == "intraday" and not upload:
        raise ValueError("Choose a SOXX intraday OHLCV CSV.")
    config = AllPlanetScanV2Config(
        start_date=start_date,
        end_date=end_date,
        storage_root=Path("runs"),
        intraday_price_csv_path=Path(upload) if mode == "intraday" else None,
    )
    result = build_all_planet_scan_v2_enriched_package(
        config, progress_callback=lambda event: report(json.dumps(event))
    )
    output = result.get(OUTPUTS[mode])
    if not output:
        raise ValueError("The selected export was not generated. Check the date range and input.")
    path = Path(output)
    preview = []
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream)
        header = next(reader)
        count = 0
        for count, row in enumerate(reader, 1):
            if count <= 100:
                preview.append([value[:120] for value in row[:12]])
    if not count:
        raise ValueError("No rows were found for this selection. Try a range with trading days.")
    return json.dumps(dict(filename=path.name, path=str(path), count=count, columns=len(header),
                           header=header[:12], preview=preview))

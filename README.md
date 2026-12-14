# All Planet Scan v2

[Open All Planet Scan v2](https://varunseth06.github.io/all-planet-scan-v2/)

Standalone SOXX scanner with browser and Streamlit interfaces.
Choose a date range and one CSV format:

* **Rule-analysis** (default): receiver matrix and market actuals.
* **Full matrix SOXX 12:00**: strict noon chart and expanded detail.
* **Intraday event-reaction**: one row per event cluster. Requires a real SOXX
  1-minute or 5-minute CSV with timestamp, open, high, low, close and volume.

The bundled SOXX source spans 2001-07-13 through 2026-06-02. Later actuals
are not fabricated. Uploads and generated artifacts are temporary per scan.
They are not committed to GitHub. A public deployment allows visitors to
run the scanner and obtain historical data in its exports.

## Browser deployment

GitHub Pages serves `main:/docs`. Browser scans run in a separate Web Worker
with Pyodide 0.27.7 (CPython 3.12), NumPy 2.0.2, pandas 2.2.3, and
PySwissEph 2.10.3.2. The first run downloads about 24 MB. The web page
does not send selected intraday CSVs to a backend. Cancelling the scan
terminates the worker. Keep the tab open until the download is saved.
Small floating-point differences in ephemeris output and differences
in paths and provenance hashes can occur across platforms.

After editing Python scanner modules or updating SOXX, run
`python3 build_web.py` and commit the generated `docs/engine.zip` and
`docs/close.json` along with the sources. The ZIP is internal to the Python
runtime. Each scan offers exactly one CSV. Preview the web build with
`python3 -m http.server 8642 --directory docs --bind 127.0.0.1`.
See [runtime sources and licenses](docs/credits.txt).

## Run Streamlit locally

Use Python 3.11 on Linux for the prebuilt Swiss Ephemeris package.

```sh
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m streamlit run app.py
```

## Streamlit Community Cloud

Deploy branch `main`, entry point `app.py`, Python 3.11 (Advanced settings).
No API keys are needed. Choose app visibility separately from GitHub
repository visibility. The UI limits daily scans to 366 days, intraday
scans to 31 days and uploads to 25 MB. Larger local batch runs should use
the Python pipeline. Keep the browser session active during a run.

## Tests

```sh
python -m pip install pytest
python -m pytest -q test_hosted_app.py test_all_planet_scan_v2_app_download.py test_all_planet_scan_v2_full_matrix_intraday_snapshots_phase1.py
```

Some research regression tests require external historical exports.
Set `APS_FIXTURES_ROOT` to the directory containing the original July
`analysis/` and `storage/` trees to run the three intraday Phase 2 suites.

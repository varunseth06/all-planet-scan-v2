# All Planet Scan v2

Standalone Streamlit scanner for SOXX. Choose a date range and one CSV format:

* **Rule-analysis** (default): receiver matrix and market actuals.
* **Full matrix SOXX 12:00**: strict noon chart and expanded detail.
* **Intraday event-reaction**: one row per event cluster. Requires a real SOXX
  1-minute or 5-minute CSV with timestamp, open, high, low, close and volume.

The bundled SOXX source spans 2001-07-13 through 2026-06-02. Later actuals
are not fabricated. Uploads and generated artifacts are temporary per scan.
They are not committed to GitHub. A public deployment allows visitors to
run the scanner and obtain historical data in its exports.

## Run locally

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

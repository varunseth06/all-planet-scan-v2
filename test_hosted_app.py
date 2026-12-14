from datetime import date
from pathlib import Path
import time

from streamlit.testing.v1 import AppTest

from app import _persist_all_planet_v2_intraday_upload
from all_planet_scan_v2_market_actuals import DEFAULT_SOXX_HISTORICAL_CSV_PATH


def test_standalone_scan_and_download():
    app = AppTest.from_file("app.py", default_timeout=30).run()
    assert app.radio[0].value == "Rule-analysis CSV"
    app.date_input[0].set_value(date(2026, 5, 19))
    app.date_input[1].set_value(date(2026, 5, 20))
    app.button(key="all_planet_v2_run_button").click().run()
    deadline = time.monotonic() + 90
    while not app.get("download_button") and not app.error and not app.exception:
        assert time.monotonic() < deadline, app.metric.values
        assert [button.label for button in app.button].count("Cancel Scan") == 1
        time.sleep(0.3)
        app.run()
    assert not app.exception and not app.error, (app.exception.values, app.error.values)
    assert [button.label for button in app.get("download_button")] == ["Download rule-analysis CSV"]
    assert app.metric[0].value == "8"
    app.radio[0].set_value("Full matrix SOXX 12:00 CSV").run()
    assert [button.label for button in app.get("download_button")] == ["Download full matrix SOXX 12:00 CSV"]
    assert app.metric[0].value == "2"
    app.radio[0].set_value("Intraday event-reaction CSV").run()
    assert not app.get("download_button")
    app.button(key="all_planet_v2_run_button").click().run()
    assert "requires a real SOXX" in app.warning[0].value


def test_upload_is_isolated(tmp_path):
    assert DEFAULT_SOXX_HISTORICAL_CSV_PATH.parent.parent == Path(__file__).resolve().parent

    class Upload:
        name = "../../outside.csv"
        getvalue = staticmethod(DEFAULT_SOXX_HISTORICAL_CSV_PATH.read_bytes)

    for folder in (tmp_path / "first", tmp_path / "second"):
        folder.mkdir()
        saved = _persist_all_planet_v2_intraday_upload(Upload(), folder)
        assert saved.parent == folder
        assert saved.read_bytes() == Upload.getvalue()

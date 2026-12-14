from __future__ import annotations

import csv
import json
import time
from datetime import date
from io import StringIO
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 26)


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _rows_from_download_bytes(download_bytes: bytes) -> list[dict[str, str]]:
    reader = csv.DictReader(StringIO(download_bytes.decode("utf-8")))
    return [dict(row) for row in reader]


def _date_rows(rows: list[dict[str, str]], day: str) -> list[dict[str, str]]:
    return [row for row in rows if row["date_utc"] == day]


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            LIBERATION_START,
            LIBERATION_END,
            storage_root=tmp_path_factory.mktemp("app_download_liberation"),
        )
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            COVID_START,
            COVID_END,
            storage_root=tmp_path_factory.mktemp("app_download_covid"),
        )
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            JULY_2026_START,
            JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("app_download_july_2026"),
        )
    )


def test_app_has_one_rule_analysis_csv_download_button() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]

    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "file_name=download_path.name" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source
    assert "Download All Planet Scan analysis package" not in render_source
    assert "all_planet_v2_rule_analysis_csv_download" in render_source
    assert "receiver_matrix_actuals_csv_path" in source
    assert "ALL_PLANET_SCAN_V2_MIN_DATE = date(1970, 1, 1)" in source
    assert render_source.count("min_value=ALL_PLANET_SCAN_V2_MIN_DATE") == 2
    assert "one selected CSV" in render_source
    assert "Full matrix SOXX 12:00 CSV" in render_source
    assert "Download full matrix SOXX 12:00 CSV" in render_source
    assert "analysis ZIP" not in render_source
    assert render_source.count("st.download_button(") == 1
    assert source.count('st.button(\n            "Cancel Scan"') == 1
    assert "st.progress(" in source
    assert "_AllPlanetScanV2BackgroundJob" in source
    assert "execution_mode: str = \"process\"" in source
    assert "run_all_planet_scan_v2_package_worker" in source
    assert "@st.fragment(run_every=1.0)" in source
    assert "_render_all_planet_v2_progress_fragment()" in render_source
    assert "all_planet_v2_progress_cancel_button" in source
    assert "time_module.sleep(0.5)" not in render_source
    assert "Cancel requested. The scan will stop at the next safe checkpoint." in source


def test_all_planet_v2_background_job_can_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    import app

    def fake_package_builder(
        config: AllPlanetScanV2Config,
        progress_callback=None,
        cancel_checker=None,
    ) -> dict[str, object]:
        assert config.start_date == date(2025, 4, 3)
        if progress_callback is not None:
            progress_callback(
                {
                    "progress": 0.25,
                    "stage_index": 1,
                    "stage_total": 4,
                    "stage_name": "Fake stage",
                    "message": "Fake long scan",
                    "detail": "waiting for cancel",
                }
            )
        deadline = time.time() + 2.0
        while time.time() < deadline:
            if cancel_checker is not None and cancel_checker():
                raise app.AllPlanetScanV2Cancelled("fake scan canceled")
            time.sleep(0.01)
        return {"unexpected": True}

    monkeypatch.setattr(app, "build_all_planet_scan_v2_enriched_package", fake_package_builder)
    job = app._AllPlanetScanV2BackgroundJob(
        AllPlanetScanV2Config(date(2025, 4, 3), date(2025, 4, 3)),
        execution_mode="thread",
    )
    job.start()
    for _ in range(100):
        snapshot = job.snapshot()
        if snapshot.get("status") == "running" and float(snapshot.get("progress", 0.0)) >= 0.25:
            break
        time.sleep(0.01)
    job.request_cancel()
    job.join(timeout=2.0)
    snapshot = job.snapshot()
    assert not job.is_alive()
    assert snapshot["status"] == "cancelled"
    assert "canceled" in str(snapshot["message"])


def test_package_progress_callback_reports_named_stages(tmp_path: Path) -> None:
    updates: list[dict[str, object]] = []
    package = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            date(2025, 4, 3),
            date(2025, 4, 3),
            storage_root=tmp_path / "progress_package",
            market_actuals_csv_path=tmp_path / "missing_soxx_history.csv",
        ),
        progress_callback=updates.append,
    )
    assert package["market_actuals_warning"]
    assert updates
    assert updates[-1]["progress"] == pytest.approx(1.0)
    stage_names = {str(update.get("stage_name", "")) for update in updates}
    assert "Raw scanner" in stage_names
    assert "Daily fingerprint" in stage_names
    assert "Receiver matrix" in stage_names
    assert "Analysis package" in stage_names


def test_liberation_download_target_is_receiver_matrix_actuals(liberation_package: dict[str, object]) -> None:
    from app import _validated_all_planet_v2_download_payload

    download_path, download_bytes, frame = _validated_all_planet_v2_download_payload(liberation_package)
    expected_path = Path(str(liberation_package["receiver_matrix_actuals_csv_path"]))
    assert expected_path.exists()
    assert download_path == expected_path
    assert download_path.name == "all_planet_scan_v2_receiver_matrix_actuals_2025-02-15_2025-04-15.csv"
    assert download_path.suffix == ".csv"
    assert download_bytes == expected_path.read_bytes()
    assert len(frame) == 240

    rows = _rows_from_download_bytes(download_bytes)
    assert len(rows) == 240
    assert _date_rows(rows, "2025-04-03")
    assert _date_rows(rows, "2025-04-09")
    assert float(_date_rows(rows, "2025-04-03")[0]["computed_close_to_close_return_pct"]) == pytest.approx(
        -10.090774752, abs=1e-9
    )
    assert float(_date_rows(rows, "2025-04-09")[0]["computed_close_to_close_return_pct"]) == pytest.approx(
        18.5716130699, abs=1e-9
    )


def test_covid_download_target_is_receiver_matrix_actuals(covid_package: dict[str, object]) -> None:
    from app import _validated_all_planet_v2_download_payload

    download_path, download_bytes, frame = _validated_all_planet_v2_download_payload(covid_package)
    assert download_path == Path(str(covid_package["receiver_matrix_actuals_csv_path"]))
    assert download_path.name == "all_planet_scan_v2_receiver_matrix_actuals_2019-11-01_2020-07-31.csv"
    assert len(frame) == 1096
    assert len(_rows_from_download_bytes(download_bytes)) == 1096
    assert download_path != Path(str(covid_package["analysis_package_zip_path"]))


def test_future_date_download_keeps_blank_actuals(july_2026_package: dict[str, object]) -> None:
    from app import _validated_all_planet_v2_download_payload

    download_path, download_bytes, frame = _validated_all_planet_v2_download_payload(july_2026_package)
    assert download_path == Path(str(july_2026_package["receiver_matrix_actuals_csv_path"]))
    assert download_path.name == "all_planet_scan_v2_receiver_matrix_actuals_2026-06-25_2026-07-26.csv"
    assert len(frame) == 128

    rows = _rows_from_download_bytes(download_bytes)
    assert len(rows) == 128
    if str(july_2026_package["source_market_max_date"]) < JULY_2026_START.isoformat():
        for row in rows:
            assert row["actuals_available"] == "false"
            assert "ACTUALS_AFTER_SOURCE_MAX_DATE" in json.loads(row["data_quality_flags_json"])
            for column in [
                "open",
                "high",
                "low",
                "close",
                "vendor_change_pct",
                "computed_close_to_close_return_pct",
                "next_5d_return_pct",
            ]:
                assert row[column] == ""


def test_internal_pipeline_files_still_exist_but_only_rule_analysis_is_downloaded(
    liberation_package: dict[str, object],
) -> None:
    from app import _validated_all_planet_v2_download_payload

    expected_internal_paths = [
        "enriched_csv_path",
        "daily_fingerprint_csv_path",
        "daily_force_split_csv_path",
        "daily_slow_geometry_csv_path",
        "daily_storm_gate_csv_path",
        "daily_layer_matrix_csv_path",
        "daily_sequence_anchor_csv_path",
        "daily_receiver_hits_csv_path",
        "daily_receiver_matrix_csv_path",
        "market_actuals_csv_path",
        "receiver_matrix_actuals_csv_path",
    ]
    for key in expected_internal_paths:
        assert Path(str(liberation_package[key])).exists(), key

    download_path, _, _ = _validated_all_planet_v2_download_payload(liberation_package)
    assert download_path == Path(str(liberation_package["receiver_matrix_actuals_csv_path"]))
    assert download_path != Path(str(liberation_package["enriched_csv_path"]))
    assert download_path != Path(str(liberation_package["analysis_package_zip_path"]))


def test_missing_market_file_shows_rule_analysis_warning(tmp_path: Path) -> None:
    from app import RULE_ANALYSIS_ACTUALS_MISSING_MESSAGE, _validated_all_planet_v2_download_payload

    package = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            date(2025, 4, 3),
            date(2025, 4, 3),
            storage_root=tmp_path / "missing_market_file",
            market_actuals_csv_path=tmp_path / "missing_soxx_history.csv",
        )
    )
    assert package["receiver_matrix_actuals_csv_path"] is None
    with pytest.raises(Exception, match=RULE_ANALYSIS_ACTUALS_MISSING_MESSAGE):
        _validated_all_planet_v2_download_payload(package)

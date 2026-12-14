from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package
from all_planet_scan_v2_full_matrix_actuals import (
    FULL_MATRIX_ACTUALS_EXPORT_VERSION,
    FULL_MATRIX_ACTUALS_VERSION,
)
from all_planet_scan_v2_receiver_matrix_actuals import (
    RECEIVER_MATRIX_ACTUALS_COLUMNS,
    validate_receiver_matrix_actuals_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 26)
SOXX_12 = "SOXX_ETF_2001_07_10_12_00_ET"


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _by_key(rows: list[dict[str, str]]) -> dict[tuple[str, str], dict[str, str]]:
    return {(row["date_utc"], row["chart_id"]): row for row in rows}


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            LIBERATION_START,
            LIBERATION_END,
            storage_root=tmp_path_factory.mktemp("full_matrix_liberation"),
        )
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            JULY_2026_START,
            JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("full_matrix_july_2026"),
        )
    )


def test_full_matrix_module_versions() -> None:
    assert FULL_MATRIX_ACTUALS_EXPORT_VERSION == "APS_FULL_MATRIX_ACTUALS_V0_1"
    assert FULL_MATRIX_ACTUALS_VERSION == "0.1.0"


def test_export_creates_full_matrix_csv_and_schema(liberation_package: dict[str, object]) -> None:
    csv_path = Path(str(liberation_package["full_matrix_actuals_csv_path"]))
    schema_path = Path(str(liberation_package["full_matrix_actuals_schema_path"]))
    assert csv_path.exists()
    assert csv_path.name == "all_planet_scan_v2_full_matrix_actuals_2025-02-15_2025-04-15.csv"
    assert schema_path.exists()
    assert schema_path.name == "all_planet_scan_v2_full_matrix_actuals_2025-02-15_2025-04-15.schema.json"
    _, rows = _read_rows(csv_path)
    assert len(rows) == 240
    assert {row["chart_id"] for row in rows} >= {SOXX_12}


def test_existing_receiver_matrix_actuals_export_still_valid(liberation_package: dict[str, object]) -> None:
    result = validate_receiver_matrix_actuals_export(
        liberation_package["daily_receiver_matrix_csv_path"],
        liberation_package["market_actuals_csv_path"],
        liberation_package["receiver_matrix_actuals_csv_path"],
    )
    assert result["receiver_matrix_actuals_row_count"] == 240


def test_full_matrix_contains_receiver_matrix_actuals_and_detail_columns(liberation_package: dict[str, object]) -> None:
    fields, _ = _read_rows(Path(str(liberation_package["full_matrix_actuals_csv_path"])))
    assert len(fields) > 250
    assert len(fields) != len(RECEIVER_MATRIX_ACTUALS_COLUMNS)
    for column in RECEIVER_MATRIX_ACTUALS_COLUMNS:
        assert column in fields
    for column in [
        "Sun_sidereal_longitude",
        "Moon_sidereal_longitude",
        "Mars_sidereal_longitude",
        "Rahu_sidereal_longitude",
        "Ketu_sidereal_longitude",
        "Moon_nakshatra",
        "Moon_pada",
        "tithi_name",
        "karana_name",
        "nitya_yoga_name",
        "transit_to_transit_aspects_json",
        "transit_to_natal_receiver_aspects_json",
        "all_transit_to_natal_receiver_aspects_json",
        "detail_depth_score_total",
        "row_id",
    ]:
        assert column in fields


def test_full_matrix_contains_core_graha_detail_aliases(liberation_package: dict[str, object]) -> None:
    fields, _ = _read_rows(Path(str(liberation_package["full_matrix_actuals_csv_path"])))
    required_fields = [
        "sidereal_longitude",
        "sidereal_sign",
        "degree_in_sign",
        "nakshatra",
        "nakshatra_pada",
        "speed",
        "retrograde",
        "dignity",
    ]
    for body in ["Sun", "Moon", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Rahu", "Ketu"]:
        for suffix in required_fields:
            assert f"{body}_{suffix}" in fields


def test_full_matrix_contains_receiver_and_depth_layers(liberation_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(liberation_package["full_matrix_actuals_csv_path"])))
    for column in [
        "receiver_01_natal_point_type",
        "receiver_01_transit_speed_tier",
        "slow_to_natal_hit_count",
        "fast_to_natal_hit_count",
        "moon_to_natal_hit_count",
        "node_to_natal_hit_count",
        "tt_aspect_count_total",
        "tt_tight_aspect_count_1p00",
        "sun_applying_bridge_count",
        "mercury_applying_bridge_count",
        "venus_applying_bridge_count",
        "mars_applying_targets_json",
        "nearest_station_body",
        "signed_days_from_nearest_station",
        "outer_triangle_signed_days_from_exact",
        "mahadasha_lord",
        "natal_receiver_specificity_score",
        "slow_field_flags_json",
        "fast_trigger_flags_json",
        "natal_receiver_exposure_json",
        "market_benchmark_flags_json",
    ]:
        assert column in fields
    assert any(json.loads(row["all_transit_to_natal_receiver_aspects_json"]) for row in rows if row["chart_id"] == SOXX_12)


def test_direction_gap_and_session_labels(liberation_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(liberation_package["full_matrix_actuals_csv_path"])))
    by_key = _by_key(rows)
    april_9 = by_key[("2025-04-09", SOXX_12)]
    assert float(april_9["computed_close_to_close_return_pct"]) == pytest.approx(18.5716130699, abs=1e-9)
    assert april_9["direction"] == "UP"
    assert april_9["magnitude"] == "EXTREME"
    assert april_9["gap_label"] == "NO_BIG_GAP"
    assert april_9["session_label"] in {"UP_SESSION", "DOWN_SESSION", "SIDEWAYS_SESSION"}


def test_schema_marks_session_as_post_close(liberation_package: dict[str, object]) -> None:
    payload = json.loads(Path(str(liberation_package["full_matrix_actuals_schema_path"])).read_text(encoding="utf-8"))
    by_column = {item["column_name"]: item for item in payload["columns"]}
    fields, _ = _read_rows(Path(str(liberation_package["full_matrix_actuals_csv_path"])))
    assert set(by_column) == set(fields)
    allowed_sources = {
        "raw_scan",
        "enriched_scan",
        "receiver_matrix",
        "natal_receiver_matrix",
        "market_actuals",
        "derived_market",
        "derived_astro",
        "registry",
        "unavailable_placeholder",
    }
    allowed_when_known = {"PRE_OPEN", "AT_OPEN", "POST_CLOSE", "FUTURE_LABEL", "PROVENANCE"}
    assert {item["source"] for item in payload["columns"]} <= allowed_sources
    assert {item["when_known"] for item in payload["columns"]} <= allowed_when_known
    assert by_column["session_label"]["when_known"] == "POST_CLOSE"
    assert by_column["open_to_close_return_pct"]["when_known"] == "POST_CLOSE"
    assert by_column["open"]["when_known"] == "AT_OPEN"
    assert by_column["next_5d_direction"]["when_known"] == "FUTURE_LABEL"
    assert by_column["next_5d_return_pct"]["when_known"] == "FUTURE_LABEL"
    for rule_column in ["preopen_rule_ids_fired", "volatility_candidate_ids_fired"]:
        assert by_column[rule_column]["when_known"] == "PRE_OPEN"


def test_json_fields_are_valid_and_compact(liberation_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(liberation_package["full_matrix_actuals_csv_path"])))
    for row in rows:
        for column in [
            "transit_to_transit_aspects_json",
            "transit_to_natal_receiver_aspects_json",
            "all_transit_to_natal_receiver_aspects_json",
            "pada_compression_json",
            "subdegree_stack_json",
            "outer_triangle_detail_json",
            "slow_field_flags_json",
            "fast_trigger_flags_json",
            "natal_receiver_exposure_json",
            "market_benchmark_flags_json",
        ]:
            if row[column]:
                payload = json.loads(row[column])
                assert json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row[column]


def test_future_rows_have_no_fake_actuals(july_2026_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(july_2026_package["full_matrix_actuals_csv_path"])))
    assert len(rows) == 128
    if str(july_2026_package["source_market_max_date"]) < JULY_2026_START.isoformat():
        for row in rows:
            assert row["actuals_available"] == "false"
            assert row["actuals_unavailable_reason"] == "ACTUALS_AFTER_SOURCE_MAX_DATE"
            for column in ["open", "high", "low", "close", "computed_close_to_close_return_pct", "next_5d_direction"]:
                assert row[column] == ""


def test_app_can_download_rule_analysis_or_full_matrix(liberation_package: dict[str, object]) -> None:
    from app import _validated_all_planet_v2_download_payload

    rule_path, _, rule_frame = _validated_all_planet_v2_download_payload(liberation_package)
    full_path, _, full_frame = _validated_all_planet_v2_download_payload(liberation_package, "full_matrix")
    assert rule_path == Path(str(liberation_package["receiver_matrix_actuals_csv_path"]))
    assert full_path == Path(str(liberation_package["full_matrix_target_soxx_12pm_csv_path"]))
    assert full_path.name == "all_planet_scan_v2_full_matrix_TARGET_SOXX_12PM_2025-02-15_2025-04-15.csv"
    assert len(rule_frame) == 240
    assert len(full_frame) > 0
    assert set(full_frame["chart_id"]) == {SOXX_12}
    assert set(full_frame["candidate_time_label"]) == {"12:00:00"}
    assert set(full_frame["primary_working_candidate"]) == {"TRUE"}
    assert set(full_frame["is_trading_day"]) == {"true"}


def test_app_render_still_has_one_download_button_and_mode_radio() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Rule-analysis CSV" in render_source
    assert "Full matrix SOXX 12:00 CSV" in render_source
    assert "Download full matrix SOXX 12:00 CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source


def test_full_history_target_filter_if_generated() -> None:
    path = Path(
        "storage/all_planet_scan_v2_full_soxx_actual_history_chunked_20010713_20260602/"
        "APSV2_FULL_SOXX_20010713_20260602/all_planet_scan_v2_full_matrix_actuals_2001-07-13_2026-06-02.csv"
    )
    if not path.exists():
        pytest.skip("full-history full-matrix artifact has not been generated in this workspace")
    _, rows = _read_rows(path)
    target = [
        row
        for row in rows
        if row["chart_id"] == SOXX_12
        and row["candidate_time_label"] == "12:00:00"
        and row["primary_working_candidate"] == "TRUE"
    ]
    assert target
    actual_count = sum(1 for row in target if row["actuals_available"] == "true")
    computed_return_count = sum(1 for row in target if row["actuals_available"] == "true" and row["computed_close_to_close_return_pct"] != "")
    assert actual_count == 6258
    assert computed_return_count == 6257
    assert all(row["date_utc"] != "2016-02-27" or row["is_trading_day"] == "false" for row in target)

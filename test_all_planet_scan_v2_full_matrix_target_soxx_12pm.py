from __future__ import annotations

import csv
import json
from collections import Counter
from datetime import date
from io import StringIO
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package
from all_planet_scan_v2_full_matrix_actuals import (
    AllPlanetScanV2FullMatrixActualsValidationError,
    CORE_GRAHAS,
    FULL_MATRIX_TARGET_UNAVAILABLE_MESSAGE,
    RASHI_NAMES,
    TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL,
    TARGET_SOXX_12PM_CHART_ID,
    _moon_phase_name_from_angle,
    build_all_planet_scan_v2_full_matrix_target_soxx_12pm_export,
    validate_full_matrix_target_soxx_12pm_rows,
)
from all_planet_scan_v2_receiver_matrix_actuals import RECEIVER_MATRIX_ACTUALS_COLUMNS


HISTORICAL_START = date(2025, 4, 3)
HISTORICAL_END = date(2025, 4, 9)
FUTURE_START = date(2026, 6, 25)
FUTURE_END = date(2026, 7, 3)
H1_2026_START = date(2026, 1, 1)
H1_2026_END = date(2026, 6, 2)


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _rows_from_download_bytes(download_bytes: bytes) -> list[dict[str, str]]:
    reader = csv.DictReader(StringIO(download_bytes.decode("utf-8")))
    return [dict(row) for row in reader]


@pytest.fixture(scope="module")
def historical_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            HISTORICAL_START,
            HISTORICAL_END,
            storage_root=tmp_path_factory.mktemp("target_soxx_12pm_historical"),
        )
    )


@pytest.fixture(scope="module")
def future_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            FUTURE_START,
            FUTURE_END,
            storage_root=tmp_path_factory.mktemp("target_soxx_12pm_future"),
        )
    )


@pytest.fixture(scope="module")
def h1_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            H1_2026_START,
            H1_2026_END,
            storage_root=tmp_path_factory.mktemp("target_soxx_12pm_2026h1"),
        )
    )


def test_existing_rule_analysis_csv_still_downloads(historical_package: dict[str, object]) -> None:
    from app import _validated_all_planet_v2_download_payload

    path, download_bytes, frame = _validated_all_planet_v2_download_payload(historical_package)
    assert path == Path(str(historical_package["receiver_matrix_actuals_csv_path"]))
    assert path.name == "all_planet_scan_v2_receiver_matrix_actuals_2025-04-03_2025-04-09.csv"
    assert len(frame) == 28
    assert len(_rows_from_download_bytes(download_bytes)) == 28


def test_target_download_is_one_strict_soxx_12pm_csv(historical_package: dict[str, object]) -> None:
    from app import _validated_all_planet_v2_download_payload

    path, download_bytes, frame = _validated_all_planet_v2_download_payload(historical_package, "full_matrix")
    expected = Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"]))
    assert path == expected
    assert path.name == "all_planet_scan_v2_full_matrix_TARGET_SOXX_12PM_2025-04-03_2025-04-09.csv"
    assert path.suffix == ".csv"
    assert download_bytes == expected.read_bytes()
    assert len(frame) == 5

    fields, rows = _read_rows(path)
    assert len(fields) > 250
    assert len(fields) > len(RECEIVER_MATRIX_ACTUALS_COLUMNS)
    trading_dates = [row["trading_date"] for row in rows]
    assert len(trading_dates) == len(set(trading_dates))
    for row in rows:
        assert row["chart_id"] == TARGET_SOXX_12PM_CHART_ID
        assert row["candidate_time_label"] == TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL
        assert row["primary_working_candidate"] == "TRUE"
        assert row["is_trading_day"] == "true"
        assert row["actuals_available"] == "true"
        assert row["open"]
        assert row["close"]
        assert row["computed_close_to_close_return_pct"]
        assert row["gap_label"]
        assert row["session_label"]


def test_target_contains_receiver_matrix_and_full_detail_columns(historical_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    for column in RECEIVER_MATRIX_ACTUALS_COLUMNS:
        assert column in fields
    assert "dignity_available" in fields
    assert all(row["dignity_available"] == "true" for row in rows)
    allowed_dignities = {"EXALTED", "DEBILITATED", "OWN_SIGN", "NEUTRAL"}
    for body in ["Sun", "Moon", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Rahu", "Ketu"]:
        for suffix in ["sidereal_longitude", "sidereal_sign", "degree_in_sign", "nakshatra", "nakshatra_pada", "speed", "retrograde", "dignity"]:
            assert f"{body}_{suffix}" in fields
        populated = sum(1 for row in rows if row[f"{body}_sidereal_longitude"])
        assert populated / len(rows) >= 0.95
        dignity_values = {row[f"{body}_dignity"] for row in rows}
        assert dignity_values <= allowed_dignities
        assert "" not in dignity_values
    for column in ["Moon_nakshatra", "Moon_nakshatra_pada", "tithi_name", "nitya_yoga_name", "karana_name"]:
        populated = sum(1 for row in rows if row[column])
        assert populated / len(rows) >= 0.95


def test_navamsa_stack_summary_computed_from_core_grahas(historical_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    for column in [
        "navamsa_stack_max_count",
        "navamsa_stack_max_sign",
        "navamsa_stack_counts_json",
        "navamsa_stack_max_bodies_json",
        "navamsa_stack_missing_bodies_json",
    ]:
        assert column in fields

    populated_count = sum(1 for row in rows if row["navamsa_stack_max_count"])
    populated_sign = sum(1 for row in rows if row["navamsa_stack_max_sign"])
    assert populated_count / len(rows) >= 0.95
    assert populated_sign / len(rows) >= 0.95

    for row in rows:
        values = {body: row[f"{body}_navamsa_sign"] for body in CORE_GRAHAS}
        counts = Counter(value for value in values.values() if value)
        assert counts
        expected_count = max(counts.values())
        expected_sign = next(sign for sign in RASHI_NAMES if counts.get(sign, 0) == expected_count)
        expected_bodies = [body for body in CORE_GRAHAS if values[body] == expected_sign]
        expected_missing = [body for body in CORE_GRAHAS if not values[body]]
        expected_counts = [
            {"navamsa_sign": sign, "count": counts[sign]}
            for sign in RASHI_NAMES
            if counts.get(sign, 0) > 0
        ]
        assert row["navamsa_stack_max_count"] == str(expected_count)
        assert row["navamsa_stack_max_sign"] == expected_sign
        assert json.loads(row["navamsa_stack_max_bodies_json"]) == expected_bodies
        assert json.loads(row["navamsa_stack_missing_bodies_json"]) == expected_missing
        assert json.loads(row["navamsa_stack_counts_json"]) == expected_counts


def test_target_availability_flags_and_warnings_are_explicit(historical_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    for column in [
        "dignity_available",
        "station_detail_available",
        "eclipse_detail_available",
        "nakshatra_ingress_available",
        "nakshatra_ingress_timing_available",
        "receiver_exact_timing_available",
        "dasha_available",
        "graha_yuddha_available",
        "vedic_drishti_available",
        "dispositor_condition_available",
    ]:
        assert column in fields
    for row in rows:
        assert row["dignity_available"] == "true"
        assert row["station_detail_available"] == "true"
        assert row["eclipse_detail_available"] == "true"
        assert row["nakshatra_ingress_available"] == "false"
        assert row["nakshatra_ingress_timing_available"] == "false"
        assert row["receiver_exact_timing_available"] == "false"
        assert row["dasha_available"] == "false"
        assert row["graha_yuddha_available"] == "false"
        assert row["vedic_drishti_available"] == "false"
        assert row["dispositor_condition_available"] == "false"
        warnings = json.loads(row["export_warnings_json"])
        assert "NAKSHATRA_INGRESS_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER" in warnings
        assert "RECEIVER_EXACT_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER" in warnings


def test_eclipse_distance_requires_type_when_detail_available(historical_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    assert "nearest_eclipse_type" in fields
    assert "eclipse_detail_available" in fields
    for row in rows:
        has_distance = bool(row["signed_days_from_nearest_eclipse"] or row["abs_days_from_nearest_eclipse"])
        if has_distance and row["eclipse_detail_available"] != "false":
            assert row["nearest_eclipse_type"]


def test_combustion_states_populated_for_applicable_planets(historical_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    assert "combustion_threshold_version" in fields
    thresholds = json.loads(rows[0]["combustion_thresholds_json"])
    assert set(thresholds) == {"Mercury", "Venus", "Mars", "Jupiter", "Saturn"}
    allowed_states = {"DEEP_COMBUST", "COMBUST", "UNDER_SUN_BEAMS", "CLEAR", "NOT_APPLICABLE"}
    for row in rows:
        for body in ["Mercury", "Venus", "Mars", "Jupiter", "Saturn"]:
            assert row[f"{body}_combustion_applicable"] == "true"
            assert row[f"{body}_distance_from_sun_deg"]
            assert row[f"{body}_combustion_state"] in allowed_states - {"NOT_APPLICABLE"}
        for body in ["Sun", "Moon", "Rahu", "Ketu"]:
            assert row[f"{body}_combustion_applicable"] == "false"
            assert row[f"{body}_combustion_state"] == "NOT_APPLICABLE"


def test_node_distance_fields_populated_and_in_range(historical_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    for column in [
        "moon_rahu_distance_deg",
        "moon_ketu_distance_deg",
        "sun_rahu_distance_deg",
        "sun_ketu_distance_deg",
        "moon_node_distance_deg",
        "sun_node_distance_deg",
        "eclipse_node_distance_deg",
        "moon_nearest_node",
        "sun_nearest_node",
        "nearest_eclipse_node",
        "eclipse_node_available",
    ]:
        assert column in fields
    for row in rows:
        for column in [
            "moon_rahu_distance_deg",
            "moon_ketu_distance_deg",
            "sun_rahu_distance_deg",
            "sun_ketu_distance_deg",
            "moon_node_distance_deg",
            "sun_node_distance_deg",
            "eclipse_node_distance_deg",
        ]:
            assert row[column]
            value = float(row[column])
            assert 0.0 <= value <= 180.0
        assert row["moon_nearest_node"] in {"RAHU", "KETU"}
        assert row["sun_nearest_node"] in {"RAHU", "KETU"}
        assert row["nearest_eclipse_node"] in {"RAHU", "KETU"}
        assert row["eclipse_node_available"] == "true"


def test_tithi_pct_complete_populated_and_in_range(historical_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    for column in [
        "tithi_pct_complete",
        "tithi_index_computed",
        "tithi_index_existing",
        "tithi_index_mismatch_flag",
        "tithi_name_readable",
        "karana_name_readable",
        "nitya_yoga_name_readable",
    ]:
        assert column in fields
    for row in rows:
        assert row["tithi_pct_complete"]
        assert 0.0 <= float(row["tithi_pct_complete"]) < 100.0
        assert 1 <= int(row["tithi_index_computed"]) <= 30
        assert row["tithi_name_readable"]
        assert row["karana_name_readable"]
        assert row["nitya_yoga_name_readable"]


def test_moon_phase_name_classifier_boundaries() -> None:
    assert _moon_phase_name_from_angle(0) == "New Moon"
    assert _moon_phase_name_from_angle(45) == "Waxing Crescent"
    assert _moon_phase_name_from_angle(90) == "First Quarter"
    assert _moon_phase_name_from_angle(135) == "Waxing Gibbous"
    assert _moon_phase_name_from_angle(180) == "Full Moon"
    assert _moon_phase_name_from_angle(225) == "Waning Gibbous"
    assert _moon_phase_name_from_angle(270) == "Last Quarter"
    assert _moon_phase_name_from_angle(315) == "Waning Crescent"
    assert _moon_phase_name_from_angle(359.9) == "New Moon"
    assert _moon_phase_name_from_angle("") == ""


def test_moon_phase_name_populated_when_angle_exists(h1_2026_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(h1_2026_package["full_matrix_target_soxx_12pm_csv_path"])))
    assert "moon_phase_angle" in fields
    assert "moon_phase_name" in fields
    rows_with_angle = [row for row in rows if row["moon_phase_angle"]]
    assert rows_with_angle
    rows_with_name = [row for row in rows if row["moon_phase_name"]]
    assert len(rows_with_name) / len(rows) >= 0.95
    assert len(rows_with_name) == len(rows_with_angle)
    for row in rows:
        if row["moon_phase_angle"]:
            assert row["moon_phase_name"] == _moon_phase_name_from_angle(row["moon_phase_angle"])
        else:
            assert row["moon_phase_name"] == ""


def test_next_2d_return_sum_pct_populated_when_forward_room_exists(h1_2026_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(h1_2026_package["full_matrix_target_soxx_12pm_csv_path"])))
    assert rows
    for row in rows:
        room = int(row["forward_room_count_2d"] or 0)
        assert 0 <= room <= 2
        if room >= 2:
            assert row["next_2d_return_sum_pct"]
        else:
            assert row["next_2d_return_sum_pct"] == ""


def test_sign_dignity_score_not_constant_zero_when_dignities_populated(h1_2026_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(h1_2026_package["full_matrix_target_soxx_12pm_csv_path"])))
    scores = {row["sign_dignity_score"] for row in rows}
    assert scores != {"0"}
    assert any(float(score) != 0.0 for score in scores if score)
    for row in rows:
        assert row["sign_dignity_score_available"] == "true"
        value = float(row["sign_dignity_score"])
        assert -2.0 <= value <= 2.0
        components = json.loads(row["sign_dignity_score_components_json"])
        assert set(components) == {"Sun", "Moon", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Rahu", "Ketu"}
        for item in components.values():
            assert -2.0 <= float(item["score"]) <= 2.0


def test_optional_unavailable_families_have_flags_and_warnings(historical_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    expected = {
        "nakshatra_ingress_available": "NAKSHATRA_INGRESS_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "nakshatra_ingress_timing_available": "NAKSHATRA_INGRESS_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "receiver_exact_timing_available": "RECEIVER_EXACT_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "dasha_available": "DASHA_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "graha_yuddha_available": "GRAHA_YUDDHA_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "vedic_drishti_available": "VEDIC_DRISHTI_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "dispositor_condition_available": "DISPOSITOR_CONDITION_SCORES_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
    }
    for row in rows:
        warnings = json.loads(row["export_warnings_json"])
        for flag, warning in expected.items():
            assert row[flag] == "false"
            assert warning in warnings
        for index in range(1, 21):
            if row.get(f"receiver_{index:02d}_transit_body"):
                assert row[f"receiver_{index:02d}_exact_eta_hours"] == ""
                assert row[f"receiver_{index:02d}_days_to_exact"] == ""


def test_export_warnings_json_valid_sorted_codes(historical_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    for row in rows:
        warnings = json.loads(row["export_warnings_json"])
        assert isinstance(warnings, list)
        assert warnings == sorted(warnings)
        assert len(warnings) == len(set(warnings))
        for code in warnings:
            assert code == code.upper()
            assert " " not in code


def test_no_required_family_marked_unavailable(historical_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    for row in rows:
        assert row["dignity_available"] == "true"
        assert row["station_detail_available"] == "true"
        assert row["eclipse_detail_available"] == "true"
        assert row["sign_dignity_score_available"] == "true"
        assert row["transit_to_transit_aspects_json"]
        assert row["all_transit_to_natal_receiver_aspects_json"]
        assert row["actuals_available"] == "true"


def test_existing_certified_counts_still_match_2026h1(h1_2026_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(h1_2026_package["full_matrix_target_soxx_12pm_csv_path"])))
    assert len(rows) == 104
    assert rows[0]["trading_date"] == "2026-01-02"
    assert rows[-1]["trading_date"] == "2026-06-02"
    assert all(row["actuals_available"] == "true" for row in rows)
    assert Counter(row["direction"] for row in rows) == Counter({"UP": 48, "DOWN": 25, "SIDEWAYS": 31})
    assert Counter(row["magnitude"] for row in rows) == Counter({"EXTREME": 6, "HIGH": 20, "MODERATE": 47, "SMALL": 31})
    assert Counter(row["gap_label"] for row in rows) == Counter({"GAP_UP": 25, "GAP_DOWN": 13, "NO_BIG_GAP": 66})


def test_receiver_matrix_subset_still_matches_old_export(h1_2026_package: dict[str, object]) -> None:
    _, target_rows = _read_rows(Path(str(h1_2026_package["full_matrix_target_soxx_12pm_csv_path"])))
    _, rma_rows = _read_rows(Path(str(h1_2026_package["receiver_matrix_actuals_csv_path"])))
    rma_by_date = {
        row["date_utc"]: row
        for row in rma_rows
        if row["chart_id"] == TARGET_SOXX_12PM_CHART_ID
        and row["candidate_time_label"] == TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL
        and row["primary_working_candidate"] == "TRUE"
        and row["is_trading_day"] == "true"
    }
    assert set(rma_by_date) == {row["date_utc"] for row in target_rows}
    for row in target_rows:
        source = rma_by_date[row["date_utc"]]
        for column in RECEIVER_MATRIX_ACTUALS_COLUMNS:
            assert row[column] == source[column], f"{row['trading_date']} {column}"


def test_validation_rejects_blank_available_dignity(historical_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    broken = [dict(row) for row in rows]
    for row in broken:
        row["Sun_dignity"] = ""
    with pytest.raises(AllPlanetScanV2FullMatrixActualsValidationError, match="Sun_dignity"):
        validate_full_matrix_target_soxx_12pm_rows(fields, broken)


def test_validation_rejects_eclipse_distance_without_type(historical_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    broken = [dict(row) for row in rows]
    broken[0]["eclipse_detail_available"] = "true"
    broken[0]["signed_days_from_nearest_eclipse"] = "3"
    broken[0]["abs_days_from_nearest_eclipse"] = "3"
    broken[0]["nearest_eclipse_type"] = ""
    with pytest.raises(AllPlanetScanV2FullMatrixActualsValidationError, match="nearest_eclipse_type"):
        validate_full_matrix_target_soxx_12pm_rows(fields, broken)


def test_target_json_columns_are_valid_and_not_uniformly_empty(historical_package: dict[str, object]) -> None:
    _, rows = _read_rows(Path(str(historical_package["full_matrix_target_soxx_12pm_csv_path"])))
    json_columns = [
        "transit_to_transit_aspects_json",
        "all_transit_to_natal_receiver_aspects_json",
        "pada_compression_json",
        "nakshatra_compression_json",
        "navamsa_stack_counts_json",
        "navamsa_stack_max_bodies_json",
        "navamsa_stack_missing_bodies_json",
        "subdegree_stack_json",
    ]
    for row in rows:
        for column in json_columns:
            payload = json.loads(row[column] or "[]")
            assert json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row[column]
    assert any(json.loads(row["transit_to_transit_aspects_json"] or "[]") for row in rows)
    assert any(json.loads(row["all_transit_to_natal_receiver_aspects_json"] or "[]") for row in rows)


def test_future_target_rows_keep_blank_actuals(future_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(future_package["full_matrix_target_soxx_12pm_csv_path"])))
    assert len(rows) == 7
    assert len({row["trading_date"] for row in rows}) == len(rows)
    for row in rows:
        assert row["chart_id"] == TARGET_SOXX_12PM_CHART_ID
        assert row["candidate_time_label"] == TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL
        assert row["primary_working_candidate"] == "TRUE"
        assert row["is_trading_day"] == "true"
        assert row["actuals_available"] == "false"
        assert row["actuals_unavailable_reason"] == "ACTUALS_AFTER_SOURCE_MAX_DATE"
        assert json.loads(row["data_quality_flags_json"]) == ["ACTUALS_AFTER_SOURCE_MAX_DATE"]
        for column in ["open", "high", "low", "close", "computed_close_to_close_return_pct", "direction", "session_label", "next_5d_direction"]:
            assert row[column] == ""
        assert row["Sun_sidereal_longitude"]
    assert "all_transit_to_natal_receiver_aspects_json" in fields


def test_schema_tags_and_no_extra_ui_download_button(historical_package: dict[str, object]) -> None:
    schema_path = Path(str(historical_package["full_matrix_target_soxx_12pm_schema_path"]))
    payload = json.loads(schema_path.read_text(encoding="utf-8"))
    by_column = {item["column_name"]: item for item in payload["columns"]}
    assert by_column["session_label"]["when_known"] == "POST_CLOSE"
    assert by_column["open_to_close_return_pct"]["when_known"] == "POST_CLOSE"
    assert by_column["next_5d_direction"]["when_known"] == "FUTURE_LABEL"
    assert by_column["dasha_available"]["source"] == "unavailable_placeholder"

    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Rule-analysis CSV" in render_source
    assert "Full matrix SOXX 12:00 CSV" in render_source
    assert "Download full matrix SOXX 12:00 CSV" in render_source
    assert "application/zip" not in render_source


def test_enriched_detail_unavailable_fails_loudly(tmp_path: Path, historical_package: dict[str, object]) -> None:
    broken_enriched = tmp_path / "broken_enriched.csv"
    broken_enriched.write_text("schema_version,scanner_version,event_time_utc,event_id,event_label\nAPS_RAW_V2_3,2.0.7,2025-04-03T00:00:00Z,E,L\n", encoding="utf-8")

    with pytest.raises(Exception, match=FULL_MATRIX_TARGET_UNAVAILABLE_MESSAGE):
        build_all_planet_scan_v2_full_matrix_target_soxx_12pm_export(
            enriched_csv_path=broken_enriched,
            receiver_matrix_csv_path=historical_package["daily_receiver_matrix_csv_path"],
            receiver_hits_csv_path=historical_package["daily_receiver_hits_csv_path"],
            market_actuals_csv_path=historical_package["market_actuals_csv_path"],
            receiver_matrix_actuals_csv_path=historical_package["receiver_matrix_actuals_csv_path"],
            natal_registry_csv_path=historical_package["natal_chart_registry_csv_path"],
            slow_geometry_csv_path=historical_package["daily_slow_geometry_csv_path"],
            output_csv_path=tmp_path / "target.csv",
        )

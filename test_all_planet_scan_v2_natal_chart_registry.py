from __future__ import annotations

import csv
import json
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package, canonical_enriched_hash
from all_planet_scan_v2_daily_fingerprint import canonical_daily_fingerprint_hash
from all_planet_scan_v2_daily_force_split import canonical_daily_force_split_hash
from all_planet_scan_v2_daily_slow_geometry import canonical_daily_slow_geometry_hash
from all_planet_scan_v2_daily_layer_matrix import canonical_daily_layer_matrix_hash
from all_planet_scan_v2_daily_sequence_anchor import canonical_daily_sequence_anchor_hash
from all_planet_scan_v2_natal_chart_registry import (
    NATAL_CHART_REGISTRY_COLUMNS,
    NATAL_CHART_REGISTRY_SCHEMA,
    NATAL_CHART_REGISTRY_VERSION,
    build_natal_chart_registry,
    build_natal_chart_registry_export,
    canonical_natal_chart_registry_hash,
    validate_natal_chart_registry_rows,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 26)

EXPECTED_CHART_IDS = [
    "SOX_INDEX_1993_12_01_09_30_ET",
    "SOXX_ETF_2001_07_10_12_00_ET",
    "SOXX_ETF_2001_07_10_09_30_ET",
    "SOXX_ETF_2001_07_10_16_00_ET",
]

ALLOWED_CHART_TYPES = {"INDEX", "ETF"}
ALLOWED_INSTRUMENT_ROLES = {"SECTOR_RECEIVER", "ETF_RECEIVER"}
ALLOWED_SOURCE_EVENT_TYPES = {"INDEX_START_DATE", "FUND_INCEPTION_DATE"}
ALLOWED_TIME_BASIS = {"MARKET_OPEN_ASSUMPTION", "MIDDAY_CANDIDATE", "MARKET_CLOSE_CANDIDATE"}
ALLOWED_TIME_CONFIDENCE = {"DATE_CONFIRMED_TIME_ASSUMED", "DATE_CONFIRMED_TIME_CANDIDATE"}
ALLOWED_STATUS = {"ACTIVE_CANDIDATE", "PRIMARY_WORKING_CANDIDATE", "ALTERNATE_CANDIDATE"}
FORBIDDEN_COLUMN_FRAGMENTS = [
    "forecast",
    "prediction",
    "predicted",
    "bullish",
    "bearish",
    "direction",
    "price",
    "target",
    "return",
    "pnl",
    "actual",
    "market",
    "buy",
    "sell",
    "score",
    "pressure",
    "probability",
    "prob",
]
NATAL_CALCULATION_COLUMN_FRAGMENTS = [
    "natal_longitude",
    "natal_rashi",
    "natal_nakshatra",
    "receiver_orb",
    "transit_body",
    "aspect",
    "orb",
]


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _by_id(rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    return {row["chart_id"]: row for row in rows}


def _utc_string(event_date: str, event_time: str, tz_name: str) -> str:
    local = datetime.fromisoformat(f"{event_date}T{event_time}").replace(tzinfo=ZoneInfo(tz_name))
    return local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_natal_chart_registry_module_versions() -> None:
    assert NATAL_CHART_REGISTRY_SCHEMA == "APS_NATAL_CHART_REGISTRY_V0_1"
    assert NATAL_CHART_REGISTRY_VERSION == "0.1.0"


def test_registry_row_count_chart_ids_and_order() -> None:
    rows = build_natal_chart_registry()
    assert len(rows) == 4
    assert [row["chart_id"] for row in rows] == EXPECTED_CHART_IDS
    assert [row["chart_id"] for row in sorted(rows, key=lambda row: (row["entity_symbol"], int(row["candidate_priority"]), row["chart_id"]))] == EXPECTED_CHART_IDS


def test_required_columns_and_unique_chart_ids() -> None:
    rows = build_natal_chart_registry()
    assert set(rows[0]) == set(NATAL_CHART_REGISTRY_COLUMNS)
    assert all(list(row) == NATAL_CHART_REGISTRY_COLUMNS for row in rows)
    assert len({row["chart_id"] for row in rows}) == len(rows)


def test_time_conversions_are_correct() -> None:
    rows = _by_id(build_natal_chart_registry())
    for chart_id, expected_utc in {
        "SOX_INDEX_1993_12_01_09_30_ET": "1993-12-01T14:30:00Z",
        "SOXX_ETF_2001_07_10_09_30_ET": "2001-07-10T13:30:00Z",
        "SOXX_ETF_2001_07_10_12_00_ET": "2001-07-10T16:00:00Z",
        "SOXX_ETF_2001_07_10_16_00_ET": "2001-07-10T20:00:00Z",
    }.items():
        row = rows[chart_id]
        assert _utc_string(row["event_date"], row["event_time_local"], row["timezone"]) == expected_utc
        assert row["event_datetime_utc"] == expected_utc


def test_allowed_enums_and_static_frame() -> None:
    for row in build_natal_chart_registry():
        assert row["chart_type"] in ALLOWED_CHART_TYPES
        assert row["instrument_role"] in ALLOWED_INSTRUMENT_ROLES
        assert row["source_event_type"] in ALLOWED_SOURCE_EVENT_TYPES
        assert row["time_basis"] in ALLOWED_TIME_BASIS
        assert row["time_confidence"] in ALLOWED_TIME_CONFIDENCE
        assert row["status"] in ALLOWED_STATUS
        assert row["zodiac_frame"] == "SIDEREAL_LAHIRI"
        assert row["ayanamsha_name"] == "LAHIRI"
        assert row["node_type"] == "True Node"


def test_primary_candidates_and_priorities() -> None:
    rows = _by_id(build_natal_chart_registry())
    assert rows["SOX_INDEX_1993_12_01_09_30_ET"]["primary_working_candidate"] == "TRUE"
    assert rows["SOXX_ETF_2001_07_10_12_00_ET"]["primary_working_candidate"] == "TRUE"
    assert rows["SOXX_ETF_2001_07_10_09_30_ET"]["primary_working_candidate"] == "FALSE"
    assert rows["SOXX_ETF_2001_07_10_16_00_ET"]["primary_working_candidate"] == "FALSE"

    for symbol in {"SOX", "SOXX"}:
        assert sum(row["primary_working_candidate"] == "TRUE" for row in rows.values() if row["entity_symbol"] == symbol) == 1

    assert rows["SOX_INDEX_1993_12_01_09_30_ET"]["candidate_priority"] == "1"
    assert rows["SOXX_ETF_2001_07_10_12_00_ET"]["candidate_priority"] == "1"
    assert rows["SOXX_ETF_2001_07_10_09_30_ET"]["candidate_priority"] == "2"
    assert rows["SOXX_ETF_2001_07_10_16_00_ET"]["candidate_priority"] == "3"


def test_receiver_points_json_contract() -> None:
    for row in build_natal_chart_registry():
        payload = json.loads(row["receiver_points_enabled_json"])
        assert set(payload) == {"angles", "date_stable_planets", "houses", "moon"}
        assert payload["date_stable_planets"]["enabled"] is True
        assert payload["date_stable_planets"]["status"] == "ENABLED"
        assert payload["date_stable_planets"]["points"] == [
            "Sun",
            "Mercury",
            "Venus",
            "Mars",
            "Jupiter",
            "Saturn",
            "Uranus",
            "Neptune",
            "Pluto",
            "Rahu",
            "Ketu",
        ]
        assert payload["moon"] == {"enabled": True, "points": ["Moon"], "status": "CANDIDATE_ONLY"}
        assert payload["angles"] == {"enabled": True, "points": ["ASC", "MC"], "status": "CANDIDATE_ONLY"}
        assert payload["houses"] == {"enabled": False, "points": [], "status": "PROHIBITED"}
        assert json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row["receiver_points_enabled_json"]


def test_prohibited_methods_json_contract() -> None:
    required_time_methods = {
        "houses",
        "house_lordship",
        "dashas",
        "full_shadbala",
        "vargas",
        "yogakaraka_status",
        "ascendant_based_yogas",
    }
    required_market_outputs = {"forecast", "bullish_bearish", "buy_sell", "price_target", "return_prediction"}
    for row in build_natal_chart_registry():
        payload = json.loads(row["prohibited_methods_json"])
        assert set(payload) == {"market_output_prohibited", "prohibited_until_verified_time"}
        assert required_time_methods.issubset(set(payload["prohibited_until_verified_time"]))
        assert required_market_outputs.issubset(set(payload["market_output_prohibited"]))
        assert json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row["prohibited_methods_json"]


def test_source_notes_are_present() -> None:
    for row in build_natal_chart_registry():
        assert row["source_name"]
        assert row["source_note"]
        assert row["validation_note"]


def test_registry_column_boundaries() -> None:
    offenders = [
        column
        for column in NATAL_CHART_REGISTRY_COLUMNS
        for fragment in FORBIDDEN_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower() and column != "time_confidence"
    ]
    assert offenders == []
    assert "time_confidence" in NATAL_CHART_REGISTRY_COLUMNS
    natal_calc_offenders = [
        column
        for column in NATAL_CHART_REGISTRY_COLUMNS
        for fragment in NATAL_CALCULATION_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    assert natal_calc_offenders == []


def test_registry_export_and_validation(tmp_path: Path) -> None:
    output = tmp_path / "all_planet_scan_v2_natal_chart_registry.csv"
    result = build_natal_chart_registry_export(output)
    fields, rows = _read_rows(output)
    assert result["natal_chart_registry_csv_path"] == output
    assert result["natal_chart_registry_row_count"] == 4
    assert fields == NATAL_CHART_REGISTRY_COLUMNS
    assert len(rows) == 4
    validate_natal_chart_registry_rows(rows)


def test_registry_is_run_independent(tmp_path: Path) -> None:
    liberation = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "liberation")
    )
    july = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(JULY_2026_START, JULY_2026_END, storage_root=tmp_path / "july")
    )
    assert canonical_natal_chart_registry_hash(liberation["natal_chart_registry_csv_path"]) == canonical_natal_chart_registry_hash(
        july["natal_chart_registry_csv_path"]
    )


def test_package_integration_and_existing_artifact_separation(tmp_path: Path) -> None:
    package = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "package")
    )
    registry_path = Path(str(package["natal_chart_registry_csv_path"]))
    assert registry_path.exists()
    assert registry_path.name == "all_planet_scan_v2_natal_chart_registry.csv"
    assert package["natal_chart_registry_row_count"] == 4
    assert len(_read_rows(Path(str(package["enriched_csv_path"])))[1]) == 220
    assert len(_read_rows(Path(str(package["daily_fingerprint_csv_path"])))[1]) == 60
    assert len(_read_rows(Path(str(package["daily_force_split_csv_path"])))[1]) == 60
    assert len(_read_rows(Path(str(package["daily_slow_geometry_csv_path"])))[1]) == 60
    assert len(_read_rows(Path(str(package["daily_storm_gate_csv_path"])))[1]) == 60
    assert len(_read_rows(Path(str(package["daily_layer_matrix_csv_path"])))[1]) == 60
    assert len(_read_rows(Path(str(package["daily_sequence_anchor_csv_path"])))[1]) == 60
    for key in [
        "enriched_csv_path",
        "daily_fingerprint_csv_path",
        "daily_force_split_csv_path",
        "daily_slow_geometry_csv_path",
        "daily_storm_gate_csv_path",
        "daily_layer_matrix_csv_path",
        "daily_sequence_anchor_csv_path",
    ]:
        fields, _rows = _read_rows(Path(str(package[key])))
        assert "natal_chart_registry_schema" not in fields


def test_app_still_exposes_one_analysis_package_download() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source
    assert "natal_chart_registry" not in render_source
    for token in [
        "daily_fingerprint",
        "daily_force_split",
        "daily_slow_geometry",
        "daily_storm_gate",
        "daily_layer_matrix",
        "daily_sequence_anchor",
    ]:
        assert token not in render_source
    assert "_validated_all_planet_v2_download_payload(result)" in render_source


def test_registry_determinism(tmp_path: Path) -> None:
    first_rows = build_natal_chart_registry()
    second_rows = build_natal_chart_registry()
    assert first_rows == second_rows
    first_path = tmp_path / "first.csv"
    second_path = tmp_path / "second.csv"
    build_natal_chart_registry_export(first_path)
    build_natal_chart_registry_export(second_path)
    assert canonical_natal_chart_registry_hash(first_path) == canonical_natal_chart_registry_hash(second_path)

    first_package = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "first_package")
    )
    second_package = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "second_package")
    )
    assert canonical_enriched_hash(first_package["enriched_csv_path"]) == canonical_enriched_hash(second_package["enriched_csv_path"])
    assert canonical_daily_fingerprint_hash(first_package["daily_fingerprint_csv_path"]) == canonical_daily_fingerprint_hash(
        second_package["daily_fingerprint_csv_path"]
    )
    assert canonical_daily_force_split_hash(first_package["daily_force_split_csv_path"]) == canonical_daily_force_split_hash(
        second_package["daily_force_split_csv_path"]
    )
    assert canonical_daily_slow_geometry_hash(first_package["daily_slow_geometry_csv_path"]) == canonical_daily_slow_geometry_hash(
        second_package["daily_slow_geometry_csv_path"]
    )
    assert canonical_daily_layer_matrix_hash(first_package["daily_layer_matrix_csv_path"]) == canonical_daily_layer_matrix_hash(
        second_package["daily_layer_matrix_csv_path"]
    )
    assert canonical_daily_sequence_anchor_hash(first_package["daily_sequence_anchor_csv_path"]) == canonical_daily_sequence_anchor_hash(
        second_package["daily_sequence_anchor_csv_path"]
    )
    assert canonical_natal_chart_registry_hash(first_package["natal_chart_registry_csv_path"]) == canonical_natal_chart_registry_hash(
        second_package["natal_chart_registry_csv_path"]
    )

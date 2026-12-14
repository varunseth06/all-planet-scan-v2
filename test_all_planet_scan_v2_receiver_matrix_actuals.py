from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package
from all_planet_scan_v2_market_actuals import canonical_market_actuals_hash
from all_planet_scan_v2_receiver_matrix_actuals import (
    AllPlanetScanV2ReceiverMatrixActualsValidationError,
    RECEIVER_MATRIX_ACTUALS_COLUMNS,
    RECEIVER_MATRIX_ACTUALS_MARKET_COPY_FIELDS,
    RECEIVER_MATRIX_ACTUALS_MATRIX_COPY_FIELDS,
    RECEIVER_MATRIX_ACTUALS_SCHEMA,
    RECEIVER_MATRIX_ACTUALS_VERSION,
    build_receiver_matrix_actuals_audit,
    canonical_receiver_matrix_actuals_hash,
    validate_receiver_matrix_actuals_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
MARCH_JULY_2026_START = date(2026, 3, 20)
MARCH_JULY_2026_END = date(2026, 7, 15)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 26)
SOXX_12 = "SOXX_ETF_2001_07_10_12_00_ET"
CHART_IDS = [
    "SOX_INDEX_1993_12_01_09_30_ET",
    "SOXX_ETF_2001_07_10_12_00_ET",
    "SOXX_ETF_2001_07_10_09_30_ET",
    "SOXX_ETF_2001_07_10_16_00_ET",
]


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _rows(package: dict[str, object], key: str) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package[key])))
    return rows


def _fields(package: dict[str, object], key: str) -> list[str]:
    fields, _ = _read_rows(Path(str(package[key])))
    return fields


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _float(row: dict[str, str], column: str) -> float:
    return float(row[column])


def _by_date(rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    return {row["date_utc"]: row for row in rows}


def _by_key(rows: list[dict[str, str]]) -> dict[tuple[str, str], dict[str, str]]:
    return {(row["date_utc"], row["chart_id"]): row for row in rows}


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            LIBERATION_START,
            LIBERATION_END,
            storage_root=tmp_path_factory.mktemp("receiver_matrix_actuals_liberation"),
        )
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(COVID_START, COVID_END, storage_root=tmp_path_factory.mktemp("receiver_matrix_actuals_covid"))
    )


@pytest.fixture(scope="module")
def march_july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            MARCH_JULY_2026_START,
            MARCH_JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("receiver_matrix_actuals_march_july_2026"),
        )
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(JULY_2026_START, JULY_2026_END, storage_root=tmp_path_factory.mktemp("receiver_matrix_actuals_july_2026"))
    )


def _minimal_receiver_matrix(day: str = "2099-01-01", chart_id: str = SOXX_12) -> dict[str, str]:
    row = {
        "receiver_matrix_schema": "APS_DAILY_RECEIVER_MATRIX_V0_1",
        "receiver_matrix_version": "0.1.0",
        "date_utc": day,
        "chart_id": chart_id,
        "entity_name": "iShares Semiconductor ETF",
        "chart_type": "ETF",
        "candidate_time_label": "12:00:00",
        "candidate_priority": "1",
        "primary_working_candidate": "TRUE",
        "chart_time_quality": "DATE_CONFIRMED_TIME_CANDIDATE",
    }
    for field in RECEIVER_MATRIX_ACTUALS_MATRIX_COPY_FIELDS:
        row[field] = "false" if field.endswith("_present") or field.endswith("_active") or field.endswith("_separating") else "0"
    row.update(
        {
            "receiver_matrix_class": "NO_GLOBAL_NO_RECEIVER",
            "matrix_evidence_class": "QUIET",
            "sequence_stage": "NONE",
            "primary_anchor_type": "NONE",
            "primary_sequence_id": "",
            "outer_triangle_tightness_band": "NONE",
            "top_receiver_transit_body": "",
            "top_receiver_point": "",
            "top_receiver_aspect": "",
            "top_receiver_orb": "",
            "top_receiver_category": "",
        }
    )
    return row


def _minimal_market(day: str = "2099-01-01") -> dict[str, str]:
    row = {
        "market_actuals_schema": "APS_MARKET_ACTUALS_AUDIT_V0_1",
        "market_actuals_version": "0.1.0",
        "date_utc": day,
        "symbol": "SOXX",
        "is_trading_day": "false",
        "actuals_available": "false",
        "open": "",
        "high": "",
        "low": "",
        "close": "",
        "volume": "",
        "vendor_change_pct": "",
        "computed_close_to_close_return_pct": "",
        "gap_pct": "",
        "intraday_range_pct": "",
        "next_1d_return_pct": "",
        "next_2d_return_pct": "",
        "next_5d_return_pct": "",
        "max_upside_next_5d_pct": "",
        "max_drawdown_next_5d_pct": "",
        "realized_volatility_next_5d_pct": "",
        "data_quality_flags_json": "[\"NON_TRADING_DATE\"]",
    }
    return row


def test_receiver_matrix_actuals_module_versions() -> None:
    assert RECEIVER_MATRIX_ACTUALS_SCHEMA == "APS_RECEIVER_MATRIX_ACTUALS_AUDIT_V0_1"
    assert RECEIVER_MATRIX_ACTUALS_VERSION == "0.1.0"


def test_required_column_failure() -> None:
    receiver = _minimal_receiver_matrix()
    market = _minimal_market()
    del receiver["receiver_matrix_class"]
    with pytest.raises(ValueError, match="receiver matrix.*receiver_matrix_class"):
        build_receiver_matrix_actuals_audit([receiver], [market])


def test_date_mismatch_failure() -> None:
    with pytest.raises(ValueError, match="missing.*2099-01-02"):
        build_receiver_matrix_actuals_audit([_minimal_receiver_matrix("2099-01-02")], [_minimal_market("2099-01-01")])


def test_weekend_trading_row_hard_fails() -> None:
    receiver = _minimal_receiver_matrix("2016-02-27")
    market = _minimal_market("2016-02-27")
    market.update(
        {
            "is_trading_day": "true",
            "actuals_available": "true",
            "open": "84.74",
            "high": "84.75",
            "low": "84.74",
            "close": "84.75",
            "computed_close_to_close_return_pct": "0.01",
            "gap_pct": "0.01",
            "data_quality_flags_json": "[]",
        }
    )
    with pytest.raises(AllPlanetScanV2ReceiverMatrixActualsValidationError, match="weekend date 2016-02-27"):
        build_receiver_matrix_actuals_audit([receiver], [market])


def test_extreme_computed_move_hard_fails() -> None:
    receiver = _minimal_receiver_matrix("2025-04-08")
    market = _minimal_market("2025-04-08")
    market.update(
        {
            "is_trading_day": "true",
            "actuals_available": "true",
            "open": "130",
            "high": "131",
            "low": "129",
            "close": "130",
            "computed_close_to_close_return_pct": "26.0",
            "gap_pct": "0.0",
            "data_quality_flags_json": "[]",
        }
    )
    with pytest.raises(AllPlanetScanV2ReceiverMatrixActualsValidationError, match="computed_close_to_close_return_pct=26"):
        build_receiver_matrix_actuals_audit([receiver], [market])


def test_large_observed_move_logs_review_warning() -> None:
    receiver = _minimal_receiver_matrix("2025-04-09")
    market = _minimal_market("2025-04-09")
    market.update(
        {
            "is_trading_day": "true",
            "actuals_available": "true",
            "open": "173",
            "high": "186",
            "low": "170",
            "close": "185.5",
            "computed_close_to_close_return_pct": "18.5716130699",
            "gap_pct": "0.1",
            "data_quality_flags_json": "[]",
        }
    )
    with pytest.warns(RuntimeWarning, match="large observed move rows over 15.0%"):
        rows = build_receiver_matrix_actuals_audit([receiver], [market])
    assert rows[0]["computed_close_to_close_return_pct"] == "18.5716130699"


@pytest.mark.parametrize(
    ("fixture_name", "expected_days"),
    [
        ("liberation_package", 60),
        ("covid_package", 274),
        ("march_july_2026_package", 118),
        ("july_2026_package", 32),
    ],
)
def test_receiver_matrix_actuals_row_coverage(request: pytest.FixtureRequest, fixture_name: str, expected_days: int) -> None:
    package = request.getfixturevalue(fixture_name)
    matrix_rows = _rows(package, "daily_receiver_matrix_csv_path")
    actual_rows = _rows(package, "market_actuals_csv_path")
    joined_rows = _rows(package, "receiver_matrix_actuals_csv_path")
    assert len(actual_rows) == expected_days
    assert len(matrix_rows) == expected_days * 4
    assert len(joined_rows) == expected_days * 4
    assert {(row["date_utc"], row["chart_id"]) for row in joined_rows} == {(row["date_utc"], row["chart_id"]) for row in matrix_rows}
    for day in sorted({row["date_utc"] for row in joined_rows}):
        assert [row["chart_id"] for row in joined_rows if row["date_utc"] == day] == CHART_IDS


def test_receiver_matrix_actuals_copied_fields(liberation_package: dict[str, object]) -> None:
    fields, joined_rows = _read_rows(Path(str(liberation_package["receiver_matrix_actuals_csv_path"])))
    assert fields == RECEIVER_MATRIX_ACTUALS_COLUMNS
    matrix = _by_key(_rows(liberation_package, "daily_receiver_matrix_csv_path"))
    market = _by_date(_rows(liberation_package, "market_actuals_csv_path"))
    for row in joined_rows:
        key = (row["date_utc"], row["chart_id"])
        for field in RECEIVER_MATRIX_ACTUALS_MATRIX_COPY_FIELDS:
            assert row[field] == matrix[key][field]
        for field in RECEIVER_MATRIX_ACTUALS_MARKET_COPY_FIELDS:
            assert row[field] == market[row["date_utc"]][field]


def test_receiver_matrix_actuals_spot_checks(liberation_package: dict[str, object]) -> None:
    rows = _by_key(_rows(liberation_package, "receiver_matrix_actuals_csv_path"))
    april_4 = rows[("2025-04-04", SOXX_12)]
    source_april_4 = _by_key(_rows(liberation_package, "daily_receiver_matrix_csv_path"))[("2025-04-04", SOXX_12)]
    assert april_4["receiver_matrix_class"] == source_april_4["receiver_matrix_class"]
    assert april_4["receiver_active"] == source_april_4["receiver_active"]
    assert _truth(april_4["actuals_available"]) is True
    assert april_4["computed_close_to_close_return_pct"] != ""

    april_9 = rows[("2025-04-09", SOXX_12)]
    assert april_9["sequence_stage"] == "RESIDUAL"
    assert abs(_float(april_9, "computed_close_to_close_return_pct") - 18.57) <= 0.30


def test_receiver_matrix_actuals_summary_json(liberation_package: dict[str, object]) -> None:
    for row in _rows(liberation_package, "receiver_matrix_actuals_csv_path"):
        payload = json.loads(row["matrix_actuals_summary_json"])
        assert set(payload) == {"actuals", "matrix"}
        assert payload["matrix"]["receiver_matrix_class"] == row["receiver_matrix_class"]
        assert payload["matrix"]["sequence_stage"] == row["sequence_stage"]
        assert payload["matrix"]["receiver_active"] == _truth(row["receiver_active"])
        assert payload["actuals"]["symbol"] == row["symbol"]
        assert payload["actuals"]["actuals_available"] == _truth(row["actuals_available"])
        assert payload["actuals"]["data_quality_flags"] == json.loads(row["data_quality_flags_json"])
        assert json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row["matrix_actuals_summary_json"]


def test_no_market_actuals_leakage_to_astro_sidecars(liberation_package: dict[str, object]) -> None:
    astro_keys = [
        "enriched_csv_path",
        "daily_fingerprint_csv_path",
        "daily_force_split_csv_path",
        "daily_slow_geometry_csv_path",
        "daily_storm_gate_csv_path",
        "daily_layer_matrix_csv_path",
        "daily_sequence_anchor_csv_path",
        "daily_receiver_hits_csv_path",
        "daily_receiver_matrix_csv_path",
    ]
    leaked_columns = {
        "market_actuals_schema",
        "receiver_matrix_actuals_schema",
        "actuals_available",
        "vendor_change_pct",
        "computed_close_to_close_return_pct",
        "next_5d_return_pct",
    }
    for key in astro_keys:
        assert set(_fields(liberation_package, key)).isdisjoint(leaked_columns)


def test_receiver_matrix_actuals_app_boundary(liberation_package: dict[str, object]) -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source
    assert "market_actuals" not in render_source
    assert "receiver_matrix_actuals_csv_path" in source
    assert "_validated_all_planet_v2_download_payload(result)" in render_source


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package", "march_july_2026_package", "july_2026_package"])
def test_receiver_matrix_actuals_whole_file_validation(request: pytest.FixtureRequest, fixture_name: str) -> None:
    package = request.getfixturevalue(fixture_name)
    result = validate_receiver_matrix_actuals_export(
        package["daily_receiver_matrix_csv_path"],
        package["market_actuals_csv_path"],
        package["receiver_matrix_actuals_csv_path"],
    )
    rows = _rows(package, "receiver_matrix_actuals_csv_path")
    assert result["receiver_matrix_actuals_row_count"] == len(rows)
    assert len({(row["date_utc"], row["chart_id"]) for row in rows}) == len(rows)
    for row in rows:
        json.loads(row["matrix_actuals_summary_json"])


def test_receiver_matrix_actuals_determinism(tmp_path: Path) -> None:
    first = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "first")
    )
    second = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "second")
    )
    assert canonical_market_actuals_hash(first["market_actuals_csv_path"]) == canonical_market_actuals_hash(second["market_actuals_csv_path"])
    assert canonical_receiver_matrix_actuals_hash(first["receiver_matrix_actuals_csv_path"]) == canonical_receiver_matrix_actuals_hash(
        second["receiver_matrix_actuals_csv_path"]
    )

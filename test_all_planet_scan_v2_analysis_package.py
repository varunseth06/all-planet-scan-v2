from __future__ import annotations

import csv
import io
import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package
from all_planet_scan_v2_analysis_package import (
    ANALYSIS_PACKAGE_MANIFEST_SCHEMA,
    ANALYSIS_PACKAGE_MANIFEST_VERSION,
    canonical_analysis_package_manifest_hash,
    validate_analysis_package_zip,
)
from all_planet_scan_v2_market_actuals import DEFAULT_SOXX_HISTORICAL_CSV_PATH


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
MARCH_JULY_2026_START = date(2026, 3, 20)
MARCH_JULY_2026_END = date(2026, 7, 15)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 26)
SOXX_12 = "SOXX_ETF_2001_07_10_12_00_ET"


EXPECTED_LIBERATION_FILES = {
    "all_planet_scan_v2_enriched_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_daily_fingerprint_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_daily_force_split_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_daily_slow_geometry_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_daily_storm_gate_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_daily_layer_matrix_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_daily_sequence_anchor_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_daily_receiver_hits_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_daily_receiver_matrix_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_market_actuals_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_receiver_matrix_actuals_2025-02-15_2025-04-15.csv",
    "all_planet_scan_v2_natal_chart_registry.csv",
    "analysis_package_manifest.json",
}


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _zip_rows(zip_path: Path, filename: str) -> list[dict[str, str]]:
    with ZipFile(zip_path, "r") as zip_file:
        text = zip_file.read(filename).decode("utf-8")
    return [dict(row) for row in csv.DictReader(io.StringIO(text))]


def _zip_manifest(zip_path: Path) -> dict[str, object]:
    with ZipFile(zip_path, "r") as zip_file:
        return json.loads(zip_file.read("analysis_package_manifest.json").decode("utf-8"))


def _zip_names(zip_path: Path) -> list[str]:
    with ZipFile(zip_path, "r") as zip_file:
        return zip_file.namelist()


def _by_date(rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    return {row["date_utc"]: row for row in rows}


def _by_key(rows: list[dict[str, str]]) -> dict[tuple[str, str], dict[str, str]]:
    return {(row["date_utc"], row["chart_id"]): row for row in rows}


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _fieldnames(path: Path) -> list[str]:
    fields, _ = _read_rows(path)
    return fields


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            LIBERATION_START,
            LIBERATION_END,
            storage_root=tmp_path_factory.mktemp("analysis_package_liberation"),
        )
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            JULY_2026_START,
            JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("analysis_package_july_2026"),
        )
    )


def test_analysis_package_module_versions() -> None:
    assert ANALYSIS_PACKAGE_MANIFEST_SCHEMA == "APS_ANALYSIS_PACKAGE_MANIFEST_V0_1"
    assert ANALYSIS_PACKAGE_MANIFEST_VERSION == "0.1.0"


def test_liberation_zip_contents_are_flat(liberation_package: dict[str, object]) -> None:
    zip_path = Path(str(liberation_package["analysis_package_zip_path"]))
    assert zip_path.exists()
    names = set(_zip_names(zip_path))
    assert EXPECTED_LIBERATION_FILES.issubset(names)
    assert all(Path(name).name == name for name in names)
    assert not any(name.startswith("/") for name in names)
    assert not any(name.endswith(".py") or "__pycache__" in name for name in names)


def test_liberation_manifest_integrity(liberation_package: dict[str, object]) -> None:
    zip_path = Path(str(liberation_package["analysis_package_zip_path"]))
    result = validate_analysis_package_zip(zip_path)
    manifest = result["manifest"]
    assert manifest["package_manifest_schema"] == ANALYSIS_PACKAGE_MANIFEST_SCHEMA
    assert manifest["package_manifest_version"] == ANALYSIS_PACKAGE_MANIFEST_VERSION
    assert manifest["scan_start_utc"] == "2025-02-15T00:00:00Z"
    assert manifest["scan_end_utc"] == "2025-04-15T23:59:59Z"
    assert manifest["scanner_version"] == "2.0.7"
    assert manifest["schema_version"] == "APS_RAW_V2_3"
    assert manifest["export_schema_version"] == "APS_ENRICHED_V0_2"
    assert manifest["app_download"]["download_button_count"] == 1
    assert manifest["app_download"]["download_filename"] == "all_planet_scan_v2_analysis_package_2025-02-15_2025-04-15.zip"
    assert manifest["app_download"]["download_mime"] == "application/zip"
    assert manifest["market_actuals"]["source_market_file_sha256"] == sha256(DEFAULT_SOXX_HISTORICAL_CSV_PATH.read_bytes()).hexdigest()
    assert manifest["market_actuals"]["source_market_max_date"] >= "2026-06-02"
    assert manifest["market_actuals"]["actuals_unavailable_date_count"] == 0
    assert manifest["missing_optional_files"] == []

    with ZipFile(zip_path, "r") as zip_file:
        for item in manifest["included_files"]:
            data = zip_file.read(item["filename"])
            assert sha256(data).hexdigest() == item["sha256"]
            if item["filename"].endswith(".csv"):
                rows = list(csv.DictReader(io.StringIO(data.decode("utf-8"))))
                assert len(rows) == item["row_count"]


def test_receiver_matrix_actuals_included_with_known_actuals(liberation_package: dict[str, object]) -> None:
    zip_path = Path(str(liberation_package["analysis_package_zip_path"]))
    rows = _zip_rows(zip_path, "all_planet_scan_v2_receiver_matrix_actuals_2025-02-15_2025-04-15.csv")
    assert len(rows) == 240
    assert {row["receiver_matrix_actuals_schema"] for row in rows} == {"APS_RECEIVER_MATRIX_ACTUALS_AUDIT_V0_1"}
    by_key = _by_key(rows)
    assert abs(float(by_key[("2025-04-03", SOXX_12)]["computed_close_to_close_return_pct"]) - (-10.090774752)) <= 1e-9
    assert abs(float(by_key[("2025-04-09", SOXX_12)]["computed_close_to_close_return_pct"]) - 18.5716130699) <= 1e-9


def test_future_date_actuals_are_blank_and_flagged(july_2026_package: dict[str, object]) -> None:
    zip_path = Path(str(july_2026_package["analysis_package_zip_path"]))
    manifest = _zip_manifest(zip_path)
    rows = _zip_rows(zip_path, "all_planet_scan_v2_market_actuals_2026-06-25_2026-07-26.csv")
    assert len(rows) == 32
    if manifest["market_actuals"]["source_market_max_date"] < "2026-06-25":
        assert manifest["market_actuals"]["scan_dates_after_source_max_date"] == 32
        assert manifest["market_actuals"]["actuals_unavailable_date_count"] == 32
        assert any("coverage gap" in warning.lower() for warning in manifest["warnings"])
        for row in rows:
            assert _truth(row["actuals_available"]) is False
            assert row["open"] == row["high"] == row["low"] == row["close"] == ""
            assert row["computed_close_to_close_return_pct"] == row["next_5d_return_pct"] == ""
            assert "ACTUALS_AFTER_SOURCE_MAX_DATE" in json.loads(row["data_quality_flags_json"])
    else:
        assert any(_truth(row["actuals_available"]) for row in rows)


def test_existing_sidecar_rows_and_columns_unchanged(liberation_package: dict[str, object]) -> None:
    expected_counts = {
        "enriched_csv_path": 220,
        "daily_fingerprint_csv_path": 60,
        "daily_force_split_csv_path": 60,
        "daily_slow_geometry_csv_path": 60,
        "daily_storm_gate_csv_path": 60,
        "daily_layer_matrix_csv_path": 60,
        "daily_sequence_anchor_csv_path": 60,
        "daily_receiver_hits_csv_path": 240,
        "daily_receiver_matrix_csv_path": 240,
        "market_actuals_csv_path": 60,
        "receiver_matrix_actuals_csv_path": 240,
    }
    for key, expected in expected_counts.items():
        fields, rows = _read_rows(Path(str(liberation_package[key])))
        assert len(rows) == expected
        assert fields


def test_app_one_button_downloads_rule_analysis_csv() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "download_path.name" in render_source
    assert "application/zip" not in render_source


def test_no_market_actuals_leakage_to_astro_only_csvs(liberation_package: dict[str, object]) -> None:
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
    leaked = {
        "market_actuals_schema",
        "receiver_matrix_actuals_schema",
        "actuals_available",
        "vendor_change_pct",
        "computed_close_to_close_return_pct",
        "next_5d_return_pct",
    }
    for key in astro_keys:
        assert set(_fieldnames(Path(str(liberation_package[key])))).isdisjoint(leaked)


def test_analysis_package_determinism(tmp_path: Path) -> None:
    first = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "first")
    )
    second = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "second")
    )
    assert canonical_analysis_package_manifest_hash(first["analysis_package_manifest_path"]) == canonical_analysis_package_manifest_hash(
        second["analysis_package_manifest_path"]
    )
    first_manifest = json.loads(Path(first["analysis_package_manifest_path"]).read_text(encoding="utf-8"))
    second_manifest = json.loads(Path(second["analysis_package_manifest_path"]).read_text(encoding="utf-8"))
    assert [
        {key: value for key, value in item.items() if key != "sha256"}
        for item in first_manifest["included_files"]
    ] == [
        {key: value for key, value in item.items() if key != "sha256"}
        for item in second_manifest["included_files"]
    ]


def test_missing_market_file_still_packages_astro_sidecars(tmp_path: Path) -> None:
    package = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            LIBERATION_START,
            LIBERATION_END,
            storage_root=tmp_path / "missing_market",
            market_actuals_csv_path=tmp_path / "does_not_exist.csv",
        )
    )
    zip_path = Path(str(package["analysis_package_zip_path"]))
    assert zip_path.exists()
    manifest = _zip_manifest(zip_path)
    names = set(_zip_names(zip_path))
    assert "all_planet_scan_v2_market_actuals_2025-02-15_2025-04-15.csv" not in names
    assert "all_planet_scan_v2_receiver_matrix_actuals_2025-02-15_2025-04-15.csv" not in names
    assert "market_actuals_csv_path" in manifest["missing_optional_files"]
    assert "receiver_matrix_actuals_csv_path" in manifest["missing_optional_files"]
    assert any("not found" in warning.lower() for warning in manifest["warnings"])
    assert "all_planet_scan_v2_daily_receiver_matrix_2025-02-15_2025-04-15.csv" in names


@pytest.mark.parametrize(
    ("start", "end", "expected_days", "expected_receiver_rows"),
    [
        (LIBERATION_START, LIBERATION_END, 60, 240),
        (COVID_START, COVID_END, 274, 1096),
        (MARCH_JULY_2026_START, MARCH_JULY_2026_END, 118, 472),
        (JULY_2026_START, JULY_2026_END, 32, 128),
    ],
)
def test_whole_package_audits(tmp_path: Path, start: date, end: date, expected_days: int, expected_receiver_rows: int) -> None:
    package = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(start, end, storage_root=tmp_path / f"package_{start}_{end}")
    )
    zip_path = Path(str(package["analysis_package_zip_path"]))
    result = validate_analysis_package_zip(zip_path)
    manifest = result["manifest"]
    names = result["zip_entries"]
    assert zip_path.exists()
    assert all(Path(name).name == name for name in names)
    assert manifest["package_manifest_schema"] == ANALYSIS_PACKAGE_MANIFEST_SCHEMA
    assert len(_zip_rows(zip_path, f"all_planet_scan_v2_market_actuals_{start.isoformat()}_{end.isoformat()}.csv")) == expected_days
    assert len(_zip_rows(zip_path, f"all_planet_scan_v2_receiver_matrix_actuals_{start.isoformat()}_{end.isoformat()}.csv")) == expected_receiver_rows

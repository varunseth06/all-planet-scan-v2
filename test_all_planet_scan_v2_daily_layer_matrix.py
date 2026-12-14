from __future__ import annotations

import csv
import json
from collections import Counter
from datetime import date
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package, canonical_enriched_hash
from all_planet_scan_v2_daily_fingerprint import canonical_daily_fingerprint_hash
from all_planet_scan_v2_daily_force_split import canonical_daily_force_split_hash
from all_planet_scan_v2_daily_slow_geometry import canonical_daily_slow_geometry_hash
from all_planet_scan_v2_daily_storm_gate import canonical_daily_storm_gate_hash
from all_planet_scan_v2_daily_layer_matrix import (
    DAILY_LAYER_MATRIX_SCHEMA,
    DAILY_LAYER_MATRIX_VERSION,
    FINGERPRINT_COPY_FIELDS,
    FORCE_SPLIT_COPY_FIELDS,
    FORBIDDEN_LAYER_MATRIX_COLUMN_FRAGMENTS,
    LAYER_MATRIX_COLUMNS,
    SLOW_GEOMETRY_COPY_FIELDS,
    STORM_GATE_COPY_FIELDS,
    build_daily_layer_matrix,
    canonical_daily_layer_matrix_hash,
    validate_daily_layer_matrix_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
YEAR_2024_START = date(2024, 1, 1)
YEAR_2024_END = date(2024, 12, 31)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 26)


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path_factory.mktemp("layer_matrix_liberation"))
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(COVID_START, COVID_END, storage_root=tmp_path_factory.mktemp("layer_matrix_covid"))
    )


@pytest.fixture(scope="module")
def year_2024_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(YEAR_2024_START, YEAR_2024_END, storage_root=tmp_path_factory.mktemp("layer_matrix_2024"))
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(JULY_2026_START, JULY_2026_END, storage_root=tmp_path_factory.mktemp("layer_matrix_july_2026"))
    )


def _rows(package: dict[str, object], key: str) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package[key])))
    return rows


def _fields(package: dict[str, object], key: str) -> list[str]:
    fields, _ = _read_rows(Path(str(package[key])))
    return fields


def _by_date(rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    return {row["date_utc"]: row for row in rows}


def _minimal_sources() -> tuple[list[dict[str, str]], list[dict[str, str]], list[dict[str, str]], list[dict[str, str]]]:
    fingerprint = {
        "daily_fingerprint_schema": "APS_DAILY_FINGERPRINT_V0_1",
        "daily_fingerprint_version": "0.1.0",
        "date_utc": "2099-01-01",
        "source_schema_version": "APS_RAW_V2_3",
        "source_scanner_version": "2.0.7",
        "source_export_schema_version": "APS_ENRICHED_V0_2",
        "scan_start_utc": "2099-01-01T00:00:00Z",
        "scan_end_utc": "2099-01-01T23:59:59Z",
    }
    for field in FINGERPRINT_COPY_FIELDS:
        fingerprint[field] = "0"

    force = {
        "force_split_schema": "APS_DAILY_FORCE_SPLIT_V0_1",
        "force_split_version": "0.1.0",
        "date_utc": "2099-01-01",
        "source_schema_version": "APS_RAW_V2_3",
        "source_scanner_version": "2.0.7",
        "source_export_schema_version": "APS_ENRICHED_V0_2",
        "scan_start_utc": "2099-01-01T00:00:00Z",
        "scan_end_utc": "2099-01-01T23:59:59Z",
    }
    for field in FORCE_SPLIT_COPY_FIELDS:
        force[field] = "false" if field.endswith("_present") or field.endswith("_loading") or field.endswith("_releasing") else "0"

    slow = {
        "slow_geometry_schema": "APS_DAILY_SLOW_GEOMETRY_V0_1",
        "slow_geometry_version": "0.1.0",
        "date_utc": "2099-01-01",
        "source_schema_version": "APS_RAW_V2_3",
        "source_scanner_version": "2.0.7",
        "source_export_schema_version": "APS_ENRICHED_V0_2",
        "scan_start_utc": "2099-01-01T00:00:00Z",
        "scan_end_utc": "2099-01-01T23:59:59Z",
    }
    for field in SLOW_GEOMETRY_COPY_FIELDS:
        if field.endswith("_phase") or field in {"tightest_slow_pair", "tightest_slow_pair_aspect", "tightest_slow_pair_phase"}:
            slow[field] = ""
        elif field == "outer_triangle_tightness_band":
            slow[field] = "NONE"
        elif field.startswith("outer_triangle_active") or field in {"outer_triangle_all_applying", "outer_triangle_any_exact"}:
            slow[field] = "false"
        else:
            slow[field] = "0"

    storm = {
        "storm_gate_schema": "APS_DAILY_STORM_GATE_V0_1",
        "storm_gate_version": "0.1.0",
        "date_utc": "2099-01-01",
        "source_schema_version": "APS_RAW_V2_3",
        "source_scanner_version": "2.0.7",
        "source_export_schema_version": "APS_ENRICHED_V0_2",
        "source_daily_fingerprint_schema": "APS_DAILY_FINGERPRINT_V0_1",
        "source_daily_fingerprint_version": "0.1.0",
        "scan_start_utc": "2099-01-01T00:00:00Z",
        "scan_end_utc": "2099-01-01T23:59:59Z",
    }
    for field in STORM_GATE_COPY_FIELDS:
        if field == "daily_state":
            storm[field] = "QUIET"
        elif field in {"applying_minus_separating", "activation_source_count", "compression_source_count"}:
            storm[field] = "0"
        else:
            storm[field] = "false"
    return [fingerprint], [force], [slow], [storm]


def _truth(value: str) -> bool:
    return value == "true"


def _expected_matrix(row: dict[str, str]) -> dict[str, str]:
    slow_container = (
        _truth(row["outer_triangle_active_3deg"])
        or int(row["slow_pair_count_within_2deg"]) > 0
        or int(row["slow_context_count"]) > 0
        or int(row["structural_anchor_event_count"]) > 0
    )
    rare = (
        _truth(row["outer_triangle_active_1_5deg"])
        or row["outer_triangle_tightness_band"] in {"EXTREME_1D", "PEAK_0_5D"}
        or int(row["slow_pair_count_within_0_5deg"]) >= 2
    )
    fast_trigger = (
        int(row["fast_to_slow_event_count"]) > 0
        or int(row["fast_to_slow_context_count"]) > 0
        or _truth(row["moon_trigger_present"])
        or _truth(row["fresh_mars_ignition_present"])
    )
    non_lunar = (
        int(row["non_lunar_fast_to_slow_event_count"]) > 0
        or int(row["non_lunar_fast_to_slow_context_count"]) > 0
        or _truth(row["fresh_mars_ignition_present"])
    )
    fresh = _truth(row["fresh_mars_ignition_present"])
    shock = _truth(row["mars_shock_separating"])
    if fresh and not shock:
        mars = "FRESH_IGNITION"
    elif shock and not fresh:
        mars = "SEPARATING_SHOCK"
    elif fresh and shock:
        mars = "MIXED_MARS_FIELD"
    else:
        mars = "NONE"
    if _truth(row["only_moon_trigger_present"]):
        moon = "ONLY_MOON_TRIGGER"
    elif _truth(row["moon_trigger_present"]):
        moon = "MOON_TRIGGER"
    else:
        moon = "NONE"
    if _truth(row["quiet_day"]) or int(row["event_count"]) == 0:
        klass = "QUIET"
    elif rare and fresh:
        klass = "FRESH_MARS_ON_SLOW_FIELD"
    elif rare and shock and not fresh:
        klass = "MARS_SHOCK_RELEASING"
    elif slow_container and _truth(row["moon_trigger_present"]) and not non_lunar:
        klass = "MOON_RELEASE_ON_SLOW_FIELD"
    elif slow_container and non_lunar:
        klass = "FAST_TRIGGER_ON_SLOW_FIELD"
    elif rare:
        klass = "RARE_SLOW_CONTAINER"
    elif slow_container:
        klass = "SLOW_BACKGROUND_ONLY"
    elif int(row["event_count"]) > 0 and not slow_container and fast_trigger:
        klass = "NOISY_FAST_ONLY"
    else:
        klass = "MIXED_LAYER_CONFLICT"
    return {
        "slow_container_present": str(slow_container).lower(),
        "rare_slow_container_present": str(rare).lower(),
        "fast_trigger_present": str(fast_trigger).lower(),
        "non_lunar_fast_trigger_present": str(non_lunar).lower(),
        "mars_layer_status": mars,
        "moon_layer_status": moon,
        "matrix_evidence_class": klass,
    }


def test_layer_matrix_module_versions() -> None:
    assert DAILY_LAYER_MATRIX_SCHEMA == "APS_DAILY_LAYER_MATRIX_V0_1"
    assert DAILY_LAYER_MATRIX_VERSION == "0.1.0"


def test_missing_required_source_column_fails() -> None:
    fingerprint, force, slow, storm = _minimal_sources()
    force[0].pop("fast_to_slow_event_count")
    with pytest.raises(ValueError, match="force split.*fast_to_slow_event_count"):
        build_daily_layer_matrix(fingerprint, force, slow, storm)


def test_date_set_mismatch_fails() -> None:
    fingerprint, force, slow, storm = _minimal_sources()
    slow[0] = {**slow[0], "date_utc": "2099-01-02"}
    with pytest.raises(ValueError, match="slow geometry.*2099-01-02"):
        build_daily_layer_matrix(fingerprint, force, slow, storm)


@pytest.mark.parametrize(
    ("fixture_name", "expected_enriched", "expected_days", "start", "end"),
    [
        ("liberation_package", 220, 60, "2025-02-15", "2025-04-15"),
        ("covid_package", 1022, 274, "2019-11-01", "2020-07-31"),
        ("year_2024_package", 1382, 366, "2024-01-01", "2024-12-31"),
        ("july_2026_package", 121, 32, "2026-06-25", "2026-07-26"),
    ],
)
def test_layer_matrix_row_coverage(
    request: pytest.FixtureRequest,
    fixture_name: str,
    expected_enriched: int,
    expected_days: int,
    start: str,
    end: str,
) -> None:
    package = request.getfixturevalue(fixture_name)
    rows = _rows(package, "daily_layer_matrix_csv_path")
    assert len(_rows(package, "enriched_csv_path")) == expected_enriched
    assert len(_rows(package, "daily_fingerprint_csv_path")) == expected_days
    assert len(_rows(package, "daily_force_split_csv_path")) == expected_days
    assert len(_rows(package, "daily_slow_geometry_csv_path")) == expected_days
    assert len(_rows(package, "daily_storm_gate_csv_path")) == expected_days
    assert len(rows) == expected_days
    assert rows[0]["date_utc"] == start
    assert rows[-1]["date_utc"] == end
    assert len({row["date_utc"] for row in rows}) == expected_days


def test_source_values_are_copied_without_transformation(liberation_package: dict[str, object]) -> None:
    matrix = _by_date(_rows(liberation_package, "daily_layer_matrix_csv_path"))
    fingerprint = _by_date(_rows(liberation_package, "daily_fingerprint_csv_path"))
    force = _by_date(_rows(liberation_package, "daily_force_split_csv_path"))
    slow = _by_date(_rows(liberation_package, "daily_slow_geometry_csv_path"))
    storm = _by_date(_rows(liberation_package, "daily_storm_gate_csv_path"))
    for day, row in matrix.items():
        for field in FINGERPRINT_COPY_FIELDS:
            assert row[field] == fingerprint[day][field]
        for field in FORCE_SPLIT_COPY_FIELDS:
            assert row[field] == force[day][field]
        for field in SLOW_GEOMETRY_COPY_FIELDS:
            assert row[field] == slow[day][field]
        for field in STORM_GATE_COPY_FIELDS:
            assert row[field] == storm[day][field]


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package", "year_2024_package", "july_2026_package"])
def test_matrix_booleans_and_classes_recompute(request: pytest.FixtureRequest, fixture_name: str) -> None:
    rows = _rows(request.getfixturevalue(fixture_name), "daily_layer_matrix_csv_path")
    for row in rows:
        expected = _expected_matrix(row)
        for field, value in expected.items():
            assert row[field] == value, (fixture_name, row["date_utc"], field)


def test_july_2026_matrix_diagnostics(july_2026_package: dict[str, object]) -> None:
    rows = _by_date(_rows(july_2026_package, "daily_layer_matrix_csv_path"))
    assert rows["2026-07-02"]["matrix_evidence_class"] in {"FRESH_MARS_ON_SLOW_FIELD", "FAST_TRIGGER_ON_SLOW_FIELD"}
    assert rows["2026-07-02"]["matrix_evidence_class"] != "SLOW_BACKGROUND_ONLY"
    assert rows["2026-07-04"]["mars_layer_status"] == "FRESH_IGNITION"
    assert rows["2026-07-04"]["matrix_evidence_class"] == "FRESH_MARS_ON_SLOW_FIELD"
    assert rows["2026-07-06"]["mars_layer_status"] == "SEPARATING_SHOCK"
    assert rows["2026-07-06"]["matrix_evidence_class"] == "MARS_SHOCK_RELEASING"
    assert rows["2026-07-10"]["matrix_evidence_class"] not in {"QUIET", "NOISY_FAST_ONLY"}


def test_quiet_dates_keep_quiet_precedence(
    liberation_package: dict[str, object],
    covid_package: dict[str, object],
    year_2024_package: dict[str, object],
) -> None:
    checks = [
        (liberation_package, ["2025-04-09", "2025-04-14"]),
        (covid_package, ["2020-01-26", "2020-03-07", "2020-03-25"]),
        (year_2024_package, ["2024-05-16", "2024-08-20"]),
    ]
    for package, days in checks:
        rows = _by_date(_rows(package, "daily_layer_matrix_csv_path"))
        for day in days:
            assert rows[day]["event_count"] == "0"
            assert rows[day]["quiet_day"] == "true"
            assert rows[day]["matrix_evidence_class"] == "QUIET"


def test_layer_summary_json_contract(liberation_package: dict[str, object], july_2026_package: dict[str, object]) -> None:
    for package in [liberation_package, july_2026_package]:
        for row in _rows(package, "daily_layer_matrix_csv_path"):
            payload = json.loads(row["layer_summary_json"])
            assert set(payload) == {"fast", "matrix", "slow"}
            assert payload["slow"]["slow_container_present"] == (row["slow_container_present"] == "true")
            assert payload["slow"]["rare_slow_container_present"] == (row["rare_slow_container_present"] == "true")
            assert payload["slow"]["outer_triangle_tightness_band"] == row["outer_triangle_tightness_band"]
            assert payload["slow"]["outer_triangle_all_applying"] == (row["outer_triangle_all_applying"] == "true")
            assert payload["fast"]["fast_trigger_present"] == (row["fast_trigger_present"] == "true")
            assert payload["fast"]["non_lunar_fast_trigger_present"] == (row["non_lunar_fast_trigger_present"] == "true")
            assert payload["fast"]["fresh_mars_ignition_present"] == (row["fresh_mars_ignition_present"] == "true")
            assert payload["fast"]["mars_shock_separating"] == (row["mars_shock_separating"] == "true")
            assert payload["fast"]["moon_trigger_present"] == (row["moon_trigger_present"] == "true")
            assert payload["fast"]["only_moon_trigger_present"] == (row["only_moon_trigger_present"] == "true")
            assert payload["matrix"]["mars_layer_status"] == row["mars_layer_status"]
            assert payload["matrix"]["moon_layer_status"] == row["moon_layer_status"]
            assert payload["matrix"]["matrix_evidence_class"] == row["matrix_evidence_class"]
            assert payload["matrix"]["daily_state"] == row["daily_state"]
            assert json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row["layer_summary_json"]


def test_layer_matrix_has_no_forbidden_columns(liberation_package: dict[str, object]) -> None:
    offenders = [
        column
        for column in _fields(liberation_package, "daily_layer_matrix_csv_path")
        for fragment in FORBIDDEN_LAYER_MATRIX_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    assert offenders == []


def test_existing_outputs_remain_separate(liberation_package: dict[str, object]) -> None:
    assert len(_rows(liberation_package, "enriched_csv_path")) == 220
    assert len(_rows(liberation_package, "daily_fingerprint_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_force_split_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_slow_geometry_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_storm_gate_csv_path")) == 60
    for key in [
        "enriched_csv_path",
        "daily_fingerprint_csv_path",
        "daily_force_split_csv_path",
        "daily_slow_geometry_csv_path",
        "daily_storm_gate_csv_path",
    ]:
        assert "layer_matrix_schema" not in _fields(liberation_package, key)


def test_app_still_exposes_one_analysis_package_download() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source
    for token in ["daily_fingerprint", "daily_force_split", "daily_slow_geometry", "daily_storm_gate", "daily_layer_matrix"]:
        assert token not in render_source
    assert "_validated_all_planet_v2_download_payload(result)" in render_source


def test_prior_raw_and_enrichment_regressions_remain_intact(
    liberation_package: dict[str, object],
    covid_package: dict[str, object],
    year_2024_package: dict[str, object],
) -> None:
    covid = {row["event_id"]: row for row in _rows(covid_package, "enriched_csv_path")}
    assert covid["APSV2_27F897B838D8B3E26F49"]["Ketu_tropical_longitude"] == "270.0"
    assert covid["APSV2_27F897B838D8B3E26F49"]["Ketu_tropical_sign"] == "Sagittarius"
    covid_rows = _rows(covid_package, "enriched_csv_path")
    assert next(row for row in covid_rows if row["event_label"] == "Mercury LAHIRI_SIDEREAL INGRESS Scorpio TO Libra")[
        "Mercury_vedic_nakshatra_pada"
    ] == "3"
    assert next(row for row in covid_rows if row["event_label"] == "Pluto LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius")[
        "Pluto_vedic_nakshatra_pada"
    ] == "1"
    assert next(row for row in covid_rows if row["event_label"] == "Jupiter LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius")[
        "Jupiter_vedic_nakshatra_pada"
    ] == "1"
    liberation = _rows(liberation_package, "enriched_csv_path")
    assert next(row for row in liberation if row["event_label"] == "Venus TROPICAL INGRESS Aries TO Pisces")[
        "Venus_tropical_longitude"
    ] == "0.0"
    assert next(row for row in liberation if row["event_label"] == "Mercury TROPICAL INGRESS Aries TO Pisces")[
        "Mercury_tropical_longitude"
    ] == "0.0"
    year_2024 = {row["event_id"]: row for row in _rows(year_2024_package, "enriched_csv_path")}
    for event_id, aspect in [
        ("APSV2_4BFC2E33D1BB033F93B5", "TRINE"),
        ("APSV2_DEB4DF4687FAF39E3234", "CONJUNCTION"),
    ]:
        match = next(
            item
            for item in json.loads(year_2024[event_id]["active_context_aspects_json"])
            if {item["body_a"], item["body_b"]} == {"Mercury", "Rahu"} and item["aspect"] == aspect
        )
        assert match["phase"] == "APPLYING"
    control = next(
        item
        for item in json.loads(year_2024["APSV2_311499A5331C751ED458"]["active_context_aspects_json"])
        if {item["body_a"], item["body_b"]} == {"Venus", "Saturn"} and item["aspect"] == "SQUARE"
    )
    assert control["phase"] == "SEPARATING"


@pytest.mark.parametrize(
    ("fixture_name", "expected_days"),
    [
        ("liberation_package", 60),
        ("covid_package", 274),
        ("year_2024_package", 366),
        ("july_2026_package", 32),
    ],
)
def test_whole_file_acceptance_audits(request: pytest.FixtureRequest, fixture_name: str, expected_days: int) -> None:
    package = request.getfixturevalue(fixture_name)
    rows = _rows(package, "daily_layer_matrix_csv_path")
    assert len(rows) == expected_days
    assert {row["layer_matrix_schema"] for row in rows} == {DAILY_LAYER_MATRIX_SCHEMA}
    assert {row["layer_matrix_version"] for row in rows} == {DAILY_LAYER_MATRIX_VERSION}
    for row in rows:
        json.loads(row["layer_summary_json"])
    validate_daily_layer_matrix_export(
        package["daily_fingerprint_csv_path"],
        package["daily_force_split_csv_path"],
        package["daily_slow_geometry_csv_path"],
        package["daily_storm_gate_csv_path"],
        package["daily_layer_matrix_csv_path"],
    )


def test_layer_matrix_determinism(tmp_path: Path) -> None:
    first = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "first")
    )
    second = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "second")
    )
    assert canonical_enriched_hash(first["enriched_csv_path"]) == canonical_enriched_hash(second["enriched_csv_path"])
    assert canonical_daily_fingerprint_hash(first["daily_fingerprint_csv_path"]) == canonical_daily_fingerprint_hash(
        second["daily_fingerprint_csv_path"]
    )
    assert canonical_daily_force_split_hash(first["daily_force_split_csv_path"]) == canonical_daily_force_split_hash(
        second["daily_force_split_csv_path"]
    )
    assert canonical_daily_slow_geometry_hash(first["daily_slow_geometry_csv_path"]) == canonical_daily_slow_geometry_hash(
        second["daily_slow_geometry_csv_path"]
    )
    assert canonical_daily_layer_matrix_hash(first["daily_layer_matrix_csv_path"]) == canonical_daily_layer_matrix_hash(
        second["daily_layer_matrix_csv_path"]
    )
    assert canonical_daily_storm_gate_hash(first["daily_storm_gate_csv_path"]) == canonical_daily_storm_gate_hash(
        second["daily_storm_gate_csv_path"]
    )


def test_class_distribution_is_available(july_2026_package: dict[str, object]) -> None:
    counts = Counter(row["matrix_evidence_class"] for row in _rows(july_2026_package, "daily_layer_matrix_csv_path"))
    assert sum(counts.values()) == 32
    assert counts["FRESH_MARS_ON_SLOW_FIELD"] >= 1
    assert counts["MARS_SHOCK_RELEASING"] >= 1

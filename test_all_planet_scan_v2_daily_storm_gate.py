from __future__ import annotations

import csv
import json
from collections import Counter
from datetime import date
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config, SCANNER_VERSION
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package, canonical_enriched_hash
from all_planet_scan_v2_daily_fingerprint import (
    DAILY_FINGERPRINT_SCHEMA,
    DAILY_FINGERPRINT_VERSION,
    canonical_daily_fingerprint_hash,
)
from all_planet_scan_v2_daily_storm_gate import (
    DAILY_STORM_GATE_COLUMNS,
    DAILY_STORM_GATE_SCHEMA,
    DAILY_STORM_GATE_VERSION,
    FORBIDDEN_STORM_GATE_COLUMN_FRAGMENTS,
    build_daily_storm_gate_from_fingerprints,
    canonical_daily_storm_gate_hash,
    validate_daily_storm_gate_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
YEAR_2024_START = date(2024, 1, 1)
YEAR_2024_END = date(2024, 12, 31)

ALLOWED_STATES = {
    "QUIET",
    "NOISY_FAST_ACTIVITY",
    "STRUCTURAL_BACKGROUND",
    "LOADING_CANDIDATE",
    "ACTIVATION_CANDIDATE",
    "RELEASING_CANDIDATE",
    "MIXED_UNCLEAR",
}


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            LIBERATION_START,
            LIBERATION_END,
            storage_root=tmp_path_factory.mktemp("storm_gate_liberation"),
        )
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            COVID_START,
            COVID_END,
            storage_root=tmp_path_factory.mktemp("storm_gate_covid"),
        )
    )


@pytest.fixture(scope="module")
def year_2024_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            YEAR_2024_START,
            YEAR_2024_END,
            storage_root=tmp_path_factory.mktemp("storm_gate_2024"),
        )
    )


def _enriched_rows(package: dict[str, object]) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package["enriched_csv_path"])))
    return rows


def _fingerprint_rows(package: dict[str, object]) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package["daily_fingerprint_csv_path"])))
    return rows


def _storm_rows(package: dict[str, object]) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package["daily_storm_gate_csv_path"])))
    return rows


def _row_by_date(rows: list[dict[str, str]], day: str) -> dict[str, str]:
    matches = [row for row in rows if row["date_utc"] == day]
    assert len(matches) == 1
    return matches[0]


def _minimal_fingerprint_row(**overrides: str) -> dict[str, str]:
    row = {
        "daily_fingerprint_schema": DAILY_FINGERPRINT_SCHEMA,
        "daily_fingerprint_version": DAILY_FINGERPRINT_VERSION,
        "date_utc": "2099-01-01",
        "source_schema_version": "APS_RAW_V2_3",
        "source_scanner_version": SCANNER_VERSION,
        "source_export_schema_version": "APS_ENRICHED_V0_2",
        "scan_start_utc": "2099-01-01T00:00:00Z",
        "scan_end_utc": "2099-01-01T23:59:59Z",
        "event_count": "0",
        "aspect_count": "0",
        "ingress_count": "0",
        "station_count": "0",
        "eclipse_count": "0",
        "context_record_count": "0",
        "context_applying_count": "0",
        "context_exact_count": "0",
        "context_separating_count": "0",
        "solar_contact_count": "0",
        "solar_contact_applying_count": "0",
        "solar_contact_exact_count": "0",
        "solar_contact_separating_count": "0",
        "outer_event_count": "0",
        "node_event_count": "0",
        "mars_event_count": "0",
        "mercury_event_count": "0",
        "venus_event_count": "0",
        "structural_anchor_event_count": "0",
        "max_rashi_non_lunar_force_count": "0",
        "max_nakshatra_non_lunar_force_count": "0",
        "max_pada_non_lunar_force_count": "0",
        "max_within_1deg_pair_count": "0",
    }
    row.update(overrides)
    return row


def _context_item(row: dict[str, str], body_a: str, body_b: str, aspect: str) -> dict[str, object]:
    target = {body_a, body_b}
    for item in json.loads(row["active_context_aspects_json"]):
        if {item.get("body_a"), item.get("body_b")} == target and item.get("aspect") == aspect:
            return item
    raise AssertionError(f"Missing context item {body_a} {aspect} {body_b}")


def test_storm_gate_module_versions() -> None:
    assert DAILY_STORM_GATE_SCHEMA == "APS_DAILY_STORM_GATE_V0_1"
    assert DAILY_STORM_GATE_VERSION == "0.1.0"
    assert "daily_state" in DAILY_STORM_GATE_COLUMNS


def test_missing_required_daily_fingerprint_column_fails() -> None:
    row = _minimal_fingerprint_row()
    row.pop("context_record_count")
    with pytest.raises(ValueError, match="context_record_count"):
        build_daily_storm_gate_from_fingerprints([row])


@pytest.mark.parametrize(
    ("fixture_name", "expected_events", "expected_days"),
    [
        ("liberation_package", 220, 60),
        ("covid_package", 1022, 274),
        ("year_2024_package", 1382, 366),
    ],
)
def test_storm_gate_date_coverage_matches_daily_fingerprint(
    request: pytest.FixtureRequest,
    fixture_name: str,
    expected_events: int,
    expected_days: int,
) -> None:
    package = request.getfixturevalue(fixture_name)
    fingerprints = _fingerprint_rows(package)
    storm = _storm_rows(package)
    assert len(_enriched_rows(package)) == expected_events
    assert len(fingerprints) == expected_days
    assert len(storm) == expected_days
    assert [row["date_utc"] for row in storm] == [row["date_utc"] for row in fingerprints]
    validate_daily_storm_gate_export(Path(str(package["daily_fingerprint_csv_path"])), Path(str(package["daily_storm_gate_csv_path"])))


@pytest.mark.parametrize(
    ("fixture_name", "quiet_dates"),
    [
        ("liberation_package", ["2025-04-09", "2025-04-14"]),
        ("covid_package", ["2020-01-26", "2020-03-07", "2020-03-25"]),
        ("year_2024_package", ["2024-05-16", "2024-08-20"]),
    ],
)
def test_quiet_dates_classify_as_quiet(request: pytest.FixtureRequest, fixture_name: str, quiet_dates: list[str]) -> None:
    package = request.getfixturevalue(fixture_name)
    fingerprints = _fingerprint_rows(package)
    storm = _storm_rows(package)
    for day in quiet_dates:
        fp = _row_by_date(fingerprints, day)
        gate = _row_by_date(storm, day)
        assert fp["event_count"] == "0"
        assert gate["daily_state"] == "QUIET"
        assert gate["quiet_day"] == "true"
        assert gate["structural_anchor_present"] == "false"
        assert gate["activation_present"] == "false"
        assert gate["gate_reason"]


def test_noisy_fast_activity_rule_with_non_market_fixture() -> None:
    rows = build_daily_storm_gate_from_fingerprints(
        [_minimal_fingerprint_row(event_count="2", aspect_count="2", context_record_count="1", context_applying_count="1")]
    )
    assert rows[0]["daily_state"] == "NOISY_FAST_ACTIVITY"
    assert rows[0]["structural_anchor_present"] == "false"
    assert rows[0]["quiet_day"] == "false"


def test_activation_candidates_from_real_dates(liberation_package: dict[str, object], covid_package: dict[str, object]) -> None:
    liberation = {row["date_utc"]: row for row in _storm_rows(liberation_package)}
    liberation_fp = {row["date_utc"]: row for row in _fingerprint_rows(liberation_package)}
    covid = {row["date_utc"]: row for row in _storm_rows(covid_package)}
    covid_fp = {row["date_utc"]: row for row in _fingerprint_rows(covid_package)}

    assert int(liberation_fp["2025-03-29"]["eclipse_count"]) >= 1
    assert int(liberation_fp["2025-03-29"]["structural_anchor_event_count"]) >= 1
    assert liberation["2025-03-29"]["activation_present"] == "true"
    assert liberation["2025-03-29"]["daily_state"] == "ACTIVATION_CANDIDATE"

    mars_date = next(row["event_time_utc"][:10] for row in _enriched_rows(liberation_package) if row["event_label"] == "Mars SEXTILE Uranus")
    assert int(liberation_fp[mars_date]["mars_event_count"]) >= 1
    assert int(liberation_fp[mars_date]["outer_event_count"]) >= 1
    assert int(liberation_fp[mars_date]["structural_anchor_event_count"]) >= 1
    assert liberation[mars_date]["activation_present"] == "true"
    assert liberation[mars_date]["daily_state"] == "ACTIVATION_CANDIDATE"

    assert int(covid_fp["2020-05-05"]["node_event_count"]) >= 1
    assert int(covid_fp["2020-05-05"]["structural_anchor_event_count"]) >= 1
    assert covid["2020-05-05"]["activation_present"] == "true"
    assert covid["2020-05-05"]["daily_state"] == "ACTIVATION_CANDIDATE"


def test_loading_releasing_and_mixed_rules_with_non_market_fixtures() -> None:
    sequence = [
        _minimal_fingerprint_row(
            date_utc="2099-01-01",
            scan_end_utc="2099-01-03T23:59:59Z",
            event_count="1",
            structural_anchor_event_count="1",
            context_record_count="3",
            context_applying_count="3",
        ),
        _minimal_fingerprint_row(
            date_utc="2099-01-02",
            scan_end_utc="2099-01-03T23:59:59Z",
            event_count="1",
            structural_anchor_event_count="1",
            context_record_count="4",
            context_applying_count="1",
            context_separating_count="3",
        ),
        _minimal_fingerprint_row(
            date_utc="2099-01-03",
            scan_end_utc="2099-01-03T23:59:59Z",
            event_count="1",
            structural_anchor_event_count="1",
            context_record_count="2",
            context_applying_count="1",
            context_separating_count="1",
        ),
    ]
    rows = build_daily_storm_gate_from_fingerprints(sequence)
    assert rows[0]["daily_state"] == "LOADING_CANDIDATE"
    assert rows[1]["daily_state"] == "RELEASING_CANDIDATE"
    assert rows[2]["daily_state"] == "MIXED_UNCLEAR"


def test_evidence_flag_json_and_boolean_consistency(liberation_package: dict[str, object]) -> None:
    fingerprints = {row["date_utc"]: row for row in _fingerprint_rows(liberation_package)}
    for row in _storm_rows(liberation_package):
        fp = fingerprints[row["date_utc"]]
        flags = json.loads(row["evidence_flags_json"])
        assert set(flags) == {
            "activation_gates",
            "activation_present",
            "applying_dominance",
            "compression_gates",
            "compression_present",
            "mixed_phase_balance",
            "outer_or_node_present",
            "quiet_day",
            "separating_dominance",
            "structural_anchor_present",
        }
        assert set(flags["compression_gates"]) == {"rashi_4_plus", "nakshatra_3_plus", "pada_3_plus", "within_1deg_2_plus"}
        assert set(flags["activation_gates"]) == {"station", "eclipse", "mars", "node", "solar_contact"}
        assert flags["quiet_day"] == (fp["event_count"] == "0")
        assert flags["structural_anchor_present"] == (int(fp["structural_anchor_event_count"]) > 0)
        assert flags["outer_or_node_present"] == (int(fp["outer_event_count"]) > 0 or int(fp["node_event_count"]) > 0)
        assert flags["applying_dominance"] == (int(fp["context_applying_count"]) > int(fp["context_separating_count"]))
        assert flags["separating_dominance"] == (int(fp["context_separating_count"]) > int(fp["context_applying_count"]))
        for key in [
            "quiet_day",
            "structural_anchor_present",
            "outer_or_node_present",
            "compression_present",
            "activation_present",
            "applying_dominance",
            "separating_dominance",
            "mixed_phase_balance",
        ]:
            assert row[key] == str(flags[key]).lower()


def test_storm_gate_has_no_forbidden_columns(liberation_package: dict[str, object]) -> None:
    fields, _ = _read_rows(Path(str(liberation_package["daily_storm_gate_csv_path"])))
    offenders = [
        column
        for column in fields
        for fragment in FORBIDDEN_STORM_GATE_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    assert offenders == []


def test_daily_fingerprint_and_enriched_csv_are_unchanged_by_storm_gate(liberation_package: dict[str, object]) -> None:
    enriched_fields, enriched_rows = _read_rows(Path(str(liberation_package["enriched_csv_path"])))
    daily_fields, daily_rows = _read_rows(Path(str(liberation_package["daily_fingerprint_csv_path"])))
    assert len(enriched_rows) == 220
    assert len(daily_rows) == 60
    assert not [column for column in enriched_fields if "storm_gate" in column]
    assert not [column for column in daily_fields if "storm_gate" in column]
    assert canonical_daily_fingerprint_hash(liberation_package["daily_fingerprint_csv_path"]) == (
        "35adc7ee69e74177b5a60d0bb17e05b1a103b81cbe05529657d85c7b794287c2"
    )


def test_app_still_exposes_one_analysis_package_download() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source
    assert "daily_storm_gate" not in render_source
    assert "daily_fingerprint" not in render_source
    assert "_validated_all_planet_v2_download_payload(result)" in render_source


def test_prior_raw_and_enrichment_regressions_remain_intact(
    liberation_package: dict[str, object],
    covid_package: dict[str, object],
    year_2024_package: dict[str, object],
) -> None:
    covid = {row["event_id"]: row for row in _enriched_rows(covid_package)}
    assert covid["APSV2_27F897B838D8B3E26F49"]["Ketu_tropical_longitude"] == "270.0"
    assert covid["APSV2_27F897B838D8B3E26F49"]["Ketu_tropical_sign"] == "Sagittarius"

    year_2024 = {row["event_id"]: row for row in _enriched_rows(year_2024_package)}
    assert _context_item(year_2024["APSV2_4BFC2E33D1BB033F93B5"], "Mercury", "Rahu", "TRINE")["phase"] == "APPLYING"
    assert _context_item(year_2024["APSV2_DEB4DF4687FAF39E3234"], "Mercury", "Rahu", "CONJUNCTION")["phase"] == "APPLYING"
    assert _context_item(year_2024["APSV2_311499A5331C751ED458"], "Venus", "Saturn", "SQUARE")["phase"] == "SEPARATING"

    liberation = _enriched_rows(liberation_package)
    venus = next(row for row in liberation if row["event_label"] == "Venus TROPICAL INGRESS Aries TO Pisces")
    mercury = next(row for row in liberation if row["event_label"] == "Mercury TROPICAL INGRESS Aries TO Pisces")
    assert venus["Venus_tropical_longitude"] == "0.0"
    assert venus["Venus_tropical_sign"] == "Pisces"
    assert mercury["Mercury_tropical_longitude"] == "0.0"
    assert mercury["Mercury_tropical_sign"] == "Pisces"

    covid_rows = _enriched_rows(covid_package)
    terminal_expectations = {
        "Mercury LAHIRI_SIDEREAL INGRESS Scorpio TO Libra": ("Mercury", "Libra", "30.000000000", "Vishakha", "3"),
        "Pluto LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius": ("Pluto", "Sagittarius", "30.000000000", "Uttara Ashadha", "1"),
        "Jupiter LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius": ("Jupiter", "Sagittarius", "30.000000000", "Uttara Ashadha", "1"),
    }
    for label, (body, rashi, degree, nakshatra, pada) in terminal_expectations.items():
        row = next(item for item in covid_rows if item["event_label"] == label)
        assert row[f"{body}_vedic_rashi"] == rashi
        assert row[f"{body}_vedic_degree_in_rashi"] == degree
        assert row[f"{body}_vedic_nakshatra"] == nakshatra
        assert row[f"{body}_vedic_nakshatra_pada"] == pada


def test_whole_file_acceptance_audits(
    liberation_package: dict[str, object],
    covid_package: dict[str, object],
    year_2024_package: dict[str, object],
) -> None:
    for package, expected_days in [
        (liberation_package, 60),
        (covid_package, 274),
        (year_2024_package, 366),
    ]:
        fingerprints = _fingerprint_rows(package)
        storm = _storm_rows(package)
        assert len(storm) == expected_days
        assert [row["date_utc"] for row in storm] == [row["date_utc"] for row in fingerprints]
        assert {row["storm_gate_schema"] for row in storm} == {DAILY_STORM_GATE_SCHEMA}
        assert {row["storm_gate_version"] for row in storm} == {DAILY_STORM_GATE_VERSION}
        assert {row["daily_state"] for row in storm} <= ALLOWED_STATES
        for row in storm:
            json.loads(row["evidence_flags_json"])
        validate_daily_storm_gate_export(Path(str(package["daily_fingerprint_csv_path"])), Path(str(package["daily_storm_gate_csv_path"])))


def test_storm_gate_determinism(tmp_path: Path) -> None:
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
    assert canonical_daily_storm_gate_hash(first["daily_storm_gate_csv_path"]) == canonical_daily_storm_gate_hash(
        second["daily_storm_gate_csv_path"]
    )


def test_state_distribution_contains_only_allowed_values(liberation_package: dict[str, object]) -> None:
    distribution = Counter(row["daily_state"] for row in _storm_rows(liberation_package))
    assert distribution
    assert set(distribution) <= ALLOWED_STATES

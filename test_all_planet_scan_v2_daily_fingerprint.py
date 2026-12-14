from __future__ import annotations

import csv
from collections import Counter, defaultdict
from datetime import date
from hashlib import sha256
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config, BODIES, SCANNER_VERSION
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package, canonical_enriched_hash
from all_planet_scan_v2_field_summary import FIELD_SUMMARY_COLUMNS
from all_planet_scan_v2_daily_fingerprint import (
    DAILY_FINGERPRINT_COLUMNS,
    DAILY_FINGERPRINT_SCHEMA,
    DAILY_FINGERPRINT_VERSION,
    FORBIDDEN_DAILY_COLUMN_FRAGMENTS,
    build_daily_fingerprint_export,
    build_daily_fingerprints_from_enriched_rows,
    canonical_daily_fingerprint_hash,
    extract_top_level_bodies,
    validate_daily_fingerprint_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
YEAR_2024_START = date(2024, 1, 1)
YEAR_2024_END = date(2024, 12, 31)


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
            storage_root=tmp_path_factory.mktemp("daily_fingerprint_liberation"),
        )
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            COVID_START,
            COVID_END,
            storage_root=tmp_path_factory.mktemp("daily_fingerprint_covid"),
        )
    )


@pytest.fixture(scope="module")
def year_2024_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            YEAR_2024_START,
            YEAR_2024_END,
            storage_root=tmp_path_factory.mktemp("daily_fingerprint_2024"),
        )
    )


def _daily_path(package: dict[str, object]) -> Path:
    path = Path(str(package["daily_fingerprint_csv_path"]))
    assert path.exists()
    return path


def _event_rows(package: dict[str, object]) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package["enriched_csv_path"])))
    return rows


def _daily_rows(package: dict[str, object]) -> list[dict[str, str]]:
    _, rows = _read_rows(_daily_path(package))
    return rows


def _independent_inventory(rows: list[dict[str, str]]) -> dict[str, Counter[str]]:
    grouped: dict[str, Counter[str]] = defaultdict(Counter)
    for row in rows:
        day = row["event_time_utc"][:10]
        grouped[day]["event_count"] += 1
        grouped[day][f"{row['event_type'].lower()}_count"] += 1
    return grouped


def test_daily_fingerprint_module_versions() -> None:
    assert DAILY_FINGERPRINT_SCHEMA == "APS_DAILY_FINGERPRINT_V0_1"
    assert DAILY_FINGERPRINT_VERSION == "0.1.0"
    assert "date_utc" in DAILY_FINGERPRINT_COLUMNS


def test_liberation_daily_row_count_and_inventory(liberation_package: dict[str, object]) -> None:
    event_rows = _event_rows(liberation_package)
    daily_rows = _daily_rows(liberation_package)
    assert len(event_rows) == 220
    assert Counter(row["event_type"] for row in event_rows) == {
        "ASPECT": 201,
        "INGRESS": 12,
        "STATION": 5,
        "ECLIPSE": 2,
    }
    assert {row["scanner_version"] for row in event_rows} == {SCANNER_VERSION}
    assert len(daily_rows) == 60
    assert daily_rows[0]["date_utc"] == "2025-02-15"
    assert daily_rows[-1]["date_utc"] == "2025-04-15"
    assert sum(int(row["event_count"]) for row in daily_rows) == 220
    assert sum(int(row["aspect_count"]) for row in daily_rows) == 201
    assert sum(int(row["ingress_count"]) for row in daily_rows) == 12
    assert sum(int(row["station_count"]) for row in daily_rows) == 5
    assert sum(int(row["eclipse_count"]) for row in daily_rows) == 2


def test_daily_inventory_matches_enriched_grouping(liberation_package: dict[str, object]) -> None:
    expected = _independent_inventory(_event_rows(liberation_package))
    for row in _daily_rows(liberation_package):
        counts = expected[row["date_utc"]]
        assert int(row["event_count"]) == counts["event_count"]
        assert int(row["aspect_count"]) == counts["aspect_count"]
        assert int(row["ingress_count"]) == counts["ingress_count"]
        assert int(row["station_count"]) == counts["station_count"]
        assert int(row["eclipse_count"]) == counts["eclipse_count"]


def test_quiet_dates_are_emitted_with_zero_counts(liberation_package: dict[str, object]) -> None:
    quiet = [row for row in _daily_rows(liberation_package) if row["event_count"] == "0"]
    assert quiet
    count_columns = [column for column in DAILY_FINGERPRINT_COLUMNS if column.endswith("_count")]
    for column in count_columns:
        assert quiet[0][column] == "0"


def _independent_phase_counts(rows: list[dict[str, str]], json_column: str) -> dict[str, Counter[str]]:
    import json

    grouped: dict[str, Counter[str]] = defaultdict(Counter)
    for row in rows:
        records = json.loads(row[json_column])
        day = row["event_time_utc"][:10]
        for record in records:
            phase = record.get("phase")
            assert phase in {"APPLYING", "EXACT", "SEPARATING"}
            grouped[day]["total"] += 1
            grouped[day][str(phase).lower()] += 1
    return grouped


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package"])
def test_context_phase_aggregation_matches_enriched_rows(request: pytest.FixtureRequest, fixture_name: str) -> None:
    package = request.getfixturevalue(fixture_name)
    expected = _independent_phase_counts(_event_rows(package), "active_context_aspects_json")
    for row in _daily_rows(package):
        counts = expected[row["date_utc"]]
        assert int(row["context_record_count"]) == counts["total"]
        assert int(row["context_applying_count"]) == counts["applying"]
        assert int(row["context_exact_count"]) == counts["exact"]
        assert int(row["context_separating_count"]) == counts["separating"]
        assert int(row["context_record_count"]) == (
            int(row["context_applying_count"]) + int(row["context_exact_count"]) + int(row["context_separating_count"])
        )


def test_solar_contact_phase_aggregation_matches_covid_rows(covid_package: dict[str, object]) -> None:
    expected = _independent_phase_counts(_event_rows(covid_package), "active_solar_eclipse_degree_contacts_json")
    for row in _daily_rows(covid_package):
        counts = expected[row["date_utc"]]
        assert int(row["solar_contact_count"]) == counts["total"]
        assert int(row["solar_contact_applying_count"]) == counts["applying"]
        assert int(row["solar_contact_exact_count"]) == counts["exact"]
        assert int(row["solar_contact_separating_count"]) == counts["separating"]
        assert int(row["solar_contact_count"]) == (
            int(row["solar_contact_applying_count"])
            + int(row["solar_contact_exact_count"])
            + int(row["solar_contact_separating_count"])
        )


def test_top_level_body_extraction_uses_only_top_level_fields(
    liberation_package: dict[str, object],
    covid_package: dict[str, object],
) -> None:
    liberation = _event_rows(liberation_package)
    covid = _event_rows(covid_package)
    mars_aspect = next(row for row in liberation if row["event_label"] == "Mars SEXTILE Uranus")
    rahu_ingress = next(row for row in covid if row["event_id"] == "APSV2_27F897B838D8B3E26F49")
    mercury_station = next(row for row in liberation if row["event_label"] == "Mercury STATION DIRECT")
    eclipse = next(row for row in liberation if row["event_type"] == "ECLIPSE")
    assert extract_top_level_bodies(mars_aspect) == {"Mars", "Uranus"}
    assert extract_top_level_bodies(rahu_ingress) == {"Rahu"}
    assert extract_top_level_bodies(mercury_station) == {"Mercury"}
    assert extract_top_level_bodies(eclipse) == {"Sun", "Moon", "Rahu", "Ketu"}


def test_known_body_count_spot_checks(liberation_package: dict[str, object], covid_package: dict[str, object]) -> None:
    covid_daily = {row["date_utc"]: row for row in _daily_rows(covid_package)}
    liberation_daily = {row["date_utc"]: row for row in _daily_rows(liberation_package)}
    assert int(covid_daily["2020-05-05"]["node_event_count"]) >= 1
    assert int(covid_daily["2020-05-05"]["structural_anchor_event_count"]) >= 1
    assert int(liberation_daily["2025-03-29"]["eclipse_count"]) >= 1
    assert int(liberation_daily["2025-03-29"]["node_event_count"]) >= 1
    assert int(liberation_daily["2025-03-29"]["structural_anchor_event_count"]) >= 1
    mars_date = next(row["event_time_utc"][:10] for row in _event_rows(liberation_package) if row["event_label"] == "Mars SEXTILE Uranus")
    assert int(liberation_daily[mars_date]["mars_event_count"]) >= 1
    assert int(liberation_daily[mars_date]["outer_event_count"]) >= 1
    assert int(liberation_daily[mars_date]["structural_anchor_event_count"]) >= 1


def test_compression_max_columns_use_field_summary_source(liberation_package: dict[str, object]) -> None:
    expected: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for row in _event_rows(liberation_package):
        day = row["event_time_utc"][:10]
        expected[day]["max_rashi_non_lunar_force_count"] = max(
            expected[day]["max_rashi_non_lunar_force_count"], int(row["rashi_max_non_lunar_force_count"])
        )
        expected[day]["max_nakshatra_non_lunar_force_count"] = max(
            expected[day]["max_nakshatra_non_lunar_force_count"], int(row["nakshatra_max_non_lunar_force_count"])
        )
        expected[day]["max_pada_non_lunar_force_count"] = max(
            expected[day]["max_pada_non_lunar_force_count"], int(row["pada_max_non_lunar_force_count"])
        )
        expected[day]["max_within_1deg_pair_count"] = max(
            expected[day]["max_within_1deg_pair_count"], int(row["within_1_degree_pair_count"])
        )
    for row in _daily_rows(liberation_package):
        for column in [
            "max_rashi_non_lunar_force_count",
            "max_nakshatra_non_lunar_force_count",
            "max_pada_non_lunar_force_count",
            "max_within_1deg_pair_count",
        ]:
            assert int(row[column]) == expected[row["date_utc"]][column]


def test_daily_fingerprint_has_no_forbidden_columns(liberation_package: dict[str, object]) -> None:
    fields, _ = _read_rows(_daily_path(liberation_package))
    offenders = [
        column
        for column in fields
        for fragment in FORBIDDEN_DAILY_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    assert offenders == []


def test_enriched_csv_is_not_modified_or_appended_by_daily_sidecar(liberation_package: dict[str, object], tmp_path: Path) -> None:
    enriched_path = Path(str(liberation_package["enriched_csv_path"]))
    before = enriched_path.read_bytes()
    second_daily = tmp_path / "daily.csv"
    build_daily_fingerprint_export(enriched_path, second_daily)
    after = enriched_path.read_bytes()
    fields, rows = _read_rows(enriched_path)
    assert before == after
    assert len(rows) == 220
    assert not [column for column in fields if column.startswith("daily_fingerprint_")]


def test_app_still_has_one_all_planet_download_button() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source


def test_prior_raw_and_enrichment_fixes_remain_intact(
    liberation_package: dict[str, object],
    covid_package: dict[str, object],
    year_2024_package: dict[str, object],
) -> None:
    covid = {row["event_id"]: row for row in _event_rows(covid_package)}
    assert covid["APSV2_27F897B838D8B3E26F49"]["Ketu_tropical_longitude"] == "270.0"
    assert covid["APSV2_27F897B838D8B3E26F49"]["Ketu_tropical_sign"] == "Sagittarius"
    covid_rows = _event_rows(covid_package)
    mercury_lahiri = next(row for row in covid_rows if row["event_label"] == "Mercury LAHIRI_SIDEREAL INGRESS Scorpio TO Libra")
    pluto_lahiri = next(row for row in covid_rows if row["event_label"] == "Pluto LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius")
    jupiter_lahiri = next(row for row in covid_rows if row["event_label"] == "Jupiter LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius")
    assert mercury_lahiri["Mercury_vedic_rashi"] == "Libra"
    assert mercury_lahiri["Mercury_vedic_degree_in_rashi"] == "30.000000000"
    assert mercury_lahiri["Mercury_vedic_nakshatra_pada"] == "3"
    assert pluto_lahiri["Pluto_vedic_rashi"] == "Sagittarius"
    assert pluto_lahiri["Pluto_vedic_nakshatra_pada"] == "1"
    assert jupiter_lahiri["Jupiter_vedic_rashi"] == "Sagittarius"
    assert jupiter_lahiri["Jupiter_vedic_nakshatra_pada"] == "1"
    liberation = _event_rows(liberation_package)
    venus = next(row for row in liberation if row["event_label"] == "Venus TROPICAL INGRESS Aries TO Pisces")
    mercury = next(row for row in liberation if row["event_label"] == "Mercury TROPICAL INGRESS Aries TO Pisces")
    assert venus["Venus_tropical_longitude"] == "0.0"
    assert venus["Venus_tropical_sign"] == "Pisces"
    assert mercury["Mercury_tropical_longitude"] == "0.0"
    assert mercury["Mercury_tropical_sign"] == "Pisces"
    year_2024 = {row["event_id"]: row for row in _event_rows(year_2024_package)}
    for event_id, body_a, body_b, aspect in [
        ("APSV2_4BFC2E33D1BB033F93B5", "Mercury", "Rahu", "TRINE"),
        ("APSV2_DEB4DF4687FAF39E3234", "Mercury", "Rahu", "CONJUNCTION"),
    ]:
        records = __import__("json").loads(year_2024[event_id]["active_context_aspects_json"])
        match = next(item for item in records if item["body_a"] == body_a and item["body_b"] == body_b and item["aspect"] == aspect)
        assert match["phase"] == "APPLYING"


def test_whole_file_daily_acceptance_audits(
    liberation_package: dict[str, object],
    covid_package: dict[str, object],
    year_2024_package: dict[str, object],
) -> None:
    for package, expected_days in [
        (liberation_package, 60),
        (covid_package, 274),
        (year_2024_package, 366),
    ]:
        daily_rows = _daily_rows(package)
        event_rows = _event_rows(package)
        assert len(daily_rows) == expected_days
        assert sum(int(row["event_count"]) for row in daily_rows) == len(event_rows)
        assert {row["daily_fingerprint_schema"] for row in daily_rows} == {DAILY_FINGERPRINT_SCHEMA}
        assert {row["daily_fingerprint_version"] for row in daily_rows} == {DAILY_FINGERPRINT_VERSION}
        validate_daily_fingerprint_export(Path(str(package["enriched_csv_path"])), _daily_path(package))


def test_daily_fingerprint_determinism(tmp_path: Path) -> None:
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


def test_missing_required_field_summary_column_fails(liberation_package: dict[str, object], tmp_path: Path) -> None:
    fields, rows = _read_rows(Path(str(liberation_package["enriched_csv_path"])))
    bad_path = tmp_path / "missing_field.csv"
    fields = [field for field in fields if field != FIELD_SUMMARY_COLUMNS[0]]
    with bad_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            row = dict(row)
            row.pop(FIELD_SUMMARY_COLUMNS[0], None)
            writer.writerow(row)
    with pytest.raises(ValueError, match="missing required"):
        build_daily_fingerprint_export(bad_path, tmp_path / "daily.csv")

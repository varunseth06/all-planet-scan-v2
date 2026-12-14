from __future__ import annotations

import csv
import json
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config, SCANNER_VERSION
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package, canonical_enriched_hash
from all_planet_scan_v2_daily_fingerprint import canonical_daily_fingerprint_hash
from all_planet_scan_v2_daily_force_split import (
    DAILY_FORCE_SPLIT_COLUMNS,
    DAILY_FORCE_SPLIT_SCHEMA,
    DAILY_FORCE_SPLIT_VERSION,
    FORBIDDEN_FORCE_SPLIT_COLUMN_FRAGMENTS,
    build_daily_force_split_from_enriched_rows,
    canonical_daily_force_split_hash,
    validate_daily_force_split_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
YEAR_2024_START = date(2024, 1, 1)
YEAR_2024_END = date(2024, 12, 31)
JULY_2026_START = date(2026, 6, 22)
JULY_2026_END = date(2026, 7, 10)

SLOW = {"Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu"}
FAST = {"Sun", "Moon", "Mercury", "Venus", "Mars"}
NON_LUNAR_FAST = {"Sun", "Mercury", "Venus", "Mars"}
PHASES = {"APPLYING", "EXACT", "SEPARATING"}

COUNT_COLUMNS = [
    column
    for column in DAILY_FORCE_SPLIT_COLUMNS
    if column.endswith("_count") or column in {"event_count"}
]
BOOLEAN_COLUMNS = [
    "slow_field_loading",
    "slow_field_releasing",
    "fast_to_slow_loading",
    "fast_to_slow_releasing",
    "fresh_mars_ignition_present",
    "mars_shock_separating",
    "moon_trigger_present",
    "only_moon_trigger_present",
]
DIFFERENCE_COLUMNS = [
    "slow_applying_minus_separating",
    "fast_to_slow_applying_minus_separating",
    "non_lunar_fast_to_slow_applying_minus_separating",
    "moon_to_slow_applying_minus_separating",
    "mars_to_slow_applying_minus_separating",
]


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
            storage_root=tmp_path_factory.mktemp("force_split_liberation"),
        )
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            COVID_START,
            COVID_END,
            storage_root=tmp_path_factory.mktemp("force_split_covid"),
        )
    )


@pytest.fixture(scope="module")
def year_2024_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            YEAR_2024_START,
            YEAR_2024_END,
            storage_root=tmp_path_factory.mktemp("force_split_2024"),
        )
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            JULY_2026_START,
            JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("force_split_july_2026"),
        )
    )


def _enriched_rows(package: dict[str, object]) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package["enriched_csv_path"])))
    return rows


def _force_rows(package: dict[str, object]) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package["daily_force_split_csv_path"])))
    return rows


def _row_by_date(rows: list[dict[str, str]], day: str) -> dict[str, str]:
    matches = [row for row in rows if row["date_utc"] == day]
    assert len(matches) == 1
    return matches[0]


def _date_range(start_utc: str, end_utc: str) -> list[str]:
    start = datetime.fromisoformat(start_utc.replace("Z", "+00:00")).astimezone(timezone.utc).date()
    end = datetime.fromisoformat(end_utc.replace("Z", "+00:00")).astimezone(timezone.utc).date()
    days = []
    current = start
    while current <= end:
        days.append(current.isoformat())
        current += timedelta(days=1)
    return days


def _minimal_enriched_row(**overrides: str) -> dict[str, str]:
    row = {
        "schema_version": "APS_RAW_V2_3",
        "scanner_version": SCANNER_VERSION,
        "export_schema_version": "APS_ENRICHED_V0_2",
        "scan_start_utc": "2099-01-01T00:00:00Z",
        "scan_end_utc": "2099-01-01T23:59:59Z",
        "event_type": "ASPECT",
        "event_time_utc": "2099-01-01T12:00:00Z",
        "body_a": "Mars",
        "body_b": "Uranus",
        "ingress_body": "",
        "station_body": "",
        "active_context_aspects_json": "[]",
    }
    row.update(overrides)
    return row


def _independent_top_level_bodies(row: dict[str, str]) -> set[str]:
    event_type = row.get("event_type", "")
    if event_type == "ASPECT":
        return {body for body in [row.get("body_a", ""), row.get("body_b", "")] if body in SLOW | FAST}
    if event_type == "INGRESS":
        body = row.get("ingress_body", "")
        return {body} if body in SLOW | FAST else set()
    if event_type == "STATION":
        body = row.get("station_body", "")
        return {body} if body in SLOW | FAST else set()
    if event_type == "ECLIPSE":
        return {"Sun", "Moon", "Rahu", "Ketu"}
    return set()


def _increment_phase(target: Counter[str], prefix: str, phase: str) -> None:
    assert phase in PHASES
    target[f"{prefix}_count"] += 1
    target[f"{prefix}_{phase.lower()}_count"] += 1


def _independent_force_counts(enriched_rows: list[dict[str, str]]) -> dict[str, Counter[str]]:
    days = _date_range(enriched_rows[0]["scan_start_utc"], enriched_rows[0]["scan_end_utc"])
    grouped = {day: Counter() for day in days}
    for row in enriched_rows:
        day = row["event_time_utc"][:10]
        counts = grouped[day]
        bodies = _independent_top_level_bodies(row)
        counts["event_count"] += 1
        if bodies and bodies <= SLOW:
            counts["slow_only_event_count"] += 1
        if bodies and bodies <= FAST:
            counts["fast_only_event_count"] += 1
        if bodies & FAST and bodies & SLOW:
            counts["fast_to_slow_event_count"] += 1
        if bodies & NON_LUNAR_FAST and bodies & SLOW:
            counts["non_lunar_fast_to_slow_event_count"] += 1
        for body in ["Moon", "Mars", "Sun", "Mercury", "Venus"]:
            if body in bodies and bodies & SLOW:
                counts[f"{body.lower()}_to_slow_event_count"] += 1
        if row["event_type"] == "STATION":
            if row["station_body"] in SLOW:
                counts["slow_station_count"] += 1
            if row["station_body"] in FAST:
                counts["fast_station_count"] += 1
        if row["event_type"] == "INGRESS":
            if row["ingress_body"] in SLOW:
                counts["slow_ingress_count"] += 1
            if row["ingress_body"] in FAST:
                counts["fast_ingress_count"] += 1

        context = json.loads(row["active_context_aspects_json"])
        assert isinstance(context, list)
        for item in context:
            body_a = item["body_a"]
            body_b = item["body_b"]
            phase = item["phase"]
            assert phase in PHASES
            pair = {body_a, body_b}
            if body_a in SLOW and body_b in SLOW:
                _increment_phase(counts, "slow_context", phase)
            if len(pair & FAST) == 1 and len(pair & SLOW) == 1:
                _increment_phase(counts, "fast_to_slow_context", phase)
            if len(pair & NON_LUNAR_FAST) == 1 and len(pair & SLOW) == 1:
                _increment_phase(counts, "non_lunar_fast_to_slow_context", phase)
            if "Moon" in pair and len(pair & SLOW) == 1:
                _increment_phase(counts, "moon_to_slow_context", phase)
            if "Mars" in pair and len(pair & SLOW) == 1:
                _increment_phase(counts, "mars_to_slow_context", phase)
    return grouped


def test_force_split_module_versions() -> None:
    assert DAILY_FORCE_SPLIT_SCHEMA == "APS_DAILY_FORCE_SPLIT_V0_1"
    assert DAILY_FORCE_SPLIT_VERSION == "0.1.0"
    assert "fast_to_slow_context_count" in DAILY_FORCE_SPLIT_COLUMNS


def test_missing_required_enriched_column_fails() -> None:
    row = _minimal_enriched_row()
    row.pop("active_context_aspects_json")
    with pytest.raises(ValueError, match="active_context_aspects_json"):
        build_daily_force_split_from_enriched_rows([row], "2099-01-01T00:00:00Z", "2099-01-01T23:59:59Z")


@pytest.mark.parametrize(
    ("fixture_name", "expected_rows", "expected_days", "start_date", "end_date", "quiet_dates"),
    [
        ("liberation_package", 220, 60, "2025-02-15", "2025-04-15", ["2025-04-09", "2025-04-14"]),
        ("covid_package", 1022, 274, "2019-11-01", "2020-07-31", ["2020-01-26", "2020-03-07", "2020-03-25"]),
        ("year_2024_package", 1382, 366, "2024-01-01", "2024-12-31", ["2024-05-16", "2024-08-20"]),
    ],
)
def test_force_split_date_coverage_and_quiet_dates(
    request: pytest.FixtureRequest,
    fixture_name: str,
    expected_rows: int,
    expected_days: int,
    start_date: str,
    end_date: str,
    quiet_dates: list[str],
) -> None:
    package = request.getfixturevalue(fixture_name)
    enriched = _enriched_rows(package)
    force_rows = _force_rows(package)
    assert len(enriched) == expected_rows
    assert len(force_rows) == expected_days
    assert force_rows[0]["date_utc"] == start_date
    assert force_rows[-1]["date_utc"] == end_date
    assert len({row["date_utc"] for row in force_rows}) == expected_days
    for day in quiet_dates:
        row = _row_by_date(force_rows, day)
        for column in COUNT_COLUMNS + DIFFERENCE_COLUMNS:
            assert int(row[column]) == 0, (day, column, row[column])
        for column in BOOLEAN_COLUMNS:
            assert row[column] == "false", (day, column, row[column])


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package", "year_2024_package"])
def test_top_level_event_classification_reconciles(request: pytest.FixtureRequest, fixture_name: str) -> None:
    package = request.getfixturevalue(fixture_name)
    expected = _independent_force_counts(_enriched_rows(package))
    columns = [
        "slow_only_event_count",
        "fast_only_event_count",
        "fast_to_slow_event_count",
        "non_lunar_fast_to_slow_event_count",
        "moon_to_slow_event_count",
        "mars_to_slow_event_count",
        "sun_to_slow_event_count",
        "mercury_to_slow_event_count",
        "venus_to_slow_event_count",
        "slow_station_count",
        "fast_station_count",
        "slow_ingress_count",
        "fast_ingress_count",
    ]
    for row in _force_rows(package):
        counts = expected[row["date_utc"]]
        for column in columns:
            assert int(row[column]) == counts[column], (fixture_name, row["date_utc"], column)


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package", "year_2024_package"])
def test_context_classification_reconciles(request: pytest.FixtureRequest, fixture_name: str) -> None:
    package = request.getfixturevalue(fixture_name)
    expected = _independent_force_counts(_enriched_rows(package))
    prefixes = [
        "slow_context",
        "fast_to_slow_context",
        "non_lunar_fast_to_slow_context",
        "moon_to_slow_context",
        "mars_to_slow_context",
    ]
    for row in _force_rows(package):
        counts = expected[row["date_utc"]]
        for prefix in prefixes:
            total = int(row[f"{prefix}_count"])
            applying = int(row[f"{prefix}_applying_count"])
            exact = int(row[f"{prefix}_exact_count"])
            separating = int(row[f"{prefix}_separating_count"])
            assert total == counts[f"{prefix}_count"], (fixture_name, row["date_utc"], prefix)
            assert applying == counts[f"{prefix}_applying_count"], (fixture_name, row["date_utc"], prefix, "applying")
            assert exact == counts[f"{prefix}_exact_count"], (fixture_name, row["date_utc"], prefix, "exact")
            assert separating == counts[f"{prefix}_separating_count"], (fixture_name, row["date_utc"], prefix, "separating")
            assert total == applying + exact + separating


def test_difference_and_boolean_consistency(liberation_package: dict[str, object]) -> None:
    for row in _force_rows(liberation_package):
        assert int(row["slow_applying_minus_separating"]) == int(row["slow_context_applying_count"]) - int(row["slow_context_separating_count"])
        assert int(row["fast_to_slow_applying_minus_separating"]) == (
            int(row["fast_to_slow_context_applying_count"]) - int(row["fast_to_slow_context_separating_count"])
        )
        assert int(row["non_lunar_fast_to_slow_applying_minus_separating"]) == (
            int(row["non_lunar_fast_to_slow_context_applying_count"]) - int(row["non_lunar_fast_to_slow_context_separating_count"])
        )
        assert int(row["moon_to_slow_applying_minus_separating"]) == (
            int(row["moon_to_slow_context_applying_count"]) - int(row["moon_to_slow_context_separating_count"])
        )
        assert int(row["mars_to_slow_applying_minus_separating"]) == (
            int(row["mars_to_slow_context_applying_count"]) - int(row["mars_to_slow_context_separating_count"])
        )
        assert row["slow_field_loading"] == str(int(row["slow_context_applying_count"]) > int(row["slow_context_separating_count"])).lower()
        assert row["slow_field_releasing"] == str(int(row["slow_context_separating_count"]) > int(row["slow_context_applying_count"])).lower()
        assert row["fast_to_slow_loading"] == str(
            int(row["fast_to_slow_context_applying_count"]) > int(row["fast_to_slow_context_separating_count"])
        ).lower()
        assert row["fast_to_slow_releasing"] == str(
            int(row["fast_to_slow_context_separating_count"]) > int(row["fast_to_slow_context_applying_count"])
        ).lower()
        expected_fresh_mars = (
            int(row["mars_to_slow_event_count"]) > 0
            or int(row["mars_to_slow_context_applying_count"]) > 0
            or int(row["mars_to_slow_context_exact_count"]) > 0
        )
        assert row["fresh_mars_ignition_present"] == str(expected_fresh_mars).lower()
        expected_mars_separating = (
            int(row["mars_to_slow_context_separating_count"]) > 0
            and int(row["mars_to_slow_context_applying_count"]) == 0
            and int(row["mars_to_slow_context_exact_count"]) == 0
            and int(row["mars_to_slow_event_count"]) == 0
        )
        assert row["mars_shock_separating"] == str(expected_mars_separating).lower()
        expected_moon = int(row["moon_to_slow_event_count"]) > 0 or int(row["moon_to_slow_context_count"]) > 0
        assert row["moon_trigger_present"] == str(expected_moon).lower()
        expected_only_moon = (
            expected_moon
            and int(row["non_lunar_fast_to_slow_event_count"]) == 0
            and int(row["non_lunar_fast_to_slow_context_count"]) == 0
        )
        assert row["only_moon_trigger_present"] == str(expected_only_moon).lower()


def test_force_split_flags_json(liberation_package: dict[str, object]) -> None:
    for row in _force_rows(liberation_package):
        payload = json.loads(row["force_split_flags_json"])
        assert set(payload) == {
            "fast_to_slow_loading",
            "fast_to_slow_releasing",
            "fresh_mars_ignition_present",
            "group_counts",
            "mars_shock_separating",
            "moon_trigger_present",
            "only_moon_trigger_present",
            "slow_field_loading",
            "slow_field_releasing",
        }
        for column in BOOLEAN_COLUMNS:
            assert payload[column] == (row[column] == "true")
        for column in [
            "slow_only_event_count",
            "fast_only_event_count",
            "fast_to_slow_event_count",
            "moon_to_slow_event_count",
            "mars_to_slow_event_count",
            "slow_context_count",
            "fast_to_slow_context_count",
            "moon_to_slow_context_count",
            "mars_to_slow_context_count",
        ]:
            assert payload["group_counts"][column] == int(row[column])
        assert json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row["force_split_flags_json"]


def test_july_2026_mars_and_moon_regressions(july_2026_package: dict[str, object]) -> None:
    rows = {row["date_utc"]: row for row in _force_rows(july_2026_package)}
    july_2 = rows["2026-07-02"]
    assert int(july_2["moon_to_slow_event_count"]) > 0
    assert july_2["moon_trigger_present"] == "true"
    assert july_2["slow_field_loading"] == "true"

    july_4 = rows["2026-07-04"]
    assert int(july_4["mars_to_slow_event_count"]) > 0
    assert july_4["fresh_mars_ignition_present"] == "true"

    july_6 = rows["2026-07-06"]
    assert int(july_6["mars_to_slow_event_count"]) == 0
    assert int(july_6["mars_to_slow_context_applying_count"]) == 0
    assert int(july_6["mars_to_slow_context_separating_count"]) > 0
    assert july_6["fresh_mars_ignition_present"] == "false"
    assert july_6["mars_shock_separating"] == "true"


def test_force_split_has_no_forbidden_columns(liberation_package: dict[str, object]) -> None:
    fields, _ = _read_rows(Path(str(liberation_package["daily_force_split_csv_path"])))
    offenders = [
        column
        for column in fields
        for fragment in FORBIDDEN_FORCE_SPLIT_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    assert offenders == []


def test_enriched_and_daily_outputs_are_unchanged(liberation_package: dict[str, object]) -> None:
    enriched_fields, enriched_rows = _read_rows(Path(str(liberation_package["enriched_csv_path"])))
    daily_fields, daily_rows = _read_rows(Path(str(liberation_package["daily_fingerprint_csv_path"])))
    assert len(enriched_rows) == 220
    assert len(daily_rows) == 60
    assert not [column for column in enriched_fields if "force_split" in column]
    assert not [column for column in daily_fields if "force_split" in column]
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
    assert "daily_force_split" not in render_source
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
    covid_rows = _enriched_rows(covid_package)
    assert next(row for row in covid_rows if row["event_label"] == "Mercury LAHIRI_SIDEREAL INGRESS Scorpio TO Libra")[
        "Mercury_vedic_nakshatra_pada"
    ] == "3"
    assert next(row for row in covid_rows if row["event_label"] == "Pluto LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius")[
        "Pluto_vedic_nakshatra_pada"
    ] == "1"
    assert next(row for row in covid_rows if row["event_label"] == "Jupiter LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius")[
        "Jupiter_vedic_nakshatra_pada"
    ] == "1"
    liberation = _enriched_rows(liberation_package)
    assert next(row for row in liberation if row["event_label"] == "Venus TROPICAL INGRESS Aries TO Pisces")[
        "Venus_tropical_longitude"
    ] == "0.0"
    assert next(row for row in liberation if row["event_label"] == "Mercury TROPICAL INGRESS Aries TO Pisces")[
        "Mercury_tropical_longitude"
    ] == "0.0"
    year_2024 = {row["event_id"]: row for row in _enriched_rows(year_2024_package)}
    for event_id, body_a, body_b, aspect in [
        ("APSV2_4BFC2E33D1BB033F93B5", "Mercury", "Rahu", "TRINE"),
        ("APSV2_DEB4DF4687FAF39E3234", "Mercury", "Rahu", "CONJUNCTION"),
    ]:
        match = next(
            item
            for item in json.loads(year_2024[event_id]["active_context_aspects_json"])
            if {item["body_a"], item["body_b"]} == {body_a, body_b} and item["aspect"] == aspect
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
        ("july_2026_package", 19),
    ],
)
def test_whole_file_acceptance_audits(request: pytest.FixtureRequest, fixture_name: str, expected_days: int) -> None:
    package = request.getfixturevalue(fixture_name)
    force_rows = _force_rows(package)
    assert len(force_rows) == expected_days
    assert {row["force_split_schema"] for row in force_rows} == {DAILY_FORCE_SPLIT_SCHEMA}
    assert {row["force_split_version"] for row in force_rows} == {DAILY_FORCE_SPLIT_VERSION}
    for row in force_rows:
        json.loads(row["force_split_flags_json"])
    validate_daily_force_split_export(Path(str(package["enriched_csv_path"])), Path(str(package["daily_force_split_csv_path"])))


def test_force_split_determinism(tmp_path: Path) -> None:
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

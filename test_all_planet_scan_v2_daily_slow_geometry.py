from __future__ import annotations

import csv
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from all_planet_scan_v2 import (
    AllPlanetScanV2Config,
    ASPECTS,
    PositionCache,
    canonical_separation,
    jd_from_datetime,
)
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package, canonical_enriched_hash
from all_planet_scan_v2_daily_fingerprint import canonical_daily_fingerprint_hash
from all_planet_scan_v2_daily_force_split import canonical_daily_force_split_hash
from all_planet_scan_v2_daily_storm_gate import canonical_daily_storm_gate_hash
from all_planet_scan_v2_daily_slow_geometry import (
    DAILY_SLOW_GEOMETRY_COLUMNS,
    DAILY_SLOW_GEOMETRY_SCHEMA,
    DAILY_SLOW_GEOMETRY_VERSION,
    FORBIDDEN_SLOW_GEOMETRY_COLUMN_FRAGMENTS,
    SLOW_BODIES,
    build_daily_slow_geometry_export,
    canonical_daily_slow_geometry_hash,
    validate_daily_slow_geometry_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
YEAR_2024_START = date(2024, 1, 1)
YEAR_2024_END = date(2024, 12, 31)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 3)
PEAK_2026_START = date(2026, 7, 10)
PEAK_2026_END = date(2026, 7, 26)

SLOW_ORDER = ["Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu"]
ASPECT_NAMES = set(ASPECTS)
PHASES = {"APPLYING", "EXACT", "SEPARATING"}
TRIANGLE_COLUMNS = [
    ("uranus_neptune_sextile_orb", "uranus_neptune_sextile_phase"),
    ("neptune_pluto_sextile_orb", "neptune_pluto_sextile_phase"),
    ("uranus_pluto_trine_orb", "uranus_pluto_trine_phase"),
]


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path_factory.mktemp("slow_geom_liberation"))
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(COVID_START, COVID_END, storage_root=tmp_path_factory.mktemp("slow_geom_covid"))
    )


@pytest.fixture(scope="module")
def year_2024_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(YEAR_2024_START, YEAR_2024_END, storage_root=tmp_path_factory.mktemp("slow_geom_2024"))
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(JULY_2026_START, JULY_2026_END, storage_root=tmp_path_factory.mktemp("slow_geom_july_2026"))
    )


@pytest.fixture(scope="module")
def peak_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(PEAK_2026_START, PEAK_2026_END, storage_root=tmp_path_factory.mktemp("slow_geom_peak_2026"))
    )


def _enriched_rows(package: dict[str, object]) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package["enriched_csv_path"])))
    return rows


def _slow_rows(package: dict[str, object]) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package["daily_slow_geometry_csv_path"])))
    return rows


def _date_range(start: date, end: date) -> list[str]:
    days = []
    current = start
    while current <= end:
        days.append(current.isoformat())
        current += timedelta(days=1)
    return days


def _row_by_date(rows: list[dict[str, str]], day: str) -> dict[str, str]:
    matches = [row for row in rows if row["date_utc"] == day]
    assert len(matches) == 1
    return matches[0]


def _snapshot_jd(day: str) -> float:
    return jd_from_datetime(datetime.fromisoformat(day + "T12:00:00+00:00"))


def _orb(cache: PositionCache, day: str, body_a: str, body_b: str, target: float, offset_seconds: int = 0) -> float:
    jd = _snapshot_jd(day) + offset_seconds / 86400.0
    pos_a = cache.position(body_a, jd).longitude
    pos_b = cache.position(body_b, jd).longitude
    return abs(canonical_separation(pos_a, pos_b) - target)


def _independent_phase(cache: PositionCache, day: str, body_a: str, body_b: str, target: float) -> str:
    before = _orb(cache, day, body_a, body_b, target, -60)
    center = _orb(cache, day, body_a, body_b, target, 0)
    after = _orb(cache, day, body_a, body_b, target, 60)
    if center <= 0.03 + 1e-12:
        return "EXACT"
    if before > center > after:
        return "APPLYING"
    if before < center < after:
        return "SEPARATING"
    return "APPLYING" if after < before else "SEPARATING"


def test_slow_geometry_module_versions() -> None:
    assert DAILY_SLOW_GEOMETRY_SCHEMA == "APS_DAILY_SLOW_GEOMETRY_V0_1"
    assert DAILY_SLOW_GEOMETRY_VERSION == "0.1.0"
    assert SLOW_BODIES == tuple(SLOW_ORDER)


@pytest.mark.parametrize(
    ("fixture_name", "expected_enriched", "expected_days", "start", "end"),
    [
        ("liberation_package", 220, 60, "2025-02-15", "2025-04-15"),
        ("covid_package", 1022, 274, "2019-11-01", "2020-07-31"),
        ("year_2024_package", 1382, 366, "2024-01-01", "2024-12-31"),
    ],
)
def test_slow_geometry_date_coverage(
    request: pytest.FixtureRequest,
    fixture_name: str,
    expected_enriched: int,
    expected_days: int,
    start: str,
    end: str,
) -> None:
    package = request.getfixturevalue(fixture_name)
    rows = _slow_rows(package)
    assert len(_enriched_rows(package)) == expected_enriched
    assert len(rows) == expected_days
    assert [row["date_utc"] for row in rows] == _date_range(date.fromisoformat(start), date.fromisoformat(end))
    assert rows[0]["date_utc"] == start
    assert rows[-1]["date_utc"] == end
    assert len({row["date_utc"] for row in rows}) == expected_days


def test_july_2026_outer_triangle_geometry(july_2026_package: dict[str, object]) -> None:
    rows = _slow_rows(july_2026_package)
    assert len(rows) == 9
    for row in rows:
        for orb_column, phase_column in TRIANGLE_COLUMNS:
            assert row[orb_column] != ""
            assert row[phase_column] in PHASES
    july_2 = _row_by_date(rows, "2026-07-02")
    assert float(july_2["uranus_neptune_sextile_orb"]) == pytest.approx(0.64, abs=0.05)
    assert float(july_2["neptune_pluto_sextile_orb"]) == pytest.approx(0.44, abs=0.05)
    assert float(july_2["uranus_pluto_trine_orb"]) == pytest.approx(1.08, abs=0.05)
    assert july_2["outer_triangle_active_3deg"] == "true"
    assert july_2["outer_triangle_active_2deg"] == "true"
    assert july_2["outer_triangle_active_1_5deg"] == "true"
    assert july_2["outer_triangle_active_1deg"] == "false"
    assert july_2["outer_triangle_tightness_band"] == "VERY_TIGHT_1_5D"


def test_outer_triangle_peak_window(peak_2026_package: dict[str, object]) -> None:
    rows = _slow_rows(peak_2026_package)
    assert len(rows) == 17
    assert any(row["outer_triangle_active_0_5deg"] == "true" for row in rows)
    assert any(row["outer_triangle_tightness_band"] == "PEAK_0_5D" for row in rows)
    for row in rows:
        for _, phase_column in TRIANGLE_COLUMNS:
            assert row[phase_column] in PHASES


def test_no_fast_planets_in_slow_geometry_columns(liberation_package: dict[str, object]) -> None:
    fields, _ = _read_rows(Path(str(liberation_package["daily_slow_geometry_csv_path"])))
    offenders = [column for column in fields for body in ["Sun", "Moon", "Mercury", "Venus", "Mars"] if body in column]
    assert offenders == []


def test_required_slow_body_longitude_columns(liberation_package: dict[str, object]) -> None:
    rows = _slow_rows(liberation_package)
    for row in rows:
        for body in SLOW_ORDER:
            for suffix in ["tropical_longitude", "sidereal_lahiri_longitude", "longitude_speed"]:
                assert row[f"{body}_{suffix}"] != ""
                float(row[f"{body}_{suffix}"])
            assert row[f"{body}_retrograde"] in {"TRUE", "FALSE"}


def test_rahu_ketu_antipodality(liberation_package: dict[str, object], covid_package: dict[str, object], year_2024_package: dict[str, object]) -> None:
    for package in [liberation_package, covid_package, year_2024_package]:
        for row in _slow_rows(package):
            assert canonical_separation(float(row["Ketu_tropical_longitude"]), float(row["Rahu_tropical_longitude"]) + 180.0) <= 1e-8
            assert canonical_separation(float(row["Ketu_sidereal_lahiri_longitude"]), float(row["Rahu_sidereal_lahiri_longitude"]) + 180.0) <= 1e-8


def test_slow_geometry_pairs_json_contract(liberation_package: dict[str, object]) -> None:
    order = {body: index for index, body in enumerate(SLOW_ORDER)}
    for row in _slow_rows(liberation_package):
        records = json.loads(row["slow_geometry_pairs_json"])
        assert isinstance(records, list)
        assert records == sorted(records, key=lambda item: (order[item["body_a"]], order[item["body_b"]], float(item["target_degrees"])))
        for record in records:
            assert set(record) == {"body_a", "body_b", "aspect", "target_degrees", "orb_degrees", "phase"}
            assert record["body_a"] in SLOW_ORDER
            assert record["body_b"] in SLOW_ORDER
            assert order[record["body_a"]] < order[record["body_b"]]
            assert record["aspect"] in ASPECT_NAMES
            assert record["phase"] in PHASES
            assert float(record["orb_degrees"]) <= 3.0 + 1e-9


def test_pair_counts_and_tightest_pair_consistency(liberation_package: dict[str, object]) -> None:
    for row in _slow_rows(liberation_package):
        records = json.loads(row["slow_geometry_pairs_json"])
        assert int(row["slow_pair_count_within_3deg"]) == sum(float(record["orb_degrees"]) <= 3.0 + 1e-9 for record in records)
        assert int(row["slow_pair_count_within_2deg"]) == sum(float(record["orb_degrees"]) <= 2.0 + 1e-9 for record in records)
        assert int(row["slow_pair_count_within_1_5deg"]) == sum(float(record["orb_degrees"]) <= 1.5 + 1e-9 for record in records)
        assert int(row["slow_pair_count_within_1deg"]) == sum(float(record["orb_degrees"]) <= 1.0 + 1e-9 for record in records)
        assert int(row["slow_pair_count_within_0_5deg"]) == sum(float(record["orb_degrees"]) <= 0.5 + 1e-9 for record in records)
        phases = [record["phase"] for record in records]
        assert int(row["slow_pair_applying_count"]) == phases.count("APPLYING")
        assert int(row["slow_pair_exact_count"]) == phases.count("EXACT")
        assert int(row["slow_pair_separating_count"]) == phases.count("SEPARATING")
        if records:
            tightest = min(records, key=lambda record: float(record["orb_degrees"]))
            assert row["tightest_slow_pair"] == f"{tightest['body_a']}|{tightest['body_b']}"
            assert row["tightest_slow_pair_aspect"] == tightest["aspect"]
            assert float(row["tightest_slow_pair_orb"]) == pytest.approx(float(tightest["orb_degrees"]))
            assert row["tightest_slow_pair_phase"] == tightest["phase"]
        else:
            assert row["tightest_slow_pair"] == ""
            assert row["tightest_slow_pair_aspect"] == ""
            assert row["tightest_slow_pair_orb"] == ""
            assert row["tightest_slow_pair_phase"] == ""


def test_outer_triangle_consistency(july_2026_package: dict[str, object], liberation_package: dict[str, object]) -> None:
    for package in [july_2026_package, liberation_package]:
        for row in _slow_rows(package):
            orbs = [
                float(row["uranus_neptune_sextile_orb"]),
                float(row["neptune_pluto_sextile_orb"]),
                float(row["uranus_pluto_trine_orb"]),
            ]
            max_orb = max(orbs)
            assert float(row["outer_triangle_max_orb"]) == pytest.approx(max_orb)
            assert float(row["outer_triangle_mean_orb"]) == pytest.approx(sum(orbs) / 3.0)
            assert row["outer_triangle_active_3deg"] == str(all(orb <= 3.0 + 1e-9 for orb in orbs)).lower()
            assert row["outer_triangle_active_2deg"] == str(all(orb <= 2.0 + 1e-9 for orb in orbs)).lower()
            assert row["outer_triangle_active_1_5deg"] == str(all(orb <= 1.5 + 1e-9 for orb in orbs)).lower()
            assert row["outer_triangle_active_1deg"] == str(all(orb <= 1.0 + 1e-9 for orb in orbs)).lower()
            assert row["outer_triangle_active_0_5deg"] == str(all(orb <= 0.5 + 1e-9 for orb in orbs)).lower()
            phases = [row["uranus_neptune_sextile_phase"], row["neptune_pluto_sextile_phase"], row["uranus_pluto_trine_phase"]]
            assert row["outer_triangle_all_applying"] == str(all(phase == "APPLYING" for phase in phases)).lower()
            assert row["outer_triangle_any_exact"] == str(any(phase == "EXACT" for phase in phases)).lower()
            if max_orb > 3.0:
                expected = "NONE"
            elif max_orb > 2.0:
                expected = "WIDE_3D"
            elif max_orb > 1.5:
                expected = "TIGHT_2D"
            elif max_orb > 1.0:
                expected = "VERY_TIGHT_1_5D"
            elif max_orb > 0.5:
                expected = "EXTREME_1D"
            else:
                expected = "PEAK_0_5D"
            assert row["outer_triangle_tightness_band"] == expected


def test_phase_sanity_with_direct_swiss(july_2026_package: dict[str, object]) -> None:
    cache = PositionCache()
    row = _row_by_date(_slow_rows(july_2026_package), "2026-07-02")
    for body_a, body_b, aspect, phase_column in [
        ("Uranus", "Neptune", 60.0, "uranus_neptune_sextile_phase"),
        ("Neptune", "Pluto", 60.0, "neptune_pluto_sextile_phase"),
        ("Uranus", "Pluto", 120.0, "uranus_pluto_trine_phase"),
    ]:
        assert row[phase_column] == _independent_phase(cache, "2026-07-02", body_a, body_b, aspect)


def test_slow_geometry_has_no_forbidden_columns(liberation_package: dict[str, object]) -> None:
    fields, _ = _read_rows(Path(str(liberation_package["daily_slow_geometry_csv_path"])))
    offenders = [
        column
        for column in fields
        for fragment in FORBIDDEN_SLOW_GEOMETRY_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    assert offenders == []


def test_existing_outputs_remain_separate(liberation_package: dict[str, object]) -> None:
    enriched_fields, enriched_rows = _read_rows(Path(str(liberation_package["enriched_csv_path"])))
    daily_fields, daily_rows = _read_rows(Path(str(liberation_package["daily_fingerprint_csv_path"])))
    force_fields, force_rows = _read_rows(Path(str(liberation_package["daily_force_split_csv_path"])))
    storm_fields, storm_rows = _read_rows(Path(str(liberation_package["daily_storm_gate_csv_path"])))
    assert len(enriched_rows) == 220
    assert len(daily_rows) == 60
    assert len(force_rows) == 60
    assert len(storm_rows) == 60
    assert not [column for column in enriched_fields if "slow_geometry" in column]
    assert not [column for column in daily_fields if "slow_geometry" in column]
    assert not [column for column in force_fields if "slow_geometry" in column]
    assert not [column for column in storm_fields if "slow_geometry" in column]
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
    assert "daily_slow_geometry" not in render_source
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
        ("july_2026_package", 9),
        ("peak_2026_package", 17),
    ],
)
def test_whole_file_acceptance_audits(request: pytest.FixtureRequest, fixture_name: str, expected_days: int) -> None:
    package = request.getfixturevalue(fixture_name)
    rows = _slow_rows(package)
    assert len(rows) == expected_days
    assert {row["slow_geometry_schema"] for row in rows} == {DAILY_SLOW_GEOMETRY_SCHEMA}
    assert {row["slow_geometry_version"] for row in rows} == {DAILY_SLOW_GEOMETRY_VERSION}
    for row in rows:
        json.loads(row["slow_geometry_pairs_json"])
    validate_daily_slow_geometry_export(Path(str(package["daily_slow_geometry_csv_path"])))


def test_build_slow_geometry_export_standalone(tmp_path: Path) -> None:
    output = tmp_path / "slow_geometry.csv"
    result = build_daily_slow_geometry_export("2025-02-15T00:00:00Z", "2025-02-16T23:59:59Z", output)
    assert result["daily_slow_geometry_row_count"] == 2
    assert output.exists()
    validate_daily_slow_geometry_export(output)


def test_slow_geometry_determinism(tmp_path: Path) -> None:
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
    assert canonical_daily_storm_gate_hash(first["daily_storm_gate_csv_path"]) == canonical_daily_storm_gate_hash(
        second["daily_storm_gate_csv_path"]
    )
    assert canonical_daily_slow_geometry_hash(first["daily_slow_geometry_csv_path"]) == canonical_daily_slow_geometry_hash(
        second["daily_slow_geometry_csv_path"]
    )

from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package, canonical_enriched_hash
from all_planet_scan_v2_daily_fingerprint import canonical_daily_fingerprint_hash
from all_planet_scan_v2_daily_force_split import canonical_daily_force_split_hash
from all_planet_scan_v2_daily_slow_geometry import canonical_daily_slow_geometry_hash
from all_planet_scan_v2_daily_layer_matrix import canonical_daily_layer_matrix_hash
from all_planet_scan_v2_daily_sequence_anchor import canonical_daily_sequence_anchor_hash
from all_planet_scan_v2_natal_chart_registry import build_natal_chart_registry
from all_planet_scan_v2_daily_receiver_hits import (
    DAILY_RECEIVER_HITS_COLUMNS,
    DAILY_RECEIVER_HITS_SCHEMA,
    DAILY_RECEIVER_HITS_VERSION,
    FORBIDDEN_RECEIVER_HITS_COLUMN_FRAGMENTS,
    RECEIVER_HIT_ORB_DEGREES,
    RECEIVER_POINT_CATEGORIES,
    RECEIVER_POINT_ORDER,
    TRANSIT_BODY_ORDER,
    build_daily_receiver_hits_from_enriched_rows,
    calculate_natal_receiver_points,
    canonical_daily_receiver_hits_hash,
    validate_daily_receiver_hits_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
MARCH_JULY_2026_START = date(2026, 3, 20)
MARCH_JULY_2026_END = date(2026, 7, 15)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 26)

CHART_IDS = [
    "SOX_INDEX_1993_12_01_09_30_ET",
    "SOXX_ETF_2001_07_10_12_00_ET",
    "SOXX_ETF_2001_07_10_09_30_ET",
    "SOXX_ETF_2001_07_10_16_00_ET",
]
SOXX_12 = "SOXX_ETF_2001_07_10_12_00_ET"
ALLOWED_PHASES = {"APPLYING", "EXACT", "SEPARATING"}
ALLOWED_ASPECTS = {"CONJUNCTION", "SEXTILE", "SQUARE", "TRINE", "OPPOSITION"}
HIT_KEYS = {
    "event_id",
    "event_time_utc",
    "event_label",
    "chart_id",
    "transit_body",
    "receiver_point",
    "receiver_category",
    "aspect",
    "target_degrees",
    "orb_degrees",
    "phase",
    "transit_sidereal_lahiri_longitude",
    "natal_sidereal_lahiri_longitude",
}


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


def _receiver_by_key(rows: list[dict[str, str]]) -> dict[tuple[str, str], dict[str, str]]:
    return {(row["date_utc"], row["chart_id"]): row for row in rows}


def _hits(row: dict[str, str]) -> list[dict[str, object]]:
    return json.loads(row["receiver_hits_json"])


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _int(row: dict[str, str], column: str) -> int:
    return int(row.get(column, "0") or "0")


def _float(row: dict[str, str], column: str) -> float | None:
    value = row.get(column, "")
    return None if value == "" else float(value)


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            LIBERATION_START,
            LIBERATION_END,
            storage_root=tmp_path_factory.mktemp("receiver_hits_liberation"),
        )
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(COVID_START, COVID_END, storage_root=tmp_path_factory.mktemp("receiver_hits_covid"))
    )


@pytest.fixture(scope="module")
def march_july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            MARCH_JULY_2026_START,
            MARCH_JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("receiver_hits_march_july_2026"),
        )
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            JULY_2026_START,
            JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("receiver_hits_july_2026"),
        )
    )


def test_receiver_hits_module_versions() -> None:
    assert DAILY_RECEIVER_HITS_SCHEMA == "APS_DAILY_NATAL_RECEIVER_HITS_V0_1"
    assert DAILY_RECEIVER_HITS_VERSION == "0.1.0"
    assert RECEIVER_HIT_ORB_DEGREES == 1.0


def test_registry_validation_for_receiver_hits() -> None:
    rows = build_natal_chart_registry()
    assert [row["chart_id"] for row in rows] == CHART_IDS
    assert len({row["chart_id"] for row in rows}) == 4
    by_id = {row["chart_id"]: row for row in rows}
    assert by_id[SOXX_12]["primary_working_candidate"] == "TRUE"
    assert by_id["SOXX_ETF_2001_07_10_09_30_ET"]["primary_working_candidate"] == "FALSE"
    assert by_id["SOXX_ETF_2001_07_10_16_00_ET"]["primary_working_candidate"] == "FALSE"
    for row in rows:
        receiver_payload = json.loads(row["receiver_points_enabled_json"])
        prohibited_payload = json.loads(row["prohibited_methods_json"])
        assert receiver_payload["moon"]["status"] == "CANDIDATE_ONLY"
        assert receiver_payload["angles"]["status"] == "CANDIDATE_ONLY"
        assert receiver_payload["houses"]["status"] == "PROHIBITED"
        for prohibited in ["houses", "dashas", "full_shadbala", "vargas"]:
            assert prohibited in prohibited_payload["prohibited_until_verified_time"]


def test_missing_required_registry_column_fails() -> None:
    registry = build_natal_chart_registry()
    broken_registry = [{key: value for key, value in row.items() if key != "event_datetime_utc"} for row in registry]
    with pytest.raises(ValueError, match="event_datetime_utc"):
        build_daily_receiver_hits_from_enriched_rows([], broken_registry, "2025-02-15T00:00:00Z", "2025-02-15T23:59:59Z")


def test_missing_required_enriched_column_fails() -> None:
    row = {
        "schema_version": "APS_RAW_V2_3",
        "scanner_version": "2.0.7",
        "export_schema_version": "APS_ENRICHED_V0_2",
        "scan_start_utc": "2025-02-15T00:00:00Z",
        "scan_end_utc": "2025-02-15T23:59:59Z",
        "event_id": "TEST",
        "event_time_utc": "2025-02-15T12:00:00Z",
        "event_label": "TEST",
    }
    with pytest.raises(ValueError, match="Sun_sidereal_longitude"):
        build_daily_receiver_hits_from_enriched_rows([row], build_natal_chart_registry(), "2025-02-15T00:00:00Z", "2025-02-15T23:59:59Z")


def test_soxx_12_natal_spot_checks() -> None:
    registry = {row["chart_id"]: row for row in build_natal_chart_registry()}
    points = calculate_natal_receiver_points(registry[SOXX_12])
    assert abs(points["Moon"]["longitude"] - 319.9113) <= 0.05
    assert abs(points["ASC"]["longitude"] - 159.8048) <= 0.20
    assert abs(points["MC"]["longitude"] - 70.3799) <= 0.20
    points_930 = calculate_natal_receiver_points(registry["SOXX_ETF_2001_07_10_09_30_ET"])
    points_1600 = calculate_natal_receiver_points(registry["SOXX_ETF_2001_07_10_16_00_ET"])
    assert abs(points["ASC"]["longitude"] - points_930["ASC"]["longitude"]) > 10.0
    assert abs(points["MC"]["longitude"] - points_1600["MC"]["longitude"]) > 10.0


@pytest.mark.parametrize(
    ("fixture_name", "expected_events", "expected_days"),
    [
        ("liberation_package", 220, 60),
        ("covid_package", 1022, 274),
        ("march_july_2026_package", 449, 118),
        ("july_2026_package", 121, 32),
    ],
)
def test_receiver_hit_date_coverage(
    request: pytest.FixtureRequest,
    fixture_name: str,
    expected_events: int,
    expected_days: int,
) -> None:
    package = request.getfixturevalue(fixture_name)
    receiver_rows = _rows(package, "daily_receiver_hits_csv_path")
    enriched_rows = _rows(package, "enriched_csv_path")
    assert len(enriched_rows) == expected_events
    assert len(receiver_rows) == expected_days * 4
    assert len({(row["date_utc"], row["chart_id"]) for row in receiver_rows}) == len(receiver_rows)
    for day in sorted({row["date_utc"] for row in receiver_rows}):
        assert [row["chart_id"] for row in receiver_rows if row["date_utc"] == day] == CHART_IDS


def test_receiver_hits_json_counts_top_hit_and_summary(liberation_package: dict[str, object]) -> None:
    for row in _rows(liberation_package, "daily_receiver_hits_csv_path"):
        hits = _hits(row)
        assert _int(row, "receiver_hit_count") == len(hits)
        assert _int(row, "receiver_applying_count") + _int(row, "receiver_exact_count") + _int(row, "receiver_separating_count") == len(hits)
        previous_key = None
        for hit in hits:
            assert set(hit) == HIT_KEYS
            assert hit["chart_id"] == row["chart_id"]
            assert hit["transit_body"] in TRANSIT_BODY_ORDER
            assert hit["receiver_point"] in RECEIVER_POINT_ORDER
            assert hit["receiver_category"] == RECEIVER_POINT_CATEGORIES[hit["receiver_point"]]
            assert hit["aspect"] in ALLOWED_ASPECTS
            assert hit["phase"] in ALLOWED_PHASES
            assert float(hit["orb_degrees"]) <= RECEIVER_HIT_ORB_DEGREES + 1e-12
            sort_key = (
                hit["event_time_utc"],
                hit["event_id"],
                TRANSIT_BODY_ORDER.index(hit["transit_body"]),
                RECEIVER_POINT_ORDER.index(hit["receiver_point"]),
                float(hit["target_degrees"]),
                float(hit["orb_degrees"]),
            )
            assert previous_key is None or previous_key <= sort_key
            previous_key = sort_key

        for category, column in {
            "ANGLE": "angle_hit_count",
            "MOON": "moon_hit_count",
            "VISIBILITY": "visibility_hit_count",
            "COMPUTATION": "computation_hit_count",
            "VALUE": "value_hit_count",
            "FORCE": "force_hit_count",
            "EXPANSION": "expansion_hit_count",
            "RESTRICTION": "restriction_hit_count",
            "DISCONTINUITY": "discontinuity_hit_count",
            "CLARITY": "clarity_hit_count",
            "CONCENTRATION": "concentration_hit_count",
            "NODE": "node_hit_count",
        }.items():
            assert _int(row, column) == sum(hit["receiver_category"] == category for hit in hits)

        summary = json.loads(row["receiver_summary_json"])
        assert summary["receiver_hit_count"] == len(hits)
        assert summary["category_counts"]["ANGLE"] == _int(row, "angle_hit_count")
        assert summary["transit_group_counts"]["fast"] == _int(row, "transit_fast_hit_count")
        assert summary["transit_group_counts"]["non_lunar_fast"] == _int(row, "transit_non_lunar_fast_hit_count")
        assert summary["transit_group_counts"]["slow"] == _int(row, "transit_slow_hit_count")
        assert summary["transit_group_counts"]["outer"] == _int(row, "transit_outer_hit_count")
        assert summary["transit_group_counts"]["node"] == _int(row, "transit_node_hit_count")
        assert json.dumps(summary, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row["receiver_summary_json"]

        if hits:
            top = min(hits, key=lambda hit: float(hit["orb_degrees"]))
            assert row["top_receiver_hit"] == f'{top["transit_body"]} {top["aspect"]} {top["receiver_point"]}'
            assert row["top_receiver_event_id"] == top["event_id"]
            assert row["top_receiver_transit_body"] == top["transit_body"]
            assert row["top_receiver_point"] == top["receiver_point"]
            assert row["top_receiver_aspect"] == top["aspect"]
            assert float(row["top_receiver_orb"]) == float(top["orb_degrees"])
            assert row["top_receiver_phase"] == top["phase"]
            assert row["top_receiver_category"] == top["receiver_category"]
        else:
            assert row["top_receiver_hit"] == ""
            assert row["top_receiver_orb"] == ""


def test_liberation_soxx_12_moon_mc_spot_check(liberation_package: dict[str, object]) -> None:
    rows = _receiver_by_key(_rows(liberation_package, "daily_receiver_hits_csv_path"))
    row = rows[("2025-04-04", SOXX_12)]
    hits = _hits(row)
    assert _int(row, "receiver_hit_count") > 0
    assert any(
        hit["transit_body"] == "Moon"
        and hit["receiver_point"] == "MC"
        and hit["aspect"] == "CONJUNCTION"
        and float(hit["orb_degrees"]) <= 0.10
        for hit in hits
    )


def test_covid_soxx_12_spot_checks(covid_package: dict[str, object]) -> None:
    rows = _receiver_by_key(_rows(covid_package, "daily_receiver_hits_csv_path"))
    march_19 = _hits(rows[("2020-03-19", SOXX_12)])
    assert any(
        hit["receiver_point"] == "MC"
        and hit["transit_body"] in {"Rahu", "Ketu", "Uranus"}
        and float(hit["orb_degrees"]) <= 0.15
        for hit in march_19
    )
    march_23 = _hits(rows[("2020-03-23", SOXX_12)])
    assert any(
        hit["receiver_point"] == "ASC"
        and (hit["transit_body"] in {"Rahu", "Ketu", "Sun"} or hit["receiver_category"] == "ANGLE")
        and float(hit["orb_degrees"]) <= 0.25
        for hit in march_23
    )


def test_july_2026_soxx_12_spot_checks(july_2026_package: dict[str, object]) -> None:
    rows = _receiver_by_key(_rows(july_2026_package, "daily_receiver_hits_csv_path"))
    july_2 = rows[("2026-07-02", SOXX_12)]
    july_4 = rows[("2026-07-04", SOXX_12)]
    july_6 = rows[("2026-07-06", SOXX_12)]
    assert _int(july_2, "receiver_hit_count") > 0
    assert _int(july_2, "angle_hit_count") > 0 or _int(july_2, "clarity_hit_count") > 0 or _int(july_2, "discontinuity_hit_count") > 0
    assert any(
        hit["transit_body"] in {"Mars", "Uranus"}
        and (hit["receiver_point"] in {"ASC", "MC"} or hit["receiver_category"] in {"ANGLE", "DISCONTINUITY", "FORCE"})
        for hit in _hits(july_4)
    )
    assert _int(july_4, "receiver_hit_count") > 0
    assert _int(july_6, "receiver_hit_count") > 0


def test_candidate_metadata_preserved(liberation_package: dict[str, object]) -> None:
    for day in sorted({row["date_utc"] for row in _rows(liberation_package, "daily_receiver_hits_csv_path")}):
        rows = [row for row in _rows(liberation_package, "daily_receiver_hits_csv_path") if row["date_utc"] == day]
        assert [row["chart_id"] for row in rows] == CHART_IDS
        by_id = {row["chart_id"]: row for row in rows}
        assert by_id[SOXX_12]["candidate_priority"] == "1"
        assert by_id[SOXX_12]["primary_working_candidate"] == "TRUE"
        assert by_id["SOXX_ETF_2001_07_10_09_30_ET"]["primary_working_candidate"] == "FALSE"
        assert by_id["SOXX_ETF_2001_07_10_16_00_ET"]["primary_working_candidate"] == "FALSE"


def test_receiver_hits_no_forbidden_columns(liberation_package: dict[str, object]) -> None:
    fields = _fields(liberation_package, "daily_receiver_hits_csv_path")
    assert fields == DAILY_RECEIVER_HITS_COLUMNS
    offenders = [
        column
        for column in fields
        for fragment in FORBIDDEN_RECEIVER_HITS_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    assert offenders == []
    assert [column for column in fields if "SOX" in column.upper()] == []


def test_existing_outputs_and_app_download_boundary(liberation_package: dict[str, object]) -> None:
    assert len(_rows(liberation_package, "enriched_csv_path")) == 220
    assert len(_rows(liberation_package, "daily_fingerprint_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_force_split_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_slow_geometry_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_layer_matrix_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_sequence_anchor_csv_path")) == 60
    for key in [
        "enriched_csv_path",
        "daily_fingerprint_csv_path",
        "daily_force_split_csv_path",
        "daily_slow_geometry_csv_path",
        "daily_storm_gate_csv_path",
        "daily_layer_matrix_csv_path",
        "daily_sequence_anchor_csv_path",
    ]:
        assert "receiver_hits_schema" not in _fields(liberation_package, key)

    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source
    assert "daily_receiver_hits" not in render_source
    assert "_validated_all_planet_v2_download_payload(result)" in render_source


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package", "march_july_2026_package", "july_2026_package"])
def test_receiver_hits_whole_file_validation(request: pytest.FixtureRequest, fixture_name: str) -> None:
    package = request.getfixturevalue(fixture_name)
    result = validate_daily_receiver_hits_export(
        package["enriched_csv_path"],
        package["natal_chart_registry_csv_path"],
        package["daily_receiver_hits_csv_path"],
    )
    assert result["daily_receiver_hits_row_count"] == len(_rows(package, "daily_receiver_hits_csv_path"))


def test_receiver_hits_determinism(tmp_path: Path) -> None:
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
    assert canonical_daily_sequence_anchor_hash(first["daily_sequence_anchor_csv_path"]) == canonical_daily_sequence_anchor_hash(
        second["daily_sequence_anchor_csv_path"]
    )
    assert canonical_daily_receiver_hits_hash(first["daily_receiver_hits_csv_path"]) == canonical_daily_receiver_hits_hash(
        second["daily_receiver_hits_csv_path"]
    )

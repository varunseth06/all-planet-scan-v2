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
from all_planet_scan_v2_daily_layer_matrix import canonical_daily_layer_matrix_hash
from all_planet_scan_v2_daily_sequence_anchor import canonical_daily_sequence_anchor_hash
from all_planet_scan_v2_daily_receiver_hits import canonical_daily_receiver_hits_hash
from all_planet_scan_v2_daily_receiver_matrix import (
    DAILY_RECEIVER_MATRIX_COLUMNS,
    DAILY_RECEIVER_MATRIX_SCHEMA,
    DAILY_RECEIVER_MATRIX_VERSION,
    FORBIDDEN_RECEIVER_MATRIX_COLUMN_FRAGMENTS,
    RECEIVER_MATRIX_CLASS_VALUES,
    RECEIVER_MATRIX_LAYER_COPY_FIELDS,
    RECEIVER_MATRIX_RECEIVER_COPY_FIELDS,
    RECEIVER_MATRIX_SEQUENCE_COPY_FIELDS,
    build_daily_receiver_matrix,
    canonical_daily_receiver_matrix_hash,
    validate_daily_receiver_matrix_export,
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


def _int(row: dict[str, str], column: str) -> int:
    return int(row.get(column, "0") or "0")


def _matrix_by_key(rows: list[dict[str, str]]) -> dict[tuple[str, str], dict[str, str]]:
    return {(row["date_utc"], row["chart_id"]): row for row in rows}


def _by_date(rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    return {row["date_utc"]: row for row in rows}


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            LIBERATION_START,
            LIBERATION_END,
            storage_root=tmp_path_factory.mktemp("receiver_matrix_liberation"),
        )
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(COVID_START, COVID_END, storage_root=tmp_path_factory.mktemp("receiver_matrix_covid"))
    )


@pytest.fixture(scope="module")
def march_july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            MARCH_JULY_2026_START,
            MARCH_JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("receiver_matrix_march_july_2026"),
        )
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            JULY_2026_START,
            JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("receiver_matrix_july_2026"),
        )
    )


def _minimal_layer(day: str = "2099-01-01") -> dict[str, str]:
    row = {
        "layer_matrix_schema": "APS_DAILY_LAYER_MATRIX_V0_1",
        "layer_matrix_version": "0.1.0",
        "date_utc": day,
        "source_schema_version": "APS_RAW_V2_3",
        "source_scanner_version": "2.0.7",
        "source_export_schema_version": "APS_ENRICHED_V0_2",
        "scan_start_utc": f"{day}T00:00:00Z",
        "scan_end_utc": f"{day}T23:59:59Z",
    }
    for field in RECEIVER_MATRIX_LAYER_COPY_FIELDS:
        row[field] = "false" if field.endswith("_present") or field.endswith("_loading") or field.endswith("_releasing") or field.startswith("outer_triangle_active") or field == "outer_triangle_all_applying" else "0"
    row.update(
        {
            "matrix_evidence_class": "QUIET",
            "daily_state": "QUIET",
            "mars_layer_status": "NONE",
            "moon_layer_status": "NONE",
            "outer_triangle_tightness_band": "NONE",
            "outer_triangle_max_orb": "",
        }
    )
    return row


def _minimal_sequence(day: str = "2099-01-01") -> dict[str, str]:
    row = {
        "sequence_anchor_schema": "APS_DAILY_SEQUENCE_ANCHOR_V0_1",
        "sequence_anchor_version": "0.1.0",
        "date_utc": day,
        "source_schema_version": "APS_RAW_V2_3",
        "source_scanner_version": "2.0.7",
        "source_export_schema_version": "APS_ENRICHED_V0_2",
        "scan_start_utc": f"{day}T00:00:00Z",
        "scan_end_utc": f"{day}T23:59:59Z",
        "source_layer_matrix_schema": "APS_DAILY_LAYER_MATRIX_V0_1",
        "source_layer_matrix_version": "0.1.0",
    }
    for field in RECEIVER_MATRIX_SEQUENCE_COPY_FIELDS:
        row[field] = ""
    row.update(
        {
            "active_sequence_present": "false",
            "sequence_stage": "NONE",
            "primary_anchor_type": "NONE",
            "active_anchor_types_json": "[]",
            "carry_forward_active": "false",
        }
    )
    return row


def _minimal_receiver(day: str = "2099-01-01", chart_id: str = SOXX_12) -> dict[str, str]:
    row = {
        "receiver_hits_schema": "APS_DAILY_NATAL_RECEIVER_HITS_V0_1",
        "receiver_hits_version": "0.1.0",
        "date_utc": day,
        "chart_id": chart_id,
        "entity_name": "iShares Semiconductor ETF",
        "chart_type": "ETF",
        "candidate_time_label": "12:00:00",
        "candidate_priority": "1",
        "primary_working_candidate": "TRUE",
        "chart_time_quality": "DATE_CONFIRMED_TIME_CANDIDATE",
        "source_schema_version": "APS_RAW_V2_3",
        "source_scanner_version": "2.0.7",
        "source_export_schema_version": "APS_ENRICHED_V0_2",
        "source_registry_schema": "APS_NATAL_CHART_REGISTRY_V0_1",
        "source_registry_version": "0.1.0",
        "scan_start_utc": f"{day}T00:00:00Z",
        "scan_end_utc": f"{day}T23:59:59Z",
        "receiver_summary_json": json.dumps(
            {
                "receiver_hit_count": 0,
                "category_counts": {},
                "transit_group_counts": {},
                "top_hit": {},
            },
            sort_keys=True,
            separators=(",", ":"),
        ),
    }
    for field in RECEIVER_MATRIX_RECEIVER_COPY_FIELDS:
        row.setdefault(field, "0")
    for field in [
        "top_receiver_hit",
        "top_receiver_event_id",
        "top_receiver_event_time_utc",
        "top_receiver_event_label",
        "top_receiver_transit_body",
        "top_receiver_point",
        "top_receiver_aspect",
        "top_receiver_orb",
        "top_receiver_phase",
        "top_receiver_category",
    ]:
        row[field] = ""
    return row


def _expected_class(row: dict[str, str]) -> str:
    receiver_active = _truth(row["receiver_active"])
    if _int(row, "event_count") == 0 and not _truth(row["active_sequence_present"]) and not receiver_active:
        return "NO_GLOBAL_NO_RECEIVER"
    if row["sequence_stage"] == "RESIDUAL" and receiver_active:
        return "RESIDUAL_SEQUENCE_WITH_RECEIVER"
    if _truth(row["mars_shock_separating"]) and receiver_active:
        return "MARS_RELEASING_WITH_RECEIVER"
    if _truth(row["fresh_mars_ignition_present"]) and receiver_active:
        return "FRESH_MARS_WITH_RECEIVER"
    if row["matrix_evidence_class"] == "MOON_RELEASE_ON_SLOW_FIELD" and receiver_active:
        return "MOON_RELEASE_WITH_RECEIVER"
    if _truth(row["rare_slow_container_present"]) and receiver_active:
        return "RARE_CONTAINER_WITH_RECEIVER"
    if row["sequence_stage"] == "ACTIVATED" and receiver_active:
        return "ACTIVE_SEQUENCE_WITH_RECEIVER"
    if row["sequence_stage"] == "RELEASING" and receiver_active:
        return "RELEASING_SEQUENCE_WITH_RECEIVER"
    if receiver_active and (_truth(row["slow_container_present"]) or _truth(row["fast_trigger_present"]) or _truth(row["active_sequence_present"])):
        return "GLOBAL_AND_RECEIVER"
    if receiver_active:
        return "RECEIVER_ONLY"
    if _truth(row["slow_container_present"]) or _truth(row["fast_trigger_present"]) or _truth(row["active_sequence_present"]):
        return "GLOBAL_ONLY"
    return "MIXED_RECEIVER_FIELD"


def test_receiver_matrix_module_versions() -> None:
    assert DAILY_RECEIVER_MATRIX_SCHEMA == "APS_DAILY_RECEIVER_MATRIX_V0_1"
    assert DAILY_RECEIVER_MATRIX_VERSION == "0.1.0"


def test_required_input_column_failure() -> None:
    layer = _minimal_layer()
    sequence = _minimal_sequence()
    receiver = _minimal_receiver()
    del layer["matrix_evidence_class"]
    with pytest.raises(ValueError, match="layer matrix.*matrix_evidence_class"):
        build_daily_receiver_matrix([layer], [sequence], [receiver])


def test_date_set_mismatch_failure() -> None:
    with pytest.raises(ValueError, match="missing.*2099-01-02"):
        build_daily_receiver_matrix([_minimal_layer("2099-01-01")], [_minimal_sequence("2099-01-02")], [_minimal_receiver("2099-01-01")])


def test_receiver_chart_set_mismatch_failure() -> None:
    layer_rows = [_minimal_layer("2099-01-01"), _minimal_layer("2099-01-02")]
    sequence_rows = [_minimal_sequence("2099-01-01"), _minimal_sequence("2099-01-02")]
    receiver_rows = [_minimal_receiver("2099-01-01", SOXX_12), _minimal_receiver("2099-01-02", "SOX_INDEX_1993_12_01_09_30_ET")]
    with pytest.raises(ValueError, match="2099-01-01.*SOX_INDEX"):
        build_daily_receiver_matrix(layer_rows, sequence_rows, receiver_rows)


@pytest.mark.parametrize(
    ("fixture_name", "expected_days"),
    [
        ("liberation_package", 60),
        ("covid_package", 274),
        ("march_july_2026_package", 118),
        ("july_2026_package", 32),
    ],
)
def test_receiver_matrix_row_coverage(request: pytest.FixtureRequest, fixture_name: str, expected_days: int) -> None:
    package = request.getfixturevalue(fixture_name)
    assert len(_rows(package, "daily_layer_matrix_csv_path")) == expected_days
    assert len(_rows(package, "daily_sequence_anchor_csv_path")) == expected_days
    assert len(_rows(package, "daily_receiver_hits_csv_path")) == expected_days * 4
    matrix = _rows(package, "daily_receiver_matrix_csv_path")
    assert len(matrix) == expected_days * 4
    assert len({(row["date_utc"], row["chart_id"]) for row in matrix}) == len(matrix)
    for day in sorted({row["date_utc"] for row in matrix}):
        assert [row["chart_id"] for row in matrix if row["date_utc"] == day] == CHART_IDS


def test_receiver_matrix_copied_fields(liberation_package: dict[str, object]) -> None:
    layer = _by_date(_rows(liberation_package, "daily_layer_matrix_csv_path"))
    sequence = _by_date(_rows(liberation_package, "daily_sequence_anchor_csv_path"))
    receiver = _matrix_by_key(_rows(liberation_package, "daily_receiver_hits_csv_path"))
    for row in _rows(liberation_package, "daily_receiver_matrix_csv_path"):
        day = row["date_utc"]
        chart_key = (day, row["chart_id"])
        for field in RECEIVER_MATRIX_LAYER_COPY_FIELDS:
            assert row[field] == layer[day][field]
        for field in RECEIVER_MATRIX_SEQUENCE_COPY_FIELDS:
            assert row[field] == sequence[day][field]
        for field in RECEIVER_MATRIX_RECEIVER_COPY_FIELDS:
            assert row[field] == receiver[chart_key][field]


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package", "march_july_2026_package", "july_2026_package"])
def test_receiver_booleans_and_class_precedence(request: pytest.FixtureRequest, fixture_name: str) -> None:
    rows = _rows(request.getfixturevalue(fixture_name), "daily_receiver_matrix_csv_path")
    for row in rows:
        assert row["receiver_matrix_class"] in RECEIVER_MATRIX_CLASS_VALUES
        assert _truth(row["receiver_active"]) == (_int(row, "receiver_hit_count") > 0)
        assert _truth(row["time_sensitive_receiver_active"]) == (_int(row, "angle_hit_count") > 0 or _int(row, "moon_hit_count") > 0)
        assert _truth(row["angle_receiver_active"]) == (_int(row, "angle_hit_count") > 0)
        assert _truth(row["moon_receiver_active"]) == (_int(row, "moon_hit_count") > 0)
        structural = any(
            _int(row, column) > 0
            for column in [
                "expansion_hit_count",
                "restriction_hit_count",
                "discontinuity_hit_count",
                "clarity_hit_count",
                "concentration_hit_count",
                "node_hit_count",
            ]
        )
        assert _truth(row["structural_receiver_active"]) == structural
        assert _truth(row["value_receiver_active"]) == (_int(row, "value_hit_count") > 0)
        assert _truth(row["computation_receiver_active"]) == (_int(row, "computation_hit_count") > 0)
        assert _truth(row["node_receiver_active"]) == (_int(row, "node_hit_count") > 0)
        assert _truth(row["receiver_with_active_sequence"]) == (_truth(row["receiver_active"]) and _truth(row["active_sequence_present"]))
        assert _truth(row["receiver_with_rare_slow_container"]) == (_truth(row["receiver_active"]) and _truth(row["rare_slow_container_present"]))
        assert _truth(row["receiver_with_fresh_mars"]) == (_truth(row["receiver_active"]) and _truth(row["fresh_mars_ignition_present"]))
        assert _truth(row["receiver_with_mars_releasing"]) == (_truth(row["receiver_active"]) and _truth(row["mars_shock_separating"]))
        assert row["receiver_matrix_class"] == _expected_class(row)


def test_receiver_matrix_spot_checks(
    liberation_package: dict[str, object],
    covid_package: dict[str, object],
    march_july_2026_package: dict[str, object],
) -> None:
    liberation = _matrix_by_key(_rows(liberation_package, "daily_receiver_matrix_csv_path"))
    april_4 = liberation[("2025-04-04", SOXX_12)]
    assert _truth(april_4["receiver_active"])
    assert _truth(april_4["angle_receiver_active"])
    assert april_4["top_receiver_point"] == "MC"
    assert april_4["top_receiver_transit_body"] == "Moon"
    assert april_4["sequence_stage"] in {"ACTIVATED", "RELEASING"}
    assert april_4["receiver_matrix_class"] not in {"GLOBAL_ONLY", "RECEIVER_ONLY"}

    april_9 = liberation[("2025-04-09", SOXX_12)]
    assert april_9["sequence_stage"] == "RESIDUAL"
    assert _truth(april_9["carry_forward_active"])
    if _truth(april_9["receiver_active"]):
        assert april_9["receiver_matrix_class"] == "RESIDUAL_SEQUENCE_WITH_RECEIVER"
    else:
        assert april_9["receiver_matrix_class"] == "GLOBAL_ONLY"

    covid = _matrix_by_key(_rows(covid_package, "daily_receiver_matrix_csv_path"))
    march_19 = covid[("2020-03-19", SOXX_12)]
    assert _truth(march_19["receiver_active"])
    assert _truth(march_19["angle_receiver_active"])
    assert march_19["top_receiver_point"] == "MC" or "MC" in march_19["receiver_summary_json"]
    assert march_19["receiver_matrix_class"] not in {"NO_GLOBAL_NO_RECEIVER", "GLOBAL_ONLY"}
    march_23 = covid[("2020-03-23", SOXX_12)]
    assert _truth(march_23["receiver_active"])
    assert march_23["sequence_stage"] in {"RELEASING", "ACTIVATED"}
    assert march_23["receiver_matrix_class"] != "GLOBAL_ONLY"

    march_july = _matrix_by_key(_rows(march_july_2026_package, "daily_receiver_matrix_csv_path"))
    july_2 = march_july[("2026-07-02", SOXX_12)]
    assert _truth(july_2["receiver_active"])
    assert july_2["sequence_stage"] == "ACTIVATED"
    assert _truth(july_2["rare_slow_container_present"])
    assert _truth(july_2["receiver_with_rare_slow_container"])
    assert july_2["receiver_matrix_class"] not in {"GLOBAL_ONLY", "RECEIVER_ONLY"}
    july_6 = march_july[("2026-07-06", SOXX_12)]
    assert _truth(july_6["receiver_active"])
    assert _truth(july_6["mars_shock_separating"])
    assert _truth(july_6["receiver_with_mars_releasing"])
    assert july_6["receiver_matrix_class"] == "MARS_RELEASING_WITH_RECEIVER"


def test_receiver_matrix_summary_json(liberation_package: dict[str, object]) -> None:
    for row in _rows(liberation_package, "daily_receiver_matrix_csv_path"):
        payload = json.loads(row["receiver_matrix_summary_json"])
        assert set(payload) == {"global", "join", "receiver"}
        assert payload["global"]["matrix_evidence_class"] == row["matrix_evidence_class"]
        assert payload["global"]["sequence_stage"] == row["sequence_stage"]
        assert payload["global"]["rare_slow_container_present"] == _truth(row["rare_slow_container_present"])
        assert payload["receiver"]["receiver_active"] == _truth(row["receiver_active"])
        assert payload["receiver"]["receiver_hit_count"] == _int(row, "receiver_hit_count")
        assert payload["receiver"]["top_receiver_point"] == row["top_receiver_point"]
        assert payload["join"]["receiver_matrix_class"] == row["receiver_matrix_class"]
        assert json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row["receiver_matrix_summary_json"]


def test_receiver_matrix_forbidden_columns_and_app_boundary(liberation_package: dict[str, object]) -> None:
    fields = _fields(liberation_package, "daily_receiver_matrix_csv_path")
    assert fields == DAILY_RECEIVER_MATRIX_COLUMNS
    offenders = [
        column
        for column in fields
        for fragment in FORBIDDEN_RECEIVER_MATRIX_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    assert offenders == []
    assert [column for column in fields if "SOX" in column.upper()] == []
    assert "receiver_hits_json" not in fields

    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source
    assert "daily_receiver_matrix" not in render_source
    assert "daily_receiver_hits" not in render_source
    assert "_validated_all_planet_v2_download_payload(result)" in render_source


def test_existing_outputs_unchanged_by_receiver_matrix(liberation_package: dict[str, object]) -> None:
    expected_counts = {
        "enriched_csv_path": 220,
        "daily_fingerprint_csv_path": 60,
        "daily_force_split_csv_path": 60,
        "daily_slow_geometry_csv_path": 60,
        "daily_storm_gate_csv_path": 60,
        "daily_layer_matrix_csv_path": 60,
        "daily_sequence_anchor_csv_path": 60,
        "daily_receiver_hits_csv_path": 240,
    }
    for key, count in expected_counts.items():
        assert len(_rows(liberation_package, key)) == count
        assert "receiver_matrix_schema" not in _fields(liberation_package, key)


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package", "march_july_2026_package", "july_2026_package"])
def test_receiver_matrix_whole_file_validation(request: pytest.FixtureRequest, fixture_name: str) -> None:
    package = request.getfixturevalue(fixture_name)
    result = validate_daily_receiver_matrix_export(
        package["daily_layer_matrix_csv_path"],
        package["daily_sequence_anchor_csv_path"],
        package["daily_receiver_hits_csv_path"],
        package["daily_receiver_matrix_csv_path"],
    )
    rows = _rows(package, "daily_receiver_matrix_csv_path")
    assert result["daily_receiver_matrix_row_count"] == len(rows)
    assert Counter(row["chart_id"] for row in rows) == Counter({chart_id: len({r["date_utc"] for r in rows}) for chart_id in CHART_IDS})


def test_receiver_matrix_determinism(tmp_path: Path) -> None:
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
    assert canonical_daily_receiver_matrix_hash(first["daily_receiver_matrix_csv_path"]) == canonical_daily_receiver_matrix_hash(
        second["daily_receiver_matrix_csv_path"]
    )

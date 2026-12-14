from __future__ import annotations

import csv
import json
from collections import Counter
from datetime import date, datetime
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package, canonical_enriched_hash
from all_planet_scan_v2_daily_fingerprint import canonical_daily_fingerprint_hash
from all_planet_scan_v2_daily_force_split import canonical_daily_force_split_hash
from all_planet_scan_v2_daily_slow_geometry import canonical_daily_slow_geometry_hash
from all_planet_scan_v2_daily_layer_matrix import canonical_daily_layer_matrix_hash
from all_planet_scan_v2_daily_sequence_anchor import (
    DAILY_SEQUENCE_ANCHOR_SCHEMA,
    DAILY_SEQUENCE_ANCHOR_VERSION,
    FORBIDDEN_SEQUENCE_ANCHOR_COLUMN_FRAGMENTS,
    SEQUENCE_ANCHOR_COLUMNS,
    SEQUENCE_LAYER_MATRIX_COPY_FIELDS,
    build_daily_sequence_anchor,
    canonical_daily_sequence_anchor_hash,
    validate_daily_sequence_anchor_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
YEAR_2024_START = date(2024, 1, 1)
YEAR_2024_END = date(2024, 12, 31)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 26)
MARCH_JULY_2026_START = date(2026, 3, 20)
MARCH_JULY_2026_END = date(2026, 7, 15)

ANCHOR_PRIORITY = [
    "OUTER_TRIANGLE",
    "CLUSTER_COMPRESSION",
    "MARS_TO_SLOW",
    "NODE_ECLIPSE_OR_NODE",
    "SLOW_CONTEXT_DENSITY",
    "FAST_TRIGGER_ON_SLOW_FIELD",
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
            storage_root=tmp_path_factory.mktemp("sequence_anchor_liberation"),
        )
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(COVID_START, COVID_END, storage_root=tmp_path_factory.mktemp("sequence_anchor_covid"))
    )


@pytest.fixture(scope="module")
def year_2024_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            YEAR_2024_START,
            YEAR_2024_END,
            storage_root=tmp_path_factory.mktemp("sequence_anchor_2024"),
        )
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            JULY_2026_START,
            JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("sequence_anchor_july_2026"),
        )
    )


@pytest.fixture(scope="module")
def march_july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            MARCH_JULY_2026_START,
            MARCH_JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("sequence_anchor_march_july_2026"),
        )
    )


def _rows(package: dict[str, object], key: str) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package[key])))
    return rows


def _fields(package: dict[str, object], key: str) -> list[str]:
    fields, _ = _read_rows(Path(str(package[key])))
    return fields


def _by_date(rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    return {row["date_utc"]: row for row in rows}


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _int(row: dict[str, str], column: str) -> int:
    return int(row.get(column, "0") or "0")


def _float(row: dict[str, str], column: str) -> float | None:
    value = row.get(column, "")
    return None if value == "" else float(value)


def _minimal_layer_row(day: str = "2099-01-01") -> dict[str, str]:
    row = {
        "layer_matrix_schema": "APS_DAILY_LAYER_MATRIX_V0_1",
        "layer_matrix_version": "0.1.0",
        "date_utc": day,
        "source_schema_version": "APS_RAW_V2_3",
        "source_scanner_version": "2.0.7",
        "source_export_schema_version": "APS_ENRICHED_V0_2",
        "scan_start_utc": "2099-01-01T00:00:00Z",
        "scan_end_utc": "2099-01-03T23:59:59Z",
    }
    for field in SEQUENCE_LAYER_MATRIX_COPY_FIELDS:
        if field in {
            "matrix_evidence_class",
            "daily_state",
            "mars_layer_status",
            "moon_layer_status",
            "outer_triangle_tightness_band",
        }:
            row[field] = {
                "matrix_evidence_class": "QUIET",
                "daily_state": "QUIET",
                "mars_layer_status": "NONE",
                "moon_layer_status": "NONE",
                "outer_triangle_tightness_band": "NONE",
            }[field]
        elif field.endswith("_present") or field.endswith("_loading") or field.endswith("_releasing") or field == "outer_triangle_all_applying":
            row[field] = "false"
        elif field == "outer_triangle_max_orb":
            row[field] = ""
        else:
            row[field] = "0"
    return row


def _anchor_flags(row: dict[str, str]) -> tuple[list[str], str, str]:
    active: list[tuple[str, str]] = []
    band = row["outer_triangle_tightness_band"]
    outer_orb = _float(row, "outer_triangle_max_orb")
    if band in {"WIDE_3D", "TIGHT_2D", "VERY_TIGHT_1_5D", "EXTREME_1D", "PEAK_0_5D"} or (
        _truth(row["outer_triangle_all_applying"]) and outer_orb is not None and outer_orb <= 3.0
    ):
        active.append(("OUTER_TRIANGLE", f"OUTER_TRIANGLE_{band if band != 'NONE' else 'WIDE_3D'}"))
    if (
        _int(row, "max_rashi_non_lunar_force_count") >= 4
        or _int(row, "max_nakshatra_non_lunar_force_count") >= 3
        or _int(row, "max_pada_non_lunar_force_count") >= 3
        or _int(row, "max_within_1deg_pair_count") >= 2
    ):
        active.append(("CLUSTER_COMPRESSION", "CLUSTER_COMPRESSION"))
    fresh = _truth(row["fresh_mars_ignition_present"])
    shock = _truth(row["mars_shock_separating"])
    mars_status = row["mars_layer_status"]
    if fresh or shock or mars_status in {"FRESH_IGNITION", "SEPARATING_SHOCK", "MIXED_MARS_FIELD"}:
        if mars_status == "MIXED_MARS_FIELD" or (fresh and shock):
            label = "MARS_TO_SLOW_MIXED"
        elif fresh or mars_status == "FRESH_IGNITION":
            label = "MARS_TO_SLOW_FRESH"
        else:
            label = "MARS_TO_SLOW_SEPARATING"
        active.append(("MARS_TO_SLOW", label))
    if _int(row, "node_event_count") > 0 or _int(row, "eclipse_count") > 0:
        active.append(("NODE_ECLIPSE_OR_NODE", "NODE_ECLIPSE_OR_NODE"))
    if (
        _int(row, "slow_pair_count_within_2deg") >= 3
        or _int(row, "slow_pair_count_within_1deg") >= 2
        or _int(row, "slow_pair_count_within_0_5deg") >= 1
    ):
        active.append(("SLOW_CONTEXT_DENSITY", "SLOW_CONTEXT_DENSITY"))
    if row["matrix_evidence_class"] in {
        "FAST_TRIGGER_ON_SLOW_FIELD",
        "FRESH_MARS_ON_SLOW_FIELD",
        "MOON_RELEASE_ON_SLOW_FIELD",
        "MARS_SHOCK_RELEASING",
    }:
        active.append(("FAST_TRIGGER_ON_SLOW_FIELD", "FAST_TRIGGER_ON_SLOW_FIELD"))
    priority = {anchor: index for index, anchor in enumerate(ANCHOR_PRIORITY)}
    active = sorted(active, key=lambda item: priority[item[0]])
    if not active:
        return [], "NONE", ""
    return [item[0] for item in active], active[0][0], active[0][1]


def _stage(row: dict[str, str], active_sequence: bool, carry: bool, anchor_active: bool) -> str:
    if not active_sequence:
        return "NONE"
    if (
        _truth(row["mars_shock_separating"])
        or _truth(row["slow_field_releasing"])
        or _truth(row["fast_to_slow_releasing"])
        or row["matrix_evidence_class"] == "MARS_SHOCK_RELEASING"
    ):
        return "RELEASING"
    if (
        _truth(row["fresh_mars_ignition_present"])
        or row["matrix_evidence_class"] == "FRESH_MARS_ON_SLOW_FIELD"
        or (row["matrix_evidence_class"] == "FAST_TRIGGER_ON_SLOW_FIELD" and _truth(row["non_lunar_fast_trigger_present"]))
        or (row["matrix_evidence_class"] == "MOON_RELEASE_ON_SLOW_FIELD" and _truth(row["moon_trigger_present"]))
    ):
        return "ACTIVATED"
    if (
        _truth(row["slow_field_loading"])
        or _truth(row["fast_to_slow_loading"])
        or row["matrix_evidence_class"] in {"RARE_SLOW_CONTAINER", "SLOW_BACKGROUND_ONLY"}
    ):
        return "LOADING"
    if anchor_active:
        return "FORMING"
    if carry:
        return "RESIDUAL"
    return "NONE"


def _iso_date(day: str) -> datetime:
    return datetime.fromisoformat(day)


def _expected_sequence_rows(layer_rows: list[dict[str, str]]) -> list[dict[str, str]]:
    output: list[dict[str, str]] = []
    current_type = "NONE"
    current_label = ""
    current_id = ""
    current_start = ""
    last_activation = ""
    previous_date = ""
    previous_stage = "NONE"
    for row in sorted(layer_rows, key=lambda item: item["date_utc"]):
        anchors, primary, label = _anchor_flags(row)
        if _int(row, "event_count") == 0 and "OUTER_TRIANGLE" not in anchors:
            anchors, primary, label = [], "NONE", ""
        anchor_active = primary != "NONE"
        if anchor_active:
            if primary == current_type and current_id and previous_date:
                start = current_start
                sequence_id = current_id
            else:
                start = row["date_utc"]
                sequence_id = f"SEQ_{primary}_{start.replace('-', '')}"
            current_type = primary
            current_label = label
            current_id = sequence_id
            current_start = start
            last_activation = row["date_utc"]
            active = True
            carry = False
        else:
            active = False
            carry = False
            if current_id and last_activation:
                days_since_activation = (_iso_date(row["date_utc"]) - _iso_date(last_activation)).days
                carry_reason = (
                    _truth(row["slow_container_present"])
                    or _truth(row["rare_slow_container_present"])
                    or _truth(row["slow_field_loading"])
                    or _truth(row["slow_field_releasing"])
                    or (row["matrix_evidence_class"] == "QUIET" and previous_stage in {"ACTIVATED", "RELEASING"})
                )
                if 1 <= days_since_activation <= 3 and carry_reason:
                    active = True
                    carry = True
            if not active:
                current_type = "NONE"
                current_label = ""
                current_id = ""
                current_start = ""
                last_activation = ""
        stage = _stage(row, active, carry, anchor_active)
        output.append(
            {
                "date_utc": row["date_utc"],
                "active_sequence_present": str(active).lower(),
                "carry_forward_active": str(carry).lower(),
                "sequence_stage": stage,
                "primary_anchor_type": current_type if active else "NONE",
                "primary_anchor_label": current_label if active else "",
                "primary_sequence_id": current_id if active else "",
                "primary_sequence_start_date": current_start if active else "",
                "primary_sequence_last_activation_date": last_activation if active else "",
                "active_anchor_types_json": json.dumps(anchors, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            }
        )
        previous_date = row["date_utc"]
        previous_stage = stage
    return output


def test_sequence_anchor_module_versions() -> None:
    assert DAILY_SEQUENCE_ANCHOR_SCHEMA == "APS_DAILY_SEQUENCE_ANCHOR_V0_1"
    assert DAILY_SEQUENCE_ANCHOR_VERSION == "0.1.0"


def test_missing_required_layer_matrix_column_fails() -> None:
    row = _minimal_layer_row()
    row.pop("matrix_evidence_class")
    with pytest.raises(ValueError, match="matrix_evidence_class"):
        build_daily_sequence_anchor([row])


def test_duplicate_date_validation_fails() -> None:
    row = _minimal_layer_row()
    with pytest.raises(ValueError, match="duplicate.*2099-01-01"):
        build_daily_sequence_anchor([row, dict(row)])


@pytest.mark.parametrize(
    ("fixture_name", "expected_enriched", "expected_days", "start", "end"),
    [
        ("liberation_package", 220, 60, "2025-02-15", "2025-04-15"),
        ("covid_package", 1022, 274, "2019-11-01", "2020-07-31"),
        ("year_2024_package", 1382, 366, "2024-01-01", "2024-12-31"),
        ("july_2026_package", 121, 32, "2026-06-25", "2026-07-26"),
        ("march_july_2026_package", None, 118, "2026-03-20", "2026-07-15"),
    ],
)
def test_sequence_anchor_row_coverage(
    request: pytest.FixtureRequest,
    fixture_name: str,
    expected_enriched: int | None,
    expected_days: int,
    start: str,
    end: str,
) -> None:
    package = request.getfixturevalue(fixture_name)
    rows = _rows(package, "daily_sequence_anchor_csv_path")
    if expected_enriched is not None:
        assert len(_rows(package, "enriched_csv_path")) == expected_enriched
    assert len(_rows(package, "daily_layer_matrix_csv_path")) == expected_days
    assert len(rows) == expected_days
    assert rows[0]["date_utc"] == start
    assert rows[-1]["date_utc"] == end
    assert len({row["date_utc"] for row in rows}) == expected_days


def test_source_values_are_copied_without_transformation(liberation_package: dict[str, object]) -> None:
    sequence = _by_date(_rows(liberation_package, "daily_sequence_anchor_csv_path"))
    matrix = _by_date(_rows(liberation_package, "daily_layer_matrix_csv_path"))
    for day, row in sequence.items():
        for field in SEQUENCE_LAYER_MATRIX_COPY_FIELDS:
            assert row[field] == matrix[day][field]


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package", "year_2024_package", "july_2026_package"])
def test_anchor_detection_recomputes_from_layer_matrix(request: pytest.FixtureRequest, fixture_name: str) -> None:
    package = request.getfixturevalue(fixture_name)
    sequence = _by_date(_rows(package, "daily_sequence_anchor_csv_path"))
    expected = _by_date(_expected_sequence_rows(_rows(package, "daily_layer_matrix_csv_path")))
    for day, row in sequence.items():
        for field in [
            "active_sequence_present",
            "carry_forward_active",
            "sequence_stage",
            "primary_anchor_type",
            "primary_anchor_label",
            "primary_sequence_id",
            "primary_sequence_start_date",
            "primary_sequence_last_activation_date",
            "active_anchor_types_json",
        ]:
            assert row[field] == expected[day][field], (fixture_name, day, field)


def test_sequence_anchor_json_contract(liberation_package: dict[str, object], july_2026_package: dict[str, object]) -> None:
    for package in [liberation_package, july_2026_package]:
        for row in _rows(package, "daily_sequence_anchor_csv_path"):
            active_anchors = json.loads(row["active_anchor_types_json"])
            payload = json.loads(row["sequence_anchor_flags_json"])
            assert set(payload) == {
                "active_anchor_types",
                "active_sequence_present",
                "anchor_flags",
                "carry_forward_active",
                "primary_anchor_type",
                "sequence_stage",
                "source_evidence",
            }
            assert payload["active_sequence_present"] == _truth(row["active_sequence_present"])
            assert payload["carry_forward_active"] == _truth(row["carry_forward_active"])
            assert payload["sequence_stage"] == row["sequence_stage"]
            assert payload["primary_anchor_type"] == row["primary_anchor_type"]
            assert payload["active_anchor_types"] == active_anchors
            assert payload["anchor_flags"]["outer_triangle"] == ("OUTER_TRIANGLE" in active_anchors)
            assert payload["anchor_flags"]["cluster_compression"] == ("CLUSTER_COMPRESSION" in active_anchors)
            assert payload["anchor_flags"]["mars_to_slow"] == ("MARS_TO_SLOW" in active_anchors)
            assert payload["anchor_flags"]["node_eclipse_or_node"] == ("NODE_ECLIPSE_OR_NODE" in active_anchors)
            assert payload["anchor_flags"]["slow_context_density"] == ("SLOW_CONTEXT_DENSITY" in active_anchors)
            assert payload["anchor_flags"]["fast_trigger_on_slow_field"] == ("FAST_TRIGGER_ON_SLOW_FIELD" in active_anchors)
            assert payload["source_evidence"]["matrix_evidence_class"] == row["matrix_evidence_class"]
            assert payload["source_evidence"]["daily_state"] == row["daily_state"]
            assert payload["source_evidence"]["outer_triangle_tightness_band"] == row["outer_triangle_tightness_band"]
            assert payload["source_evidence"]["mars_layer_status"] == row["mars_layer_status"]
            assert payload["source_evidence"]["moon_layer_status"] == row["moon_layer_status"]
            assert json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) == row["sequence_anchor_flags_json"]


def test_july_2026_sequence_diagnostics(july_2026_package: dict[str, object]) -> None:
    rows = _by_date(_rows(july_2026_package, "daily_sequence_anchor_csv_path"))
    assert rows["2026-07-02"]["active_sequence_present"] == "true"
    assert rows["2026-07-02"]["sequence_stage"] in {"ACTIVATED", "RELEASING"}
    assert "OUTER_TRIANGLE" in json.loads(rows["2026-07-02"]["active_anchor_types_json"])
    assert rows["2026-07-02"]["primary_anchor_type"] == "OUTER_TRIANGLE"
    assert rows["2026-07-02"]["matrix_evidence_class"] == "FRESH_MARS_ON_SLOW_FIELD"
    assert "OUTER_TRIANGLE" in json.loads(rows["2026-07-04"]["active_anchor_types_json"])
    assert "MARS_TO_SLOW" in json.loads(rows["2026-07-04"]["active_anchor_types_json"])
    assert rows["2026-07-04"]["matrix_evidence_class"] == "FRESH_MARS_ON_SLOW_FIELD"
    assert rows["2026-07-06"]["active_sequence_present"] == "true"
    assert rows["2026-07-06"]["matrix_evidence_class"] == "MARS_SHOCK_RELEASING"
    assert rows["2026-07-06"]["mars_layer_status"] == "SEPARATING_SHOCK"
    assert rows["2026-07-06"]["sequence_stage"] == "RELEASING"
    for day in ["2026-07-11", "2026-07-12", "2026-07-13", "2026-07-14", "2026-07-15"]:
        assert "OUTER_TRIANGLE" in json.loads(rows[day]["active_anchor_types_json"])
        assert rows[day]["primary_anchor_type"] == "OUTER_TRIANGLE"
        assert "PEAK_0_5D" in rows[day]["primary_anchor_label"]
        assert rows[day]["active_sequence_present"] == "true"


def test_liberation_april_2025_carry_forward(liberation_package: dict[str, object]) -> None:
    rows = _by_date(_rows(liberation_package, "daily_sequence_anchor_csv_path"))
    for day in ["2025-04-03", "2025-04-04"]:
        assert rows[day]["active_sequence_present"] == "true"
        assert rows[day]["matrix_evidence_class"] == "FRESH_MARS_ON_SLOW_FIELD"
        assert rows[day]["sequence_stage"] in {"ACTIVATED", "RELEASING"}
        assert rows[day]["primary_anchor_type"] != "NONE"
    assert rows["2025-04-08"]["active_sequence_present"] == "true"
    assert rows["2025-04-08"]["daily_state"] == "RELEASING_CANDIDATE"
    assert rows["2025-04-08"]["sequence_stage"] == "RELEASING"
    assert rows["2025-04-09"]["matrix_evidence_class"] == "QUIET"
    assert rows["2025-04-09"]["event_count"] == "0"
    assert rows["2025-04-09"]["active_sequence_present"] == "true"
    assert rows["2025-04-09"]["carry_forward_active"] == "true"
    assert rows["2025-04-09"]["sequence_stage"] in {"RESIDUAL", "RELEASING"}
    assert rows["2025-04-09"]["primary_sequence_id"] == rows["2025-04-08"]["primary_sequence_id"]
    assert rows["2025-04-14"]["matrix_evidence_class"] == "QUIET"
    assert rows["2025-04-14"]["event_count"] == "0"
    if rows["2025-04-14"]["carry_forward_active"] == "true":
        assert int(rows["2025-04-14"]["days_since_last_activation"]) <= 3
        assert rows["2025-04-14"]["sequence_stage"] in {"RESIDUAL", "RELEASING"}
    else:
        assert rows["2025-04-14"]["active_sequence_present"] == "false"
        assert rows["2025-04-14"]["sequence_stage"] == "NONE"


def test_covid_carry_forward_and_container_windows(covid_package: dict[str, object]) -> None:
    rows = _by_date(_rows(covid_package, "daily_sequence_anchor_csv_path"))
    window = [row for day, row in rows.items() if "2019-12-26" <= day <= "2020-01-13"]
    assert any(row["active_sequence_present"] == "true" for row in window)
    assert all(row["primary_anchor_type"] != "OUTER_TRIANGLE" for row in window)
    assert any(
        set(json.loads(row["active_anchor_types_json"])) & {"CLUSTER_COMPRESSION", "NODE_ECLIPSE_OR_NODE", "SLOW_CONTEXT_DENSITY"}
        for row in window
    )
    for day in ["2020-03-18", "2020-03-19", "2020-03-23", "2020-03-24"]:
        assert rows[day]["active_sequence_present"] == "true"
        assert rows[day]["sequence_stage"] != "NONE"
        assert rows[day]["primary_anchor_type"] != "NONE"


def test_quiet_dates_distinguish_none_from_carry_forward(
    liberation_package: dict[str, object],
    covid_package: dict[str, object],
    year_2024_package: dict[str, object],
) -> None:
    checks = [
        (liberation_package, ["2025-04-14"]),
        (covid_package, ["2020-01-26", "2020-03-07", "2020-03-25"]),
        (year_2024_package, ["2024-05-16", "2024-08-20"]),
    ]
    for package, days in checks:
        rows = _by_date(_rows(package, "daily_sequence_anchor_csv_path"))
        for day in days:
            assert rows[day]["event_count"] == "0"
            if rows[day]["carry_forward_active"] == "true":
                assert rows[day]["sequence_stage"] in {"RESIDUAL", "RELEASING"}
            else:
                assert rows[day]["sequence_stage"] == "NONE"


def test_sequence_anchor_has_no_forbidden_columns(liberation_package: dict[str, object]) -> None:
    offenders = [
        column
        for column in _fields(liberation_package, "daily_sequence_anchor_csv_path")
        for fragment in FORBIDDEN_SEQUENCE_ANCHOR_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    assert offenders == []


def test_existing_outputs_remain_separate(liberation_package: dict[str, object]) -> None:
    assert len(_rows(liberation_package, "enriched_csv_path")) == 220
    assert len(_rows(liberation_package, "daily_fingerprint_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_force_split_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_slow_geometry_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_storm_gate_csv_path")) == 60
    assert len(_rows(liberation_package, "daily_layer_matrix_csv_path")) == 60
    for key in [
        "enriched_csv_path",
        "daily_fingerprint_csv_path",
        "daily_force_split_csv_path",
        "daily_slow_geometry_csv_path",
        "daily_storm_gate_csv_path",
        "daily_layer_matrix_csv_path",
    ]:
        assert "sequence_anchor_schema" not in _fields(liberation_package, key)


def test_app_still_exposes_one_analysis_package_download() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source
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
        ("march_july_2026_package", 118),
    ],
)
def test_whole_file_acceptance_audits(request: pytest.FixtureRequest, fixture_name: str, expected_days: int) -> None:
    package = request.getfixturevalue(fixture_name)
    rows = _rows(package, "daily_sequence_anchor_csv_path")
    assert len(rows) == expected_days
    assert {row["sequence_anchor_schema"] for row in rows} == {DAILY_SEQUENCE_ANCHOR_SCHEMA}
    assert {row["sequence_anchor_version"] for row in rows} == {DAILY_SEQUENCE_ANCHOR_VERSION}
    for row in rows:
        json.loads(row["sequence_anchor_flags_json"])
    validate_daily_sequence_anchor_export(package["daily_layer_matrix_csv_path"], package["daily_sequence_anchor_csv_path"])


def test_sequence_anchor_determinism(tmp_path: Path) -> None:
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


@pytest.mark.parametrize("fixture_name", ["liberation_package", "covid_package", "year_2024_package", "july_2026_package"])
def test_stage_distribution_is_available(request: pytest.FixtureRequest, fixture_name: str) -> None:
    rows = _rows(request.getfixturevalue(fixture_name), "daily_sequence_anchor_csv_path")
    counts = Counter(row["sequence_stage"] for row in rows)
    assert sum(counts.values()) == len(rows)
    assert counts
    assert set(_fields(request.getfixturevalue(fixture_name), "daily_sequence_anchor_csv_path")) == set(SEQUENCE_ANCHOR_COLUMNS)

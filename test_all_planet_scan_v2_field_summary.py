from __future__ import annotations

import csv
import json
from hashlib import sha256
from pathlib import Path

import pandas as pd
import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config, BODIES
from all_planet_scan_v2_vedic import (
    EXPORT_SCHEMA_VERSION,
    FEATURE_VERSION,
    build_all_planet_scan_v2_enriched_package,
    canonical_enriched_hash,
)
from all_planet_scan_v2_field_summary import (
    FIELD_SUMMARY_COLUMNS,
    FIELD_SUMMARY_SCHEMA,
    FIELD_SUMMARY_VERSION,
    build_event_field_summary,
    build_pada_groups,
    build_rashi_groups,
    build_within_one_degree_pairs,
    canonical_json,
    nodal_deduplicated_force_count,
    validate_event_field_summary,
)
from all_planet_scan_v2_proximity import BODY_ORDER, circular_distance_deg


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _body_defaults() -> dict[str, str]:
    data: dict[str, str] = {
        "event_id": "FIELD_SUMMARY_TEST",
        "event_time_utc": "2025-01-01T00:00:00Z",
        "event_type": "ASPECT",
        "event_label": "TEST",
    }
    for index, body in enumerate(BODY_ORDER):
        data[f"{body}_sidereal_longitude"] = f"{index * 20.0:.9f}"
        data[f"{body}_vedic_rashi"] = "Aries" if index < 2 else "Taurus"
        data[f"{body}_vedic_rashi_index"] = "1" if index < 2 else "2"
        data[f"{body}_vedic_nakshatra"] = "Ashwini"
        data[f"{body}_vedic_nakshatra_index"] = "1"
        data[f"{body}_vedic_nakshatra_pada"] = "1"
    return data


def _package(tmp_path: Path, start, end) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(start, end, storage_root=tmp_path)
    )


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    from datetime import date

    return _package(tmp_path_factory.mktemp("field_summary_liberation"), date(2025, 2, 15), date(2025, 4, 15))


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    from datetime import date

    return _package(tmp_path_factory.mktemp("field_summary_covid"), date(2019, 11, 1), date(2020, 7, 31))


def _event_row(path: Path, event_id: str) -> dict[str, str]:
    _, rows = _read_rows(path)
    matches = [row for row in rows if row["event_id"] == event_id]
    assert len(matches) == 1
    return matches[0]


def test_group_construction_and_force_counts() -> None:
    row = _body_defaults()
    row.update(
        {
            "Moon_vedic_rashi": "Pisces",
            "Moon_vedic_rashi_index": "12",
            "Saturn_vedic_rashi": "Pisces",
            "Saturn_vedic_rashi_index": "12",
            "Rahu_vedic_rashi": "Pisces",
            "Rahu_vedic_rashi_index": "12",
            "Ketu_vedic_rashi": "Pisces",
            "Ketu_vedic_rashi_index": "12",
        }
    )
    groups = [group for group in build_rashi_groups(row) if group["rashi"] == "Pisces"]
    assert groups == [
        {
            "rashi": "Pisces",
            "rashi_index": 12,
            "bodies": ["Moon", "Saturn", "Rahu", "Ketu"],
            "body_count": 4,
            "non_lunar_body_count": 3,
            "force_count": 3,
            "non_lunar_force_count": 2,
        }
    ]
    assert nodal_deduplicated_force_count(["Moon", "Saturn", "Rahu", "Ketu"]) == 3
    assert nodal_deduplicated_force_count(["Moon", "Saturn", "Rahu", "Ketu"], exclude_moon=True) == 2


def test_same_pada_requires_same_nakshatra() -> None:
    row = _body_defaults()
    row.update(
        {
            "Sun_vedic_nakshatra": "Ashwini",
            "Sun_vedic_nakshatra_index": "1",
            "Sun_vedic_nakshatra_pada": "1",
            "Moon_vedic_nakshatra": "Bharani",
            "Moon_vedic_nakshatra_index": "2",
            "Moon_vedic_nakshatra_pada": "1",
        }
    )
    assert all(set(group["bodies"]) != {"Sun", "Moon"} for group in build_pada_groups(row))


def test_circular_within_one_degree_pairs_are_non_transitive() -> None:
    row = _body_defaults()
    row.update(
        {
            "Sun_sidereal_longitude": "359.600000000",
            "Moon_sidereal_longitude": "0.400000000",
            "Mercury_sidereal_longitude": "1.200000000",
        }
    )
    assert circular_distance_deg(359.6, 0.4) == pytest.approx(0.8)
    pairs = {(pair["body_a"], pair["body_b"]): pair for pair in build_within_one_degree_pairs(row)}
    assert ("Sun", "Moon") in pairs
    assert ("Moon", "Mercury") in pairs
    assert ("Sun", "Mercury") not in pairs


def test_json_is_deterministic_and_validates_counts() -> None:
    row = _body_defaults()
    first = build_event_field_summary(row)
    second = build_event_field_summary(dict(reversed(list(row.items()))))
    assert first == second
    validate_event_field_summary(first, row)
    for column in [
        "rashi_groups_json",
        "nakshatra_groups_json",
        "pada_groups_json",
        "within_1_degree_pairs_json",
    ]:
        assert first[column] == canonical_json(json.loads(first[column]))


def test_retrograde_boundary_classifications_are_used(covid_package: dict[str, object]) -> None:
    path = Path(covid_package["enriched_csv_path"])
    mercury = _event_row(path, "APSV2_2FEA58CF673B4364AE12")
    pluto = _event_row(path, "APSV2_14423900D6322A4FB080")
    jupiter = _event_row(path, "APSV2_C28B300310C8DB3EF6CE")
    assert mercury["Mercury_vedic_rashi"] == "Libra"
    assert mercury["Mercury_vedic_degree_in_rashi"] == "30.000000000"
    assert mercury["Mercury_vedic_nakshatra"] == "Vishakha"
    assert mercury["Mercury_vedic_nakshatra_pada"] == "3"
    assert pluto["Pluto_vedic_rashi"] == "Sagittarius"
    assert pluto["Pluto_vedic_degree_in_rashi"] == "30.000000000"
    assert pluto["Pluto_vedic_nakshatra"] == "Uttara Ashadha"
    assert pluto["Pluto_vedic_nakshatra_pada"] == "1"
    assert jupiter["Jupiter_vedic_rashi"] == "Sagittarius"
    assert jupiter["Jupiter_vedic_degree_in_rashi"] == "30.000000000"
    assert jupiter["Jupiter_vedic_nakshatra"] == "Uttara Ashadha"
    assert jupiter["Jupiter_vedic_nakshatra_pada"] == "1"
    summary = build_event_field_summary(mercury)
    validate_event_field_summary(summary, mercury)


@pytest.mark.parametrize(
    ("package_name", "expected_counts"),
    [
        ("liberation_package", {"ASPECT": 201, "INGRESS": 12, "STATION": 5, "ECLIPSE": 2}),
        ("covid_package", {"ASPECT": 931, "INGRESS": 73, "STATION": 13, "ECLIPSE": 5}),
    ],
)
def test_real_file_inventory_and_summary_validation(
    request: pytest.FixtureRequest,
    package_name: str,
    expected_counts: dict[str, int],
) -> None:
    package = request.getfixturevalue(package_name)
    fields, rows = _read_rows(Path(package["enriched_csv_path"]))
    assert fields[-len(FIELD_SUMMARY_COLUMNS) :] == FIELD_SUMMARY_COLUMNS
    frame = pd.DataFrame(rows)
    assert frame["event_type"].value_counts().to_dict() == expected_counts
    assert not frame["event_id"].duplicated().any()
    assert set(frame["export_schema_version"]) == {EXPORT_SCHEMA_VERSION}
    assert set(frame["field_summary_schema"]) == {FIELD_SUMMARY_SCHEMA}
    assert set(frame["field_summary_version"]) == {FIELD_SUMMARY_VERSION}
    for row in rows:
        summary = {column: row[column] for column in FIELD_SUMMARY_COLUMNS}
        validate_event_field_summary(summary, row)


def test_existing_semantic_fields_are_preserved(liberation_package: dict[str, object]) -> None:
    raw_fields, raw_rows = _read_rows(Path(liberation_package["raw_csv_path"]))
    enriched_fields, enriched_rows = _read_rows(Path(liberation_package["enriched_csv_path"]))
    assert enriched_fields[: len(raw_fields)] == raw_fields
    for raw_row, enriched_row in zip(raw_rows, enriched_rows):
        for column in raw_fields:
            assert enriched_row[column] == raw_row[column]


def test_app_single_button_contract() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "build_all_planet_scan_v2_enriched_package(config)" in render_source
    assert "_validated_all_planet_v2_download_payload(result)" in render_source
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source


def test_app_download_resolver_requires_v0_2_field_summary(
    liberation_package: dict[str, object],
    tmp_path: Path,
) -> None:
    from app import _validated_all_planet_v2_download_payload

    download_path, download_bytes, frame = _validated_all_planet_v2_download_payload(liberation_package)
    assert download_path == Path(liberation_package["receiver_matrix_actuals_csv_path"])
    assert download_bytes == download_path.read_bytes()
    assert set(frame["receiver_matrix_actuals_schema"]) == {"APS_RECEIVER_MATRIX_ACTUALS_AUDIT_V0_1"}
    assert len(frame) == 240

    csv_path = Path(liberation_package["enriched_csv_path"])
    fields, rows = _read_rows(csv_path)
    stale_fields = [field for field in fields if field not in FIELD_SUMMARY_COLUMNS]
    stale_rows = []
    for row in rows:
        stale = {field: row[field] for field in stale_fields}
        stale["export_schema_version"] = "APS_ENRICHED_V0_1"
        stale_rows.append(stale)
    stale_path = tmp_path / "stale_app_download.csv"
    with stale_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=stale_fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(stale_rows)
    stale_result = dict(liberation_package)
    stale_result["csv_path"] = stale_path
    with pytest.raises(Exception, match="stale schema|missing field-summary|appended columns"):
        _validated_all_planet_v2_download_payload(stale_result)


def test_no_prohibited_columns(liberation_package: dict[str, object]) -> None:
    fields, _ = _read_rows(Path(liberation_package["enriched_csv_path"]))
    prohibited = [
        "score",
        "pressure",
        "risk_tier",
        "forecast",
        "bullish",
        "bearish",
        "crash",
        "rally",
        "reversal",
        "domain",
        "chemistry_class",
        "sequence_stage",
    ]
    lowered = [field.lower() for field in fields]
    for token in prohibited:
        assert all(token not in field for field in lowered)


def test_v0_1_enriched_export_is_stale_for_field_summary(tmp_path: Path, liberation_package: dict[str, object]) -> None:
    path = Path(liberation_package["enriched_csv_path"])
    fields, rows = _read_rows(path)
    stale = tmp_path / "stale_v0_1.csv"
    for row in rows:
        row["export_schema_version"] = "APS_ENRICHED_V0_1"
    with stale.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    from all_planet_scan_v2_vedic import validate_enriched_scan_export

    with pytest.raises(Exception, match="stale schema version"):
        validate_enriched_scan_export(
            Path(liberation_package["raw_csv_path"]),
            Path(liberation_package["feature_csv_path"]),
            stale,
        )


def test_determinism_hashes(tmp_path: Path) -> None:
    from datetime import date

    first = _package(tmp_path / "first", date(2025, 2, 15), date(2025, 4, 15))
    second = _package(tmp_path / "second", date(2025, 2, 15), date(2025, 4, 15))
    assert canonical_enriched_hash(first["enriched_csv_path"]) == canonical_enriched_hash(second["enriched_csv_path"])

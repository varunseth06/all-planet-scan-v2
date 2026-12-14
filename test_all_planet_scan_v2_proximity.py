from __future__ import annotations

import csv
import json
from datetime import date
from hashlib import sha256
from pathlib import Path

import pandas as pd
import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config, SCANNER_VERSION, SCHEMA_VERSION
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package, EXPORT_SCHEMA_VERSION, FEATURE_VERSION, ZODIAC_FRAME
from all_planet_scan_v2_proximity import (
    BODY_ORDER,
    PADA_SPAN_DEG,
    PROXIMITY_EPSILON_DEG,
    PROXIMITY_FEATURE_VERSION,
    PROXIMITY_SCHEMA_VERSION,
    AllPlanetScanV2ProximityValidationError,
    build_pairwise_proximity_edge,
    build_proximity_edge_export,
    build_proximity_edges_for_event,
    canonical_proximity_hash,
    circular_distance_deg,
    deterministic_proximity_edge_id,
    extract_vedic_body_feature,
    iter_body_pairs,
    normalize_longitude_deg,
    validate_enriched_csv_for_proximity,
)


COVID_ENRICHED_SHA = "df663ce878b750be1869c63b3c6f7eebc4f940745b2584ecf6641fc3e73ee12e"
LIBERATION_ENRICHED_SHA = "02e921b4ebc857e64e5531e85db577d5c4e5bac5f113a90401625260efe91098"


def _find_csv_by_sha(expected_sha: str) -> Path:
    for path in Path("storage").rglob("all_planet_scan_v2_enriched_*.csv"):
        if sha256(path.read_bytes()).hexdigest() == expected_sha:
            return path
    raise AssertionError(f"Could not find enriched CSV with SHA-256 {expected_sha}")


@pytest.fixture(scope="module")
def covid_enriched_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    result = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            date(2019, 11, 1),
            date(2020, 7, 31),
            storage_root=tmp_path_factory.mktemp("proximity_covid_current"),
        )
    )
    return Path(result["enriched_csv_path"])


@pytest.fixture(scope="module")
def liberation_enriched_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    result = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            date(2025, 2, 15),
            date(2025, 4, 15),
            storage_root=tmp_path_factory.mktemp("proximity_liberation_current"),
        )
    )
    return Path(result["enriched_csv_path"])


def _read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _bool(value: str) -> bool:
    assert value in {"TRUE", "FALSE"}
    return value == "TRUE"


def _fixture_row(overrides: dict[str, str] | None = None) -> dict[str, str]:
    row: dict[str, str] = {
        "schema_version": SCHEMA_VERSION,
        "scanner_version": SCANNER_VERSION,
        "export_schema_version": EXPORT_SCHEMA_VERSION,
        "feature_version": FEATURE_VERSION,
        "scan_start_utc": "2025-01-01T00:00:00Z",
        "scan_end_utc": "2025-01-01T23:59:59Z",
        "event_id": "APSV2_TEST_EVENT",
        "event_time_utc": "2025-01-01T12:00:00Z",
        "event_type": "ASPECT",
        "event_label": "TEST EVENT",
        "raw_csv_sha256": "raw-sha",
    }
    for index, body in enumerate(BODY_ORDER):
        longitude = float(index * 27)
        row[f"{body}_sidereal_longitude"] = str(longitude)
        row[f"{body}_vedic_rashi"] = "Aries" if index < 2 else "Taurus"
        row[f"{body}_vedic_nakshatra"] = "Ashwini"
        row[f"{body}_vedic_nakshatra_index"] = "1"
        row[f"{body}_vedic_nakshatra_pada"] = "1"
    if overrides:
        row.update(overrides)
    return row


def _expected_active_edges(enriched_rows: list[dict[str, str]]) -> list[dict[str, object]]:
    edges: list[dict[str, object]] = []
    for row in enriched_rows:
        for index_a, body_a in enumerate(BODY_ORDER):
            for body_b in BODY_ORDER[index_a + 1 :]:
                lon_a = float(row[f"{body_a}_sidereal_longitude"])
                lon_b = float(row[f"{body_b}_sidereal_longitude"])
                separation = min(abs((lon_a % 360.0) - (lon_b % 360.0)), 360.0 - abs((lon_a % 360.0) - (lon_b % 360.0)))
                same_rashi = row[f"{body_a}_vedic_rashi"] == row[f"{body_b}_vedic_rashi"] and row[f"{body_a}_vedic_rashi"] != ""
                same_nak = (
                    row[f"{body_a}_vedic_nakshatra_index"] == row[f"{body_b}_vedic_nakshatra_index"]
                    and row[f"{body_a}_vedic_nakshatra_index"] != ""
                )
                same_pada = same_nak and row[f"{body_a}_vedic_nakshatra_pada"] == row[f"{body_b}_vedic_nakshatra_pada"]
                within_5 = separation <= 5.0 + PROXIMITY_EPSILON_DEG
                if same_rashi or same_nak or same_pada or within_5:
                    edges.append(
                        {
                            "event_id": row["event_id"],
                            "body_a": body_a,
                            "body_b": body_b,
                            "separation": separation,
                            "same_rashi": same_rashi,
                            "same_nakshatra": same_nak,
                            "same_pada": same_pada,
                            "within_5_deg": within_5,
                            "within_3d20": separation <= PADA_SPAN_DEG + PROXIMITY_EPSILON_DEG,
                            "within_1_deg": separation <= 1.0 + PROXIMITY_EPSILON_DEG,
                        }
                    )
    return edges


def test_circular_geometry() -> None:
    assert circular_distance_deg(10, 12) == pytest.approx(2.0)
    assert circular_distance_deg(359.8, 0.2) == pytest.approx(0.4)
    assert circular_distance_deg(0, 180) == pytest.approx(180.0)
    assert circular_distance_deg(12, 10) == circular_distance_deg(10, 12)
    for value in [-720.0, -1.0, 0.0, 361.0, 720.0]:
        normalized = normalize_longitude_deg(value)
        assert 0.0 <= normalized < 360.0
        assert 0.0 <= circular_distance_deg(value, 45.0) <= 180.0


@pytest.mark.parametrize(
    ("distance", "within_5", "within_3d20", "within_1"),
    [
        (1.0, True, True, True),
        (1.0 + 2e-9, True, True, False),
        (PADA_SPAN_DEG, True, True, False),
        (PADA_SPAN_DEG + 2e-9, True, False, False),
        (5.0, True, False, False),
        (5.0 + 2e-9, False, False, False),
    ],
)
def test_inclusive_thresholds(distance: float, within_5: bool, within_3d20: bool, within_1: bool) -> None:
    row = _fixture_row(
        {
            "Sun_sidereal_longitude": "0.0",
            "Moon_sidereal_longitude": str(distance),
            "Sun_vedic_rashi": "Aries",
            "Moon_vedic_rashi": "Taurus",
            "Sun_vedic_nakshatra_index": "1",
            "Moon_vedic_nakshatra_index": "2",
            "Sun_vedic_nakshatra_pada": "1",
            "Moon_vedic_nakshatra_pada": "2",
        }
    )
    edge = build_pairwise_proximity_edge(row, "Sun", "Moon")
    assert edge["within_5_deg"] == within_5
    assert edge["within_3d20"] == within_3d20
    assert edge["within_1_deg"] == within_1


def test_categorical_rules() -> None:
    row = _fixture_row(
        {
            "Sun_vedic_rashi": "Aries",
            "Moon_vedic_rashi": "Aries",
            "Sun_vedic_nakshatra_index": "1",
            "Moon_vedic_nakshatra_index": "1",
            "Sun_vedic_nakshatra_pada": "1",
            "Moon_vedic_nakshatra_pada": "1",
            "Mercury_vedic_rashi": "Taurus",
            "Mercury_vedic_nakshatra_index": "2",
            "Mercury_vedic_nakshatra_pada": "1",
        }
    )
    same = build_pairwise_proximity_edge(row, "Sun", "Moon")
    different_pada_only = build_pairwise_proximity_edge(row, "Sun", "Mercury")
    assert same["same_rashi"] is True
    assert same["same_nakshatra"] is True
    assert same["same_pada"] is True
    assert different_pada_only["same_rashi"] is False
    assert different_pada_only["same_nakshatra"] is False
    assert different_pada_only["same_pada"] is False
    assert (not same["same_pada"]) or same["same_nakshatra"]


def test_pair_generation_and_edge_id() -> None:
    pairs = list(iter_body_pairs())
    assert len(pairs) == 66
    assert len({tuple(pair) for pair in pairs}) == 66
    assert all(a != b for a, b in pairs)
    assert pairs[0] == ("Sun", "Moon")
    assert pairs[-1] == ("Rahu", "Ketu")
    assert set(BODY_ORDER) == {body for pair in pairs for body in pair}
    assert deterministic_proximity_edge_id("E1", "Moon", "Sun") == deterministic_proximity_edge_id("E1", "Sun", "Moon")


def test_active_edge_filtering() -> None:
    row = _fixture_row(
        {
            "Sun_sidereal_longitude": "0.0",
            "Moon_sidereal_longitude": "0.5",
            "Mercury_sidereal_longitude": "2.5",
            "Venus_sidereal_longitude": "4.5",
            "Mars_sidereal_longitude": "20.0",
            "Jupiter_sidereal_longitude": "80.0",
            "Mars_vedic_rashi": "Cancer",
            "Jupiter_vedic_rashi": "Cancer",
            "Saturn_sidereal_longitude": "100.0",
            "Uranus_sidereal_longitude": "115.0",
            "Saturn_vedic_nakshatra": "Krittika",
            "Uranus_vedic_nakshatra": "Krittika",
            "Saturn_vedic_nakshatra_index": "3",
            "Uranus_vedic_nakshatra_index": "3",
            "Saturn_vedic_nakshatra_pada": "1",
            "Uranus_vedic_nakshatra_pada": "2",
            "Neptune_sidereal_longitude": "180.0",
            "Pluto_sidereal_longitude": "240.0",
            "Neptune_vedic_rashi": "Libra",
            "Pluto_vedic_rashi": "Pisces",
            "Neptune_vedic_nakshatra_index": "10",
            "Pluto_vedic_nakshatra_index": "20",
            "Neptune_vedic_nakshatra_pada": "1",
            "Pluto_vedic_nakshatra_pada": "4",
        }
    )
    emitted = {(edge["body_a"], edge["body_b"]) for edge in build_proximity_edges_for_event(row)}
    assert ("Sun", "Moon") in emitted
    assert ("Sun", "Mercury") in emitted
    assert ("Sun", "Venus") in emitted
    assert ("Mars", "Jupiter") in emitted
    assert ("Saturn", "Uranus") in emitted
    assert ("Neptune", "Pluto") not in emitted


def test_circular_boundary_uses_numeric_longitude_but_canonical_categories() -> None:
    row = _fixture_row(
        {
            "Sun_sidereal_longitude": "359.8",
            "Moon_sidereal_longitude": "0.2",
            "Sun_vedic_rashi": "Pisces",
            "Moon_vedic_rashi": "Aries",
            "Sun_vedic_nakshatra_index": "27",
            "Moon_vedic_nakshatra_index": "1",
            "Sun_vedic_nakshatra_pada": "4",
            "Moon_vedic_nakshatra_pada": "1",
        }
    )
    edge = build_pairwise_proximity_edge(row, "Sun", "Moon")
    assert edge["circular_separation_deg"] == pytest.approx(0.4)
    assert edge["within_1_deg"] is True
    assert edge["within_3d20"] is True
    assert edge["within_5_deg"] is True
    assert edge["same_rashi"] is False


def test_retrograde_ingress_canonical_category_contract(covid_enriched_path: Path) -> None:
    rows = pd.read_csv(covid_enriched_path, dtype=str).fillna("")
    mercury = rows[rows["event_id"].eq("APSV2_2FEA58CF673B4364AE12")].iloc[0].to_dict()
    # Mercury and another body may share numeric boundary coordinates while retaining
    # the accepted canonical rashi/pada fields from enrichment.
    feature = extract_vedic_body_feature(mercury, "Mercury")
    assert feature["sidereal_longitude"] == pytest.approx(210.0)
    assert feature["vedic_rashi"] == "Libra"
    assert feature["vedic_nakshatra"] == "Vishakha"
    assert feature["vedic_nakshatra_pada"] == "3"


@pytest.mark.parametrize("fixture_name", ["covid_enriched_path", "liberation_enriched_path"])
def test_whole_file_acceptance_invariants(request: pytest.FixtureRequest, fixture_name: str, tmp_path: Path) -> None:
    enriched_path = request.getfixturevalue(fixture_name)
    output_path = tmp_path / f"{fixture_name}_proximity.csv"
    result = build_proximity_edge_export(enriched_path, output_path)
    _, enriched_rows = _read_csv(enriched_path)
    _, sidecar_rows = _read_csv(output_path)
    expected_edges = _expected_active_edges(enriched_rows)
    assert result["source_event_count"] == len(enriched_rows)
    assert result["pairs_evaluated"] == len(enriched_rows) * 66
    assert result["emitted_edge_count"] == len(expected_edges)
    assert len(sidecar_rows) == len(expected_edges)
    expected_by_key = {(edge["event_id"], edge["body_a"], edge["body_b"]): edge for edge in expected_edges}
    seen_pairs: set[tuple[str, str, str]] = set()
    seen_ids: set[str] = set()
    enriched_by_event = {row["event_id"]: row for row in enriched_rows}
    for row in sidecar_rows:
        assert row["event_id"] in enriched_by_event
        assert row["proximity_schema_version"] == PROXIMITY_SCHEMA_VERSION
        assert row["proximity_feature_version"] == PROXIMITY_FEATURE_VERSION
        assert row["zodiac_frame"] == ZODIAC_FRAME
        assert row["raw_schema_version"] == SCHEMA_VERSION
        assert row["scanner_version"] == SCANNER_VERSION
        assert row["vedic_feature_version"] == FEATURE_VERSION
        pair_key = (row["event_id"], row["body_a"], row["body_b"])
        assert pair_key not in seen_pairs
        seen_pairs.add(pair_key)
        assert row["proximity_edge_id"] not in seen_ids
        seen_ids.add(row["proximity_edge_id"])
        assert BODY_ORDER.index(row["body_a"]) < BODY_ORDER.index(row["body_b"])
        expected = expected_by_key[pair_key]
        assert float(row["circular_separation_deg"]) == pytest.approx(expected["separation"], abs=1e-9)
        assert 0.0 <= float(row["circular_separation_deg"]) <= 180.0
        assert _bool(row["within_1_deg"]) <= _bool(row["within_3d20"]) <= _bool(row["within_5_deg"])
        if _bool(row["same_pada"]):
            assert _bool(row["same_nakshatra"])
        assert any(_bool(row[field]) for field in ["same_rashi", "same_nakshatra", "same_pada", "within_5_deg"])
        source = enriched_by_event[row["event_id"]]
        assert float(row["body_a_sidereal_longitude"]) == pytest.approx(float(source[f"{row['body_a']}_sidereal_longitude"]))
        assert float(row["body_b_sidereal_longitude"]) == pytest.approx(float(source[f"{row['body_b']}_sidereal_longitude"]))


def test_proximity_generation_does_not_modify_source_enriched(covid_enriched_path: Path, tmp_path: Path) -> None:
    before = covid_enriched_path.read_bytes()
    build_proximity_edge_export(covid_enriched_path, tmp_path / "edges.csv")
    after = covid_enriched_path.read_bytes()
    assert after == before


def test_proximity_determinism(covid_enriched_path: Path, tmp_path: Path) -> None:
    first = tmp_path / "first.csv"
    second = tmp_path / "second.csv"
    build_proximity_edge_export(covid_enriched_path, first)
    build_proximity_edge_export(covid_enriched_path, second)
    assert canonical_proximity_hash(first) == canonical_proximity_hash(second)
    _, first_rows = _read_csv(first)
    _, second_rows = _read_csv(second)
    assert [(row["event_id"], row["body_a"], row["body_b"], row["proximity_edge_id"]) for row in first_rows] == [
        (row["event_id"], row["body_a"], row["body_b"], row["proximity_edge_id"]) for row in second_rows
    ]


def test_version_and_input_gates(covid_enriched_path: Path, tmp_path: Path) -> None:
    fields, rows = _read_csv(covid_enriched_path)
    cases = {
        "stale_raw": ("scanner_version", "2.0.3", "scanner"),
        "stale_vedic": ("feature_version", "0.1.1", "Vedic"),
        "missing_longitude": ("Sun_sidereal_longitude", "", "Sun_sidereal_longitude"),
        "missing_rashi": ("Sun_vedic_rashi", "", "Sun_vedic_rashi"),
        "missing_nak": ("Sun_vedic_nakshatra_index", "", "Sun_vedic_nakshatra_index"),
        "missing_pada": ("Sun_vedic_nakshatra_pada", "", "Sun_vedic_nakshatra_pada"),
    }
    for name, (column, value, message) in cases.items():
        bad = tmp_path / f"{name}.csv"
        mutated = [dict(row) for row in rows]
        mutated[0][column] = value
        with bad.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields, lineterminator="\n")
            writer.writeheader()
            writer.writerows(mutated)
        with pytest.raises(AllPlanetScanV2ProximityValidationError, match=message):
            build_proximity_edge_export(bad, tmp_path / f"{name}_edges.csv")

    mixed = tmp_path / "mixed.csv"
    mutated = [dict(row) for row in rows]
    mutated[1]["feature_version"] = "0.1.1"
    with mixed.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(mutated)
    with pytest.raises(AllPlanetScanV2ProximityValidationError, match="mixed"):
        validate_enriched_csv_for_proximity(mixed)

    duplicate = tmp_path / "duplicate.csv"
    mutated = [dict(row) for row in rows]
    mutated[1]["event_id"] = mutated[0]["event_id"]
    with duplicate.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(mutated)
    with pytest.raises(AllPlanetScanV2ProximityValidationError, match="Duplicate source event_id"):
        validate_enriched_csv_for_proximity(duplicate)

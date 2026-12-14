from __future__ import annotations

import csv
from datetime import datetime, timezone
from hashlib import sha256
import math
from pathlib import Path
from typing import Iterable

from all_planet_scan_v2 import SCANNER_VERSION, SCHEMA_VERSION
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION, FEATURE_VERSION, ZODIAC_FRAME


PROXIMITY_SCHEMA_VERSION = "APS_PROXIMITY_V0_1"
PROXIMITY_FEATURE_VERSION = "0.1.0"
SUPPORTED_ENRICHED_EXPORT_SCHEMA_VERSIONS = {"APS_ENRICHED_V0_1", EXPORT_SCHEMA_VERSION}
BODY_ORDER = (
    "Sun",
    "Moon",
    "Mercury",
    "Venus",
    "Mars",
    "Jupiter",
    "Saturn",
    "Uranus",
    "Neptune",
    "Pluto",
    "Rahu",
    "Ketu",
)
PADA_SPAN_DEG = 10.0 / 3.0
PROXIMITY_EPSILON_DEG = 1e-9

PROXIMITY_COLUMNS = [
    "proximity_schema_version",
    "proximity_feature_version",
    "run_id",
    "event_id",
    "proximity_edge_id",
    "event_time_utc",
    "event_type",
    "event_label",
    "zodiac_frame",
    "body_a",
    "body_b",
    "body_a_sidereal_longitude",
    "body_b_sidereal_longitude",
    "circular_separation_deg",
    "body_a_vedic_rashi",
    "body_b_vedic_rashi",
    "same_rashi",
    "body_a_vedic_nakshatra",
    "body_b_vedic_nakshatra",
    "body_a_vedic_nakshatra_index",
    "body_b_vedic_nakshatra_index",
    "same_nakshatra",
    "body_a_vedic_nakshatra_pada",
    "body_b_vedic_nakshatra_pada",
    "same_pada",
    "within_5_deg",
    "within_3d20",
    "within_1_deg",
    "raw_schema_version",
    "scanner_version",
    "vedic_feature_version",
    "raw_csv_sha256",
    "enriched_csv_sha256",
    "generated_at_utc",
]


class AllPlanetScanV2ProximityError(ValueError):
    """Raised when the proximity sidecar cannot be generated."""


class AllPlanetScanV2ProximityValidationError(AllPlanetScanV2ProximityError):
    """Raised when enriched input or sidecar output fails validation."""


def normalize_longitude_deg(longitude: float) -> float:
    normalized = longitude % 360.0
    if abs(normalized - 360.0) <= 1e-12 or normalized == 0.0:
        return 0.0
    return normalized


def circular_distance_deg(longitude_a: float, longitude_b: float) -> float:
    a = normalize_longitude_deg(float(longitude_a))
    b = normalize_longitude_deg(float(longitude_b))
    raw_difference = abs(a - b)
    return min(raw_difference, 360.0 - raw_difference)


def _body_index(body: str) -> int:
    try:
        return BODY_ORDER.index(body)
    except ValueError as exc:
        raise AllPlanetScanV2ProximityValidationError(f"Unknown body: {body}") from exc


def _canonical_pair(body_a: str, body_b: str) -> tuple[str, str]:
    if body_a == body_b:
        raise AllPlanetScanV2ProximityValidationError("Self-pairs are not valid proximity edges.")
    return (body_a, body_b) if _body_index(body_a) < _body_index(body_b) else (body_b, body_a)


def deterministic_proximity_edge_id(event_id: str, body_a: str, body_b: str) -> str:
    canonical_a, canonical_b = _canonical_pair(body_a, body_b)
    digest = sha256(
        f"{PROXIMITY_SCHEMA_VERSION}|{PROXIMITY_FEATURE_VERSION}|{event_id}|{canonical_a}|{canonical_b}".encode("utf-8")
    ).hexdigest()[:20].upper()
    return f"APS_PROX_EDGE_{digest}"


def iter_body_pairs() -> Iterable[tuple[str, str]]:
    for index, body_a in enumerate(BODY_ORDER):
        for body_b in BODY_ORDER[index + 1 :]:
            yield body_a, body_b


def _required_body_columns(body: str) -> list[str]:
    return [
        f"{body}_sidereal_longitude",
        f"{body}_vedic_rashi",
        f"{body}_vedic_nakshatra",
        f"{body}_vedic_nakshatra_index",
        f"{body}_vedic_nakshatra_pada",
    ]


def _parse_float(value: str, *, label: str) -> float:
    try:
        number = float(value)
    except ValueError as exc:
        raise AllPlanetScanV2ProximityValidationError(f"Invalid numeric {label}: {value}") from exc
    if not math.isfinite(number):
        raise AllPlanetScanV2ProximityValidationError(f"Invalid numeric {label}: {value}")
    return number


def extract_vedic_body_feature(enriched_row: dict[str, str], body: str) -> dict[str, object]:
    for column in _required_body_columns(body):
        if column not in enriched_row or enriched_row[column] == "":
            raise AllPlanetScanV2ProximityValidationError(f"Missing required {column}")
    longitude = _parse_float(enriched_row[f"{body}_sidereal_longitude"], label=f"{body}_sidereal_longitude")
    return {
        "body": body,
        "sidereal_longitude": longitude,
        "sidereal_longitude_text": enriched_row[f"{body}_sidereal_longitude"],
        "vedic_rashi": enriched_row[f"{body}_vedic_rashi"],
        "vedic_nakshatra": enriched_row[f"{body}_vedic_nakshatra"],
        "vedic_nakshatra_index": enriched_row[f"{body}_vedic_nakshatra_index"],
        "vedic_nakshatra_pada": enriched_row[f"{body}_vedic_nakshatra_pada"],
    }


def _bool_text(value: bool) -> str:
    return "TRUE" if value else "FALSE"


def _format_deg(value: float) -> str:
    if value == 0.0:
        value = 0.0
    return format(value, ".9f")


def build_pairwise_proximity_edge(enriched_row: dict[str, str], body_a: str, body_b: str) -> dict[str, object]:
    canonical_a, canonical_b = _canonical_pair(body_a, body_b)
    feature_a = extract_vedic_body_feature(enriched_row, canonical_a)
    feature_b = extract_vedic_body_feature(enriched_row, canonical_b)
    separation = circular_distance_deg(float(feature_a["sidereal_longitude"]), float(feature_b["sidereal_longitude"]))
    same_rashi = bool(feature_a["vedic_rashi"] and feature_a["vedic_rashi"] == feature_b["vedic_rashi"])
    same_nakshatra = bool(
        feature_a["vedic_nakshatra_index"] and feature_a["vedic_nakshatra_index"] == feature_b["vedic_nakshatra_index"]
    )
    same_pada = same_nakshatra and bool(
        feature_a["vedic_nakshatra_pada"] and feature_a["vedic_nakshatra_pada"] == feature_b["vedic_nakshatra_pada"]
    )
    return {
        "event_id": enriched_row["event_id"],
        "body_a": canonical_a,
        "body_b": canonical_b,
        "body_a_sidereal_longitude": feature_a["sidereal_longitude_text"],
        "body_b_sidereal_longitude": feature_b["sidereal_longitude_text"],
        "circular_separation_deg": separation,
        "body_a_vedic_rashi": feature_a["vedic_rashi"],
        "body_b_vedic_rashi": feature_b["vedic_rashi"],
        "same_rashi": same_rashi,
        "body_a_vedic_nakshatra": feature_a["vedic_nakshatra"],
        "body_b_vedic_nakshatra": feature_b["vedic_nakshatra"],
        "body_a_vedic_nakshatra_index": feature_a["vedic_nakshatra_index"],
        "body_b_vedic_nakshatra_index": feature_b["vedic_nakshatra_index"],
        "same_nakshatra": same_nakshatra,
        "body_a_vedic_nakshatra_pada": feature_a["vedic_nakshatra_pada"],
        "body_b_vedic_nakshatra_pada": feature_b["vedic_nakshatra_pada"],
        "same_pada": same_pada,
        "within_5_deg": separation <= 5.0 + PROXIMITY_EPSILON_DEG,
        "within_3d20": separation <= PADA_SPAN_DEG + PROXIMITY_EPSILON_DEG,
        "within_1_deg": separation <= 1.0 + PROXIMITY_EPSILON_DEG,
    }


def _is_active_edge(edge: dict[str, object]) -> bool:
    return bool(edge["same_rashi"] or edge["same_nakshatra"] or edge["same_pada"] or edge["within_5_deg"])


def build_proximity_edges_for_event(enriched_row: dict[str, str]) -> list[dict[str, object]]:
    edges = []
    for body_a, body_b in iter_body_pairs():
        edge = build_pairwise_proximity_edge(enriched_row, body_a, body_b)
        if _is_active_edge(edge):
            edges.append(edge)
    return edges


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _require_uniform(rows: list[dict[str, str]], column: str, expected: str | None = None) -> str:
    label = "Vedic feature_version" if column == "feature_version" else column
    values = {row.get(column, "") for row in rows}
    if len(values) != 1:
        raise AllPlanetScanV2ProximityValidationError(f"Input enriched CSV has mixed {label} metadata.")
    value = next(iter(values))
    if value == "":
        raise AllPlanetScanV2ProximityValidationError(f"Input enriched CSV missing {label} metadata.")
    if expected is not None and value != expected:
        raise AllPlanetScanV2ProximityValidationError(f"Input enriched CSV has stale {label}: {value}")
    return value


def validate_enriched_csv_for_proximity(enriched_csv_path: Path | str) -> dict[str, object]:
    path = Path(enriched_csv_path)
    fieldnames, rows = _csv_rows(path)
    if not rows:
        raise AllPlanetScanV2ProximityValidationError("Input enriched CSV has no rows.")
    for column in ["event_id", "event_time_utc", "event_type", "event_label", "raw_csv_sha256"]:
        if column not in fieldnames:
            raise AllPlanetScanV2ProximityValidationError(f"Input enriched CSV missing {column}")
    _require_uniform(rows, "schema_version", SCHEMA_VERSION)
    _require_uniform(rows, "scanner_version", SCANNER_VERSION)
    export_schema_version = _require_uniform(rows, "export_schema_version")
    if export_schema_version not in SUPPORTED_ENRICHED_EXPORT_SCHEMA_VERSIONS:
        raise AllPlanetScanV2ProximityValidationError(f"Input enriched CSV has stale export_schema_version: {export_schema_version}")
    _require_uniform(rows, "feature_version", FEATURE_VERSION)
    raw_sha = _require_uniform(rows, "raw_csv_sha256")
    event_ids = [row["event_id"] for row in rows]
    if len(event_ids) != len(set(event_ids)):
        raise AllPlanetScanV2ProximityValidationError("Duplicate source event_id in enriched CSV.")
    missing_columns = [column for body in BODY_ORDER for column in _required_body_columns(body) if column not in fieldnames]
    if missing_columns:
        raise AllPlanetScanV2ProximityValidationError(f"Input enriched CSV missing required columns: {missing_columns}")
    for row in rows:
        for body in BODY_ORDER:
            extract_vedic_body_feature(row, body)
    return {
        "fieldnames": fieldnames,
        "rows": rows,
        "source_event_count": len(rows),
        "raw_csv_sha256": raw_sha,
        "enriched_csv_sha256": sha256(path.read_bytes()).hexdigest(),
        "run_id": path.parent.name,
        "scan_start_utc": _require_uniform(rows, "scan_start_utc"),
        "scan_end_utc": _require_uniform(rows, "scan_end_utc"),
    }


def _iso_utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _sidecar_filename_from_input(enriched_csv_path: Path) -> str:
    stem = enriched_csv_path.stem.replace("all_planet_scan_v2_enriched_", "")
    return f"all_planet_scan_v2_proximity_edges_{stem}.csv"


def _write_rows(path: Path, rows: Iterable[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=PROXIMITY_COLUMNS, lineterminator="\n", extrasaction="raise")
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def build_proximity_edge_export(enriched_csv_path: Path | str, output_path: Path | str | None = None) -> dict[str, object]:
    enriched_path = Path(enriched_csv_path)
    validation = validate_enriched_csv_for_proximity(enriched_path)
    output = Path(output_path) if output_path is not None else enriched_path.parent / _sidecar_filename_from_input(enriched_path)
    generated_at = _iso_utc_now()
    output_rows: list[dict[str, str]] = []
    pairs_evaluated = 0
    for enriched_row in validation["rows"]:
        for body_a, body_b in iter_body_pairs():
            pairs_evaluated += 1
            edge = build_pairwise_proximity_edge(enriched_row, body_a, body_b)
            if not _is_active_edge(edge):
                continue
            output_rows.append(
                {
                    "proximity_schema_version": PROXIMITY_SCHEMA_VERSION,
                    "proximity_feature_version": PROXIMITY_FEATURE_VERSION,
                    "run_id": str(validation["run_id"]),
                    "event_id": enriched_row["event_id"],
                    "proximity_edge_id": deterministic_proximity_edge_id(enriched_row["event_id"], str(edge["body_a"]), str(edge["body_b"])),
                    "event_time_utc": enriched_row["event_time_utc"],
                    "event_type": enriched_row["event_type"],
                    "event_label": enriched_row["event_label"],
                    "zodiac_frame": ZODIAC_FRAME,
                    "body_a": str(edge["body_a"]),
                    "body_b": str(edge["body_b"]),
                    "body_a_sidereal_longitude": str(edge["body_a_sidereal_longitude"]),
                    "body_b_sidereal_longitude": str(edge["body_b_sidereal_longitude"]),
                    "circular_separation_deg": _format_deg(float(edge["circular_separation_deg"])),
                    "body_a_vedic_rashi": str(edge["body_a_vedic_rashi"]),
                    "body_b_vedic_rashi": str(edge["body_b_vedic_rashi"]),
                    "same_rashi": _bool_text(bool(edge["same_rashi"])),
                    "body_a_vedic_nakshatra": str(edge["body_a_vedic_nakshatra"]),
                    "body_b_vedic_nakshatra": str(edge["body_b_vedic_nakshatra"]),
                    "body_a_vedic_nakshatra_index": str(edge["body_a_vedic_nakshatra_index"]),
                    "body_b_vedic_nakshatra_index": str(edge["body_b_vedic_nakshatra_index"]),
                    "same_nakshatra": _bool_text(bool(edge["same_nakshatra"])),
                    "body_a_vedic_nakshatra_pada": str(edge["body_a_vedic_nakshatra_pada"]),
                    "body_b_vedic_nakshatra_pada": str(edge["body_b_vedic_nakshatra_pada"]),
                    "same_pada": _bool_text(bool(edge["same_pada"])),
                    "within_5_deg": _bool_text(bool(edge["within_5_deg"])),
                    "within_3d20": _bool_text(bool(edge["within_3d20"])),
                    "within_1_deg": _bool_text(bool(edge["within_1_deg"])),
                    "raw_schema_version": SCHEMA_VERSION,
                    "scanner_version": SCANNER_VERSION,
                    "vedic_feature_version": FEATURE_VERSION,
                    "raw_csv_sha256": str(validation["raw_csv_sha256"]),
                    "enriched_csv_sha256": str(validation["enriched_csv_sha256"]),
                    "generated_at_utc": generated_at,
                }
            )
    output_sha = _write_rows(output, output_rows)
    return {
        "proximity_csv_path": output,
        "proximity_csv_sha256": output_sha,
        "proximity_semantic_sha256": canonical_proximity_hash(output),
        "source_event_count": validation["source_event_count"],
        "pairs_evaluated": pairs_evaluated,
        "emitted_edge_count": len(output_rows),
        "enriched_csv_sha256": validation["enriched_csv_sha256"],
        "raw_csv_sha256": validation["raw_csv_sha256"],
    }


def canonical_proximity_hash(proximity_csv_path: Path | str) -> str:
    path = Path(proximity_csv_path)
    fieldnames, rows = _csv_rows(path)
    stable_fields = [field for field in fieldnames if field != "generated_at_utc"]
    buffer_rows = []
    for row in rows:
        buffer_rows.append({field: row.get(field, "") for field in stable_fields})
    from io import StringIO

    buffer = StringIO()
    writer = csv.DictWriter(buffer, fieldnames=stable_fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(buffer_rows)
    return sha256(buffer.getvalue().encode("utf-8")).hexdigest()

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
from io import StringIO
import math
from pathlib import Path
from typing import Callable, Iterable

import pandas as pd
import swisseph as swe

from all_planet_scan_v2 import (
    BODIES,
    CSV_COLUMNS,
    SCANNER_VERSION,
    SCHEMA_VERSION,
    AllPlanetScanV2Config,
    AllPlanetScanV2Cancelled,
    build_all_planet_scan_v2_csv,
    datetime_from_jd,
    jd_from_datetime,
    validate_current_acceptance_csv,
)
from all_planet_scan_v2_field_summary import (
    FIELD_SUMMARY_COLUMNS,
    build_event_field_summary,
    validate_event_field_summary,
)


FEATURE_SCHEMA_VERSION = "APS_VEDIC_BODY_FEATURES_V0_1"
FEATURE_RULEBOOK_VERSION = "VEDIC_FEATURE_RULEBOOK_V0_1"
FEATURE_VERSION = "0.1.2"
EXPORT_SCHEMA_VERSION = "APS_ENRICHED_V0_2"
ZODIAC_FRAME = "SIDEREAL_LAHIRI"
AYANAMSHA_NAME = "LAHIRI"
NODE_TYPE = "True Node"
SIDEREAL_LONGITUDE_TOLERANCE_DEG = 1e-7
FLOAT_FORMAT = ".9f"
CLASSIFICATION_EPSILON_DEG = 1e-10

RASHI_NAMES = [
    "Aries",
    "Taurus",
    "Gemini",
    "Cancer",
    "Leo",
    "Virgo",
    "Libra",
    "Scorpio",
    "Sagittarius",
    "Capricorn",
    "Aquarius",
    "Pisces",
]
RASHI_LORDS = [
    "Mars",
    "Venus",
    "Mercury",
    "Moon",
    "Sun",
    "Mercury",
    "Venus",
    "Mars",
    "Jupiter",
    "Saturn",
    "Saturn",
    "Jupiter",
]
NAKSHATRA_NAMES = [
    "Ashwini",
    "Bharani",
    "Krittika",
    "Rohini",
    "Mrigashira",
    "Ardra",
    "Punarvasu",
    "Pushya",
    "Ashlesha",
    "Magha",
    "Purva Phalguni",
    "Uttara Phalguni",
    "Hasta",
    "Chitra",
    "Swati",
    "Vishakha",
    "Anuradha",
    "Jyeshtha",
    "Mula",
    "Purva Ashadha",
    "Uttara Ashadha",
    "Shravana",
    "Dhanishta",
    "Shatabhisha",
    "Purva Bhadrapada",
    "Uttara Bhadrapada",
    "Revati",
]
NAKSHATRA_LORD_SEQUENCE = ["Ketu", "Venus", "Sun", "Moon", "Mars", "Rahu", "Jupiter", "Saturn", "Mercury"]
NAKSHATRA_LORDS = NAKSHATRA_LORD_SEQUENCE * 3

SIDECAR_COLUMNS = [
    "run_id",
    "event_id",
    "event_time_utc",
    "event_type",
    "event_label",
    "body",
    "body_order",
    "sidereal_longitude",
    "rashi",
    "rashi_index",
    "degree_in_rashi",
    "rashi_lord",
    "nakshatra",
    "nakshatra_index",
    "nakshatra_pada",
    "nakshatra_lord",
    "zodiac_frame",
    "ayanamsha_name",
    "ayanamsha_degrees",
    "node_type",
    "ephemeris_version",
    "raw_schema_version",
    "raw_scanner_version",
    "raw_csv_sha256",
    "raw_semantic_sha256",
    "feature_schema_version",
    "feature_rulebook_version",
    "feature_version",
    "feature_generated_at_utc",
]

COMMON_ENRICHED_COLUMNS = [
    "export_schema_version",
    "feature_schema_version",
    "feature_rulebook_version",
    "feature_version",
    "vedic_zodiac_frame",
    "vedic_ayanamsha_name",
    "vedic_ayanamsha_degrees",
    "raw_csv_sha256",
    "raw_semantic_sha256",
]
BODY_FEATURE_SUFFIXES = [
    "vedic_rashi",
    "vedic_rashi_index",
    "vedic_degree_in_rashi",
    "vedic_rashi_lord",
    "vedic_nakshatra",
    "vedic_nakshatra_index",
    "vedic_nakshatra_pada",
    "vedic_nakshatra_lord",
]
ENRICHED_BODY_FEATURE_COLUMNS = [f"{body}_{suffix}" for body in BODIES for suffix in BODY_FEATURE_SUFFIXES]
ENRICHED_FEATURE_COLUMNS = COMMON_ENRICHED_COLUMNS + ENRICHED_BODY_FEATURE_COLUMNS + FIELD_SUMMARY_COLUMNS


class AllPlanetScanV2VedicFeatureError(ValueError):
    """Raised when Phase 1A Vedic body-feature generation cannot proceed."""


class AllPlanetScanV2VedicFeatureValidationError(AllPlanetScanV2VedicFeatureError):
    """Raised when the Vedic body-feature sidecar fails validation."""


class AllPlanetScanV2EnrichedExportError(ValueError):
    """Raised when the enriched export cannot be built or validated."""


@dataclass(frozen=True)
class VedicArtifactPackage:
    raw_csv_path: Path
    feature_csv_path: Path
    enriched_csv_path: Path
    raw_csv_sha256: str
    raw_semantic_sha256: str
    feature_csv_sha256: str
    enriched_csv_sha256: str
    raw_row_count: int
    feature_row_count: int
    enriched_row_count: int


def normalize_sidereal_longitude(value: float) -> float:
    normalized = value % 360.0
    if abs(normalized - 360.0) <= 1e-12 or abs(normalized) <= 1e-12:
        return 0.0
    return normalized


def _format_float(value: float) -> str:
    if value == 0.0:
        value = 0.0
    return format(value, FLOAT_FORMAT)


def classify_rashi(sidereal_longitude: float) -> dict[str, object]:
    longitude = normalize_sidereal_longitude(sidereal_longitude)
    adjusted = normalize_sidereal_longitude(longitude + CLASSIFICATION_EPSILON_DEG)
    index0 = int(math.floor(adjusted / 30.0)) % 12
    degree = longitude - (index0 * 30.0)
    if degree < 0.0 and abs(degree) <= CLASSIFICATION_EPSILON_DEG:
        degree = 0.0
    if degree >= 30.0:
        degree = 0.0
        index0 = (index0 + 1) % 12
    return {
        "rashi": RASHI_NAMES[index0],
        "rashi_index": index0 + 1,
        "degree_in_rashi": degree,
        "rashi_lord": RASHI_LORDS[index0],
    }


def classify_nakshatra(sidereal_longitude: float) -> dict[str, object]:
    longitude = normalize_sidereal_longitude(sidereal_longitude)
    adjusted = normalize_sidereal_longitude(longitude + CLASSIFICATION_EPSILON_DEG)
    nak_span = 40.0 / 3.0
    pada_span = 10.0 / 3.0
    nak_index0 = int(math.floor(adjusted / nak_span)) % 27
    degree_in_nakshatra = adjusted - nak_index0 * nak_span
    if degree_in_nakshatra < 0.0 and abs(degree_in_nakshatra) <= CLASSIFICATION_EPSILON_DEG:
        degree_in_nakshatra = 0.0
    pada_index0 = int(math.floor(degree_in_nakshatra / pada_span))
    if pada_index0 >= 4:
        pada_index0 = 0
        nak_index0 = (nak_index0 + 1) % 27
    return {
        "nakshatra": NAKSHATRA_NAMES[nak_index0],
        "nakshatra_index": nak_index0 + 1,
        "nakshatra_pada": pada_index0 + 1,
        "nakshatra_lord": NAKSHATRA_LORDS[nak_index0],
    }


def classify_vedic_longitude(sidereal_longitude: float) -> dict[str, object]:
    longitude = normalize_sidereal_longitude(sidereal_longitude)
    return {"sidereal_longitude": longitude, **classify_rashi(longitude), **classify_nakshatra(longitude)}


def _rashi_index0(sign: str) -> int:
    try:
        return RASHI_NAMES.index(sign)
    except ValueError as exc:
        raise ValueError(f"Unknown rashi sign: {sign}") from exc


def lahiri_sidereal_ingress_rashi_features(from_sign: str, to_sign: str) -> dict[str, object]:
    """Return destination-sign rashi fields for an exact Lahiri sidereal ingress.

    The raw scanner stores the shared boundary longitude. A forward ingress uses
    the lower boundary of the destination sign, while a retrograde ingress uses
    the upper boundary of the destination sign, represented as degree 30.0.
    """

    from_index0 = _rashi_index0(from_sign)
    to_index0 = _rashi_index0(to_sign)
    forward = (to_index0 - from_index0) % 12 == 1
    retrograde = (from_index0 - to_index0) % 12 == 1
    if not forward and not retrograde:
        raise ValueError(f"Lahiri sidereal ingress signs must be adjacent: {from_sign} -> {to_sign}")
    return {
        "rashi": RASHI_NAMES[to_index0],
        "rashi_index0": to_index0,
        "rashi_index": to_index0 + 1,
        "degree_in_rashi": 0.0 if forward else 30.0,
        "rashi_lord": RASHI_LORDS[to_index0],
        "ingress_direction": "FORWARD" if forward else "RETROGRADE",
    }


def opposite_rashi(sign: str) -> str:
    """Return the rashi exactly opposite a sign on the sidereal zodiac."""

    return RASHI_NAMES[(_rashi_index0(sign) + 6) % 12]


def retrograde_terminal_nakshatra_features_for_rashi(rashi: str) -> dict[str, object]:
    """Classify the terminal side of a destination rashi for retrograde ingresses."""

    index0 = _rashi_index0(rashi)
    terminal_boundary = (index0 + 1) * 30.0
    left_limit_offset = CLASSIFICATION_EPSILON_DEG * 100.0
    if terminal_boundary >= 360.0:
        classification_longitude = 360.0 - left_limit_offset
    else:
        classification_longitude = terminal_boundary - left_limit_offset
    return classify_nakshatra(classification_longitude)


def _parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _iso_utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, fieldnames: list[str], rows: Iterable[dict[str, object]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="raise", lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    return sha256(path.read_bytes()).hexdigest()


def canonical_csv_semantic_hash(path: Path | str, excluded_columns: set[str] | None = None) -> str:
    csv_path = Path(path)
    excluded = excluded_columns or {"generated_at_utc"}
    fieldnames, rows = _csv_rows(csv_path)
    stable_fields = [field for field in fieldnames if field not in excluded]
    buffer = StringIO()
    writer = csv.DictWriter(buffer, fieldnames=stable_fields, lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({field: row.get(field, "") for field in stable_fields})
    return sha256(buffer.getvalue().encode("utf-8")).hexdigest()


def raw_semantic_sha256(raw_csv_path: Path | str) -> str:
    return canonical_csv_semantic_hash(Path(raw_csv_path), {"generated_at_utc"})


def _validated_raw_rows(raw_csv_path: Path) -> tuple[list[str], list[dict[str, str]], str, str]:
    validate_current_acceptance_csv(raw_csv_path)
    fieldnames, rows = _csv_rows(raw_csv_path)
    missing = [column for column in CSV_COLUMNS if column not in fieldnames]
    if missing:
        raise AllPlanetScanV2VedicFeatureError(f"Raw CSV is missing required columns: {missing}")
    return fieldnames, rows, sha256(raw_csv_path.read_bytes()).hexdigest(), raw_semantic_sha256(raw_csv_path)


def _raw_body_sidereal(row: dict[str, str], body: str) -> float:
    column = f"{body}_sidereal_longitude"
    if column not in row or row[column] == "":
        raise AllPlanetScanV2VedicFeatureError(f"Raw row {row.get('event_id', '')} is missing {column}.")
    try:
        value = float(row[column])
    except ValueError as exc:
        raise AllPlanetScanV2VedicFeatureError(f"Raw row {row.get('event_id', '')} has invalid {column}: {row[column]}") from exc
    if not math.isfinite(value) or not (0.0 <= value < 360.0):
        raise AllPlanetScanV2VedicFeatureError(f"Raw row {row.get('event_id', '')} has out-of-range {column}: {row[column]}")
    return value


def raw_sidereal_sign_boundary_convention_applies(raw_row: dict[str, str], body: str, derived_rashi: str) -> bool:
    if raw_row.get("event_type") != "INGRESS":
        return False
    if raw_row.get("ingress_zodiac") != "LAHIRI_SIDEREAL":
        return False
    if raw_row.get("ingress_body") != body:
        return False
    raw_sign = raw_row.get(f"{body}_sidereal_sign", "")
    if not raw_sign or raw_sign == derived_rashi or raw_sign != raw_row.get("ingress_to_sign", ""):
        return False
    longitude = _raw_body_sidereal(raw_row, body)
    return abs(longitude % 30.0) <= 1e-8 or abs((longitude % 30.0) - 30.0) <= 1e-8


def is_lahiri_sidereal_ingress_event_body(raw_row: dict[str, str], body: str) -> bool:
    return (
        raw_row.get("event_type") == "INGRESS"
        and raw_row.get("ingress_zodiac") == "LAHIRI_SIDEREAL"
        and raw_row.get("ingress_body") == body
    )


def is_lahiri_sidereal_node_ingress_counterpart_body(raw_row: dict[str, str], body: str) -> bool:
    ingress_body = raw_row.get("ingress_body", "")
    counterpart = {"Rahu": "Ketu", "Ketu": "Rahu"}.get(ingress_body)
    return (
        raw_row.get("event_type") == "INGRESS"
        and raw_row.get("ingress_zodiac") == "LAHIRI_SIDEREAL"
        and counterpart == body
    )


def lahiri_sidereal_node_counterpart_rashi_features(raw_row: dict[str, str]) -> dict[str, object]:
    return lahiri_sidereal_ingress_rashi_features(
        opposite_rashi(raw_row.get("ingress_from_sign", "")),
        opposite_rashi(raw_row.get("ingress_to_sign", "")),
    )


def is_retrograde_lahiri_sidereal_ingress_event_body(raw_row: dict[str, str], body: str) -> bool:
    if not is_lahiri_sidereal_ingress_event_body(raw_row, body):
        return False
    features = lahiri_sidereal_ingress_rashi_features(raw_row.get("ingress_from_sign", ""), raw_row.get("ingress_to_sign", ""))
    return features["ingress_direction"] == "RETROGRADE"


def is_retrograde_lahiri_sidereal_node_counterpart_body(raw_row: dict[str, str], body: str) -> bool:
    if not is_lahiri_sidereal_node_ingress_counterpart_body(raw_row, body):
        return False
    features = lahiri_sidereal_node_counterpart_rashi_features(raw_row)
    return features["ingress_direction"] == "RETROGRADE"


def expected_vedic_features_for_raw_body(raw_row: dict[str, str], body: str) -> dict[str, object]:
    longitude = _raw_body_sidereal(raw_row, body)
    features = classify_vedic_longitude(longitude)
    raw_sign = raw_row.get(f"{body}_sidereal_sign", "")
    if is_lahiri_sidereal_ingress_event_body(raw_row, body):
        try:
            boundary_features = lahiri_sidereal_ingress_rashi_features(
                raw_row.get("ingress_from_sign", ""),
                raw_row.get("ingress_to_sign", ""),
            )
        except ValueError as exc:
            raise AllPlanetScanV2VedicFeatureError(
                f"Invalid Lahiri sidereal ingress boundary for {raw_row.get('event_id', '')}: {exc}"
            ) from exc
        if raw_sign != boundary_features["rashi"]:
            raise AllPlanetScanV2VedicFeatureError(
                f"Raw {body}_sidereal_sign mismatch for {raw_row.get('event_id', '')}: "
                f"{raw_sign} != {boundary_features['rashi']}"
            )
        nakshatra_features = (
            retrograde_terminal_nakshatra_features_for_rashi(str(boundary_features["rashi"]))
            if boundary_features["ingress_direction"] == "RETROGRADE"
            else features
        )
        return {
            **features,
            "rashi": boundary_features["rashi"],
            "rashi_index": boundary_features["rashi_index"],
            "degree_in_rashi": boundary_features["degree_in_rashi"],
            "rashi_lord": boundary_features["rashi_lord"],
            "nakshatra": nakshatra_features["nakshatra"],
            "nakshatra_index": nakshatra_features["nakshatra_index"],
            "nakshatra_pada": nakshatra_features["nakshatra_pada"],
            "nakshatra_lord": nakshatra_features["nakshatra_lord"],
        }
    if is_lahiri_sidereal_node_ingress_counterpart_body(raw_row, body):
        try:
            boundary_features = lahiri_sidereal_node_counterpart_rashi_features(raw_row)
        except ValueError as exc:
            raise AllPlanetScanV2VedicFeatureError(
                f"Invalid Lahiri sidereal node-counterpart boundary for {raw_row.get('event_id', '')}: {exc}"
            ) from exc
        if raw_sign != boundary_features["rashi"]:
            raise AllPlanetScanV2VedicFeatureError(
                f"Raw {body}_sidereal_sign mismatch for {raw_row.get('event_id', '')}: "
                f"{raw_sign} != {boundary_features['rashi']}"
            )
        nakshatra_features = (
            retrograde_terminal_nakshatra_features_for_rashi(str(boundary_features["rashi"]))
            if boundary_features["ingress_direction"] == "RETROGRADE"
            else features
        )
        return {
            **features,
            "rashi": boundary_features["rashi"],
            "rashi_index": boundary_features["rashi_index"],
            "degree_in_rashi": boundary_features["degree_in_rashi"],
            "rashi_lord": boundary_features["rashi_lord"],
            "nakshatra": nakshatra_features["nakshatra"],
            "nakshatra_index": nakshatra_features["nakshatra_index"],
            "nakshatra_pada": nakshatra_features["nakshatra_pada"],
            "nakshatra_lord": nakshatra_features["nakshatra_lord"],
        }
    if raw_sign and raw_sign != features["rashi"]:
        raise AllPlanetScanV2VedicFeatureError(
            f"Raw {body}_sidereal_sign mismatch for {raw_row.get('event_id', '')}: {raw_sign} != {features['rashi']}"
        )
    return features


def _ayanamsha_for_event(event_time_utc: str) -> float:
    swe.set_sid_mode(swe.SIDM_LAHIRI)
    return float(swe.get_ayanamsa_ut(jd_from_datetime(_parse_utc(event_time_utc))))


def build_vedic_body_features(raw_csv_path: Path | str, output_path: Path | str) -> dict[str, object]:
    raw_path = Path(raw_csv_path)
    sidecar_path = Path(output_path)
    raw_fieldnames, raw_rows, raw_sha, semantic_sha = _validated_raw_rows(raw_path)
    run_id = raw_path.parent.name
    feature_generated_at = _iso_utc_now()
    feature_rows: list[dict[str, object]] = []
    for raw_row in raw_rows:
        ayanamsha = _format_float(_ayanamsha_for_event(raw_row["event_time_utc"]))
        for body_order, body in enumerate(BODIES, start=1):
            longitude = _raw_body_sidereal(raw_row, body)
            features = expected_vedic_features_for_raw_body(raw_row, body)
            feature_rows.append(
                {
                    "run_id": run_id,
                    "event_id": raw_row["event_id"],
                    "event_time_utc": raw_row["event_time_utc"],
                    "event_type": raw_row["event_type"],
                    "event_label": raw_row["event_label"],
                    "body": body,
                    "body_order": str(body_order),
                    "sidereal_longitude": raw_row[f"{body}_sidereal_longitude"],
                    "rashi": features["rashi"],
                    "rashi_index": str(features["rashi_index"]),
                    "degree_in_rashi": _format_float(float(features["degree_in_rashi"])),
                    "rashi_lord": features["rashi_lord"],
                    "nakshatra": features["nakshatra"],
                    "nakshatra_index": str(features["nakshatra_index"]),
                    "nakshatra_pada": str(features["nakshatra_pada"]),
                    "nakshatra_lord": features["nakshatra_lord"],
                    "zodiac_frame": ZODIAC_FRAME,
                    "ayanamsha_name": AYANAMSHA_NAME,
                    "ayanamsha_degrees": ayanamsha,
                    "node_type": NODE_TYPE,
                    "ephemeris_version": raw_row["ephemeris_version"],
                    "raw_schema_version": raw_row["schema_version"],
                    "raw_scanner_version": raw_row["scanner_version"],
                    "raw_csv_sha256": raw_sha,
                    "raw_semantic_sha256": semantic_sha,
                    "feature_schema_version": FEATURE_SCHEMA_VERSION,
                    "feature_rulebook_version": FEATURE_RULEBOOK_VERSION,
                    "feature_version": FEATURE_VERSION,
                    "feature_generated_at_utc": feature_generated_at,
                }
            )
    feature_sha = _write_rows(sidecar_path, SIDECAR_COLUMNS, feature_rows)
    validate_vedic_body_features(raw_path, sidecar_path)
    return {
        "feature_csv_path": sidecar_path,
        "feature_csv_sha256": feature_sha,
        "feature_row_count": len(feature_rows),
        "raw_csv_sha256": raw_sha,
        "raw_semantic_sha256": semantic_sha,
        "raw_row_count": len(raw_rows),
        "raw_fieldnames": raw_fieldnames,
    }


def validate_vedic_body_features(raw_csv_path: Path | str, feature_csv_path: Path | str) -> dict[str, object]:
    raw_path = Path(raw_csv_path)
    feature_path = Path(feature_csv_path)
    _, raw_rows, raw_sha, semantic_sha = _validated_raw_rows(raw_path)
    fieldnames, feature_rows = _csv_rows(feature_path)
    if fieldnames != SIDECAR_COLUMNS:
        raise AllPlanetScanV2VedicFeatureValidationError("Vedic feature sidecar has an unexpected header.")
    expected_count = len(raw_rows) * len(BODIES)
    if len(feature_rows) != expected_count:
        raise AllPlanetScanV2VedicFeatureValidationError(f"Expected {expected_count} feature rows, found {len(feature_rows)}.")
    raw_event_ids = [row["event_id"] for row in raw_rows]
    raw_by_event = {row["event_id"]: row for row in raw_rows}
    expected_keys = {(feature_rows[0]["run_id"], event_id, body) for event_id in raw_event_ids for body in BODIES}
    actual_keys: set[tuple[str, str, str]] = set()
    rows_by_event: dict[str, list[dict[str, str]]] = {}
    for row in feature_rows:
        key = (row["run_id"], row["event_id"], row["body"])
        if key in actual_keys:
            raise AllPlanetScanV2VedicFeatureValidationError(f"Duplicate sidecar key: {key}")
        actual_keys.add(key)
        rows_by_event.setdefault(row["event_id"], []).append(row)
        if row["body"] not in BODIES:
            raise AllPlanetScanV2VedicFeatureValidationError(f"Unexpected body in sidecar: {row['body']}")
        if row["zodiac_frame"] != ZODIAC_FRAME or row["ayanamsha_name"] != AYANAMSHA_NAME:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar has non-Lahiri metadata.")
        if row["feature_schema_version"] != FEATURE_SCHEMA_VERSION or row["feature_rulebook_version"] != FEATURE_RULEBOOK_VERSION:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar has stale feature metadata.")
        if row["feature_version"] != FEATURE_VERSION:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar has stale feature version.")
        if row["raw_schema_version"] != SCHEMA_VERSION or row["raw_scanner_version"] != SCANNER_VERSION:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar references stale raw metadata.")
        if row["raw_csv_sha256"] != raw_sha or row["raw_semantic_sha256"] != semantic_sha:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar raw hash metadata does not match raw CSV.")
        longitude = float(row["sidereal_longitude"])
        if not (0.0 <= longitude < 360.0):
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar sidereal longitude is out of range.")
        raw_row = raw_by_event.get(row["event_id"])
        if raw_row is None:
            raise AllPlanetScanV2VedicFeatureValidationError(f"Sidecar references unknown event_id: {row['event_id']}")
        expected = expected_vedic_features_for_raw_body(raw_row, row["body"])
        if row["rashi"] != expected["rashi"] or int(row["rashi_index"]) != expected["rashi_index"]:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar rashi classification mismatch.")
        if row["rashi_lord"] != expected["rashi_lord"]:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar rashi lord mismatch.")
        degree_in_rashi = float(row["degree_in_rashi"])
        if is_retrograde_lahiri_sidereal_ingress_event_body(
            raw_row, row["body"]
        ) or is_retrograde_lahiri_sidereal_node_counterpart_body(raw_row, row["body"]):
            if degree_in_rashi != 30.0:
                raise AllPlanetScanV2VedicFeatureValidationError("Retrograde ingress degree_in_rashi must be 30.0.")
        elif not (0.0 <= degree_in_rashi < 30.0):
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar degree_in_rashi is out of range.")
        if abs(degree_in_rashi - float(expected["degree_in_rashi"])) > 1e-8:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar degree_in_rashi mismatch.")
        if row["nakshatra"] != expected["nakshatra"] or int(row["nakshatra_index"]) != expected["nakshatra_index"]:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar nakshatra classification mismatch.")
        if int(row["nakshatra_pada"]) != expected["nakshatra_pada"]:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar pada mismatch.")
        if row["nakshatra_lord"] != expected["nakshatra_lord"]:
            raise AllPlanetScanV2VedicFeatureValidationError("Sidecar nakshatra lord mismatch.")
    if actual_keys != expected_keys:
        raise AllPlanetScanV2VedicFeatureValidationError("Sidecar key inventory does not match raw events and bodies.")
    for event_id, rows in rows_by_event.items():
        if [row["body"] for row in sorted(rows, key=lambda item: int(item["body_order"]))] != BODIES:
            raise AllPlanetScanV2VedicFeatureValidationError(f"Sidecar body order mismatch for {event_id}.")
    return {
        "feature_row_count": len(feature_rows),
        "raw_row_count": len(raw_rows),
        "raw_csv_sha256": raw_sha,
        "raw_semantic_sha256": semantic_sha,
        "feature_csv_sha256": sha256(feature_path.read_bytes()).hexdigest(),
    }


def _feature_rows_by_event(feature_csv_path: Path) -> dict[str, dict[str, dict[str, str]]]:
    _, feature_rows = _csv_rows(feature_csv_path)
    by_event: dict[str, dict[str, dict[str, str]]] = {}
    for row in feature_rows:
        by_event.setdefault(row["event_id"], {})[row["body"]] = row
    return by_event


def build_enriched_scan_export(raw_csv_path: Path | str, feature_csv_path: Path | str, output_path: Path | str) -> dict[str, object]:
    raw_path = Path(raw_csv_path)
    feature_path = Path(feature_csv_path)
    enriched_path = Path(output_path)
    validate_vedic_body_features(raw_path, feature_path)
    raw_fieldnames, raw_rows, raw_sha, semantic_sha = _validated_raw_rows(raw_path)
    feature_by_event = _feature_rows_by_event(feature_path)
    enriched_fieldnames = raw_fieldnames + ENRICHED_FEATURE_COLUMNS
    enriched_rows: list[dict[str, object]] = []
    for raw_row in raw_rows:
        event_features = feature_by_event.get(raw_row["event_id"], {})
        if set(event_features) != set(BODIES):
            raise AllPlanetScanV2EnrichedExportError(f"Missing body features for event {raw_row['event_id']}.")
        sun_features = event_features["Sun"]
        row = dict(raw_row)
        row.update(
            {
                "export_schema_version": EXPORT_SCHEMA_VERSION,
                "feature_schema_version": FEATURE_SCHEMA_VERSION,
                "feature_rulebook_version": FEATURE_RULEBOOK_VERSION,
                "feature_version": FEATURE_VERSION,
                "vedic_zodiac_frame": ZODIAC_FRAME,
                "vedic_ayanamsha_name": AYANAMSHA_NAME,
                "vedic_ayanamsha_degrees": sun_features["ayanamsha_degrees"],
                "raw_csv_sha256": raw_sha,
                "raw_semantic_sha256": semantic_sha,
            }
        )
        for body in BODIES:
            feature = event_features[body]
            row.update(
                {
                    f"{body}_vedic_rashi": feature["rashi"],
                    f"{body}_vedic_rashi_index": feature["rashi_index"],
                    f"{body}_vedic_degree_in_rashi": feature["degree_in_rashi"],
                    f"{body}_vedic_rashi_lord": feature["rashi_lord"],
                    f"{body}_vedic_nakshatra": feature["nakshatra"],
                    f"{body}_vedic_nakshatra_index": feature["nakshatra_index"],
                    f"{body}_vedic_nakshatra_pada": feature["nakshatra_pada"],
                    f"{body}_vedic_nakshatra_lord": feature["nakshatra_lord"],
                }
            )
        row.update(build_event_field_summary(row))
        enriched_rows.append(row)
    enriched_sha = _write_rows(enriched_path, enriched_fieldnames, enriched_rows)
    validate_enriched_scan_export(raw_path, feature_path, enriched_path)
    return {
        "enriched_csv_path": enriched_path,
        "enriched_csv_sha256": enriched_sha,
        "enriched_row_count": len(enriched_rows),
        "raw_csv_sha256": raw_sha,
        "raw_semantic_sha256": semantic_sha,
        "enriched_columns": enriched_fieldnames,
    }


def validate_enriched_scan_export(raw_csv_path: Path | str, feature_csv_path: Path | str, enriched_csv_path: Path | str) -> dict[str, object]:
    raw_path = Path(raw_csv_path)
    feature_path = Path(feature_csv_path)
    enriched_path = Path(enriched_csv_path)
    validate_vedic_body_features(raw_path, feature_path)
    raw_fieldnames, raw_rows, raw_sha, semantic_sha = _validated_raw_rows(raw_path)
    enriched_fieldnames, enriched_rows = _csv_rows(enriched_path)
    if enriched_fieldnames[: len(raw_fieldnames)] != raw_fieldnames:
        raise AllPlanetScanV2EnrichedExportError("Enriched export does not preserve raw columns first.")
    if enriched_fieldnames[len(raw_fieldnames) :] != ENRICHED_FEATURE_COLUMNS:
        raise AllPlanetScanV2EnrichedExportError("Enriched export appended columns are not in the expected order.")
    if len(enriched_rows) != len(raw_rows):
        raise AllPlanetScanV2EnrichedExportError("Enriched export row count does not match raw CSV.")
    for index, (raw_row, enriched_row) in enumerate(zip(raw_rows, enriched_rows)):
        for column in raw_fieldnames:
            if enriched_row.get(column, "") != raw_row.get(column, ""):
                raise AllPlanetScanV2EnrichedExportError(f"Raw value changed at row {index}, column {column}.")
        if enriched_row["export_schema_version"] != EXPORT_SCHEMA_VERSION:
            raise AllPlanetScanV2EnrichedExportError("Enriched export has stale schema version.")
        if enriched_row["feature_schema_version"] != FEATURE_SCHEMA_VERSION:
            raise AllPlanetScanV2EnrichedExportError("Enriched export has stale feature schema version.")
        if enriched_row["feature_rulebook_version"] != FEATURE_RULEBOOK_VERSION:
            raise AllPlanetScanV2EnrichedExportError("Enriched export has stale feature rulebook version.")
        if enriched_row["feature_version"] != FEATURE_VERSION:
            raise AllPlanetScanV2EnrichedExportError("Enriched export has stale feature version.")
        if enriched_row["raw_csv_sha256"] != raw_sha or enriched_row["raw_semantic_sha256"] != semantic_sha:
            raise AllPlanetScanV2EnrichedExportError("Enriched export raw hash metadata mismatch.")
        for body in BODIES:
            required = [f"{body}_{suffix}" for suffix in BODY_FEATURE_SUFFIXES]
            if any(enriched_row.get(column, "") == "" for column in required):
                raise AllPlanetScanV2EnrichedExportError(f"Enriched export missing Vedic fields for {body}.")
            expected = expected_vedic_features_for_raw_body(raw_row, body)
            if enriched_row[f"{body}_vedic_rashi"] != expected["rashi"]:
                raise AllPlanetScanV2EnrichedExportError(f"Enriched rashi disagrees with raw {body}_sidereal_sign.")
            if int(enriched_row[f"{body}_vedic_rashi_index"]) != expected["rashi_index"]:
                raise AllPlanetScanV2EnrichedExportError(f"Enriched rashi index mismatch for {body}.")
            if abs(float(enriched_row[f"{body}_vedic_degree_in_rashi"]) - float(expected["degree_in_rashi"])) > 1e-8:
                raise AllPlanetScanV2EnrichedExportError(f"Enriched degree_in_rashi mismatch for {body}.")
            if enriched_row[f"{body}_vedic_rashi_lord"] != expected["rashi_lord"]:
                raise AllPlanetScanV2EnrichedExportError(f"Enriched rashi lord mismatch for {body}.")
        validate_event_field_summary(
            {column: enriched_row.get(column, "") for column in FIELD_SUMMARY_COLUMNS},
            enriched_row,
        )
    return {
        "enriched_row_count": len(enriched_rows),
        "raw_row_count": len(raw_rows),
        "enriched_csv_sha256": sha256(enriched_path.read_bytes()).hexdigest(),
        "raw_csv_sha256": raw_sha,
        "raw_semantic_sha256": semantic_sha,
    }


def canonical_sidecar_hash(feature_csv_path: Path | str) -> str:
    return canonical_csv_semantic_hash(Path(feature_csv_path), {"run_id", "feature_generated_at_utc", "raw_csv_sha256"})


def canonical_enriched_hash(enriched_csv_path: Path | str) -> str:
    return canonical_csv_semantic_hash(Path(enriched_csv_path), {"generated_at_utc", "raw_csv_sha256"})


def build_all_planet_scan_v2_enriched_package(
    config: AllPlanetScanV2Config,
    progress_callback: Callable[[dict[str, object]], None] | None = None,
    cancel_checker: Callable[[], bool] | None = None,
) -> dict[str, object]:
    from all_planet_scan_v2_daily_fingerprint import build_daily_fingerprint_export
    from all_planet_scan_v2_daily_force_split import build_daily_force_split_export
    from all_planet_scan_v2_daily_layer_matrix import build_daily_layer_matrix_export
    from all_planet_scan_v2_daily_sequence_anchor import build_daily_sequence_anchor_export
    from all_planet_scan_v2_daily_slow_geometry import build_daily_slow_geometry_export
    from all_planet_scan_v2_daily_storm_gate import build_daily_storm_gate_export
    from all_planet_scan_v2_daily_receiver_hits import build_daily_receiver_hits_export
    from all_planet_scan_v2_daily_receiver_matrix import build_daily_receiver_matrix_export
    from all_planet_scan_v2_analysis_package import build_analysis_package_zip
    from all_planet_scan_v2_full_matrix_actuals import (
        build_all_planet_scan_v2_full_matrix_actuals_export,
        build_all_planet_scan_v2_full_matrix_target_soxx_12pm_export,
    )
    from all_planet_scan_v2_intraday_event_reaction import (
        build_intraday_event_reaction_export,
    )
    from all_planet_scan_v2_market_actuals import DEFAULT_SOXX_HISTORICAL_CSV_PATH, build_market_actuals_audit_export
    from all_planet_scan_v2_natal_chart_registry import build_natal_chart_registry_export
    from all_planet_scan_v2_receiver_matrix_actuals import build_receiver_matrix_actuals_export

    intraday_requested = config.intraday_price_csv_path is not None
    stage_total = 23 if intraday_requested else 18

    def check_cancel() -> None:
        if cancel_checker is not None and cancel_checker():
            raise AllPlanetScanV2Cancelled("All Planet Scan v2 was canceled.")

    def emit_stage(stage_index: int, stage_name: str, message: str, stage_progress: float = 0.0, detail: str = "") -> None:
        if progress_callback is None:
            return
        overall_progress = (stage_index - 1 + max(0.0, min(1.0, stage_progress))) / stage_total
        progress_callback(
            {
                "progress": max(0.0, min(1.0, overall_progress)),
                "stage_index": stage_index,
                "stage_total": stage_total,
                "stage_name": stage_name,
                "message": message,
                "detail": detail,
            }
        )

    def raw_progress(update: dict[str, object]) -> None:
        emit_stage(
            1,
            "Raw scanner",
            str(update.get("message", "Running raw scanner")),
            float(update.get("progress", 0.0) or 0.0),
            str(update.get("detail", "")),
        )

    check_cancel()
    emit_stage(1, "Raw scanner", "Starting raw event scan", 0.0)
    raw_result = build_all_planet_scan_v2_csv(config, progress_callback=raw_progress, cancel_checker=cancel_checker)
    check_cancel()
    emit_stage(1, "Raw scanner", "Raw scanner complete", 1.0, f"{raw_result['row_count']} raw rows")
    raw_path = Path(raw_result["csv_path"])
    run_dir = Path(raw_result["run_dir"])
    feature_path = run_dir / "aps_vedic_body_features.csv"
    enriched_path = run_dir / f"all_planet_scan_v2_enriched_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    daily_fingerprint_path = run_dir / f"all_planet_scan_v2_daily_fingerprint_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    daily_force_split_path = run_dir / f"all_planet_scan_v2_daily_force_split_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    daily_slow_geometry_path = run_dir / f"all_planet_scan_v2_daily_slow_geometry_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    daily_storm_gate_path = run_dir / f"all_planet_scan_v2_daily_storm_gate_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    daily_layer_matrix_path = run_dir / f"all_planet_scan_v2_daily_layer_matrix_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    daily_sequence_anchor_path = run_dir / f"all_planet_scan_v2_daily_sequence_anchor_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    natal_chart_registry_path = run_dir / "all_planet_scan_v2_natal_chart_registry.csv"
    daily_receiver_hits_path = run_dir / f"all_planet_scan_v2_daily_receiver_hits_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    daily_receiver_matrix_path = run_dir / f"all_planet_scan_v2_daily_receiver_matrix_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    market_actuals_path = run_dir / f"all_planet_scan_v2_market_actuals_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    receiver_matrix_actuals_path = run_dir / f"all_planet_scan_v2_receiver_matrix_actuals_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    full_matrix_actuals_path = run_dir / f"all_planet_scan_v2_full_matrix_actuals_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    full_matrix_actuals_schema_path = run_dir / f"all_planet_scan_v2_full_matrix_actuals_{config.start_date.isoformat()}_{config.end_date.isoformat()}.schema.json"
    full_matrix_target_soxx_12pm_path = run_dir / (
        f"all_planet_scan_v2_full_matrix_TARGET_SOXX_12PM_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    )
    full_matrix_target_soxx_12pm_schema_path = run_dir / (
        f"all_planet_scan_v2_full_matrix_TARGET_SOXX_12PM_{config.start_date.isoformat()}_{config.end_date.isoformat()}.schema.json"
    )
    intraday_event_reaction_path = run_dir / (
        f"all_planet_scan_v2_intraday_event_reaction_TARGET_SOXX_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    )
    intraday_event_reaction_audit_dir = run_dir / "intraday_event_reaction_audit"
    analysis_package_zip_path = run_dir / f"all_planet_scan_v2_analysis_package_{config.start_date.isoformat()}_{config.end_date.isoformat()}.zip"

    check_cancel()
    emit_stage(2, "Vedic body features", "Deriving Lahiri body feature sidecar", 0.0)
    feature_result = build_vedic_body_features(raw_path, feature_path)
    check_cancel()
    emit_stage(2, "Vedic body features", "Vedic body feature sidecar complete", 1.0, f"{feature_result['feature_row_count']} rows")

    emit_stage(3, "Enriched event CSV", "Writing enriched event detail CSV", 0.0)
    enriched_result = build_enriched_scan_export(raw_path, feature_path, enriched_path)
    check_cancel()
    emit_stage(3, "Enriched event CSV", "Enriched event detail CSV complete", 1.0, f"{enriched_result['enriched_row_count']} rows")

    emit_stage(4, "Daily fingerprint", "Writing daily fingerprint sidecar", 0.0)
    daily_result = build_daily_fingerprint_export(enriched_path, daily_fingerprint_path)
    check_cancel()
    emit_stage(4, "Daily fingerprint", "Daily fingerprint sidecar complete", 1.0, f"{daily_result['daily_fingerprint_row_count']} rows")

    emit_stage(5, "Daily force split", "Writing slow/fast force split sidecar", 0.0)
    force_split_result = build_daily_force_split_export(enriched_path, daily_force_split_path)
    check_cancel()
    emit_stage(5, "Daily force split", "Daily force split sidecar complete", 1.0, f"{force_split_result['daily_force_split_row_count']} rows")

    raw_metadata = raw_result["acceptance_metadata"]
    emit_stage(6, "Daily slow geometry", "Writing slow-geometry sidecar", 0.0)
    slow_geometry_result = build_daily_slow_geometry_export(
        str(raw_metadata.scan_start_utc),
        str(raw_metadata.scan_end_utc),
        daily_slow_geometry_path,
    )
    check_cancel()
    emit_stage(6, "Daily slow geometry", "Daily slow-geometry sidecar complete", 1.0, f"{slow_geometry_result['daily_slow_geometry_row_count']} rows")

    emit_stage(7, "Daily storm gate", "Writing storm-gate sidecar", 0.0)
    storm_gate_result = build_daily_storm_gate_export(daily_fingerprint_path, daily_storm_gate_path)
    check_cancel()
    emit_stage(7, "Daily storm gate", "Daily storm-gate sidecar complete", 1.0, f"{storm_gate_result['daily_storm_gate_row_count']} rows")

    emit_stage(8, "Daily layer matrix", "Joining daily evidence layers", 0.0)
    layer_matrix_result = build_daily_layer_matrix_export(
        daily_fingerprint_path,
        daily_force_split_path,
        daily_slow_geometry_path,
        daily_storm_gate_path,
        daily_layer_matrix_path,
    )
    check_cancel()
    emit_stage(8, "Daily layer matrix", "Daily layer matrix complete", 1.0, f"{layer_matrix_result['daily_layer_matrix_row_count']} rows")

    emit_stage(9, "Sequence anchor", "Writing sequence carry-forward sidecar", 0.0)
    sequence_anchor_result = build_daily_sequence_anchor_export(daily_layer_matrix_path, daily_sequence_anchor_path)
    check_cancel()
    emit_stage(9, "Sequence anchor", "Sequence carry-forward sidecar complete", 1.0, f"{sequence_anchor_result['daily_sequence_anchor_row_count']} rows")

    emit_stage(10, "Natal chart registry", "Writing natal chart registry", 0.0)
    natal_chart_registry_result = build_natal_chart_registry_export(natal_chart_registry_path)
    check_cancel()
    emit_stage(10, "Natal chart registry", "Natal chart registry complete", 1.0, f"{natal_chart_registry_result['natal_chart_registry_row_count']} rows")

    emit_stage(11, "Receiver hits", "Writing daily natal receiver hits", 0.0)
    receiver_hits_result = build_daily_receiver_hits_export(enriched_path, natal_chart_registry_path, daily_receiver_hits_path)
    check_cancel()
    emit_stage(11, "Receiver hits", "Daily natal receiver hits complete", 1.0, f"{receiver_hits_result['daily_receiver_hits_row_count']} rows")

    emit_stage(12, "Receiver matrix", "Joining global matrix and receiver hits", 0.0)
    receiver_matrix_result = build_daily_receiver_matrix_export(
        daily_layer_matrix_path,
        daily_sequence_anchor_path,
        daily_receiver_hits_path,
        daily_receiver_matrix_path,
    )
    check_cancel()
    emit_stage(12, "Receiver matrix", "Receiver matrix complete", 1.0, f"{receiver_matrix_result['daily_receiver_matrix_row_count']} rows")

    market_actuals_warning = ""
    market_actuals_result: dict[str, object] | None = None
    receiver_matrix_actuals_result: dict[str, object] | None = None
    full_matrix_actuals_result: dict[str, object] | None = None
    full_matrix_target_soxx_12pm_result: dict[str, object] | None = None
    intraday_event_reaction_result: dict[str, object] | None = None
    market_source_path = Path(config.market_actuals_csv_path) if config.market_actuals_csv_path is not None else DEFAULT_SOXX_HISTORICAL_CSV_PATH
    if market_source_path.exists():
        emit_stage(13, "Market actuals", "Writing SOXX market actuals audit sidecar", 0.0)
        market_actuals_result = build_market_actuals_audit_export(
            str(raw_metadata.scan_start_utc),
            str(raw_metadata.scan_end_utc),
            market_actuals_path,
            market_source_path,
        )
        check_cancel()
        emit_stage(13, "Market actuals", "Market actuals audit sidecar complete", 1.0, f"{market_actuals_result['market_actuals_row_count']} rows")

        emit_stage(14, "Receiver matrix actuals", "Joining receiver matrix with market actuals", 0.0)
        receiver_matrix_actuals_result = build_receiver_matrix_actuals_export(
            daily_receiver_matrix_path,
            market_actuals_path,
            receiver_matrix_actuals_path,
        )
        check_cancel()
        emit_stage(14, "Receiver matrix actuals", "Receiver matrix actuals CSV complete", 1.0, f"{receiver_matrix_actuals_result['receiver_matrix_actuals_row_count']} rows")

        emit_stage(15, "Full matrix historical CSV", "Writing comprehensive full matrix export", 0.0)
        full_matrix_actuals_result = build_all_planet_scan_v2_full_matrix_actuals_export(
            enriched_csv_path=enriched_path,
            receiver_matrix_csv_path=daily_receiver_matrix_path,
            receiver_hits_csv_path=daily_receiver_hits_path,
            market_actuals_csv_path=market_actuals_path,
            receiver_matrix_actuals_csv_path=receiver_matrix_actuals_path,
            natal_registry_csv_path=natal_chart_registry_path,
            slow_geometry_csv_path=daily_slow_geometry_path,
            output_csv_path=full_matrix_actuals_path,
            schema_json_path=full_matrix_actuals_schema_path,
        )
        check_cancel()
        emit_stage(15, "Full matrix historical CSV", "Full matrix historical CSV complete", 1.0, f"{full_matrix_actuals_result['full_matrix_actuals_row_count']} rows")

        emit_stage(16, "Full matrix SOXX 12:00 CSV", "Writing strict SOXX 12:00 full matrix export", 0.0)
        full_matrix_target_soxx_12pm_result = build_all_planet_scan_v2_full_matrix_target_soxx_12pm_export(
            enriched_csv_path=enriched_path,
            receiver_matrix_csv_path=daily_receiver_matrix_path,
            receiver_hits_csv_path=daily_receiver_hits_path,
            market_actuals_csv_path=market_actuals_path,
            receiver_matrix_actuals_csv_path=receiver_matrix_actuals_path,
            natal_registry_csv_path=natal_chart_registry_path,
            slow_geometry_csv_path=daily_slow_geometry_path,
            output_csv_path=full_matrix_target_soxx_12pm_path,
            schema_json_path=full_matrix_target_soxx_12pm_schema_path,
        )
        check_cancel()
        emit_stage(
            16,
            "Full matrix SOXX 12:00 CSV",
            "Strict SOXX 12:00 full matrix CSV complete",
            1.0,
            f"{full_matrix_target_soxx_12pm_result['full_matrix_target_soxx_12pm_row_count']} rows",
        )
    else:
        market_actuals_warning = f"SOXX historical CSV not found: {market_source_path}"
        emit_stage(16, "Market actuals unavailable", market_actuals_warning, 1.0)

    if intraday_requested:
        if full_matrix_target_soxx_12pm_result is None:
            raise AllPlanetScanV2EnrichedExportError(
                "Intraday event-reaction CSV requires the strict SOXX 12:00 full-matrix input."
            )
        intraday_source_path = Path(config.intraday_price_csv_path)

        def intraday_progress(update: dict[str, object]) -> None:
            phase_index = int(update.get("phase_index", 1) or 1)
            phase_name = str(update.get("phase_name", "Intraday event-reaction"))
            emit_stage(
                16 + phase_index,
                phase_name,
                phase_name,
                float(update.get("progress", 0.0) or 0.0),
                str(update.get("detail", "")),
            )

        intraday_event_reaction_result = build_intraday_event_reaction_export(
            full_matrix_csv_path=full_matrix_target_soxx_12pm_path,
            intraday_price_csv_path=intraday_source_path,
            output_csv_path=intraday_event_reaction_path,
            internal_audit_dir=intraday_event_reaction_audit_dir,
            scan_start_date=config.start_date,
            scan_end_date=config.end_date,
            progress_callback=intraday_progress,
            cancel_checker=cancel_checker,
        )
        check_cancel()

    metadata_stage = 22 if intraday_requested else 17
    analysis_package_stage = 23 if intraday_requested else 18
    check_cancel()
    emit_stage(metadata_stage, "Package metadata", "Reading enriched rows and assembling package metadata", 0.0)
    enriched_rows = pd.read_csv(enriched_path, dtype=str).fillna("")
    package_result = {
        **raw_result,
        "raw_csv_path": raw_path,
        "raw_csv_filename": raw_result["csv_filename"],
        "raw_output_sha256": raw_result["output_sha256"],
        "feature_csv_path": feature_path,
        "feature_csv_filename": feature_path.name,
        "feature_csv_sha256": feature_result["feature_csv_sha256"],
        "feature_row_count": feature_result["feature_row_count"],
        "enriched_csv_path": enriched_path,
        "enriched_csv_filename": enriched_path.name,
        "enriched_csv_sha256": enriched_result["enriched_csv_sha256"],
        "enriched_row_count": enriched_result["enriched_row_count"],
        "daily_fingerprint_csv_path": daily_fingerprint_path,
        "daily_fingerprint_csv_filename": daily_fingerprint_path.name,
        "daily_fingerprint_csv_sha256": daily_result["daily_fingerprint_csv_sha256"],
        "daily_fingerprint_row_count": daily_result["daily_fingerprint_row_count"],
        "daily_fingerprint_semantic_sha256": daily_result["daily_fingerprint_semantic_sha256"],
        "daily_force_split_csv_path": daily_force_split_path,
        "daily_force_split_csv_filename": daily_force_split_path.name,
        "daily_force_split_csv_sha256": force_split_result["daily_force_split_csv_sha256"],
        "daily_force_split_row_count": force_split_result["daily_force_split_row_count"],
        "daily_force_split_semantic_sha256": force_split_result["daily_force_split_semantic_sha256"],
        "daily_slow_geometry_csv_path": daily_slow_geometry_path,
        "daily_slow_geometry_csv_filename": daily_slow_geometry_path.name,
        "daily_slow_geometry_csv_sha256": slow_geometry_result["daily_slow_geometry_csv_sha256"],
        "daily_slow_geometry_row_count": slow_geometry_result["daily_slow_geometry_row_count"],
        "daily_slow_geometry_semantic_sha256": slow_geometry_result["daily_slow_geometry_semantic_sha256"],
        "daily_storm_gate_csv_path": daily_storm_gate_path,
        "daily_storm_gate_csv_filename": daily_storm_gate_path.name,
        "daily_storm_gate_csv_sha256": storm_gate_result["daily_storm_gate_csv_sha256"],
        "daily_storm_gate_row_count": storm_gate_result["daily_storm_gate_row_count"],
        "daily_storm_gate_semantic_sha256": storm_gate_result["daily_storm_gate_semantic_sha256"],
        "daily_layer_matrix_csv_path": daily_layer_matrix_path,
        "daily_layer_matrix_csv_filename": daily_layer_matrix_path.name,
        "daily_layer_matrix_csv_sha256": layer_matrix_result["daily_layer_matrix_csv_sha256"],
        "daily_layer_matrix_row_count": layer_matrix_result["daily_layer_matrix_row_count"],
        "daily_layer_matrix_semantic_sha256": layer_matrix_result["daily_layer_matrix_semantic_sha256"],
        "daily_sequence_anchor_csv_path": daily_sequence_anchor_path,
        "daily_sequence_anchor_csv_filename": daily_sequence_anchor_path.name,
        "daily_sequence_anchor_csv_sha256": sequence_anchor_result["daily_sequence_anchor_csv_sha256"],
        "daily_sequence_anchor_row_count": sequence_anchor_result["daily_sequence_anchor_row_count"],
        "daily_sequence_anchor_semantic_sha256": sequence_anchor_result["daily_sequence_anchor_semantic_sha256"],
        "natal_chart_registry_csv_path": natal_chart_registry_path,
        "natal_chart_registry_csv_filename": natal_chart_registry_path.name,
        "natal_chart_registry_csv_sha256": natal_chart_registry_result["natal_chart_registry_csv_sha256"],
        "natal_chart_registry_row_count": natal_chart_registry_result["natal_chart_registry_row_count"],
        "natal_chart_registry_semantic_sha256": natal_chart_registry_result["natal_chart_registry_semantic_sha256"],
        "daily_receiver_hits_csv_path": daily_receiver_hits_path,
        "daily_receiver_hits_csv_filename": daily_receiver_hits_path.name,
        "daily_receiver_hits_csv_sha256": receiver_hits_result["daily_receiver_hits_csv_sha256"],
        "daily_receiver_hits_row_count": receiver_hits_result["daily_receiver_hits_row_count"],
        "daily_receiver_hits_semantic_sha256": receiver_hits_result["daily_receiver_hits_semantic_sha256"],
        "daily_receiver_matrix_csv_path": daily_receiver_matrix_path,
        "daily_receiver_matrix_csv_filename": daily_receiver_matrix_path.name,
        "daily_receiver_matrix_csv_sha256": receiver_matrix_result["daily_receiver_matrix_csv_sha256"],
        "daily_receiver_matrix_row_count": receiver_matrix_result["daily_receiver_matrix_row_count"],
        "daily_receiver_matrix_semantic_sha256": receiver_matrix_result["daily_receiver_matrix_semantic_sha256"],
        "market_actuals_csv_path": market_actuals_path if market_actuals_result is not None else None,
        "market_actuals_csv_filename": market_actuals_path.name if market_actuals_result is not None else "",
        "market_actuals_csv_sha256": market_actuals_result["market_actuals_csv_sha256"] if market_actuals_result is not None else "",
        "market_actuals_row_count": market_actuals_result["market_actuals_row_count"] if market_actuals_result is not None else 0,
        "market_actuals_semantic_sha256": market_actuals_result["market_actuals_semantic_sha256"] if market_actuals_result is not None else "",
        "source_market_file_path": market_actuals_result["source_market_file_path"] if market_actuals_result is not None else str(market_source_path),
        "source_market_file_sha256": market_actuals_result["source_market_file_sha256"] if market_actuals_result is not None else "",
        "source_market_min_date": market_actuals_result["source_market_min_date"] if market_actuals_result is not None else "",
        "source_market_max_date": market_actuals_result["source_market_max_date"] if market_actuals_result is not None else "",
        "source_market_row_count": market_actuals_result["source_market_row_count"] if market_actuals_result is not None else 0,
        "receiver_matrix_actuals_csv_path": receiver_matrix_actuals_path if receiver_matrix_actuals_result is not None else None,
        "receiver_matrix_actuals_csv_filename": receiver_matrix_actuals_path.name if receiver_matrix_actuals_result is not None else "",
        "receiver_matrix_actuals_csv_sha256": receiver_matrix_actuals_result["receiver_matrix_actuals_csv_sha256"]
        if receiver_matrix_actuals_result is not None
        else "",
        "receiver_matrix_actuals_row_count": receiver_matrix_actuals_result["receiver_matrix_actuals_row_count"]
        if receiver_matrix_actuals_result is not None
        else 0,
        "receiver_matrix_actuals_semantic_sha256": receiver_matrix_actuals_result["receiver_matrix_actuals_semantic_sha256"]
        if receiver_matrix_actuals_result is not None
        else "",
        "full_matrix_actuals_csv_path": full_matrix_actuals_path if full_matrix_actuals_result is not None else None,
        "full_matrix_actuals_csv_filename": full_matrix_actuals_path.name if full_matrix_actuals_result is not None else "",
        "full_matrix_actuals_csv_sha256": full_matrix_actuals_result["full_matrix_actuals_csv_sha256"]
        if full_matrix_actuals_result is not None
        else "",
        "full_matrix_actuals_row_count": full_matrix_actuals_result["full_matrix_actuals_row_count"] if full_matrix_actuals_result is not None else 0,
        "full_matrix_actuals_column_count": full_matrix_actuals_result["full_matrix_actuals_column_count"] if full_matrix_actuals_result is not None else 0,
        "full_matrix_actuals_schema_path": full_matrix_actuals_schema_path if full_matrix_actuals_result is not None else None,
        "full_matrix_actuals_schema_filename": full_matrix_actuals_schema_path.name if full_matrix_actuals_result is not None else "",
        "full_matrix_actuals_schema_sha256": full_matrix_actuals_result["full_matrix_actuals_schema_sha256"]
        if full_matrix_actuals_result is not None
        else "",
        "full_matrix_target_soxx_12pm_csv_path": full_matrix_target_soxx_12pm_path if full_matrix_target_soxx_12pm_result is not None else None,
        "full_matrix_target_soxx_12pm_csv_filename": full_matrix_target_soxx_12pm_path.name if full_matrix_target_soxx_12pm_result is not None else "",
        "full_matrix_target_soxx_12pm_csv_sha256": full_matrix_target_soxx_12pm_result["full_matrix_target_soxx_12pm_csv_sha256"]
        if full_matrix_target_soxx_12pm_result is not None
        else "",
        "full_matrix_target_soxx_12pm_row_count": full_matrix_target_soxx_12pm_result["full_matrix_target_soxx_12pm_row_count"]
        if full_matrix_target_soxx_12pm_result is not None
        else 0,
        "full_matrix_target_soxx_12pm_column_count": full_matrix_target_soxx_12pm_result["full_matrix_target_soxx_12pm_column_count"]
        if full_matrix_target_soxx_12pm_result is not None
        else 0,
        "full_matrix_target_soxx_12pm_schema_path": full_matrix_target_soxx_12pm_schema_path
        if full_matrix_target_soxx_12pm_result is not None
        else None,
        "full_matrix_target_soxx_12pm_schema_filename": full_matrix_target_soxx_12pm_schema_path.name
        if full_matrix_target_soxx_12pm_result is not None
        else "",
        "full_matrix_target_soxx_12pm_schema_sha256": full_matrix_target_soxx_12pm_result["full_matrix_target_soxx_12pm_schema_sha256"]
        if full_matrix_target_soxx_12pm_result is not None
        else "",
        "intraday_event_reaction_csv_path": intraday_event_reaction_path
        if intraday_event_reaction_result is not None
        else None,
        "intraday_event_reaction_csv_filename": intraday_event_reaction_path.name
        if intraday_event_reaction_result is not None
        else "",
        "intraday_event_reaction_csv_sha256": intraday_event_reaction_result[
            "intraday_event_reaction_csv_sha256"
        ]
        if intraday_event_reaction_result is not None
        else "",
        "intraday_event_reaction_row_count": intraday_event_reaction_result[
            "intraday_event_reaction_row_count"
        ]
        if intraday_event_reaction_result is not None
        else 0,
        "intraday_complete_event_time_tn_matrix_count": intraday_event_reaction_result[
            "intraday_complete_event_time_tn_matrix_count"
        ]
        if intraday_event_reaction_result is not None
        else 0,
        "intraday_unknown_unsupported_sequence_stage_count": intraday_event_reaction_result[
            "intraday_unknown_unsupported_sequence_stage_count"
        ]
        if intraday_event_reaction_result is not None
        else 0,
        "intraday_coverage_verdict": intraday_event_reaction_result[
            "intraday_coverage_verdict"
        ]
        if intraday_event_reaction_result is not None
        else "",
        "intraday_event_reaction_audit_dir": intraday_event_reaction_audit_dir
        if intraday_event_reaction_result is not None
        else None,
        "market_actuals_warning": market_actuals_warning,
        "csv_path": enriched_path,
        "csv_filename": enriched_path.name,
        "output_sha256": enriched_result["enriched_csv_sha256"],
        "rows": enriched_rows,
        "row_count": len(enriched_rows),
        "raw_semantic_sha256": enriched_result["raw_semantic_sha256"],
        "sidecar_semantic_sha256": canonical_sidecar_hash(feature_path),
        "enriched_semantic_sha256": canonical_enriched_hash(enriched_path),
        "vedic_artifact_package": VedicArtifactPackage(
            raw_csv_path=raw_path,
            feature_csv_path=feature_path,
            enriched_csv_path=enriched_path,
            raw_csv_sha256=feature_result["raw_csv_sha256"],
            raw_semantic_sha256=feature_result["raw_semantic_sha256"],
            feature_csv_sha256=feature_result["feature_csv_sha256"],
            enriched_csv_sha256=enriched_result["enriched_csv_sha256"],
            raw_row_count=feature_result["raw_row_count"],
            feature_row_count=feature_result["feature_row_count"],
            enriched_row_count=enriched_result["enriched_row_count"],
        ),
    }
    check_cancel()
    emit_stage(metadata_stage, "Package metadata", "Package metadata assembled", 1.0, f"{len(enriched_rows)} enriched rows")

    emit_stage(analysis_package_stage, "Analysis package", "Writing internal analysis package ZIP", 0.0)
    analysis_package_result = build_analysis_package_zip(package_result, natal_chart_registry_path, analysis_package_zip_path)
    check_cancel()
    package_result.update(
        {
            "analysis_package_zip_path": analysis_package_result.zip_path,
            "analysis_package_zip_filename": analysis_package_result.zip_path.name,
            "analysis_package_zip_sha256": analysis_package_result.zip_sha256,
            "analysis_package_manifest_path": analysis_package_result.manifest_path,
            "analysis_package_included_files": analysis_package_result.included_files,
            "analysis_package_missing_optional_files": analysis_package_result.missing_optional_files,
            "analysis_package_warnings": analysis_package_result.warnings,
        }
    )
    emit_stage(
        analysis_package_stage,
        "Analysis package",
        "All Planet Scan v2 package complete",
        1.0,
        str(analysis_package_result.zip_path.name),
    )
    return package_result

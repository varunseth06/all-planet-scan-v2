from __future__ import annotations

import csv
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from all_planet_scan_v2 import SCANNER_VERSION, SCHEMA_VERSION
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION
from all_planet_scan_v2_daily_layer_matrix import DAILY_LAYER_MATRIX_SCHEMA, DAILY_LAYER_MATRIX_VERSION


DAILY_SEQUENCE_ANCHOR_SCHEMA = "APS_DAILY_SEQUENCE_ANCHOR_V0_1"
DAILY_SEQUENCE_ANCHOR_VERSION = "0.1.0"

FORBIDDEN_SEQUENCE_ANCHOR_COLUMN_FRAGMENTS = [
    "forecast",
    "prediction",
    "predicted",
    "bullish",
    "bearish",
    "direction",
    "price",
    "target",
    "return",
    "pnl",
    "actual",
    "market",
    "SOX",
    "SOXX",
    "buy",
    "sell",
    "score",
    "pressure",
    "confidence",
    "probability",
    "prob",
]

SEQUENCE_LAYER_MATRIX_COPY_FIELDS = [
    "event_count",
    "node_event_count",
    "eclipse_count",
    "matrix_evidence_class",
    "daily_state",
    "slow_container_present",
    "rare_slow_container_present",
    "fast_trigger_present",
    "non_lunar_fast_trigger_present",
    "fresh_mars_ignition_present",
    "mars_shock_separating",
    "moon_trigger_present",
    "only_moon_trigger_present",
    "mars_layer_status",
    "moon_layer_status",
    "outer_triangle_tightness_band",
    "outer_triangle_max_orb",
    "outer_triangle_all_applying",
    "slow_field_loading",
    "slow_field_releasing",
    "fast_to_slow_loading",
    "fast_to_slow_releasing",
    "slow_pair_count_within_2deg",
    "slow_pair_count_within_1deg",
    "slow_pair_count_within_0_5deg",
    "max_rashi_non_lunar_force_count",
    "max_nakshatra_non_lunar_force_count",
    "max_pada_non_lunar_force_count",
    "max_within_1deg_pair_count",
]

SEQUENCE_ONLY_FIELDS = [
    "active_sequence_present",
    "carry_forward_active",
    "sequence_stage",
    "primary_anchor_type",
    "primary_anchor_label",
    "primary_sequence_id",
    "primary_sequence_start_date",
    "primary_sequence_last_activation_date",
    "days_since_sequence_start",
    "days_since_last_activation",
    "active_anchor_types_json",
    "sequence_anchor_flags_json",
]

SEQUENCE_ANCHOR_COLUMNS = [
    "sequence_anchor_schema",
    "sequence_anchor_version",
    "date_utc",
    "source_schema_version",
    "source_scanner_version",
    "source_export_schema_version",
    "scan_start_utc",
    "scan_end_utc",
    "source_layer_matrix_schema",
    "source_layer_matrix_version",
    *SEQUENCE_LAYER_MATRIX_COPY_FIELDS,
    *SEQUENCE_ONLY_FIELDS,
]

ANCHOR_PRIORITY = [
    "OUTER_TRIANGLE",
    "CLUSTER_COMPRESSION",
    "MARS_TO_SLOW",
    "NODE_ECLIPSE_OR_NODE",
    "SLOW_CONTEXT_DENSITY",
    "FAST_TRIGGER_ON_SLOW_FIELD",
]

OUTER_TRIANGLE_ACTIVE_BANDS = {"WIDE_3D", "TIGHT_2D", "VERY_TIGHT_1_5D", "EXTREME_1D", "PEAK_0_5D"}
ALLOWED_SEQUENCE_STAGES = {"NONE", "FORMING", "LOADING", "ACTIVATED", "RELEASING", "RESIDUAL", "CLOSED"}
ALLOWED_PRIMARY_ANCHORS = {
    "NONE",
    "OUTER_TRIANGLE",
    "CLUSTER_COMPRESSION",
    "MARS_TO_SLOW",
    "NODE_ECLIPSE_OR_NODE",
    "SLOW_CONTEXT_DENSITY",
    "FAST_TRIGGER_ON_SLOW_FIELD",
}


class AllPlanetScanV2DailySequenceAnchorError(ValueError):
    """Raised when sequence-anchor generation cannot proceed."""


class AllPlanetScanV2DailySequenceAnchorValidationError(AllPlanetScanV2DailySequenceAnchorError):
    """Raised when a sequence-anchor sidecar fails validation."""


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=SEQUENCE_ANCHOR_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _bool(value: bool) -> str:
    return str(value).lower()


def _int(row: dict[str, str], column: str) -> int:
    try:
        return int(row[column])
    except (KeyError, TypeError, ValueError) as exc:
        raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Invalid integer value for {column}.") from exc


def _float_or_none(row: dict[str, str], column: str) -> float | None:
    value = row.get(column, "")
    if value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Invalid numeric value for {column}.") from exc


def _date(day: str) -> datetime:
    try:
        return datetime.fromisoformat(day)
    except ValueError as exc:
        raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Invalid date_utc value: {day}") from exc


def _require_columns(rows: list[dict[str, str]], required: list[str]) -> None:
    available = set(rows[0]) if rows else set()
    missing = [column for column in required if column not in available]
    if missing:
        raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Layer matrix missing required columns: {missing}")


def _require_uniform(rows: list[dict[str, str]], column: str, expected: str | None = None) -> str:
    values = {row.get(column, "") for row in rows}
    if len(values) != 1:
        raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Layer matrix has mixed {column} metadata.")
    value = next(iter(values))
    if value == "":
        raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Layer matrix missing {column} metadata.")
    if expected is not None and value != expected:
        raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Layer matrix has stale {column}: {value}")
    return value


def _sorted_layer_rows(layer_matrix_rows: list[dict[str, str]]) -> list[dict[str, str]]:
    if not layer_matrix_rows:
        raise AllPlanetScanV2DailySequenceAnchorValidationError("Layer matrix has no rows.")
    dates = [row.get("date_utc", "") for row in layer_matrix_rows]
    if "" in dates:
        raise AllPlanetScanV2DailySequenceAnchorValidationError("Layer matrix has missing date_utc values.")
    duplicates = sorted({day for day in dates if dates.count(day) > 1})
    if duplicates:
        raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Layer matrix has duplicate date_utc values: {duplicates}")
    return sorted(layer_matrix_rows, key=lambda row: row["date_utc"])


def _validate_source(layer_matrix_rows: list[dict[str, str]]) -> tuple[dict[str, str], list[dict[str, str]]]:
    _require_columns(
        layer_matrix_rows,
        [
            "layer_matrix_schema",
            "layer_matrix_version",
            "date_utc",
            "source_schema_version",
            "source_scanner_version",
            "source_export_schema_version",
            "scan_start_utc",
            "scan_end_utc",
            *SEQUENCE_LAYER_MATRIX_COPY_FIELDS,
        ],
    )
    sorted_rows = _sorted_layer_rows(layer_matrix_rows)
    metadata = {
        "source_schema_version": _require_uniform(sorted_rows, "source_schema_version", SCHEMA_VERSION),
        "source_scanner_version": _require_uniform(sorted_rows, "source_scanner_version", SCANNER_VERSION),
        "source_export_schema_version": _require_uniform(sorted_rows, "source_export_schema_version", EXPORT_SCHEMA_VERSION),
        "scan_start_utc": _require_uniform(sorted_rows, "scan_start_utc"),
        "scan_end_utc": _require_uniform(sorted_rows, "scan_end_utc"),
        "source_layer_matrix_schema": _require_uniform(sorted_rows, "layer_matrix_schema", DAILY_LAYER_MATRIX_SCHEMA),
        "source_layer_matrix_version": _require_uniform(sorted_rows, "layer_matrix_version", DAILY_LAYER_MATRIX_VERSION),
    }
    return metadata, sorted_rows


def _active_anchor_records(row: dict[str, str]) -> list[tuple[str, str]]:
    records: list[tuple[str, str]] = []
    band = row["outer_triangle_tightness_band"]
    outer_orb = _float_or_none(row, "outer_triangle_max_orb")
    if band in OUTER_TRIANGLE_ACTIVE_BANDS or (
        _truth(row["outer_triangle_all_applying"]) and outer_orb is not None and outer_orb <= 3.0
    ):
        records.append(("OUTER_TRIANGLE", f"OUTER_TRIANGLE_{band if band != 'NONE' else 'WIDE_3D'}"))

    if (
        _int(row, "max_rashi_non_lunar_force_count") >= 4
        or _int(row, "max_nakshatra_non_lunar_force_count") >= 3
        or _int(row, "max_pada_non_lunar_force_count") >= 3
        or _int(row, "max_within_1deg_pair_count") >= 2
    ):
        records.append(("CLUSTER_COMPRESSION", "CLUSTER_COMPRESSION"))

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
        records.append(("MARS_TO_SLOW", label))

    if _int(row, "node_event_count") > 0 or _int(row, "eclipse_count") > 0:
        records.append(("NODE_ECLIPSE_OR_NODE", "NODE_ECLIPSE_OR_NODE"))

    if (
        _int(row, "slow_pair_count_within_2deg") >= 3
        or _int(row, "slow_pair_count_within_1deg") >= 2
        or _int(row, "slow_pair_count_within_0_5deg") >= 1
    ):
        records.append(("SLOW_CONTEXT_DENSITY", "SLOW_CONTEXT_DENSITY"))

    if row["matrix_evidence_class"] in {
        "FAST_TRIGGER_ON_SLOW_FIELD",
        "FRESH_MARS_ON_SLOW_FIELD",
        "MOON_RELEASE_ON_SLOW_FIELD",
        "MARS_SHOCK_RELEASING",
    }:
        records.append(("FAST_TRIGGER_ON_SLOW_FIELD", "FAST_TRIGGER_ON_SLOW_FIELD"))

    priority = {anchor: index for index, anchor in enumerate(ANCHOR_PRIORITY)}
    return sorted(records, key=lambda item: priority[item[0]])


def _release_condition(row: dict[str, str]) -> bool:
    return (
        _truth(row["mars_shock_separating"])
        or _truth(row["slow_field_releasing"])
        or _truth(row["fast_to_slow_releasing"])
        or row["matrix_evidence_class"] == "MARS_SHOCK_RELEASING"
    )


def _activation_condition(row: dict[str, str]) -> bool:
    return (
        _truth(row["fresh_mars_ignition_present"])
        or row["matrix_evidence_class"] == "FRESH_MARS_ON_SLOW_FIELD"
        or (row["matrix_evidence_class"] == "FAST_TRIGGER_ON_SLOW_FIELD" and _truth(row["non_lunar_fast_trigger_present"]))
        or (row["matrix_evidence_class"] == "MOON_RELEASE_ON_SLOW_FIELD" and _truth(row["moon_trigger_present"]))
    )


def _loading_condition(row: dict[str, str]) -> bool:
    return (
        _truth(row["slow_field_loading"])
        or _truth(row["fast_to_slow_loading"])
        or row["matrix_evidence_class"] in {"RARE_SLOW_CONTAINER", "SLOW_BACKGROUND_ONLY"}
    )


def _stage(row: dict[str, str], active_sequence: bool, carry_forward: bool, anchor_active: bool) -> str:
    if not active_sequence:
        return "NONE"
    if _release_condition(row):
        return "RELEASING"
    if _activation_condition(row):
        return "ACTIVATED"
    if _loading_condition(row):
        return "LOADING"
    if anchor_active:
        return "FORMING"
    if carry_forward:
        return "RESIDUAL"
    return "NONE"


def _carry_condition(row: dict[str, str], previous_stage: str) -> bool:
    return (
        _truth(row["slow_container_present"])
        or _truth(row["rare_slow_container_present"])
        or _truth(row["slow_field_loading"])
        or _truth(row["slow_field_releasing"])
        or (row["matrix_evidence_class"] == "QUIET" and previous_stage in {"ACTIVATED", "RELEASING"})
    )


def _sequence_flags_json(row: dict[str, str], active_anchor_types: list[str]) -> str:
    payload = {
        "active_sequence_present": _truth(row["active_sequence_present"]),
        "carry_forward_active": _truth(row["carry_forward_active"]),
        "sequence_stage": row["sequence_stage"],
        "primary_anchor_type": row["primary_anchor_type"],
        "active_anchor_types": active_anchor_types,
        "anchor_flags": {
            "outer_triangle": "OUTER_TRIANGLE" in active_anchor_types,
            "cluster_compression": "CLUSTER_COMPRESSION" in active_anchor_types,
            "mars_to_slow": "MARS_TO_SLOW" in active_anchor_types,
            "node_eclipse_or_node": "NODE_ECLIPSE_OR_NODE" in active_anchor_types,
            "slow_context_density": "SLOW_CONTEXT_DENSITY" in active_anchor_types,
            "fast_trigger_on_slow_field": "FAST_TRIGGER_ON_SLOW_FIELD" in active_anchor_types,
        },
        "source_evidence": {
            "matrix_evidence_class": row["matrix_evidence_class"],
            "daily_state": row["daily_state"],
            "outer_triangle_tightness_band": row["outer_triangle_tightness_band"],
            "mars_layer_status": row["mars_layer_status"],
            "moon_layer_status": row["moon_layer_status"],
        },
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def build_daily_sequence_anchor(layer_matrix_rows: list[dict[str, str]]) -> list[dict[str, str]]:
    metadata, source_rows = _validate_source(layer_matrix_rows)
    output: list[dict[str, str]] = []
    current_type = "NONE"
    current_label = ""
    current_id = ""
    current_start = ""
    last_activation = ""
    previous_stage = "NONE"
    previous_date = ""

    for source in source_rows:
        anchor_records = _active_anchor_records(source)
        if _int(source, "event_count") == 0 and not any(record[0] == "OUTER_TRIANGLE" for record in anchor_records):
            anchor_records = []
        active_anchor_types = [record[0] for record in anchor_records]
        primary_type = anchor_records[0][0] if anchor_records else "NONE"
        primary_label = anchor_records[0][1] if anchor_records else ""
        anchor_active = primary_type != "NONE"
        active_sequence = False
        carry_forward = False

        if anchor_active:
            if primary_type == current_type and current_id and previous_date:
                sequence_id = current_id
                sequence_start = current_start
            else:
                sequence_start = source["date_utc"]
                sequence_id = f"SEQ_{primary_type}_{sequence_start.replace('-', '')}"
            current_type = primary_type
            current_label = primary_label
            current_id = sequence_id
            current_start = sequence_start
            last_activation = source["date_utc"]
            active_sequence = True
        elif current_id and last_activation:
            days_since_activation = (_date(source["date_utc"]) - _date(last_activation)).days
            if 1 <= days_since_activation <= 3 and _carry_condition(source, previous_stage):
                active_sequence = True
                carry_forward = True
            else:
                current_type = "NONE"
                current_label = ""
                current_id = ""
                current_start = ""
                last_activation = ""
        else:
            current_type = "NONE"
            current_label = ""
            current_id = ""
            current_start = ""
            last_activation = ""

        stage = _stage(source, active_sequence, carry_forward, anchor_active)
        row: dict[str, str] = {
            "sequence_anchor_schema": DAILY_SEQUENCE_ANCHOR_SCHEMA,
            "sequence_anchor_version": DAILY_SEQUENCE_ANCHOR_VERSION,
            "date_utc": source["date_utc"],
            **metadata,
        }
        for field in SEQUENCE_LAYER_MATRIX_COPY_FIELDS:
            row[field] = source[field]
        if active_sequence:
            days_since_start = (_date(source["date_utc"]) - _date(current_start)).days
            days_since_last = (_date(source["date_utc"]) - _date(last_activation)).days
            row.update(
                {
                    "active_sequence_present": "true",
                    "carry_forward_active": _bool(carry_forward),
                    "sequence_stage": stage,
                    "primary_anchor_type": current_type,
                    "primary_anchor_label": current_label,
                    "primary_sequence_id": current_id,
                    "primary_sequence_start_date": current_start,
                    "primary_sequence_last_activation_date": last_activation,
                    "days_since_sequence_start": str(days_since_start),
                    "days_since_last_activation": str(days_since_last),
                    "active_anchor_types_json": json.dumps(active_anchor_types, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                }
            )
        else:
            row.update(
                {
                    "active_sequence_present": "false",
                    "carry_forward_active": "false",
                    "sequence_stage": "NONE",
                    "primary_anchor_type": "NONE",
                    "primary_anchor_label": "",
                    "primary_sequence_id": "",
                    "primary_sequence_start_date": "",
                    "primary_sequence_last_activation_date": "",
                    "days_since_sequence_start": "",
                    "days_since_last_activation": "",
                    "active_anchor_types_json": "[]",
                }
            )
        row["sequence_anchor_flags_json"] = _sequence_flags_json(row, active_anchor_types)
        output.append({column: row.get(column, "") for column in SEQUENCE_ANCHOR_COLUMNS})
        previous_stage = row["sequence_stage"]
        previous_date = source["date_utc"]

    validate_daily_sequence_anchor_rows(output)
    return output


def validate_daily_sequence_anchor_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2DailySequenceAnchorValidationError("Daily sequence anchor has no rows.")
    offenders = [
        column
        for column in SEQUENCE_ANCHOR_COLUMNS
        for fragment in FORBIDDEN_SEQUENCE_ANCHOR_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Daily sequence anchor contains forbidden columns: {offenders}")
    dates = [row["date_utc"] for row in rows]
    if dates != sorted(dates) or len(dates) != len(set(dates)):
        raise AllPlanetScanV2DailySequenceAnchorValidationError("Daily sequence anchor dates are incomplete or unordered.")
    for row in rows:
        if row["sequence_anchor_schema"] != DAILY_SEQUENCE_ANCHOR_SCHEMA:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Stale sequence anchor schema.")
        if row["sequence_anchor_version"] != DAILY_SEQUENCE_ANCHOR_VERSION:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Stale sequence anchor version.")
        if row["source_schema_version"] != SCHEMA_VERSION or row["source_scanner_version"] != SCANNER_VERSION:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Stale raw scanner metadata.")
        if row["source_export_schema_version"] != EXPORT_SCHEMA_VERSION:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Stale enriched export metadata.")
        if row["source_layer_matrix_schema"] != DAILY_LAYER_MATRIX_SCHEMA or row["source_layer_matrix_version"] != DAILY_LAYER_MATRIX_VERSION:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Stale layer matrix metadata.")
        for column in [
            "active_sequence_present",
            "carry_forward_active",
            "slow_container_present",
            "rare_slow_container_present",
            "fast_trigger_present",
            "non_lunar_fast_trigger_present",
            "fresh_mars_ignition_present",
            "mars_shock_separating",
            "moon_trigger_present",
            "only_moon_trigger_present",
            "outer_triangle_all_applying",
            "slow_field_loading",
            "slow_field_releasing",
            "fast_to_slow_loading",
            "fast_to_slow_releasing",
        ]:
            if row[column] not in {"true", "false"}:
                raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Invalid boolean value in {column}.")
        if row["sequence_stage"] not in ALLOWED_SEQUENCE_STAGES:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Invalid sequence_stage.")
        if row["primary_anchor_type"] not in ALLOWED_PRIMARY_ANCHORS:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Invalid primary_anchor_type.")
        active_anchors = json.loads(row["active_anchor_types_json"])
        if not isinstance(active_anchors, list):
            raise AllPlanetScanV2DailySequenceAnchorValidationError("active_anchor_types_json must be a list.")
        if active_anchors != [anchor for anchor in ANCHOR_PRIORITY if anchor in active_anchors]:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("active_anchor_types_json is not priority sorted.")
        flags = json.loads(row["sequence_anchor_flags_json"])
        if flags["active_sequence_present"] != _truth(row["active_sequence_present"]):
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Sequence JSON active flag mismatch.")
        if flags["carry_forward_active"] != _truth(row["carry_forward_active"]):
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Sequence JSON carry flag mismatch.")
        if flags["sequence_stage"] != row["sequence_stage"] or flags["primary_anchor_type"] != row["primary_anchor_type"]:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Sequence JSON scalar mismatch.")
        if flags["active_anchor_types"] != active_anchors:
            raise AllPlanetScanV2DailySequenceAnchorValidationError("Sequence JSON active-anchor mismatch.")
        if row["active_sequence_present"] == "false":
            for column in [
                "primary_anchor_label",
                "primary_sequence_id",
                "primary_sequence_start_date",
                "primary_sequence_last_activation_date",
                "days_since_sequence_start",
                "days_since_last_activation",
            ]:
                if row[column] != "":
                    raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Inactive sequence retained {column}.")
        if row["active_sequence_present"] == "true":
            for column in [
                "primary_sequence_id",
                "primary_sequence_start_date",
                "primary_sequence_last_activation_date",
                "days_since_sequence_start",
                "days_since_last_activation",
            ]:
                if row[column] == "":
                    raise AllPlanetScanV2DailySequenceAnchorValidationError(f"Active sequence missing {column}.")


def build_daily_sequence_anchor_export(layer_matrix_csv_path: Path | str, output_path: Path | str) -> dict[str, object]:
    _fields, layer_rows = _csv_rows(Path(layer_matrix_csv_path))
    sequence_rows = build_daily_sequence_anchor(layer_rows)
    output = Path(output_path)
    physical_sha = _write_rows(output, sequence_rows)
    validate_daily_sequence_anchor_export(layer_matrix_csv_path, output)
    return {
        "daily_sequence_anchor_csv_path": output,
        "daily_sequence_anchor_csv_sha256": physical_sha,
        "daily_sequence_anchor_row_count": len(sequence_rows),
        "daily_sequence_anchor_semantic_sha256": canonical_daily_sequence_anchor_hash(output),
    }


def validate_daily_sequence_anchor_export(
    layer_matrix_csv_path: Path | str,
    daily_sequence_anchor_csv_path: Path | str,
) -> dict[str, object]:
    _layer_fields, layer_rows = _csv_rows(Path(layer_matrix_csv_path))
    sequence_fields, sequence_rows = _csv_rows(Path(daily_sequence_anchor_csv_path))
    if sequence_fields != SEQUENCE_ANCHOR_COLUMNS:
        raise AllPlanetScanV2DailySequenceAnchorValidationError("Daily sequence anchor columns are not in the expected order.")
    expected_rows = build_daily_sequence_anchor(layer_rows)
    validate_daily_sequence_anchor_rows(sequence_rows)
    if sequence_rows != expected_rows:
        raise AllPlanetScanV2DailySequenceAnchorValidationError("Daily sequence anchor content does not match source layer matrix.")
    return {
        "daily_sequence_anchor_row_count": len(sequence_rows),
        "daily_sequence_anchor_csv_sha256": sha256(Path(daily_sequence_anchor_csv_path).read_bytes()).hexdigest(),
        "daily_sequence_anchor_semantic_sha256": canonical_daily_sequence_anchor_hash(daily_sequence_anchor_csv_path),
    }


def canonical_daily_sequence_anchor_hash(path: Path | str) -> str:
    fieldnames, rows = _csv_rows(Path(path))
    payload = {"fieldnames": fieldnames, "rows": rows}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

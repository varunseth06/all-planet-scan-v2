from __future__ import annotations

import csv
from hashlib import sha256
import json
from pathlib import Path

from all_planet_scan_v2 import SCANNER_VERSION, SCHEMA_VERSION
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION
from all_planet_scan_v2_daily_layer_matrix import DAILY_LAYER_MATRIX_SCHEMA, DAILY_LAYER_MATRIX_VERSION
from all_planet_scan_v2_daily_sequence_anchor import DAILY_SEQUENCE_ANCHOR_SCHEMA, DAILY_SEQUENCE_ANCHOR_VERSION
from all_planet_scan_v2_daily_receiver_hits import (
    CHART_ID_ORDER,
    DAILY_RECEIVER_HITS_SCHEMA,
    DAILY_RECEIVER_HITS_VERSION,
)
from all_planet_scan_v2_natal_chart_registry import NATAL_CHART_REGISTRY_SCHEMA, NATAL_CHART_REGISTRY_VERSION


DAILY_RECEIVER_MATRIX_SCHEMA = "APS_DAILY_RECEIVER_MATRIX_V0_1"
DAILY_RECEIVER_MATRIX_VERSION = "0.1.0"

FORBIDDEN_RECEIVER_MATRIX_COLUMN_FRAGMENTS = [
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
    "buy",
    "sell",
    "score",
    "pressure",
    "confidence",
    "probability",
    "prob",
]

RECEIVER_MATRIX_LAYER_COPY_FIELDS = [
    "event_count",
    "matrix_evidence_class",
    "daily_state",
    "slow_container_present",
    "rare_slow_container_present",
    "fast_trigger_present",
    "non_lunar_fast_trigger_present",
    "mars_layer_status",
    "moon_layer_status",
    "outer_triangle_tightness_band",
    "outer_triangle_max_orb",
    "outer_triangle_all_applying",
    "outer_triangle_active_3deg",
    "outer_triangle_active_2deg",
    "outer_triangle_active_1_5deg",
    "outer_triangle_active_1deg",
    "outer_triangle_active_0_5deg",
    "slow_field_loading",
    "slow_field_releasing",
    "fast_to_slow_loading",
    "fast_to_slow_releasing",
    "fresh_mars_ignition_present",
    "mars_shock_separating",
    "moon_trigger_present",
    "only_moon_trigger_present",
    "slow_pair_count_within_3deg",
    "slow_pair_count_within_2deg",
    "slow_pair_count_within_1_5deg",
    "slow_pair_count_within_1deg",
    "slow_pair_count_within_0_5deg",
    "mars_to_slow_context_applying_count",
    "mars_to_slow_context_exact_count",
    "mars_to_slow_context_separating_count",
    "moon_to_slow_event_count",
    "moon_to_slow_context_count",
    "fast_to_slow_context_applying_count",
    "fast_to_slow_context_separating_count",
]

RECEIVER_MATRIX_SEQUENCE_COPY_FIELDS = [
    "active_sequence_present",
    "sequence_stage",
    "primary_anchor_type",
    "primary_sequence_id",
    "active_anchor_types_json",
    "carry_forward_active",
    "days_since_sequence_start",
    "days_since_last_activation",
    "primary_sequence_start_date",
    "primary_sequence_last_activation_date",
]

RECEIVER_MATRIX_RECEIVER_COPY_FIELDS = [
    "receiver_hit_count",
    "receiver_applying_count",
    "receiver_exact_count",
    "receiver_separating_count",
    "angle_hit_count",
    "moon_hit_count",
    "visibility_hit_count",
    "computation_hit_count",
    "value_hit_count",
    "force_hit_count",
    "expansion_hit_count",
    "restriction_hit_count",
    "discontinuity_hit_count",
    "clarity_hit_count",
    "concentration_hit_count",
    "node_hit_count",
    "transit_fast_hit_count",
    "transit_non_lunar_fast_hit_count",
    "transit_slow_hit_count",
    "transit_outer_hit_count",
    "transit_node_hit_count",
    "transit_mars_hit_count",
    "transit_moon_hit_count",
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
    "receiver_summary_json",
]

RECEIVER_MATRIX_DIAGNOSTIC_FIELDS = [
    "receiver_active",
    "time_sensitive_receiver_active",
    "angle_receiver_active",
    "moon_receiver_active",
    "structural_receiver_active",
    "value_receiver_active",
    "computation_receiver_active",
    "node_receiver_active",
    "receiver_with_active_sequence",
    "receiver_with_rare_slow_container",
    "receiver_with_fresh_mars",
    "receiver_with_mars_releasing",
    "receiver_matrix_class",
    "receiver_matrix_summary_json",
]

RECEIVER_MATRIX_CLASS_VALUES = {
    "NO_GLOBAL_NO_RECEIVER",
    "GLOBAL_ONLY",
    "RECEIVER_ONLY",
    "GLOBAL_AND_RECEIVER",
    "ACTIVE_SEQUENCE_WITH_RECEIVER",
    "RELEASING_SEQUENCE_WITH_RECEIVER",
    "RESIDUAL_SEQUENCE_WITH_RECEIVER",
    "RARE_CONTAINER_WITH_RECEIVER",
    "FRESH_MARS_WITH_RECEIVER",
    "MARS_RELEASING_WITH_RECEIVER",
    "MOON_RELEASE_WITH_RECEIVER",
    "MIXED_RECEIVER_FIELD",
}

DAILY_RECEIVER_MATRIX_COLUMNS = [
    "receiver_matrix_schema",
    "receiver_matrix_version",
    "date_utc",
    "chart_id",
    "entity_name",
    "chart_type",
    "candidate_time_label",
    "candidate_priority",
    "primary_working_candidate",
    "chart_time_quality",
    "source_schema_version",
    "source_scanner_version",
    "source_export_schema_version",
    "scan_start_utc",
    "scan_end_utc",
    "source_layer_matrix_schema",
    "source_layer_matrix_version",
    "source_sequence_anchor_schema",
    "source_sequence_anchor_version",
    "source_receiver_hits_schema",
    "source_receiver_hits_version",
    "source_registry_schema",
    "source_registry_version",
    *RECEIVER_MATRIX_LAYER_COPY_FIELDS,
    *RECEIVER_MATRIX_SEQUENCE_COPY_FIELDS,
    *RECEIVER_MATRIX_RECEIVER_COPY_FIELDS,
    *RECEIVER_MATRIX_DIAGNOSTIC_FIELDS,
]


class AllPlanetScanV2DailyReceiverMatrixError(ValueError):
    """Raised when daily receiver-matrix generation cannot proceed."""


class AllPlanetScanV2DailyReceiverMatrixValidationError(AllPlanetScanV2DailyReceiverMatrixError):
    """Raised when a daily receiver-matrix sidecar fails validation."""


def _compact_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=DAILY_RECEIVER_MATRIX_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _bool(value: bool) -> str:
    return "true" if value else "false"


def _int(row: dict[str, str], column: str) -> int:
    try:
        return int(row[column] or "0")
    except (KeyError, TypeError, ValueError) as exc:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"Invalid integer value for {column}.") from exc


def _require_columns(source_name: str, rows: list[dict[str, str]], columns: list[str]) -> None:
    if not rows:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"{source_name} sidecar has no rows.")
    missing = [column for column in columns if column not in rows[0]]
    if missing:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"{source_name} sidecar missing required columns: {missing}")


def _single_date_map(source_name: str, rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    dates = [row.get("date_utc", "") for row in rows]
    if "" in dates:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"{source_name} sidecar has missing date_utc values.")
    if len(dates) != len(set(dates)):
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"{source_name} sidecar has duplicate date_utc values.")
    if dates != sorted(dates):
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"{source_name} sidecar rows are not sorted by date_utc.")
    return {row["date_utc"]: row for row in rows}


def _receiver_key_maps(receiver_rows: list[dict[str, str]]) -> tuple[list[str], list[str], dict[tuple[str, str], dict[str, str]]]:
    dates = sorted({row.get("date_utc", "") for row in receiver_rows})
    if "" in dates:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError("receiver hits sidecar has missing date_utc values.")
    chart_ids = sorted({row.get("chart_id", "") for row in receiver_rows}, key=lambda chart: CHART_ID_ORDER.index(chart) if chart in CHART_ID_ORDER else len(CHART_ID_ORDER))
    if "" in chart_ids:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError("receiver hits sidecar has missing chart_id values.")
    by_key: dict[tuple[str, str], dict[str, str]] = {}
    for row in receiver_rows:
        key = (row["date_utc"], row["chart_id"])
        if key in by_key:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"receiver hits sidecar has duplicate date/chart key: {key}")
        by_key[key] = row
    for day in dates:
        present = {row["chart_id"] for row in receiver_rows if row["date_utc"] == day}
        missing = [chart for chart in chart_ids if chart not in present]
        extra = sorted(present - set(chart_ids))
        if missing or extra:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError(
                f"receiver hits date {day} has chart_id mismatch; missing {missing}, extra {extra}"
            )
    return dates, chart_ids, by_key


def _assert_date_sets(layer_dates: set[str], sequence_dates: set[str], receiver_dates: set[str]) -> None:
    if layer_dates != sequence_dates:
        missing_from_layer = sorted(sequence_dates - layer_dates)
        extra_in_layer = sorted(layer_dates - sequence_dates)
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(
            f"layer matrix and sequence anchor date mismatch; layer matrix missing {missing_from_layer}, extra {extra_in_layer}"
        )
    if layer_dates != receiver_dates:
        missing_from_receiver = sorted(layer_dates - receiver_dates)
        extra_in_receiver = sorted(receiver_dates - layer_dates)
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(
            f"receiver hits date mismatch; missing {missing_from_receiver}, extra {extra_in_receiver}"
        )


def _uniform(rows: list[dict[str, str]], column: str, expected: str | None = None) -> str:
    values = {row.get(column, "") for row in rows}
    if len(values) != 1:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"Mixed receiver matrix source metadata in {column}: {sorted(values)}")
    value = next(iter(values))
    if expected is not None and value != expected:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"Unexpected {column}: {value}")
    return value


def _receiver_matrix_class(row: dict[str, str]) -> str:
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
    if receiver_active and (
        _truth(row["slow_container_present"]) or _truth(row["fast_trigger_present"]) or _truth(row["active_sequence_present"])
    ):
        return "GLOBAL_AND_RECEIVER"
    if receiver_active:
        return "RECEIVER_ONLY"
    if _truth(row["slow_container_present"]) or _truth(row["fast_trigger_present"]) or _truth(row["active_sequence_present"]):
        return "GLOBAL_ONLY"
    return "MIXED_RECEIVER_FIELD"


def _summary_json(row: dict[str, str]) -> str:
    top_orb = row["top_receiver_orb"]
    return _compact_json(
        {
            "global": {
                "matrix_evidence_class": row["matrix_evidence_class"],
                "sequence_stage": row["sequence_stage"],
                "primary_anchor_type": row["primary_anchor_type"],
                "slow_container_present": _truth(row["slow_container_present"]),
                "rare_slow_container_present": _truth(row["rare_slow_container_present"]),
                "outer_triangle_tightness_band": row["outer_triangle_tightness_band"],
                "fresh_mars_ignition_present": _truth(row["fresh_mars_ignition_present"]),
                "mars_shock_separating": _truth(row["mars_shock_separating"]),
                "moon_trigger_present": _truth(row["moon_trigger_present"]),
            },
            "receiver": {
                "receiver_active": _truth(row["receiver_active"]),
                "receiver_hit_count": _int(row, "receiver_hit_count"),
                "time_sensitive_receiver_active": _truth(row["time_sensitive_receiver_active"]),
                "angle_receiver_active": _truth(row["angle_receiver_active"]),
                "moon_receiver_active": _truth(row["moon_receiver_active"]),
                "structural_receiver_active": _truth(row["structural_receiver_active"]),
                "value_receiver_active": _truth(row["value_receiver_active"]),
                "computation_receiver_active": _truth(row["computation_receiver_active"]),
                "node_receiver_active": _truth(row["node_receiver_active"]),
                "top_receiver_transit_body": row["top_receiver_transit_body"],
                "top_receiver_point": row["top_receiver_point"],
                "top_receiver_aspect": row["top_receiver_aspect"],
                "top_receiver_orb": "" if top_orb == "" else float(top_orb),
                "top_receiver_category": row["top_receiver_category"],
            },
            "join": {
                "receiver_with_active_sequence": _truth(row["receiver_with_active_sequence"]),
                "receiver_with_rare_slow_container": _truth(row["receiver_with_rare_slow_container"]),
                "receiver_with_fresh_mars": _truth(row["receiver_with_fresh_mars"]),
                "receiver_with_mars_releasing": _truth(row["receiver_with_mars_releasing"]),
                "receiver_matrix_class": row["receiver_matrix_class"],
            },
        }
    )


def build_daily_receiver_matrix(
    layer_matrix_rows: list[dict[str, str]],
    sequence_anchor_rows: list[dict[str, str]],
    receiver_hit_rows: list[dict[str, str]],
) -> list[dict[str, str]]:
    _require_columns(
        "layer matrix",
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
            *RECEIVER_MATRIX_LAYER_COPY_FIELDS,
        ],
    )
    _require_columns(
        "sequence anchor",
        sequence_anchor_rows,
        [
            "sequence_anchor_schema",
            "sequence_anchor_version",
            "date_utc",
            "source_layer_matrix_schema",
            "source_layer_matrix_version",
            *RECEIVER_MATRIX_SEQUENCE_COPY_FIELDS,
        ],
    )
    _require_columns(
        "receiver hits",
        receiver_hit_rows,
        [
            "receiver_hits_schema",
            "receiver_hits_version",
            "date_utc",
            "chart_id",
            "entity_name",
            "chart_type",
            "candidate_time_label",
            "candidate_priority",
            "primary_working_candidate",
            "chart_time_quality",
            "source_schema_version",
            "source_scanner_version",
            "source_export_schema_version",
            "source_registry_schema",
            "source_registry_version",
            "scan_start_utc",
            "scan_end_utc",
            *RECEIVER_MATRIX_RECEIVER_COPY_FIELDS,
        ],
    )

    layer_by_date = _single_date_map("layer matrix", layer_matrix_rows)
    sequence_by_date = _single_date_map("sequence anchor", sequence_anchor_rows)
    receiver_dates, chart_ids, receiver_by_key = _receiver_key_maps(receiver_hit_rows)
    _assert_date_sets(set(layer_by_date), set(sequence_by_date), set(receiver_dates))

    metadata = {
        "source_schema_version": _uniform(layer_matrix_rows, "source_schema_version", SCHEMA_VERSION),
        "source_scanner_version": _uniform(layer_matrix_rows, "source_scanner_version", SCANNER_VERSION),
        "source_export_schema_version": _uniform(layer_matrix_rows, "source_export_schema_version", EXPORT_SCHEMA_VERSION),
        "scan_start_utc": _uniform(layer_matrix_rows, "scan_start_utc"),
        "scan_end_utc": _uniform(layer_matrix_rows, "scan_end_utc"),
        "source_layer_matrix_schema": _uniform(layer_matrix_rows, "layer_matrix_schema", DAILY_LAYER_MATRIX_SCHEMA),
        "source_layer_matrix_version": _uniform(layer_matrix_rows, "layer_matrix_version", DAILY_LAYER_MATRIX_VERSION),
        "source_sequence_anchor_schema": _uniform(sequence_anchor_rows, "sequence_anchor_schema", DAILY_SEQUENCE_ANCHOR_SCHEMA),
        "source_sequence_anchor_version": _uniform(sequence_anchor_rows, "sequence_anchor_version", DAILY_SEQUENCE_ANCHOR_VERSION),
        "source_receiver_hits_schema": _uniform(receiver_hit_rows, "receiver_hits_schema", DAILY_RECEIVER_HITS_SCHEMA),
        "source_receiver_hits_version": _uniform(receiver_hit_rows, "receiver_hits_version", DAILY_RECEIVER_HITS_VERSION),
        "source_registry_schema": _uniform(receiver_hit_rows, "source_registry_schema", NATAL_CHART_REGISTRY_SCHEMA),
        "source_registry_version": _uniform(receiver_hit_rows, "source_registry_version", NATAL_CHART_REGISTRY_VERSION),
    }
    for source_row in receiver_hit_rows:
        for column in ["source_schema_version", "source_scanner_version", "source_export_schema_version", "scan_start_utc", "scan_end_utc"]:
            if source_row[column] != metadata[column]:
                raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"Receiver hits source metadata mismatch in {column}.")

    output: list[dict[str, str]] = []
    for day in sorted(layer_by_date):
        layer = layer_by_date[day]
        sequence = sequence_by_date[day]
        if sequence["source_layer_matrix_schema"] != DAILY_LAYER_MATRIX_SCHEMA or sequence["source_layer_matrix_version"] != DAILY_LAYER_MATRIX_VERSION:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Sequence anchor source layer metadata is stale.")
        for field in ["event_count", "matrix_evidence_class", "daily_state"]:
            if field in sequence and sequence[field] != layer[field]:
                raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"Sequence anchor copied field mismatch for {field} on {day}.")

        for chart_id in chart_ids:
            receiver = receiver_by_key[(day, chart_id)]
            row: dict[str, str] = {
                "receiver_matrix_schema": DAILY_RECEIVER_MATRIX_SCHEMA,
                "receiver_matrix_version": DAILY_RECEIVER_MATRIX_VERSION,
                "date_utc": day,
                "chart_id": chart_id,
                "entity_name": receiver["entity_name"],
                "chart_type": receiver["chart_type"],
                "candidate_time_label": receiver["candidate_time_label"],
                "candidate_priority": receiver["candidate_priority"],
                "primary_working_candidate": receiver["primary_working_candidate"],
                "chart_time_quality": receiver["chart_time_quality"],
                **metadata,
            }
            for field in RECEIVER_MATRIX_LAYER_COPY_FIELDS:
                row[field] = layer[field]
            for field in RECEIVER_MATRIX_SEQUENCE_COPY_FIELDS:
                row[field] = sequence[field]
            for field in RECEIVER_MATRIX_RECEIVER_COPY_FIELDS:
                row[field] = receiver[field]

            receiver_active = _int(row, "receiver_hit_count") > 0
            structural_receiver_active = any(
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
            row.update(
                {
                    "receiver_active": _bool(receiver_active),
                    "time_sensitive_receiver_active": _bool(_int(row, "angle_hit_count") > 0 or _int(row, "moon_hit_count") > 0),
                    "angle_receiver_active": _bool(_int(row, "angle_hit_count") > 0),
                    "moon_receiver_active": _bool(_int(row, "moon_hit_count") > 0),
                    "structural_receiver_active": _bool(structural_receiver_active),
                    "value_receiver_active": _bool(_int(row, "value_hit_count") > 0),
                    "computation_receiver_active": _bool(_int(row, "computation_hit_count") > 0),
                    "node_receiver_active": _bool(_int(row, "node_hit_count") > 0),
                    "receiver_with_active_sequence": _bool(receiver_active and _truth(row["active_sequence_present"])),
                    "receiver_with_rare_slow_container": _bool(receiver_active and _truth(row["rare_slow_container_present"])),
                    "receiver_with_fresh_mars": _bool(receiver_active and _truth(row["fresh_mars_ignition_present"])),
                    "receiver_with_mars_releasing": _bool(receiver_active and _truth(row["mars_shock_separating"])),
                }
            )
            row["receiver_matrix_class"] = _receiver_matrix_class(row)
            row["receiver_matrix_summary_json"] = _summary_json(row)
            output.append({column: row.get(column, "") for column in DAILY_RECEIVER_MATRIX_COLUMNS})
    validate_daily_receiver_matrix_rows(output)
    return output


def validate_daily_receiver_matrix_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError("Daily receiver matrix cannot be empty.")
    offenders = [
        column
        for column in DAILY_RECEIVER_MATRIX_COLUMNS
        for fragment in FORBIDDEN_RECEIVER_MATRIX_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"Daily receiver matrix contains forbidden columns: {offenders}")
    sox_columns = [column for column in DAILY_RECEIVER_MATRIX_COLUMNS if "SOX" in column.upper()]
    if sox_columns:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"Daily receiver matrix contains SOX/SOXX-specific columns: {sox_columns}")
    if "receiver_hits_json" in DAILY_RECEIVER_MATRIX_COLUMNS:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError("Receiver matrix must not copy receiver_hits_json.")

    keys = [(row["date_utc"], row["chart_id"]) for row in rows]
    if len(keys) != len(set(keys)):
        raise AllPlanetScanV2DailyReceiverMatrixValidationError("Duplicate receiver matrix date/chart keys.")
    sorted_rows = sorted(
        rows,
        key=lambda row: (
            row["date_utc"],
            CHART_ID_ORDER.index(row["chart_id"]) if row["chart_id"] in CHART_ID_ORDER else len(CHART_ID_ORDER),
        ),
    )
    if rows != sorted_rows:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError("Daily receiver matrix rows are not deterministically sorted.")

    for row in rows:
        if list(row) != DAILY_RECEIVER_MATRIX_COLUMNS:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Daily receiver matrix columns are not in the expected order.")
        if row["receiver_matrix_schema"] != DAILY_RECEIVER_MATRIX_SCHEMA:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Stale receiver matrix schema.")
        if row["receiver_matrix_version"] != DAILY_RECEIVER_MATRIX_VERSION:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Stale receiver matrix version.")
        if row["source_schema_version"] != SCHEMA_VERSION or row["source_scanner_version"] != SCANNER_VERSION:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Stale receiver matrix raw source metadata.")
        if row["source_export_schema_version"] != EXPORT_SCHEMA_VERSION:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Stale receiver matrix export source metadata.")
        if row["source_layer_matrix_schema"] != DAILY_LAYER_MATRIX_SCHEMA or row["source_layer_matrix_version"] != DAILY_LAYER_MATRIX_VERSION:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Stale receiver matrix layer source metadata.")
        if row["source_sequence_anchor_schema"] != DAILY_SEQUENCE_ANCHOR_SCHEMA or row["source_sequence_anchor_version"] != DAILY_SEQUENCE_ANCHOR_VERSION:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Stale receiver matrix sequence source metadata.")
        if row["source_receiver_hits_schema"] != DAILY_RECEIVER_HITS_SCHEMA or row["source_receiver_hits_version"] != DAILY_RECEIVER_HITS_VERSION:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Stale receiver matrix receiver-hit source metadata.")
        if row["source_registry_schema"] != NATAL_CHART_REGISTRY_SCHEMA or row["source_registry_version"] != NATAL_CHART_REGISTRY_VERSION:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Stale receiver matrix registry source metadata.")

        expected_booleans = {
            "receiver_active": _int(row, "receiver_hit_count") > 0,
            "time_sensitive_receiver_active": _int(row, "angle_hit_count") > 0 or _int(row, "moon_hit_count") > 0,
            "angle_receiver_active": _int(row, "angle_hit_count") > 0,
            "moon_receiver_active": _int(row, "moon_hit_count") > 0,
            "structural_receiver_active": any(
                _int(row, column) > 0
                for column in [
                    "expansion_hit_count",
                    "restriction_hit_count",
                    "discontinuity_hit_count",
                    "clarity_hit_count",
                    "concentration_hit_count",
                    "node_hit_count",
                ]
            ),
            "value_receiver_active": _int(row, "value_hit_count") > 0,
            "computation_receiver_active": _int(row, "computation_hit_count") > 0,
            "node_receiver_active": _int(row, "node_hit_count") > 0,
            "receiver_with_active_sequence": _truth(row["receiver_active"]) and _truth(row["active_sequence_present"]),
            "receiver_with_rare_slow_container": _truth(row["receiver_active"]) and _truth(row["rare_slow_container_present"]),
            "receiver_with_fresh_mars": _truth(row["receiver_active"]) and _truth(row["fresh_mars_ignition_present"]),
            "receiver_with_mars_releasing": _truth(row["receiver_active"]) and _truth(row["mars_shock_separating"]),
        }
        for column, expected in expected_booleans.items():
            if _truth(row[column]) != expected:
                raise AllPlanetScanV2DailyReceiverMatrixValidationError(f"Receiver matrix boolean mismatch for {column}.")
        expected_class = _receiver_matrix_class(row)
        if row["receiver_matrix_class"] != expected_class or row["receiver_matrix_class"] not in RECEIVER_MATRIX_CLASS_VALUES:
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("Receiver matrix class mismatch.")
        json.loads(row["receiver_summary_json"])
        payload = json.loads(row["receiver_matrix_summary_json"])
        if row["receiver_matrix_summary_json"] != _compact_json(payload):
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("receiver_matrix_summary_json is not deterministic.")
        if payload != json.loads(_summary_json(row)):
            raise AllPlanetScanV2DailyReceiverMatrixValidationError("receiver_matrix_summary_json does not match scalar fields.")


def build_daily_receiver_matrix_export(
    daily_layer_matrix_csv_path: Path | str,
    daily_sequence_anchor_csv_path: Path | str,
    daily_receiver_hits_csv_path: Path | str,
    output_path: Path | str,
) -> dict[str, object]:
    _, layer_rows = _csv_rows(Path(daily_layer_matrix_csv_path))
    _, sequence_rows = _csv_rows(Path(daily_sequence_anchor_csv_path))
    _, receiver_rows = _csv_rows(Path(daily_receiver_hits_csv_path))
    matrix_rows = build_daily_receiver_matrix(layer_rows, sequence_rows, receiver_rows)
    output = Path(output_path)
    physical_sha = _write_rows(output, matrix_rows)
    validate_daily_receiver_matrix_export(daily_layer_matrix_csv_path, daily_sequence_anchor_csv_path, daily_receiver_hits_csv_path, output)
    return {
        "daily_receiver_matrix_csv_path": output,
        "daily_receiver_matrix_csv_sha256": physical_sha,
        "daily_receiver_matrix_row_count": len(matrix_rows),
        "daily_receiver_matrix_semantic_sha256": canonical_daily_receiver_matrix_hash(output),
    }


def validate_daily_receiver_matrix_export(
    daily_layer_matrix_csv_path: Path | str,
    daily_sequence_anchor_csv_path: Path | str,
    daily_receiver_hits_csv_path: Path | str,
    daily_receiver_matrix_csv_path: Path | str,
) -> dict[str, object]:
    _, layer_rows = _csv_rows(Path(daily_layer_matrix_csv_path))
    _, sequence_rows = _csv_rows(Path(daily_sequence_anchor_csv_path))
    _, receiver_rows = _csv_rows(Path(daily_receiver_hits_csv_path))
    fields, matrix_rows = _csv_rows(Path(daily_receiver_matrix_csv_path))
    if fields != DAILY_RECEIVER_MATRIX_COLUMNS:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError("Daily receiver matrix columns are not in the expected order.")
    expected_rows = build_daily_receiver_matrix(layer_rows, sequence_rows, receiver_rows)
    validate_daily_receiver_matrix_rows(matrix_rows)
    if matrix_rows != expected_rows:
        raise AllPlanetScanV2DailyReceiverMatrixValidationError("Daily receiver matrix content does not match rebuilt join evidence.")
    return {
        "daily_receiver_matrix_row_count": len(matrix_rows),
        "daily_receiver_matrix_csv_sha256": sha256(Path(daily_receiver_matrix_csv_path).read_bytes()).hexdigest(),
        "daily_receiver_matrix_semantic_sha256": canonical_daily_receiver_matrix_hash(daily_receiver_matrix_csv_path),
    }


def canonical_daily_receiver_matrix_hash(path: Path | str) -> str:
    fieldnames, rows = _csv_rows(Path(path))
    payload = {"fieldnames": fieldnames, "rows": rows}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

from __future__ import annotations

import csv
from datetime import datetime, timezone
from hashlib import sha256
import json
from math import ceil
from pathlib import Path

from all_planet_scan_v2 import SCANNER_VERSION, SCHEMA_VERSION
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION
from all_planet_scan_v2_daily_fingerprint import DAILY_FINGERPRINT_SCHEMA, DAILY_FINGERPRINT_VERSION


DAILY_STORM_GATE_SCHEMA = "APS_DAILY_STORM_GATE_V0_1"
DAILY_STORM_GATE_VERSION = "0.1.0"

ALLOWED_DAILY_STATES = {
    "QUIET",
    "NOISY_FAST_ACTIVITY",
    "STRUCTURAL_BACKGROUND",
    "LOADING_CANDIDATE",
    "ACTIVATION_CANDIDATE",
    "RELEASING_CANDIDATE",
    "MIXED_UNCLEAR",
}

FORBIDDEN_STORM_GATE_COLUMN_FRAGMENTS = [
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
    "buy",
    "sell",
    "score",
    "pressure",
    "confidence",
    "probability",
    "prob",
]

REQUIRED_DAILY_FINGERPRINT_COLUMNS = [
    "daily_fingerprint_schema",
    "daily_fingerprint_version",
    "date_utc",
    "source_schema_version",
    "source_scanner_version",
    "source_export_schema_version",
    "scan_start_utc",
    "scan_end_utc",
    "event_count",
    "aspect_count",
    "ingress_count",
    "station_count",
    "eclipse_count",
    "context_record_count",
    "context_applying_count",
    "context_exact_count",
    "context_separating_count",
    "solar_contact_count",
    "solar_contact_applying_count",
    "solar_contact_exact_count",
    "solar_contact_separating_count",
    "outer_event_count",
    "node_event_count",
    "mars_event_count",
    "mercury_event_count",
    "venus_event_count",
    "structural_anchor_event_count",
    "max_rashi_non_lunar_force_count",
    "max_nakshatra_non_lunar_force_count",
    "max_pada_non_lunar_force_count",
    "max_within_1deg_pair_count",
]

DAILY_STORM_GATE_COLUMNS = [
    "storm_gate_schema",
    "storm_gate_version",
    "date_utc",
    "source_daily_fingerprint_schema",
    "source_daily_fingerprint_version",
    "source_schema_version",
    "source_scanner_version",
    "source_export_schema_version",
    "scan_start_utc",
    "scan_end_utc",
    "structural_anchor_present",
    "outer_or_node_present",
    "compression_present",
    "activation_present",
    "applying_dominance",
    "separating_dominance",
    "mixed_phase_balance",
    "quiet_day",
    "daily_state",
    "gate_reason",
    "evidence_flags_json",
    "applying_minus_separating",
    "activation_source_count",
    "compression_source_count",
]


class AllPlanetScanV2DailyStormGateError(ValueError):
    """Raised when daily storm-gate generation cannot proceed."""


class AllPlanetScanV2DailyStormGateValidationError(AllPlanetScanV2DailyStormGateError):
    """Raised when a daily storm-gate sidecar fails validation."""


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=DAILY_STORM_GATE_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def _parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _bool(value: bool) -> str:
    return "true" if value else "false"


def _int(row: dict[str, str], column: str) -> int:
    try:
        return int(row[column])
    except (KeyError, TypeError, ValueError) as exc:
        raise AllPlanetScanV2DailyStormGateValidationError(f"Daily fingerprint has invalid integer column {column}.") from exc


def _require_columns(fieldnames: list[str]) -> None:
    missing = [column for column in REQUIRED_DAILY_FINGERPRINT_COLUMNS if column not in fieldnames]
    if missing:
        raise AllPlanetScanV2DailyStormGateValidationError(f"Daily fingerprint missing required columns: {missing}")


def _require_uniform(rows: list[dict[str, str]], column: str, expected: str | None = None) -> str:
    values = {row.get(column, "") for row in rows}
    if len(values) != 1:
        raise AllPlanetScanV2DailyStormGateValidationError(f"Daily fingerprint has mixed {column} metadata.")
    value = next(iter(values))
    if value == "":
        raise AllPlanetScanV2DailyStormGateValidationError(f"Daily fingerprint missing {column} metadata.")
    if expected is not None and value != expected:
        raise AllPlanetScanV2DailyStormGateValidationError(f"Daily fingerprint has stale {column}: {value}")
    return value


def validate_daily_fingerprint_rows_for_storm_gate(fieldnames: list[str], rows: list[dict[str, str]]) -> dict[str, str]:
    if not rows:
        raise AllPlanetScanV2DailyStormGateValidationError("Daily fingerprint has no rows.")
    _require_columns(fieldnames)
    daily_schema = _require_uniform(rows, "daily_fingerprint_schema", DAILY_FINGERPRINT_SCHEMA)
    daily_version = _require_uniform(rows, "daily_fingerprint_version", DAILY_FINGERPRINT_VERSION)
    source_schema = _require_uniform(rows, "source_schema_version", SCHEMA_VERSION)
    source_scanner = _require_uniform(rows, "source_scanner_version", SCANNER_VERSION)
    source_export = _require_uniform(rows, "source_export_schema_version", EXPORT_SCHEMA_VERSION)
    scan_start = _require_uniform(rows, "scan_start_utc")
    scan_end = _require_uniform(rows, "scan_end_utc")
    dates = [row["date_utc"] for row in rows]
    if dates != sorted(dates):
        raise AllPlanetScanV2DailyStormGateValidationError("Daily fingerprint rows must be sorted by date_utc.")
    if len(dates) != len(set(dates)):
        raise AllPlanetScanV2DailyStormGateValidationError("Daily fingerprint has duplicate date_utc values.")
    if dates[0] != _parse_utc(scan_start).date().isoformat() or dates[-1] != _parse_utc(scan_end).date().isoformat():
        raise AllPlanetScanV2DailyStormGateValidationError("Daily fingerprint date range does not match scan metadata.")
    for row in rows:
        for column in REQUIRED_DAILY_FINGERPRINT_COLUMNS:
            if row.get(column, "") == "":
                raise AllPlanetScanV2DailyStormGateValidationError(f"Daily fingerprint missing required value {column}.")
        for column in REQUIRED_DAILY_FINGERPRINT_COLUMNS:
            if column.endswith("_count") or column in {
                "event_count",
                "aspect_count",
                "ingress_count",
                "station_count",
                "eclipse_count",
            }:
                if _int(row, column) < 0:
                    raise AllPlanetScanV2DailyStormGateValidationError(f"Daily fingerprint has negative {column}.")
    return {
        "daily_fingerprint_schema": daily_schema,
        "daily_fingerprint_version": daily_version,
        "source_schema_version": source_schema,
        "source_scanner_version": source_scanner,
        "source_export_schema_version": source_export,
        "scan_start_utc": scan_start,
        "scan_end_utc": scan_end,
    }


def _flags_for_fingerprint_row(row: dict[str, str]) -> dict[str, object]:
    compression_gates = {
        "rashi_4_plus": _int(row, "max_rashi_non_lunar_force_count") >= 4,
        "nakshatra_3_plus": _int(row, "max_nakshatra_non_lunar_force_count") >= 3,
        "pada_3_plus": _int(row, "max_pada_non_lunar_force_count") >= 3,
        "within_1deg_2_plus": _int(row, "max_within_1deg_pair_count") >= 2,
    }
    activation_gates = {
        "station": _int(row, "station_count") > 0,
        "eclipse": _int(row, "eclipse_count") > 0,
        "mars": _int(row, "mars_event_count") > 0,
        "node": _int(row, "node_event_count") > 0,
        "solar_contact": _int(row, "solar_contact_count") > 0,
    }
    context_record_count = _int(row, "context_record_count")
    applying = _int(row, "context_applying_count")
    separating = _int(row, "context_separating_count")
    quiet_day = _int(row, "event_count") == 0
    structural_anchor_present = _int(row, "structural_anchor_event_count") > 0
    outer_or_node_present = _int(row, "outer_event_count") > 0 or _int(row, "node_event_count") > 0
    compression_present = any(compression_gates.values())
    activation_present = any(activation_gates.values())
    applying_dominance = applying > separating
    separating_dominance = separating > applying
    mixed_phase_balance = context_record_count > 0 and abs(applying - separating) <= max(2, ceil(0.10 * context_record_count))
    return {
        "quiet_day": quiet_day,
        "structural_anchor_present": structural_anchor_present,
        "outer_or_node_present": outer_or_node_present,
        "compression_present": compression_present,
        "activation_present": activation_present,
        "applying_dominance": applying_dominance,
        "separating_dominance": separating_dominance,
        "mixed_phase_balance": mixed_phase_balance,
        "compression_gates": compression_gates,
        "activation_gates": activation_gates,
    }


def _classify_state(row: dict[str, str], flags: dict[str, object], prior_states: list[str]) -> tuple[str, str]:
    event_count = _int(row, "event_count")
    context_record_count = _int(row, "context_record_count")
    if event_count == 0:
        return "QUIET", "No event rows on this UTC date."
    if not flags["structural_anchor_present"]:
        return "NOISY_FAST_ACTIVITY", "Events present, but no structural anchor event."
    if flags["activation_present"] and (
        flags["compression_present"] or flags["outer_or_node_present"] or context_record_count >= 1
    ):
        return "ACTIVATION_CANDIDATE", "Structural anchor plus activation evidence."
    if (
        not flags["activation_present"]
        and flags["separating_dominance"]
        and any(state in {"ACTIVATION_CANDIDATE", "LOADING_CANDIDATE"} for state in prior_states[-3:])
    ):
        return "RELEASING_CANDIDATE", "Structural field remains after prior loading/activation while separating context dominates."
    if not flags["activation_present"] and (
        flags["applying_dominance"] or flags["compression_present"] or flags["outer_or_node_present"]
    ):
        return "LOADING_CANDIDATE", "Structural field present with applying, compression, or outer/node loading evidence."
    if flags["mixed_phase_balance"]:
        return "MIXED_UNCLEAR", "Structural evidence present, but applying/separating phase balance is mixed."
    return "STRUCTURAL_BACKGROUND", "Structural anchor present without stronger loading, activation, or releasing gate."


def build_daily_storm_gate_from_fingerprints(fingerprint_rows: list[dict[str, str]]) -> list[dict[str, str]]:
    if not fingerprint_rows:
        raise AllPlanetScanV2DailyStormGateValidationError("Cannot build daily storm gate from empty rows.")
    metadata = validate_daily_fingerprint_rows_for_storm_gate(REQUIRED_DAILY_FINGERPRINT_COLUMNS, fingerprint_rows)
    prior_states: list[str] = []
    output: list[dict[str, str]] = []
    for source in fingerprint_rows:
        flags = _flags_for_fingerprint_row(source)
        state, reason = _classify_state(source, flags, prior_states)
        if state not in ALLOWED_DAILY_STATES:
            raise AllPlanetScanV2DailyStormGateValidationError(f"Unknown daily_state: {state}")
        prior_states.append(state)
        compression_source_count = sum(1 for value in flags["compression_gates"].values() if value)  # type: ignore[union-attr]
        activation_source_count = sum(1 for value in flags["activation_gates"].values() if value)  # type: ignore[union-attr]
        evidence_json = json.dumps(flags, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        output.append(
            {
                "storm_gate_schema": DAILY_STORM_GATE_SCHEMA,
                "storm_gate_version": DAILY_STORM_GATE_VERSION,
                "date_utc": source["date_utc"],
                "source_daily_fingerprint_schema": metadata["daily_fingerprint_schema"],
                "source_daily_fingerprint_version": metadata["daily_fingerprint_version"],
                "source_schema_version": metadata["source_schema_version"],
                "source_scanner_version": metadata["source_scanner_version"],
                "source_export_schema_version": metadata["source_export_schema_version"],
                "scan_start_utc": metadata["scan_start_utc"],
                "scan_end_utc": metadata["scan_end_utc"],
                "structural_anchor_present": _bool(bool(flags["structural_anchor_present"])),
                "outer_or_node_present": _bool(bool(flags["outer_or_node_present"])),
                "compression_present": _bool(bool(flags["compression_present"])),
                "activation_present": _bool(bool(flags["activation_present"])),
                "applying_dominance": _bool(bool(flags["applying_dominance"])),
                "separating_dominance": _bool(bool(flags["separating_dominance"])),
                "mixed_phase_balance": _bool(bool(flags["mixed_phase_balance"])),
                "quiet_day": _bool(bool(flags["quiet_day"])),
                "daily_state": state,
                "gate_reason": reason,
                "evidence_flags_json": evidence_json,
                "applying_minus_separating": str(_int(source, "context_applying_count") - _int(source, "context_separating_count")),
                "activation_source_count": str(activation_source_count),
                "compression_source_count": str(compression_source_count),
            }
        )
    return output


def validate_daily_storm_gate_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2DailyStormGateValidationError("Daily storm-gate CSV has no rows.")
    offenders = [
        column
        for column in DAILY_STORM_GATE_COLUMNS
        for fragment in FORBIDDEN_STORM_GATE_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2DailyStormGateValidationError(f"Daily storm-gate contains forbidden columns: {offenders}")
    dates = [row["date_utc"] for row in rows]
    if dates != sorted(dates) or len(dates) != len(set(dates)):
        raise AllPlanetScanV2DailyStormGateValidationError("Daily storm-gate dates are incomplete or unordered.")
    for row in rows:
        if row["storm_gate_schema"] != DAILY_STORM_GATE_SCHEMA:
            raise AllPlanetScanV2DailyStormGateValidationError("Stale daily storm-gate schema.")
        if row["storm_gate_version"] != DAILY_STORM_GATE_VERSION:
            raise AllPlanetScanV2DailyStormGateValidationError("Stale daily storm-gate version.")
        if row["daily_state"] not in ALLOWED_DAILY_STATES:
            raise AllPlanetScanV2DailyStormGateValidationError(f"Unknown daily_state: {row['daily_state']}")
        for column in [
            "structural_anchor_present",
            "outer_or_node_present",
            "compression_present",
            "activation_present",
            "applying_dominance",
            "separating_dominance",
            "mixed_phase_balance",
            "quiet_day",
        ]:
            if row[column] not in {"true", "false"}:
                raise AllPlanetScanV2DailyStormGateValidationError(f"Invalid boolean value in {column}.")
        flags = json.loads(row["evidence_flags_json"])
        if not isinstance(flags, dict):
            raise AllPlanetScanV2DailyStormGateValidationError("evidence_flags_json must contain an object.")
        for column in [
            "structural_anchor_present",
            "outer_or_node_present",
            "compression_present",
            "activation_present",
            "applying_dominance",
            "separating_dominance",
            "mixed_phase_balance",
            "quiet_day",
        ]:
            if row[column] != _bool(bool(flags[column])):
                raise AllPlanetScanV2DailyStormGateValidationError(f"Scalar boolean disagrees with evidence_flags_json: {column}")


def build_daily_storm_gate_export(daily_fingerprint_csv_path: Path | str, output_path: Path | str) -> dict[str, object]:
    daily_path = Path(daily_fingerprint_csv_path)
    output = Path(output_path)
    fieldnames, fingerprint_rows = _csv_rows(daily_path)
    validate_daily_fingerprint_rows_for_storm_gate(fieldnames, fingerprint_rows)
    storm_rows = build_daily_storm_gate_from_fingerprints(fingerprint_rows)
    validate_daily_storm_gate_rows(storm_rows)
    physical_sha = _write_rows(output, storm_rows)
    validate_daily_storm_gate_export(daily_path, output)
    return {
        "daily_storm_gate_csv_path": output,
        "daily_storm_gate_csv_sha256": physical_sha,
        "daily_storm_gate_row_count": len(storm_rows),
        "daily_storm_gate_semantic_sha256": canonical_daily_storm_gate_hash(output),
    }


def validate_daily_storm_gate_export(daily_fingerprint_csv_path: Path | str, storm_gate_csv_path: Path | str) -> dict[str, object]:
    fingerprint_fieldnames, fingerprint_rows = _csv_rows(Path(daily_fingerprint_csv_path))
    validate_daily_fingerprint_rows_for_storm_gate(fingerprint_fieldnames, fingerprint_rows)
    storm_fieldnames, storm_rows = _csv_rows(Path(storm_gate_csv_path))
    if storm_fieldnames != DAILY_STORM_GATE_COLUMNS:
        raise AllPlanetScanV2DailyStormGateValidationError("Daily storm-gate columns are not in the expected order.")
    expected_rows = build_daily_storm_gate_from_fingerprints(fingerprint_rows)
    validate_daily_storm_gate_rows(storm_rows)
    if storm_rows != expected_rows:
        raise AllPlanetScanV2DailyStormGateValidationError("Daily storm-gate content does not match daily fingerprint input.")
    return {
        "daily_storm_gate_row_count": len(storm_rows),
        "daily_storm_gate_csv_sha256": sha256(Path(storm_gate_csv_path).read_bytes()).hexdigest(),
        "daily_storm_gate_semantic_sha256": canonical_daily_storm_gate_hash(storm_gate_csv_path),
    }


def canonical_daily_storm_gate_hash(storm_gate_csv_path: Path | str) -> str:
    path = Path(storm_gate_csv_path)
    fieldnames, rows = _csv_rows(path)
    payload = {
        "fieldnames": fieldnames,
        "rows": rows,
    }
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

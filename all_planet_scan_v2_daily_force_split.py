from __future__ import annotations

import csv
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path

from all_planet_scan_v2 import BODIES, SCANNER_VERSION, SCHEMA_VERSION
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION


DAILY_FORCE_SPLIT_SCHEMA = "APS_DAILY_FORCE_SPLIT_V0_1"
DAILY_FORCE_SPLIT_VERSION = "0.1.0"

SLOW_BODIES = {"Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu"}
FAST_BODIES = {"Sun", "Moon", "Mercury", "Venus", "Mars"}
NON_LUNAR_FAST_BODIES = {"Sun", "Mercury", "Venus", "Mars"}
OUTER_BODIES = {"Uranus", "Neptune", "Pluto"}
NODE_BODIES = {"Rahu", "Ketu"}
PHASES = ("APPLYING", "EXACT", "SEPARATING")

FORBIDDEN_FORCE_SPLIT_COLUMN_FRAGMENTS = [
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

REQUIRED_ENRICHED_COLUMNS = [
    "schema_version",
    "scanner_version",
    "export_schema_version",
    "scan_start_utc",
    "scan_end_utc",
    "event_type",
    "event_time_utc",
    "body_a",
    "body_b",
    "ingress_body",
    "station_body",
    "active_context_aspects_json",
]

COUNT_COLUMNS = [
    "event_count",
    "slow_only_event_count",
    "fast_only_event_count",
    "fast_to_slow_event_count",
    "non_lunar_fast_to_slow_event_count",
    "moon_to_slow_event_count",
    "mars_to_slow_event_count",
    "sun_to_slow_event_count",
    "mercury_to_slow_event_count",
    "venus_to_slow_event_count",
    "slow_station_count",
    "fast_station_count",
    "slow_ingress_count",
    "fast_ingress_count",
    "slow_context_count",
    "slow_context_applying_count",
    "slow_context_exact_count",
    "slow_context_separating_count",
    "fast_to_slow_context_count",
    "fast_to_slow_context_applying_count",
    "fast_to_slow_context_exact_count",
    "fast_to_slow_context_separating_count",
    "non_lunar_fast_to_slow_context_count",
    "non_lunar_fast_to_slow_context_applying_count",
    "non_lunar_fast_to_slow_context_exact_count",
    "non_lunar_fast_to_slow_context_separating_count",
    "moon_to_slow_context_count",
    "moon_to_slow_context_applying_count",
    "moon_to_slow_context_exact_count",
    "moon_to_slow_context_separating_count",
    "mars_to_slow_context_count",
    "mars_to_slow_context_applying_count",
    "mars_to_slow_context_exact_count",
    "mars_to_slow_context_separating_count",
]

DIFFERENCE_COLUMNS = [
    "slow_applying_minus_separating",
    "fast_to_slow_applying_minus_separating",
    "non_lunar_fast_to_slow_applying_minus_separating",
    "moon_to_slow_applying_minus_separating",
    "mars_to_slow_applying_minus_separating",
]

BOOLEAN_COLUMNS = [
    "slow_field_loading",
    "slow_field_releasing",
    "fast_to_slow_loading",
    "fast_to_slow_releasing",
    "fresh_mars_ignition_present",
    "mars_shock_separating",
    "moon_trigger_present",
    "only_moon_trigger_present",
]

DAILY_FORCE_SPLIT_COLUMNS = [
    "force_split_schema",
    "force_split_version",
    "date_utc",
    "source_schema_version",
    "source_scanner_version",
    "source_export_schema_version",
    "scan_start_utc",
    "scan_end_utc",
    *COUNT_COLUMNS[:14],
    *COUNT_COLUMNS[14:18],
    *COUNT_COLUMNS[18:22],
    *COUNT_COLUMNS[22:26],
    *COUNT_COLUMNS[26:30],
    *COUNT_COLUMNS[30:34],
    *DIFFERENCE_COLUMNS,
    *BOOLEAN_COLUMNS,
    "force_split_flags_json",
]


class AllPlanetScanV2DailyForceSplitError(ValueError):
    """Raised when daily force-split generation cannot proceed."""


class AllPlanetScanV2DailyForceSplitValidationError(AllPlanetScanV2DailyForceSplitError):
    """Raised when a daily force-split sidecar fails validation."""


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=DAILY_FORCE_SPLIT_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def _parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _date_range(start: date, end: date) -> list[date]:
    days: list[date] = []
    current = start
    while current <= end:
        days.append(current)
        current += timedelta(days=1)
    return days


def _bool(value: bool) -> str:
    return "true" if value else "false"


def _int(row: dict[str, str], column: str) -> int:
    try:
        return int(row[column])
    except (KeyError, TypeError, ValueError) as exc:
        raise AllPlanetScanV2DailyForceSplitValidationError(f"Invalid integer value in {column}.") from exc


def _require_columns(fieldnames: list[str]) -> None:
    missing = [column for column in REQUIRED_ENRICHED_COLUMNS if column not in fieldnames]
    if missing:
        raise AllPlanetScanV2DailyForceSplitValidationError(f"Input enriched CSV missing required columns: {missing}")


def _require_uniform(rows: list[dict[str, str]], column: str, expected: str | None = None) -> str:
    values = {row.get(column, "") for row in rows}
    if len(values) != 1:
        raise AllPlanetScanV2DailyForceSplitValidationError(f"Input enriched CSV has mixed {column} metadata.")
    value = next(iter(values))
    if value == "":
        raise AllPlanetScanV2DailyForceSplitValidationError(f"Input enriched CSV missing {column} metadata.")
    if expected is not None and value != expected:
        raise AllPlanetScanV2DailyForceSplitValidationError(f"Input enriched CSV has stale {column}: {value}")
    return value


def validate_enriched_rows_for_force_split(fieldnames: list[str], rows: list[dict[str, str]]) -> dict[str, str]:
    if not rows:
        raise AllPlanetScanV2DailyForceSplitValidationError("Input enriched CSV has no rows.")
    _require_columns(fieldnames)
    schema = _require_uniform(rows, "schema_version", SCHEMA_VERSION)
    scanner = _require_uniform(rows, "scanner_version", SCANNER_VERSION)
    export = _require_uniform(rows, "export_schema_version", EXPORT_SCHEMA_VERSION)
    scan_start = _require_uniform(rows, "scan_start_utc")
    scan_end = _require_uniform(rows, "scan_end_utc")
    start_date = _parse_utc(scan_start).date()
    end_date = _parse_utc(scan_end).date()
    for row in rows:
        event_date = _parse_utc(row["event_time_utc"]).date()
        if not (start_date <= event_date <= end_date):
            raise AllPlanetScanV2DailyForceSplitValidationError("Event outside scan range.")
    return {
        "schema_version": schema,
        "scanner_version": scanner,
        "export_schema_version": export,
        "scan_start_utc": scan_start,
        "scan_end_utc": scan_end,
    }


def extract_top_level_bodies(row: dict[str, str]) -> set[str]:
    event_type = row.get("event_type", "")
    if event_type == "ASPECT":
        return {body for body in (row.get("body_a", ""), row.get("body_b", "")) if body in BODIES}
    if event_type == "INGRESS":
        body = row.get("ingress_body", "")
        return {body} if body in BODIES else set()
    if event_type == "STATION":
        body = row.get("station_body", "")
        return {body} if body in BODIES else set()
    if event_type == "ECLIPSE":
        return {"Sun", "Moon", "Rahu", "Ketu"}
    return set()


def _json_records(value: str) -> list[dict[str, object]]:
    try:
        records = json.loads(value)
    except json.JSONDecodeError as exc:
        raise AllPlanetScanV2DailyForceSplitValidationError("Invalid active_context_aspects_json.") from exc
    if not isinstance(records, list):
        raise AllPlanetScanV2DailyForceSplitValidationError("active_context_aspects_json must be a JSON array.")
    for record in records:
        if not isinstance(record, dict):
            raise AllPlanetScanV2DailyForceSplitValidationError("active_context_aspects_json must contain objects.")
    return records


def _new_daily_row(day: date, metadata: dict[str, str]) -> dict[str, str]:
    row = {column: "0" for column in DAILY_FORCE_SPLIT_COLUMNS}
    row.update(
        {
            "force_split_schema": DAILY_FORCE_SPLIT_SCHEMA,
            "force_split_version": DAILY_FORCE_SPLIT_VERSION,
            "date_utc": day.isoformat(),
            "source_schema_version": metadata["schema_version"],
            "source_scanner_version": metadata["scanner_version"],
            "source_export_schema_version": metadata["export_schema_version"],
            "scan_start_utc": metadata["scan_start_utc"],
            "scan_end_utc": metadata["scan_end_utc"],
            **{column: "false" for column in BOOLEAN_COLUMNS},
            "force_split_flags_json": "",
        }
    )
    return row


def _increment(row: dict[str, str], column: str, amount: int = 1) -> None:
    row[column] = str(int(row[column]) + amount)


def _increment_phase(row: dict[str, str], prefix: str, phase: str) -> None:
    if phase not in PHASES:
        raise AllPlanetScanV2DailyForceSplitValidationError(f"Unknown context phase: {phase}")
    _increment(row, f"{prefix}_count")
    _increment(row, f"{prefix}_{phase.lower()}_count")


def _finalize_daily_row(row: dict[str, str]) -> None:
    differences = {
        "slow_applying_minus_separating": ("slow_context_applying_count", "slow_context_separating_count"),
        "fast_to_slow_applying_minus_separating": (
            "fast_to_slow_context_applying_count",
            "fast_to_slow_context_separating_count",
        ),
        "non_lunar_fast_to_slow_applying_minus_separating": (
            "non_lunar_fast_to_slow_context_applying_count",
            "non_lunar_fast_to_slow_context_separating_count",
        ),
        "moon_to_slow_applying_minus_separating": ("moon_to_slow_context_applying_count", "moon_to_slow_context_separating_count"),
        "mars_to_slow_applying_minus_separating": ("mars_to_slow_context_applying_count", "mars_to_slow_context_separating_count"),
    }
    for target, (applying, separating) in differences.items():
        row[target] = str(_int(row, applying) - _int(row, separating))

    row["slow_field_loading"] = _bool(_int(row, "slow_context_applying_count") > _int(row, "slow_context_separating_count"))
    row["slow_field_releasing"] = _bool(_int(row, "slow_context_separating_count") > _int(row, "slow_context_applying_count"))
    row["fast_to_slow_loading"] = _bool(
        _int(row, "fast_to_slow_context_applying_count") > _int(row, "fast_to_slow_context_separating_count")
    )
    row["fast_to_slow_releasing"] = _bool(
        _int(row, "fast_to_slow_context_separating_count") > _int(row, "fast_to_slow_context_applying_count")
    )
    fresh_mars = (
        _int(row, "mars_to_slow_event_count") > 0
        or _int(row, "mars_to_slow_context_applying_count") > 0
        or _int(row, "mars_to_slow_context_exact_count") > 0
    )
    row["fresh_mars_ignition_present"] = _bool(fresh_mars)
    row["mars_shock_separating"] = _bool(
        _int(row, "mars_to_slow_context_separating_count") > 0
        and _int(row, "mars_to_slow_context_applying_count") == 0
        and _int(row, "mars_to_slow_context_exact_count") == 0
        and _int(row, "mars_to_slow_event_count") == 0
    )
    moon_trigger = _int(row, "moon_to_slow_event_count") > 0 or _int(row, "moon_to_slow_context_count") > 0
    row["moon_trigger_present"] = _bool(moon_trigger)
    row["only_moon_trigger_present"] = _bool(
        moon_trigger
        and _int(row, "non_lunar_fast_to_slow_event_count") == 0
        and _int(row, "non_lunar_fast_to_slow_context_count") == 0
    )
    flags = {
        "slow_field_loading": row["slow_field_loading"] == "true",
        "slow_field_releasing": row["slow_field_releasing"] == "true",
        "fast_to_slow_loading": row["fast_to_slow_loading"] == "true",
        "fast_to_slow_releasing": row["fast_to_slow_releasing"] == "true",
        "fresh_mars_ignition_present": row["fresh_mars_ignition_present"] == "true",
        "mars_shock_separating": row["mars_shock_separating"] == "true",
        "moon_trigger_present": row["moon_trigger_present"] == "true",
        "only_moon_trigger_present": row["only_moon_trigger_present"] == "true",
        "group_counts": {
            "slow_only_event_count": _int(row, "slow_only_event_count"),
            "fast_only_event_count": _int(row, "fast_only_event_count"),
            "fast_to_slow_event_count": _int(row, "fast_to_slow_event_count"),
            "moon_to_slow_event_count": _int(row, "moon_to_slow_event_count"),
            "mars_to_slow_event_count": _int(row, "mars_to_slow_event_count"),
            "slow_context_count": _int(row, "slow_context_count"),
            "fast_to_slow_context_count": _int(row, "fast_to_slow_context_count"),
            "moon_to_slow_context_count": _int(row, "moon_to_slow_context_count"),
            "mars_to_slow_context_count": _int(row, "mars_to_slow_context_count"),
        },
    }
    row["force_split_flags_json"] = json.dumps(flags, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def build_daily_force_split_from_enriched_rows(
    rows: list[dict[str, str]],
    scan_start_utc: str,
    scan_end_utc: str,
) -> list[dict[str, str]]:
    if not rows:
        raise AllPlanetScanV2DailyForceSplitValidationError("Cannot build daily force split from empty rows.")
    fieldnames = list(rows[0].keys())
    metadata = validate_enriched_rows_for_force_split(fieldnames, rows)
    if metadata["scan_start_utc"] != scan_start_utc or metadata["scan_end_utc"] != scan_end_utc:
        raise AllPlanetScanV2DailyForceSplitValidationError("Requested scan metadata does not match enriched rows.")
    start_date = _parse_utc(scan_start_utc).date()
    end_date = _parse_utc(scan_end_utc).date()
    daily_by_date = {day.isoformat(): _new_daily_row(day, metadata) for day in _date_range(start_date, end_date)}
    for source in rows:
        day = _parse_utc(source["event_time_utc"]).date().isoformat()
        row = daily_by_date[day]
        bodies = extract_top_level_bodies(source)
        _increment(row, "event_count")
        if bodies and bodies <= SLOW_BODIES:
            _increment(row, "slow_only_event_count")
        if bodies and bodies <= FAST_BODIES:
            _increment(row, "fast_only_event_count")
        if bodies & FAST_BODIES and bodies & SLOW_BODIES:
            _increment(row, "fast_to_slow_event_count")
        if bodies & NON_LUNAR_FAST_BODIES and bodies & SLOW_BODIES:
            _increment(row, "non_lunar_fast_to_slow_event_count")
        for body in ("Moon", "Mars", "Sun", "Mercury", "Venus"):
            if body in bodies and bodies & SLOW_BODIES:
                _increment(row, f"{body.lower()}_to_slow_event_count")

        if source["event_type"] == "STATION":
            if source["station_body"] in SLOW_BODIES:
                _increment(row, "slow_station_count")
            if source["station_body"] in FAST_BODIES:
                _increment(row, "fast_station_count")
        if source["event_type"] == "INGRESS":
            if source["ingress_body"] in SLOW_BODIES:
                _increment(row, "slow_ingress_count")
            if source["ingress_body"] in FAST_BODIES:
                _increment(row, "fast_ingress_count")

        for record in _json_records(source["active_context_aspects_json"]):
            body_a = str(record.get("body_a", ""))
            body_b = str(record.get("body_b", ""))
            phase = str(record.get("phase", ""))
            pair = {body_a, body_b}
            if body_a in SLOW_BODIES and body_b in SLOW_BODIES:
                _increment_phase(row, "slow_context", phase)
            if len(pair & FAST_BODIES) == 1 and len(pair & SLOW_BODIES) == 1:
                _increment_phase(row, "fast_to_slow_context", phase)
            if len(pair & NON_LUNAR_FAST_BODIES) == 1 and len(pair & SLOW_BODIES) == 1:
                _increment_phase(row, "non_lunar_fast_to_slow_context", phase)
            if "Moon" in pair and len(pair & SLOW_BODIES) == 1:
                _increment_phase(row, "moon_to_slow_context", phase)
            if "Mars" in pair and len(pair & SLOW_BODIES) == 1:
                _increment_phase(row, "mars_to_slow_context", phase)

    output = [daily_by_date[day.isoformat()] for day in _date_range(start_date, end_date)]
    for row in output:
        _finalize_daily_row(row)
    return output


def validate_daily_force_split_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2DailyForceSplitValidationError("Daily force-split CSV has no rows.")
    offenders = [
        column
        for column in DAILY_FORCE_SPLIT_COLUMNS
        for fragment in FORBIDDEN_FORCE_SPLIT_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2DailyForceSplitValidationError(f"Daily force split contains forbidden columns: {offenders}")
    expected_dates = [day.isoformat() for day in _date_range(_parse_utc(rows[0]["scan_start_utc"]).date(), _parse_utc(rows[0]["scan_end_utc"]).date())]
    if [row["date_utc"] for row in rows] != expected_dates:
        raise AllPlanetScanV2DailyForceSplitValidationError("Daily force split date range is incomplete or unordered.")
    for row in rows:
        if row["force_split_schema"] != DAILY_FORCE_SPLIT_SCHEMA:
            raise AllPlanetScanV2DailyForceSplitValidationError("Stale daily force-split schema.")
        if row["force_split_version"] != DAILY_FORCE_SPLIT_VERSION:
            raise AllPlanetScanV2DailyForceSplitValidationError("Stale daily force-split version.")
        for column in COUNT_COLUMNS:
            if _int(row, column) < 0:
                raise AllPlanetScanV2DailyForceSplitValidationError(f"Negative count in {column}.")
        for prefix in ["slow_context", "fast_to_slow_context", "non_lunar_fast_to_slow_context", "moon_to_slow_context", "mars_to_slow_context"]:
            if _int(row, f"{prefix}_count") != (
                _int(row, f"{prefix}_applying_count") + _int(row, f"{prefix}_exact_count") + _int(row, f"{prefix}_separating_count")
            ):
                raise AllPlanetScanV2DailyForceSplitValidationError(f"Phase counts do not sum for {prefix}.")
        for column in BOOLEAN_COLUMNS:
            if row[column] not in {"true", "false"}:
                raise AllPlanetScanV2DailyForceSplitValidationError(f"Invalid boolean value in {column}.")
        payload = json.loads(row["force_split_flags_json"])
        if not isinstance(payload, dict) or not isinstance(payload.get("group_counts"), dict):
            raise AllPlanetScanV2DailyForceSplitValidationError("Invalid force_split_flags_json.")
        for column in BOOLEAN_COLUMNS:
            if payload[column] != (row[column] == "true"):
                raise AllPlanetScanV2DailyForceSplitValidationError(f"JSON boolean mismatch for {column}.")
        for column in payload["group_counts"]:
            if payload["group_counts"][column] != _int(row, column):
                raise AllPlanetScanV2DailyForceSplitValidationError(f"JSON group count mismatch for {column}.")


def build_daily_force_split_export(enriched_csv_path: Path | str, output_path: Path | str) -> dict[str, object]:
    enriched_path = Path(enriched_csv_path)
    output = Path(output_path)
    fieldnames, rows = _csv_rows(enriched_path)
    metadata = validate_enriched_rows_for_force_split(fieldnames, rows)
    force_rows = build_daily_force_split_from_enriched_rows(rows, metadata["scan_start_utc"], metadata["scan_end_utc"])
    validate_daily_force_split_rows(force_rows)
    physical_sha = _write_rows(output, force_rows)
    validate_daily_force_split_export(enriched_path, output)
    return {
        "daily_force_split_csv_path": output,
        "daily_force_split_csv_sha256": physical_sha,
        "daily_force_split_row_count": len(force_rows),
        "daily_force_split_semantic_sha256": canonical_daily_force_split_hash(output),
    }


def validate_daily_force_split_export(enriched_csv_path: Path | str, force_split_csv_path: Path | str) -> dict[str, object]:
    enriched_fieldnames, enriched_rows = _csv_rows(Path(enriched_csv_path))
    metadata = validate_enriched_rows_for_force_split(enriched_fieldnames, enriched_rows)
    force_fieldnames, force_rows = _csv_rows(Path(force_split_csv_path))
    if force_fieldnames != DAILY_FORCE_SPLIT_COLUMNS:
        raise AllPlanetScanV2DailyForceSplitValidationError("Daily force-split columns are not in the expected order.")
    expected_rows = build_daily_force_split_from_enriched_rows(enriched_rows, metadata["scan_start_utc"], metadata["scan_end_utc"])
    validate_daily_force_split_rows(force_rows)
    if force_rows != expected_rows:
        raise AllPlanetScanV2DailyForceSplitValidationError("Daily force-split content does not match enriched input.")
    return {
        "daily_force_split_row_count": len(force_rows),
        "daily_force_split_csv_sha256": sha256(Path(force_split_csv_path).read_bytes()).hexdigest(),
        "daily_force_split_semantic_sha256": canonical_daily_force_split_hash(force_split_csv_path),
    }


def canonical_daily_force_split_hash(force_split_csv_path: Path | str) -> str:
    fieldnames, rows = _csv_rows(Path(force_split_csv_path))
    payload = {"fieldnames": fieldnames, "rows": rows}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

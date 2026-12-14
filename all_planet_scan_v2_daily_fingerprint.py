from __future__ import annotations

import csv
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path

from all_planet_scan_v2 import BODIES, SCANNER_VERSION, SCHEMA_VERSION
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION
from all_planet_scan_v2_field_summary import FIELD_SUMMARY_COLUMNS


DAILY_FINGERPRINT_SCHEMA = "APS_DAILY_FINGERPRINT_V0_1"
DAILY_FINGERPRINT_VERSION = "0.1.0"

FORBIDDEN_DAILY_COLUMN_FRAGMENTS = [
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
]

PHASES = ("APPLYING", "EXACT", "SEPARATING")
OUTER_BODIES = {"Uranus", "Neptune", "Pluto"}
NODE_BODIES = {"Rahu", "Ketu"}
STRUCTURAL_ANCHOR_BODIES = {"Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu"}

DAILY_FINGERPRINT_COLUMNS = [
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

REQUIRED_ENRICHED_COLUMNS = [
    "schema_version",
    "scanner_version",
    "export_schema_version",
    "scan_start_utc",
    "scan_end_utc",
    "event_id",
    "event_time_utc",
    "event_type",
    "active_context_aspects_json",
    "active_solar_eclipse_degree_contacts_json",
    "body_a",
    "body_b",
    "ingress_body",
    "station_body",
    *FIELD_SUMMARY_COLUMNS,
]


class AllPlanetScanV2DailyFingerprintError(ValueError):
    """Raised when daily fingerprint generation cannot proceed."""


class AllPlanetScanV2DailyFingerprintValidationError(AllPlanetScanV2DailyFingerprintError):
    """Raised when a daily fingerprint sidecar fails validation."""


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=DAILY_FINGERPRINT_COLUMNS)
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


def _require_columns(fieldnames: list[str]) -> None:
    missing = [column for column in REQUIRED_ENRICHED_COLUMNS if column not in fieldnames]
    if missing:
        raise AllPlanetScanV2DailyFingerprintValidationError(f"Input enriched CSV missing required columns: {missing}")


def _require_uniform(rows: list[dict[str, str]], column: str, expected: str | None = None) -> str:
    values = {row.get(column, "") for row in rows}
    if len(values) != 1:
        raise AllPlanetScanV2DailyFingerprintValidationError(f"Input enriched CSV has mixed {column} metadata.")
    value = next(iter(values))
    if value == "":
        raise AllPlanetScanV2DailyFingerprintValidationError(f"Input enriched CSV missing {column} metadata.")
    if expected is not None and value != expected:
        raise AllPlanetScanV2DailyFingerprintValidationError(f"Input enriched CSV has stale {column}: {value}")
    return value


def validate_enriched_rows_for_daily_fingerprint(fieldnames: list[str], rows: list[dict[str, str]]) -> dict[str, str]:
    if not rows:
        raise AllPlanetScanV2DailyFingerprintValidationError("Input enriched CSV has no rows.")
    _require_columns(fieldnames)
    schema = _require_uniform(rows, "schema_version", SCHEMA_VERSION)
    scanner = _require_uniform(rows, "scanner_version", SCANNER_VERSION)
    export = _require_uniform(rows, "export_schema_version", EXPORT_SCHEMA_VERSION)
    scan_start = _require_uniform(rows, "scan_start_utc")
    scan_end = _require_uniform(rows, "scan_end_utc")
    event_ids = [row["event_id"] for row in rows]
    if len(event_ids) != len(set(event_ids)):
        raise AllPlanetScanV2DailyFingerprintValidationError("Input enriched CSV contains duplicate event_id values.")
    for row in rows:
        for column in FIELD_SUMMARY_COLUMNS:
            if row.get(column, "") == "":
                raise AllPlanetScanV2DailyFingerprintValidationError(f"Input enriched CSV missing required {column}.")
        event_date = _parse_utc(row["event_time_utc"]).date()
        if not (_parse_utc(scan_start).date() <= event_date <= _parse_utc(scan_end).date()):
            raise AllPlanetScanV2DailyFingerprintValidationError(f"Event outside scan range: {row['event_id']}")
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
        return {body for body in [row.get("body_a", ""), row.get("body_b", "")] if body in BODIES}
    if event_type == "INGRESS":
        body = row.get("ingress_body", "") or row.get("event_body", "")
        return {body} if body in BODIES else set()
    if event_type == "STATION":
        body = row.get("station_body", "") or row.get("event_body", "")
        return {body} if body in BODIES else set()
    if event_type == "ECLIPSE":
        return {"Sun", "Moon", "Rahu", "Ketu"}
    return set()


def _json_records(value: str, *, label: str) -> list[dict[str, object]]:
    try:
        records = json.loads(value)
    except json.JSONDecodeError as exc:
        raise AllPlanetScanV2DailyFingerprintValidationError(f"Invalid {label} JSON.") from exc
    if not isinstance(records, list):
        raise AllPlanetScanV2DailyFingerprintValidationError(f"{label} must be a JSON array.")
    for record in records:
        if not isinstance(record, dict):
            raise AllPlanetScanV2DailyFingerprintValidationError(f"{label} must contain JSON objects.")
    return records


def _new_daily_row(day: date, metadata: dict[str, str]) -> dict[str, str]:
    row = {column: "0" for column in DAILY_FINGERPRINT_COLUMNS}
    row.update(
        {
            "daily_fingerprint_schema": DAILY_FINGERPRINT_SCHEMA,
            "daily_fingerprint_version": DAILY_FINGERPRINT_VERSION,
            "date_utc": day.isoformat(),
            "source_schema_version": metadata["schema_version"],
            "source_scanner_version": metadata["scanner_version"],
            "source_export_schema_version": metadata["export_schema_version"],
            "scan_start_utc": metadata["scan_start_utc"],
            "scan_end_utc": metadata["scan_end_utc"],
        }
    )
    return row


def _increment(row: dict[str, str], column: str, amount: int = 1) -> None:
    row[column] = str(int(row[column]) + amount)


def _max_assign(row: dict[str, str], column: str, value: str) -> None:
    row[column] = str(max(int(row[column]), int(value)))


def _accumulate_phase_records(row: dict[str, str], records: list[dict[str, object]], *, prefix: str) -> None:
    count_column = "context_record_count" if prefix == "context" else f"{prefix}_count"
    _increment(row, count_column, len(records))
    for record in records:
        phase = record.get("phase")
        if phase not in PHASES:
            raise AllPlanetScanV2DailyFingerprintValidationError(f"Unknown {prefix} phase: {phase}")
        _increment(row, f"{prefix}_{str(phase).lower()}_count")


def build_daily_fingerprints_from_enriched_rows(
    rows: list[dict[str, str]],
    scan_start_utc: str,
    scan_end_utc: str,
) -> list[dict[str, str]]:
    if not rows:
        raise AllPlanetScanV2DailyFingerprintValidationError("Cannot build daily fingerprints from empty rows.")
    metadata = {
        "schema_version": rows[0]["schema_version"],
        "scanner_version": rows[0]["scanner_version"],
        "export_schema_version": rows[0]["export_schema_version"],
        "scan_start_utc": scan_start_utc,
        "scan_end_utc": scan_end_utc,
    }
    start_date = _parse_utc(scan_start_utc).date()
    end_date = _parse_utc(scan_end_utc).date()
    daily_by_date = {day.isoformat(): _new_daily_row(day, metadata) for day in _date_range(start_date, end_date)}
    for source in rows:
        day = _parse_utc(source["event_time_utc"]).date().isoformat()
        if day not in daily_by_date:
            raise AllPlanetScanV2DailyFingerprintValidationError(f"Event outside daily fingerprint range: {source['event_id']}")
        row = daily_by_date[day]
        event_type = source["event_type"]
        _increment(row, "event_count")
        if event_type == "ASPECT":
            _increment(row, "aspect_count")
        elif event_type == "INGRESS":
            _increment(row, "ingress_count")
        elif event_type == "STATION":
            _increment(row, "station_count")
        elif event_type == "ECLIPSE":
            _increment(row, "eclipse_count")
        else:
            raise AllPlanetScanV2DailyFingerprintValidationError(f"Unknown event_type: {event_type}")

        context = _json_records(source["active_context_aspects_json"], label="active_context_aspects_json")
        solar_contacts = _json_records(source["active_solar_eclipse_degree_contacts_json"], label="active_solar_eclipse_degree_contacts_json")
        _accumulate_phase_records(row, context, prefix="context")
        _accumulate_phase_records(row, solar_contacts, prefix="solar_contact")

        bodies = extract_top_level_bodies(source)
        if bodies & OUTER_BODIES:
            _increment(row, "outer_event_count")
        if bodies & NODE_BODIES or event_type == "ECLIPSE":
            _increment(row, "node_event_count")
        if "Mars" in bodies:
            _increment(row, "mars_event_count")
        if "Mercury" in bodies:
            _increment(row, "mercury_event_count")
        if "Venus" in bodies:
            _increment(row, "venus_event_count")
        if event_type in {"STATION", "ECLIPSE"} or bodies & STRUCTURAL_ANCHOR_BODIES:
            _increment(row, "structural_anchor_event_count")

        _max_assign(row, "max_rashi_non_lunar_force_count", source["rashi_max_non_lunar_force_count"])
        _max_assign(row, "max_nakshatra_non_lunar_force_count", source["nakshatra_max_non_lunar_force_count"])
        _max_assign(row, "max_pada_non_lunar_force_count", source["pada_max_non_lunar_force_count"])
        _max_assign(row, "max_within_1deg_pair_count", source["within_1_degree_pair_count"])
    return [daily_by_date[day.isoformat()] for day in _date_range(start_date, end_date)]


def validate_daily_fingerprint_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2DailyFingerprintValidationError("Daily fingerprint CSV has no rows.")
    offenders = [
        column
        for column in DAILY_FINGERPRINT_COLUMNS
        for fragment in FORBIDDEN_DAILY_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2DailyFingerprintValidationError(f"Daily fingerprint contains forbidden columns: {offenders}")
    expected_dates = _date_range(_parse_utc(rows[0]["scan_start_utc"]).date(), _parse_utc(rows[0]["scan_end_utc"]).date())
    if [row["date_utc"] for row in rows] != [day.isoformat() for day in expected_dates]:
        raise AllPlanetScanV2DailyFingerprintValidationError("Daily fingerprint date range is incomplete or unordered.")
    for row in rows:
        if row["daily_fingerprint_schema"] != DAILY_FINGERPRINT_SCHEMA:
            raise AllPlanetScanV2DailyFingerprintValidationError("Stale daily fingerprint schema.")
        if row["daily_fingerprint_version"] != DAILY_FINGERPRINT_VERSION:
            raise AllPlanetScanV2DailyFingerprintValidationError("Stale daily fingerprint version.")
        for column in DAILY_FINGERPRINT_COLUMNS:
            if column.endswith("_count") and int(row[column]) < 0:
                raise AllPlanetScanV2DailyFingerprintValidationError(f"Negative count in {column}.")
        if int(row["context_record_count"]) != (
            int(row["context_applying_count"]) + int(row["context_exact_count"]) + int(row["context_separating_count"])
        ):
            raise AllPlanetScanV2DailyFingerprintValidationError("Context phase counts do not sum to context_record_count.")
        if int(row["solar_contact_count"]) != (
            int(row["solar_contact_applying_count"])
            + int(row["solar_contact_exact_count"])
            + int(row["solar_contact_separating_count"])
        ):
            raise AllPlanetScanV2DailyFingerprintValidationError("Solar contact phase counts do not sum to solar_contact_count.")


def build_daily_fingerprint_export(enriched_csv_path: Path | str, output_path: Path | str) -> dict[str, object]:
    enriched_path = Path(enriched_csv_path)
    output = Path(output_path)
    fieldnames, rows = _csv_rows(enriched_path)
    metadata = validate_enriched_rows_for_daily_fingerprint(fieldnames, rows)
    daily_rows = build_daily_fingerprints_from_enriched_rows(rows, metadata["scan_start_utc"], metadata["scan_end_utc"])
    validate_daily_fingerprint_rows(daily_rows)
    physical_sha = _write_rows(output, daily_rows)
    validate_daily_fingerprint_export(enriched_path, output)
    return {
        "daily_fingerprint_csv_path": output,
        "daily_fingerprint_csv_sha256": physical_sha,
        "daily_fingerprint_row_count": len(daily_rows),
        "daily_fingerprint_semantic_sha256": canonical_daily_fingerprint_hash(output),
    }


def validate_daily_fingerprint_export(enriched_csv_path: Path | str, daily_csv_path: Path | str) -> dict[str, object]:
    enriched_fieldnames, enriched_rows = _csv_rows(Path(enriched_csv_path))
    metadata = validate_enriched_rows_for_daily_fingerprint(enriched_fieldnames, enriched_rows)
    daily_fieldnames, daily_rows = _csv_rows(Path(daily_csv_path))
    if daily_fieldnames != DAILY_FINGERPRINT_COLUMNS:
        raise AllPlanetScanV2DailyFingerprintValidationError("Daily fingerprint columns are not in the expected order.")
    expected_rows = build_daily_fingerprints_from_enriched_rows(enriched_rows, metadata["scan_start_utc"], metadata["scan_end_utc"])
    validate_daily_fingerprint_rows(daily_rows)
    if daily_rows != expected_rows:
        raise AllPlanetScanV2DailyFingerprintValidationError("Daily fingerprint content does not match enriched input.")
    return {
        "daily_fingerprint_row_count": len(daily_rows),
        "daily_fingerprint_csv_sha256": sha256(Path(daily_csv_path).read_bytes()).hexdigest(),
        "daily_fingerprint_semantic_sha256": canonical_daily_fingerprint_hash(daily_csv_path),
    }


def canonical_daily_fingerprint_hash(daily_csv_path: Path | str) -> str:
    path = Path(daily_csv_path)
    fieldnames, rows = _csv_rows(path)
    payload = {
        "fieldnames": fieldnames,
        "rows": rows,
    }
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

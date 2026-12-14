from __future__ import annotations

import csv
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from zoneinfo import ZoneInfo


NATAL_CHART_REGISTRY_SCHEMA = "APS_NATAL_CHART_REGISTRY_V0_1"
NATAL_CHART_REGISTRY_VERSION = "0.1.0"

NATAL_CHART_REGISTRY_COLUMNS = [
    "natal_chart_registry_schema",
    "natal_chart_registry_version",
    "chart_id",
    "entity_symbol",
    "entity_name",
    "chart_type",
    "instrument_role",
    "source_event_type",
    "event_date",
    "event_time_local",
    "timezone",
    "event_datetime_utc",
    "location_label",
    "latitude",
    "longitude",
    "time_basis",
    "time_confidence",
    "candidate_priority",
    "primary_working_candidate",
    "zodiac_frame",
    "ayanamsha_name",
    "node_type",
    "receiver_points_enabled_json",
    "prohibited_methods_json",
    "status",
    "source_name",
    "source_note",
    "validation_note",
]

FORBIDDEN_NATAL_REGISTRY_COLUMN_FRAGMENTS = [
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

NATAL_CALCULATION_COLUMN_FRAGMENTS = [
    "natal_longitude",
    "natal_rashi",
    "natal_nakshatra",
    "receiver_orb",
    "transit_body",
    "aspect",
    "orb",
]

ALLOWED_CHART_TYPES = {"INDEX", "ETF"}
ALLOWED_INSTRUMENT_ROLES = {"SECTOR_RECEIVER", "ETF_RECEIVER"}
ALLOWED_SOURCE_EVENT_TYPES = {"INDEX_START_DATE", "FUND_INCEPTION_DATE"}
ALLOWED_TIME_BASIS = {"MARKET_OPEN_ASSUMPTION", "MIDDAY_CANDIDATE", "MARKET_CLOSE_CANDIDATE"}
ALLOWED_TIME_CONFIDENCE = {"DATE_CONFIRMED_TIME_ASSUMED", "DATE_CONFIRMED_TIME_CANDIDATE"}
ALLOWED_STATUS = {"ACTIVE_CANDIDATE", "PRIMARY_WORKING_CANDIDATE", "ALTERNATE_CANDIDATE"}


class AllPlanetScanV2NatalChartRegistryError(ValueError):
    """Raised when natal chart registry generation cannot proceed."""


class AllPlanetScanV2NatalChartRegistryValidationError(AllPlanetScanV2NatalChartRegistryError):
    """Raised when a natal chart registry sidecar fails validation."""


def _compact_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _receiver_points_enabled_json() -> str:
    return _compact_json(
        {
            "date_stable_planets": {
                "enabled": True,
                "points": ["Sun", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu"],
                "status": "ENABLED",
            },
            "moon": {
                "enabled": True,
                "points": ["Moon"],
                "status": "CANDIDATE_ONLY",
            },
            "angles": {
                "enabled": True,
                "points": ["ASC", "MC"],
                "status": "CANDIDATE_ONLY",
            },
            "houses": {
                "enabled": False,
                "points": [],
                "status": "PROHIBITED",
            },
        }
    )


def _prohibited_methods_json() -> str:
    return _compact_json(
        {
            "prohibited_until_verified_time": [
                "houses",
                "house_lordship",
                "dashas",
                "full_shadbala",
                "vargas",
                "yogakaraka_status",
                "ascendant_based_yogas",
            ],
            "market_output_prohibited": [
                "forecast",
                "bullish_bearish",
                "buy_sell",
                "price_target",
                "return_prediction",
            ],
        }
    )


def _utc_datetime_string(event_date: str, event_time_local: str, timezone_name: str) -> str:
    local = datetime.fromisoformat(f"{event_date}T{event_time_local}").replace(tzinfo=ZoneInfo(timezone_name))
    return local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _base_record(
    *,
    chart_id: str,
    entity_symbol: str,
    entity_name: str,
    chart_type: str,
    instrument_role: str,
    source_event_type: str,
    event_date: str,
    event_time_local: str,
    timezone_name: str,
    location_label: str,
    latitude: str,
    longitude: str,
    time_basis: str,
    time_confidence: str,
    candidate_priority: str,
    primary_working_candidate: str,
    status: str,
    source_name: str,
    source_note: str,
    validation_note: str,
) -> dict[str, str]:
    return {
        "natal_chart_registry_schema": NATAL_CHART_REGISTRY_SCHEMA,
        "natal_chart_registry_version": NATAL_CHART_REGISTRY_VERSION,
        "chart_id": chart_id,
        "entity_symbol": entity_symbol,
        "entity_name": entity_name,
        "chart_type": chart_type,
        "instrument_role": instrument_role,
        "source_event_type": source_event_type,
        "event_date": event_date,
        "event_time_local": event_time_local,
        "timezone": timezone_name,
        "event_datetime_utc": _utc_datetime_string(event_date, event_time_local, timezone_name),
        "location_label": location_label,
        "latitude": latitude,
        "longitude": longitude,
        "time_basis": time_basis,
        "time_confidence": time_confidence,
        "candidate_priority": candidate_priority,
        "primary_working_candidate": primary_working_candidate,
        "zodiac_frame": "SIDEREAL_LAHIRI",
        "ayanamsha_name": "LAHIRI",
        "node_type": "True Node",
        "receiver_points_enabled_json": _receiver_points_enabled_json(),
        "prohibited_methods_json": _prohibited_methods_json(),
        "status": status,
        "source_name": source_name,
        "source_note": source_note,
        "validation_note": validation_note,
    }


def build_natal_chart_registry() -> list[dict[str, str]]:
    rows = [
        _base_record(
            chart_id="SOX_INDEX_1993_12_01_09_30_ET",
            entity_symbol="SOX",
            entity_name="PHLX Semiconductor Index",
            chart_type="INDEX",
            instrument_role="SECTOR_RECEIVER",
            source_event_type="INDEX_START_DATE",
            event_date="1993-12-01",
            event_time_local="09:30:00",
            timezone_name="America/New_York",
            location_label="Philadelphia, PA, United States",
            latitude="39.9526",
            longitude="-75.1652",
            time_basis="MARKET_OPEN_ASSUMPTION",
            time_confidence="DATE_CONFIRMED_TIME_ASSUMED",
            candidate_priority="1",
            primary_working_candidate="TRUE",
            status="PRIMARY_WORKING_CANDIDATE",
            source_name="Nasdaq / PHLX Semiconductor Index start-date reference",
            source_note="SOX start date is treated as confirmed; exact first calculation time is not independently verified, so 09:30 ET is a market-open working assumption.",
            validation_note="Use slow/date-stable natal receivers freely; use Moon, ASC and MC as candidate-only until independently validated.",
        ),
        _base_record(
            chart_id="SOXX_ETF_2001_07_10_09_30_ET",
            entity_symbol="SOXX",
            entity_name="iShares Semiconductor ETF",
            chart_type="ETF",
            instrument_role="ETF_RECEIVER",
            source_event_type="FUND_INCEPTION_DATE",
            event_date="2001-07-10",
            event_time_local="09:30:00",
            timezone_name="America/New_York",
            location_label="New York, NY, United States",
            latitude="40.7128",
            longitude="-74.0060",
            time_basis="MARKET_OPEN_ASSUMPTION",
            time_confidence="DATE_CONFIRMED_TIME_CANDIDATE",
            candidate_priority="2",
            primary_working_candidate="FALSE",
            status="ALTERNATE_CANDIDATE",
            source_name="iShares SOXX fund inception date",
            source_note="SOXX fund inception date is treated as confirmed; 09:30 ET is tested as first-trade / market-open candidate.",
            validation_note="Candidate chart; use time-sensitive points only in candidate-testing mode.",
        ),
        _base_record(
            chart_id="SOXX_ETF_2001_07_10_12_00_ET",
            entity_symbol="SOXX",
            entity_name="iShares Semiconductor ETF",
            chart_type="ETF",
            instrument_role="ETF_RECEIVER",
            source_event_type="FUND_INCEPTION_DATE",
            event_date="2001-07-10",
            event_time_local="12:00:00",
            timezone_name="America/New_York",
            location_label="New York, NY, United States",
            latitude="40.7128",
            longitude="-74.0060",
            time_basis="MIDDAY_CANDIDATE",
            time_confidence="DATE_CONFIRMED_TIME_CANDIDATE",
            candidate_priority="1",
            primary_working_candidate="TRUE",
            status="PRIMARY_WORKING_CANDIDATE",
            source_name="iShares SOXX fund inception date",
            source_note="SOXX fund inception date is treated as confirmed; 12:00 ET is the current primary working candidate from internal rectification tests across July 2026, Liberation 2025 and COVID 2020.",
            validation_note="Candidate chart, not permanently locked; time-sensitive ASC/MC/Moon fields remain candidate-only until broader out-of-sample validation.",
        ),
        _base_record(
            chart_id="SOXX_ETF_2001_07_10_16_00_ET",
            entity_symbol="SOXX",
            entity_name="iShares Semiconductor ETF",
            chart_type="ETF",
            instrument_role="ETF_RECEIVER",
            source_event_type="FUND_INCEPTION_DATE",
            event_date="2001-07-10",
            event_time_local="16:00:00",
            timezone_name="America/New_York",
            location_label="New York, NY, United States",
            latitude="40.7128",
            longitude="-74.0060",
            time_basis="MARKET_CLOSE_CANDIDATE",
            time_confidence="DATE_CONFIRMED_TIME_CANDIDATE",
            candidate_priority="3",
            primary_working_candidate="FALSE",
            status="ALTERNATE_CANDIDATE",
            source_name="iShares SOXX fund inception date",
            source_note="SOXX fund inception date is treated as confirmed; 16:00 ET is tested as close/NAV valuation candidate.",
            validation_note="Candidate chart; time-sensitive fields remain candidate-only.",
        ),
    ]
    rows.sort(key=lambda row: (row["entity_symbol"], int(row["candidate_priority"]), row["chart_id"]))
    output = [{column: row.get(column, "") for column in NATAL_CHART_REGISTRY_COLUMNS} for row in rows]
    validate_natal_chart_registry_rows(output)
    return output


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=NATAL_CHART_REGISTRY_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def validate_natal_chart_registry_rows(rows: list[dict[str, str]]) -> None:
    if len(rows) != 4:
        raise AllPlanetScanV2NatalChartRegistryValidationError("Natal chart registry must contain exactly four rows.")
    offenders = [
        column
        for column in NATAL_CHART_REGISTRY_COLUMNS
        for fragment in FORBIDDEN_NATAL_REGISTRY_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower() and column != "time_confidence"
    ]
    if offenders:
        raise AllPlanetScanV2NatalChartRegistryValidationError(f"Natal chart registry contains forbidden columns: {offenders}")
    natal_calc_offenders = [
        column
        for column in NATAL_CHART_REGISTRY_COLUMNS
        for fragment in NATAL_CALCULATION_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if natal_calc_offenders:
        raise AllPlanetScanV2NatalChartRegistryValidationError(f"Natal chart registry contains receiver-hit columns: {natal_calc_offenders}")

    chart_ids = [row.get("chart_id", "") for row in rows]
    if len(chart_ids) != len(set(chart_ids)):
        raise AllPlanetScanV2NatalChartRegistryValidationError("Duplicate natal chart_id values.")
    if chart_ids != [row["chart_id"] for row in sorted(rows, key=lambda row: (row["entity_symbol"], int(row["candidate_priority"]), row["chart_id"]))]:
        raise AllPlanetScanV2NatalChartRegistryValidationError("Natal chart registry rows are not deterministically sorted.")

    primary_by_symbol: dict[str, int] = {}
    for row in rows:
        if list(row) != NATAL_CHART_REGISTRY_COLUMNS:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Natal chart registry columns are not in the expected order.")
        if row["natal_chart_registry_schema"] != NATAL_CHART_REGISTRY_SCHEMA:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Stale natal chart registry schema.")
        if row["natal_chart_registry_version"] != NATAL_CHART_REGISTRY_VERSION:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Stale natal chart registry version.")
        if row["chart_type"] not in ALLOWED_CHART_TYPES:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid chart_type.")
        if row["instrument_role"] not in ALLOWED_INSTRUMENT_ROLES:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid instrument_role.")
        if row["source_event_type"] not in ALLOWED_SOURCE_EVENT_TYPES:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid source_event_type.")
        if row["time_basis"] not in ALLOWED_TIME_BASIS:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid time_basis.")
        if row["time_confidence"] not in ALLOWED_TIME_CONFIDENCE:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid time_confidence.")
        if row["status"] not in ALLOWED_STATUS:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid status.")
        if row["primary_working_candidate"] not in {"TRUE", "FALSE"}:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid primary_working_candidate.")
        if row["zodiac_frame"] != "SIDEREAL_LAHIRI" or row["ayanamsha_name"] != "LAHIRI" or row["node_type"] != "True Node":
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid natal chart ephemeris frame metadata.")
        if row["event_datetime_utc"] != _utc_datetime_string(row["event_date"], row["event_time_local"], row["timezone"]):
            raise AllPlanetScanV2NatalChartRegistryValidationError("Natal chart UTC datetime mismatch.")
        float(row["latitude"])
        float(row["longitude"])
        int(row["candidate_priority"])
        if not row["source_name"] or not row["source_note"] or not row["validation_note"]:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Natal chart source metadata is incomplete.")

        receiver_payload = json.loads(row["receiver_points_enabled_json"])
        if row["receiver_points_enabled_json"] != _compact_json(receiver_payload):
            raise AllPlanetScanV2NatalChartRegistryValidationError("receiver_points_enabled_json is not deterministic.")
        if set(receiver_payload) != {"angles", "date_stable_planets", "houses", "moon"}:
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid receiver points JSON keys.")
        if receiver_payload["date_stable_planets"]["status"] != "ENABLED" or receiver_payload["moon"]["status"] != "CANDIDATE_ONLY":
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid receiver points statuses.")
        if receiver_payload["angles"]["status"] != "CANDIDATE_ONLY" or receiver_payload["houses"]["status"] != "PROHIBITED":
            raise AllPlanetScanV2NatalChartRegistryValidationError("Invalid angle or house receiver status.")

        prohibited_payload = json.loads(row["prohibited_methods_json"])
        if row["prohibited_methods_json"] != _compact_json(prohibited_payload):
            raise AllPlanetScanV2NatalChartRegistryValidationError("prohibited_methods_json is not deterministic.")
        for required in ["houses", "house_lordship", "dashas", "full_shadbala", "vargas", "yogakaraka_status", "ascendant_based_yogas"]:
            if required not in prohibited_payload.get("prohibited_until_verified_time", []):
                raise AllPlanetScanV2NatalChartRegistryValidationError(f"Missing prohibited method: {required}")
        for required in ["forecast", "bullish_bearish", "buy_sell", "price_target", "return_prediction"]:
            if required not in prohibited_payload.get("market_output_prohibited", []):
                raise AllPlanetScanV2NatalChartRegistryValidationError(f"Missing prohibited market output: {required}")

        if row["primary_working_candidate"] == "TRUE":
            primary_by_symbol[row["entity_symbol"]] = primary_by_symbol.get(row["entity_symbol"], 0) + 1

    if primary_by_symbol != {"SOX": 1, "SOXX": 1}:
        raise AllPlanetScanV2NatalChartRegistryValidationError("Expected exactly one primary working candidate per entity symbol.")


def build_natal_chart_registry_export(output_path: Path | str) -> dict[str, object]:
    output = Path(output_path)
    rows = build_natal_chart_registry()
    physical_sha = _write_rows(output, rows)
    validate_natal_chart_registry_export(output)
    return {
        "natal_chart_registry_csv_path": output,
        "natal_chart_registry_csv_sha256": physical_sha,
        "natal_chart_registry_row_count": len(rows),
        "natal_chart_registry_semantic_sha256": canonical_natal_chart_registry_hash(output),
    }


def validate_natal_chart_registry_export(path: Path | str) -> dict[str, object]:
    registry_path = Path(path)
    fields, rows = _csv_rows(registry_path)
    if fields != NATAL_CHART_REGISTRY_COLUMNS:
        raise AllPlanetScanV2NatalChartRegistryValidationError("Natal chart registry columns are not in the expected order.")
    validate_natal_chart_registry_rows(rows)
    if rows != build_natal_chart_registry():
        raise AllPlanetScanV2NatalChartRegistryValidationError("Natal chart registry content does not match the locked registry.")
    return {
        "natal_chart_registry_row_count": len(rows),
        "natal_chart_registry_csv_sha256": sha256(registry_path.read_bytes()).hexdigest(),
        "natal_chart_registry_semantic_sha256": canonical_natal_chart_registry_hash(registry_path),
    }


def canonical_natal_chart_registry_hash(path: Path | str) -> str:
    fieldnames, rows = _csv_rows(Path(path))
    payload = {"fieldnames": fieldnames, "rows": rows}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

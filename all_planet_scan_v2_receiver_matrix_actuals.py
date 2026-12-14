from __future__ import annotations

import csv
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import warnings

from all_planet_scan_v2_market_actuals import (
    MARKET_ACTUALS_SCHEMA,
    MARKET_ACTUALS_VERSION,
)
from all_planet_scan_v2_daily_receiver_hits import CHART_ID_ORDER
from all_planet_scan_v2_daily_receiver_matrix import (
    DAILY_RECEIVER_MATRIX_SCHEMA,
    DAILY_RECEIVER_MATRIX_VERSION,
)


RECEIVER_MATRIX_ACTUALS_SCHEMA = "APS_RECEIVER_MATRIX_ACTUALS_AUDIT_V0_1"
RECEIVER_MATRIX_ACTUALS_VERSION = "0.1.0"

AUDIT_REVIEW_MOVE_THRESHOLD_PCT = 15.0
AUDIT_HARD_MOVE_THRESHOLD_PCT = 25.0

FORBIDDEN_RECEIVER_MATRIX_ACTUALS_COLUMN_FRAGMENTS = [
    "forecast",
    "prediction",
    "predicted",
    "bullish",
    "bearish",
    "direction",
    "buy",
    "sell",
    "score",
    "pressure",
    "confidence",
    "probability",
    "prob",
]

RECEIVER_MATRIX_ACTUALS_MATRIX_COPY_FIELDS = [
    "receiver_matrix_class",
    "matrix_evidence_class",
    "sequence_stage",
    "primary_anchor_type",
    "primary_sequence_id",
    "active_sequence_present",
    "carry_forward_active",
    "days_since_sequence_start",
    "days_since_last_activation",
    "outer_triangle_tightness_band",
    "rare_slow_container_present",
    "fresh_mars_ignition_present",
    "mars_shock_separating",
    "moon_trigger_present",
    "receiver_active",
    "receiver_hit_count",
    "angle_hit_count",
    "value_hit_count",
    "expansion_hit_count",
    "restriction_hit_count",
    "discontinuity_hit_count",
    "clarity_hit_count",
    "node_hit_count",
    "top_receiver_transit_body",
    "top_receiver_point",
    "top_receiver_aspect",
    "top_receiver_orb",
    "top_receiver_category",
]

RECEIVER_MATRIX_ACTUALS_MARKET_COPY_FIELDS = [
    "symbol",
    "is_trading_day",
    "actuals_available",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vendor_change_pct",
    "computed_close_to_close_return_pct",
    "gap_pct",
    "intraday_range_pct",
    "next_1d_return_pct",
    "next_2d_return_pct",
    "next_5d_return_pct",
    "max_upside_next_5d_pct",
    "max_drawdown_next_5d_pct",
    "realized_volatility_next_5d_pct",
    "data_quality_flags_json",
]

RECEIVER_MATRIX_ACTUALS_COLUMNS = [
    "receiver_matrix_actuals_schema",
    "receiver_matrix_actuals_version",
    "date_utc",
    "chart_id",
    "entity_name",
    "chart_type",
    "candidate_time_label",
    "candidate_priority",
    "primary_working_candidate",
    "chart_time_quality",
    *RECEIVER_MATRIX_ACTUALS_MATRIX_COPY_FIELDS,
    *RECEIVER_MATRIX_ACTUALS_MARKET_COPY_FIELDS,
    "matrix_actuals_summary_json",
]


class AllPlanetScanV2ReceiverMatrixActualsError(ValueError):
    """Raised when receiver-matrix actuals audit generation cannot proceed."""


class AllPlanetScanV2ReceiverMatrixActualsValidationError(AllPlanetScanV2ReceiverMatrixActualsError):
    """Raised when a receiver-matrix actuals sidecar fails validation."""


def _compact_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=RECEIVER_MATRIX_ACTUALS_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _number_or_blank(value: str) -> float | str:
    return "" if value == "" else float(value)


def _audit_pct(row: dict[str, str], column: str) -> float | None:
    value = row.get(column, "")
    return None if value == "" else float(value)


def _require_columns(source_name: str, rows: list[dict[str, str]], columns: list[str]) -> None:
    if not rows:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError(f"{source_name} sidecar has no rows.")
    missing = [column for column in columns if column not in rows[0]]
    if missing:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError(f"{source_name} sidecar missing required columns: {missing}")


def _receiver_key_maps(rows: list[dict[str, str]]) -> tuple[list[str], list[str], dict[tuple[str, str], dict[str, str]]]:
    dates = sorted({row.get("date_utc", "") for row in rows})
    if "" in dates:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("receiver matrix sidecar has missing date_utc values.")
    chart_ids = sorted({row.get("chart_id", "") for row in rows}, key=lambda chart: CHART_ID_ORDER.index(chart) if chart in CHART_ID_ORDER else len(CHART_ID_ORDER))
    if "" in chart_ids:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("receiver matrix sidecar has missing chart_id values.")
    by_key: dict[tuple[str, str], dict[str, str]] = {}
    for row in rows:
        key = (row["date_utc"], row["chart_id"])
        if key in by_key:
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError(f"receiver matrix sidecar has duplicate date/chart key: {key}")
        by_key[key] = row
    for day in dates:
        present = {row["chart_id"] for row in rows if row["date_utc"] == day}
        missing = [chart for chart in chart_ids if chart not in present]
        extra = sorted(present - set(chart_ids))
        if missing or extra:
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError(
                f"receiver matrix date {day} has chart_id mismatch; missing {missing}, extra {extra}"
            )
    return dates, chart_ids, by_key


def _market_date_map(rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    dates = [row.get("date_utc", "") for row in rows]
    if "" in dates:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("market actuals sidecar has missing date_utc values.")
    if dates != sorted(dates):
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("market actuals sidecar rows are not sorted.")
    if len(dates) != len(set(dates)):
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("market actuals sidecar has duplicate date rows.")
    return {row["date_utc"]: row for row in rows}


def _summary_json(row: dict[str, str]) -> str:
    return _compact_json(
        {
            "actuals": {
                "symbol": row["symbol"],
                "is_trading_day": _truth(row["is_trading_day"]),
                "actuals_available": _truth(row["actuals_available"]),
                "computed_close_to_close_return_pct": _number_or_blank(row["computed_close_to_close_return_pct"]),
                "gap_pct": _number_or_blank(row["gap_pct"]),
                "intraday_range_pct": _number_or_blank(row["intraday_range_pct"]),
                "next_1d_return_pct": _number_or_blank(row["next_1d_return_pct"]),
                "next_2d_return_pct": _number_or_blank(row["next_2d_return_pct"]),
                "next_5d_return_pct": _number_or_blank(row["next_5d_return_pct"]),
                "max_upside_next_5d_pct": _number_or_blank(row["max_upside_next_5d_pct"]),
                "max_drawdown_next_5d_pct": _number_or_blank(row["max_drawdown_next_5d_pct"]),
                "data_quality_flags": json.loads(row["data_quality_flags_json"]),
            },
            "matrix": {
                "receiver_matrix_class": row["receiver_matrix_class"],
                "matrix_evidence_class": row["matrix_evidence_class"],
                "sequence_stage": row["sequence_stage"],
                "primary_anchor_type": row["primary_anchor_type"],
                "rare_slow_container_present": _truth(row["rare_slow_container_present"]),
                "fresh_mars_ignition_present": _truth(row["fresh_mars_ignition_present"]),
                "mars_shock_separating": _truth(row["mars_shock_separating"]),
                "receiver_active": _truth(row["receiver_active"]),
                "top_receiver_category": row["top_receiver_category"],
            },
        }
    )


def build_receiver_matrix_actuals_audit(
    receiver_matrix_rows: list[dict[str, str]],
    market_actuals_rows: list[dict[str, str]],
) -> list[dict[str, str]]:
    _require_columns(
        "receiver matrix",
        receiver_matrix_rows,
        [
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
            *RECEIVER_MATRIX_ACTUALS_MATRIX_COPY_FIELDS,
        ],
    )
    _require_columns(
        "market actuals",
        market_actuals_rows,
        [
            "market_actuals_schema",
            "market_actuals_version",
            "date_utc",
            *RECEIVER_MATRIX_ACTUALS_MARKET_COPY_FIELDS,
        ],
    )
    market_by_date = _market_date_map(market_actuals_rows)
    receiver_dates, chart_ids, receiver_by_key = _receiver_key_maps(receiver_matrix_rows)
    market_dates = set(market_by_date)
    receiver_date_set = set(receiver_dates)
    if receiver_date_set != market_dates:
        missing = sorted(receiver_date_set - market_dates)
        extra = sorted(market_dates - receiver_date_set)
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError(f"market actuals date mismatch; missing {missing}, extra {extra}")

    output: list[dict[str, str]] = []
    for day in receiver_dates:
        market = market_by_date[day]
        if market["market_actuals_schema"] != MARKET_ACTUALS_SCHEMA or market["market_actuals_version"] != MARKET_ACTUALS_VERSION:
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Stale market actuals source metadata.")
        for chart_id in chart_ids:
            receiver = receiver_by_key[(day, chart_id)]
            if receiver["receiver_matrix_schema"] != DAILY_RECEIVER_MATRIX_SCHEMA or receiver["receiver_matrix_version"] != DAILY_RECEIVER_MATRIX_VERSION:
                raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Stale receiver matrix source metadata.")
            row: dict[str, str] = {
                "receiver_matrix_actuals_schema": RECEIVER_MATRIX_ACTUALS_SCHEMA,
                "receiver_matrix_actuals_version": RECEIVER_MATRIX_ACTUALS_VERSION,
                "date_utc": day,
                "chart_id": chart_id,
                "entity_name": receiver["entity_name"],
                "chart_type": receiver["chart_type"],
                "candidate_time_label": receiver["candidate_time_label"],
                "candidate_priority": receiver["candidate_priority"],
                "primary_working_candidate": receiver["primary_working_candidate"],
                "chart_time_quality": receiver["chart_time_quality"],
            }
            for field in RECEIVER_MATRIX_ACTUALS_MATRIX_COPY_FIELDS:
                row[field] = receiver[field]
            for field in RECEIVER_MATRIX_ACTUALS_MARKET_COPY_FIELDS:
                row[field] = market[field]
            row["matrix_actuals_summary_json"] = _summary_json(row)
            output.append({column: row.get(column, "") for column in RECEIVER_MATRIX_ACTUALS_COLUMNS})
    validate_receiver_matrix_actuals_rows(output)
    return output


def validate_receiver_matrix_actuals_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Receiver matrix actuals rows cannot be empty.")
    offenders = [
        column
        for column in RECEIVER_MATRIX_ACTUALS_COLUMNS
        for fragment in FORBIDDEN_RECEIVER_MATRIX_ACTUALS_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError(f"Receiver matrix actuals sidecar contains forbidden columns: {offenders}")
    sox_columns = [column for column in RECEIVER_MATRIX_ACTUALS_COLUMNS if "SOX" in column.upper()]
    if sox_columns:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError(f"Receiver matrix actuals sidecar contains SOX/SOXX-specific columns: {sox_columns}")
    keys = [(row["date_utc"], row["chart_id"]) for row in rows]
    if len(keys) != len(set(keys)):
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Duplicate receiver matrix actuals date/chart keys.")
    sorted_rows = sorted(
        rows,
        key=lambda row: (
            row["date_utc"],
            CHART_ID_ORDER.index(row["chart_id"]) if row["chart_id"] in CHART_ID_ORDER else len(CHART_ID_ORDER),
        ),
    )
    if rows != sorted_rows:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Receiver matrix actuals rows are not deterministically sorted.")
    last_date_by_chart: dict[str, date] = {}
    review_rows: set[tuple[str, str, str]] = set()
    for row in rows:
        if list(row) != RECEIVER_MATRIX_ACTUALS_COLUMNS:
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Receiver matrix actuals columns are not in the expected order.")
        if row["receiver_matrix_actuals_schema"] != RECEIVER_MATRIX_ACTUALS_SCHEMA:
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Stale receiver matrix actuals schema.")
        if row["receiver_matrix_actuals_version"] != RECEIVER_MATRIX_ACTUALS_VERSION:
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Stale receiver matrix actuals version.")
        day = date.fromisoformat(row["date_utc"])
        chart_id = row["chart_id"]
        if chart_id in last_date_by_chart and day <= last_date_by_chart[chart_id]:
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError(
                f"Receiver matrix actuals dates are not strictly increasing for chart_id {chart_id}."
            )
        last_date_by_chart[chart_id] = day
        if _truth(row["is_trading_day"]) and day.weekday() >= 5:
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError(
                f"Receiver matrix actuals marks weekend date {row['date_utc']} as a trading day."
            )
        for column in ["computed_close_to_close_return_pct", "gap_pct"]:
            value = _audit_pct(row, column)
            if value is None:
                continue
            if abs(value) > AUDIT_HARD_MOVE_THRESHOLD_PCT:
                raise AllPlanetScanV2ReceiverMatrixActualsValidationError(
                    f"Receiver matrix actuals {row['date_utc']} {column}={value} exceeds hard audit threshold "
                    f"{AUDIT_HARD_MOVE_THRESHOLD_PCT}%."
                )
            if abs(value) > AUDIT_REVIEW_MOVE_THRESHOLD_PCT:
                review_rows.add((row["date_utc"], column, f"{value:.6g}"))
        json.loads(row["data_quality_flags_json"])
        payload = json.loads(row["matrix_actuals_summary_json"])
        if row["matrix_actuals_summary_json"] != _compact_json(payload):
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError("matrix_actuals_summary_json is not deterministic.")
        if payload != json.loads(_summary_json(row)):
            raise AllPlanetScanV2ReceiverMatrixActualsValidationError("matrix_actuals_summary_json does not match scalar fields.")
    if review_rows:
        details = ", ".join(f"{day} {column}={value}%" for day, column, value in sorted(review_rows)[:20])
        suffix = "" if len(review_rows) <= 20 else f", ... +{len(review_rows) - 20} more"
        warnings.warn(
            f"Receiver matrix actuals has large observed move rows over {AUDIT_REVIEW_MOVE_THRESHOLD_PCT}% for review: {details}{suffix}",
            RuntimeWarning,
            stacklevel=2,
        )


def build_receiver_matrix_actuals_export(
    receiver_matrix_csv_path: Path | str,
    market_actuals_csv_path: Path | str,
    output_path: Path | str,
) -> dict[str, object]:
    _, receiver_rows = _csv_rows(Path(receiver_matrix_csv_path))
    _, market_rows = _csv_rows(Path(market_actuals_csv_path))
    joined_rows = build_receiver_matrix_actuals_audit(receiver_rows, market_rows)
    output = Path(output_path)
    physical_sha = _write_rows(output, joined_rows)
    validate_receiver_matrix_actuals_export(receiver_matrix_csv_path, market_actuals_csv_path, output)
    return {
        "receiver_matrix_actuals_csv_path": output,
        "receiver_matrix_actuals_csv_sha256": physical_sha,
        "receiver_matrix_actuals_row_count": len(joined_rows),
        "receiver_matrix_actuals_semantic_sha256": canonical_receiver_matrix_actuals_hash(output),
    }


def validate_receiver_matrix_actuals_export(
    receiver_matrix_csv_path: Path | str,
    market_actuals_csv_path: Path | str,
    receiver_matrix_actuals_csv_path: Path | str,
) -> dict[str, object]:
    _, receiver_rows = _csv_rows(Path(receiver_matrix_csv_path))
    _, market_rows = _csv_rows(Path(market_actuals_csv_path))
    fields, joined_rows = _csv_rows(Path(receiver_matrix_actuals_csv_path))
    if fields != RECEIVER_MATRIX_ACTUALS_COLUMNS:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Receiver matrix actuals columns are not in the expected order.")
    expected_rows = build_receiver_matrix_actuals_audit(receiver_rows, market_rows)
    validate_receiver_matrix_actuals_rows(joined_rows)
    if joined_rows != expected_rows:
        raise AllPlanetScanV2ReceiverMatrixActualsValidationError("Receiver matrix actuals content does not match rebuilt audit join.")
    return {
        "receiver_matrix_actuals_row_count": len(joined_rows),
        "receiver_matrix_actuals_csv_sha256": sha256(Path(receiver_matrix_actuals_csv_path).read_bytes()).hexdigest(),
        "receiver_matrix_actuals_semantic_sha256": canonical_receiver_matrix_actuals_hash(receiver_matrix_actuals_csv_path),
    }


def canonical_receiver_matrix_actuals_hash(path: Path | str) -> str:
    fieldnames, rows = _csv_rows(Path(path))
    payload = {"fieldnames": fieldnames, "rows": rows}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

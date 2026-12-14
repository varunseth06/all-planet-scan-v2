from __future__ import annotations

import csv
from bisect import bisect_left, bisect_right
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from statistics import pstdev
import warnings


MARKET_ACTUALS_SCHEMA = "APS_MARKET_ACTUALS_AUDIT_V0_1"
MARKET_ACTUALS_VERSION = "0.1.0"

DEFAULT_SOXX_HISTORICAL_CSV_PATH = Path(__file__).resolve().parent / "Historic_data" / "SOXX_Historical_full_history.csv"

AUDIT_REVIEW_MOVE_THRESHOLD_PCT = 15.0
AUDIT_HARD_MOVE_THRESHOLD_PCT = 25.0

REQUIRED_SOXX_COLUMNS = ["Date", "Price", "Open", "High", "Low", "Vol.", "Change %"]

FORBIDDEN_MARKET_ACTUALS_COLUMN_FRAGMENTS = [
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

DATA_QUALITY_FLAG_ORDER = [
    "NON_TRADING_DATE",
    "ACTUALS_AFTER_SOURCE_MAX_DATE",
    "ACTUALS_BEFORE_SOURCE_MIN_DATE",
    "MISSING_OHLCV",
    "VENDOR_CHANGE_MISMATCH",
    "EXTREME_COMPUTED_RETURN",
    "EXTREME_VENDOR_CHANGE",
    "NON_MONOTONIC_HIGH_LOW_OPEN_CLOSE",
    "INSUFFICIENT_FORWARD_WINDOW",
]

MARKET_ACTUALS_COLUMNS = [
    "market_actuals_schema",
    "market_actuals_version",
    "date_utc",
    "symbol",
    "source_market_file_path",
    "source_market_file_sha256",
    "source_market_min_date",
    "source_market_max_date",
    "scan_start_utc",
    "scan_end_utc",
    "trading_date",
    "is_trading_day",
    "actuals_available",
    "prior_trading_date",
    "next_trading_date",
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


class AllPlanetScanV2MarketActualsError(ValueError):
    """Raised when market actuals audit generation cannot proceed."""


class AllPlanetScanV2MarketActualsValidationError(AllPlanetScanV2MarketActualsError):
    """Raised when a market actuals sidecar fails validation."""


def _compact_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=MARKET_ACTUALS_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def _bool(value: bool) -> str:
    return "true" if value else "false"


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _date_from_utc(value: str) -> date:
    text = str(value)
    if "T" in text:
        text = text.split("T", 1)[0]
    elif " " in text:
        text = text.split(" ", 1)[0]
    return date.fromisoformat(text)


def _scan_utc_bounds(start: str, end: str) -> tuple[str, str, date, date]:
    start_date = _date_from_utc(start)
    end_date = _date_from_utc(end)
    return (
        f"{start_date.isoformat()}T00:00:00Z",
        f"{end_date.isoformat()}T23:59:59Z",
        start_date,
        end_date,
    )


def _format_float(value: float | None, places: int = 10) -> str:
    if value is None:
        return ""
    text = f"{value:.{places}f}".rstrip("0").rstrip(".")
    return "0" if text == "-0" else text


def _parse_number(value: str, column: str) -> float | None:
    text = str(value or "").strip().replace(",", "")
    if text in {"", "-"}:
        return None
    try:
        return float(text)
    except ValueError as exc:
        raise AllPlanetScanV2MarketActualsValidationError(f"Invalid numeric value for {column}: {value!r}") from exc


def _format_source_number(value: float | None) -> str:
    return "" if value is None else _format_float(value, 6)


def _parse_volume(value: str) -> str:
    text = str(value or "").strip().replace(",", "")
    if text in {"", "-"}:
        return ""
    multiplier = 1.0
    suffix = text[-1].upper()
    if suffix in {"K", "M", "B"}:
        text = text[:-1]
        multiplier = {"K": 1_000.0, "M": 1_000_000.0, "B": 1_000_000_000.0}[suffix]
    try:
        shares = float(text) * multiplier
    except ValueError as exc:
        raise AllPlanetScanV2MarketActualsValidationError(f"Invalid volume value: {value!r}") from exc
    return str(int(round(shares)))


def _parse_change_pct(value: str) -> str:
    text = str(value or "").strip().replace("%", "").replace(",", "")
    if text in {"", "-"}:
        return ""
    try:
        return _format_source_number(float(text))
    except ValueError as exc:
        raise AllPlanetScanV2MarketActualsValidationError(f"Invalid Change % value: {value!r}") from exc


def _flags_json(flags: list[str]) -> str:
    ordered = [flag for flag in DATA_QUALITY_FLAG_ORDER if flag in set(flags)]
    return _compact_json(ordered)


def load_soxx_historical_csv(path: Path | str) -> list[dict[str, str]]:
    source_path = Path(path)
    if not source_path.exists():
        raise AllPlanetScanV2MarketActualsValidationError(f"SOXX historical CSV not found: {source_path}")
    source_sha = sha256(source_path.read_bytes()).hexdigest()
    with source_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        missing = [column for column in REQUIRED_SOXX_COLUMNS if column not in fieldnames]
        if missing:
            raise AllPlanetScanV2MarketActualsValidationError(f"SOXX historical CSV missing required columns: {missing}")
        normalized: list[dict[str, str]] = []
        for raw in reader:
            trading_day = date.fromisoformat(str(raw["Date"]).strip())
            if trading_day.weekday() >= 5:
                raise AllPlanetScanV2MarketActualsValidationError(
                    f"SOXX historical CSV contains a weekend trading bar: {trading_day.isoformat()}"
                )
            trading_date = trading_day.isoformat()
            row = {
                "date": trading_date,
                "open": _format_source_number(_parse_number(raw["Open"], "Open")),
                "high": _format_source_number(_parse_number(raw["High"], "High")),
                "low": _format_source_number(_parse_number(raw["Low"], "Low")),
                "close": _format_source_number(_parse_number(raw["Price"], "Price")),
                "volume": _parse_volume(raw["Vol."]),
                "vendor_change_pct": _parse_change_pct(raw["Change %"]),
                "source_market_file_path": str(source_path),
                "source_market_file_sha256": source_sha,
            }
            normalized.append(row)
    normalized.sort(key=lambda row: row["date"])
    dates = [row["date"] for row in normalized]
    if len(dates) != len(set(dates)):
        duplicates = sorted({day for day in dates if dates.count(day) > 1})
        raise AllPlanetScanV2MarketActualsValidationError(f"SOXX historical CSV contains duplicate dates: {duplicates[:5]}")
    if not normalized:
        raise AllPlanetScanV2MarketActualsValidationError("SOXX historical CSV has no rows.")
    source_min = normalized[0]["date"]
    source_max = normalized[-1]["date"]
    for row in normalized:
        row["source_market_min_date"] = source_min
        row["source_market_max_date"] = source_max
    return normalized


def _audit_pct(row: dict[str, str], column: str) -> float | None:
    value = row.get(column, "")
    return None if value == "" else float(value)


def _validate_actuals_calendar_and_move_thresholds(rows: list[dict[str, str]], source_name: str) -> None:
    review_rows: set[tuple[str, str, str]] = set()
    for row in rows:
        day = date.fromisoformat(row["date_utc"])
        if _truth(row["is_trading_day"]) and day.weekday() >= 5:
            raise AllPlanetScanV2MarketActualsValidationError(
                f"{source_name} marks weekend date {row['date_utc']} as a trading day."
            )
        for column in ["computed_close_to_close_return_pct", "gap_pct"]:
            value = _audit_pct(row, column)
            if value is None:
                continue
            if abs(value) > AUDIT_HARD_MOVE_THRESHOLD_PCT:
                raise AllPlanetScanV2MarketActualsValidationError(
                    f"{source_name} {row['date_utc']} {column}={value} exceeds hard audit threshold "
                    f"{AUDIT_HARD_MOVE_THRESHOLD_PCT}%."
                )
            if abs(value) > AUDIT_REVIEW_MOVE_THRESHOLD_PCT:
                review_rows.add((row["date_utc"], column, _format_float(value, 6)))
    if review_rows:
        details = ", ".join(f"{day} {column}={value}%" for day, column, value in sorted(review_rows)[:20])
        suffix = "" if len(review_rows) <= 20 else f", ... +{len(review_rows) - 20} more"
        warnings.warn(
            f"{source_name} has large observed move rows over {AUDIT_REVIEW_MOVE_THRESHOLD_PCT}% for review: {details}{suffix}",
            RuntimeWarning,
            stacklevel=2,
        )


def _blank_actual_fields() -> dict[str, str]:
    return {
        "open": "",
        "high": "",
        "low": "",
        "close": "",
        "volume": "",
        "vendor_change_pct": "",
        "computed_close_to_close_return_pct": "",
        "gap_pct": "",
        "intraday_range_pct": "",
        "next_1d_return_pct": "",
        "next_2d_return_pct": "",
        "next_5d_return_pct": "",
        "max_upside_next_5d_pct": "",
        "max_drawdown_next_5d_pct": "",
        "realized_volatility_next_5d_pct": "",
    }


def _trading_neighbor_dates(trading_dates: list[str], day: str) -> tuple[str, str]:
    before = bisect_left(trading_dates, day) - 1
    after = bisect_right(trading_dates, day)
    prior = trading_dates[before] if before >= 0 else ""
    next_day = trading_dates[after] if after < len(trading_dates) else ""
    return prior, next_day


def _float_value(row: dict[str, str], column: str) -> float | None:
    value = row.get(column, "")
    if value == "":
        return None
    return float(value)


def _computed_return(current: float, prior: float | None) -> str:
    if prior is None or prior == 0:
        return ""
    return _format_float((current / prior - 1.0) * 100.0)


def build_market_actuals_audit(
    scan_start_utc: str,
    scan_end_utc: str,
    soxx_rows: list[dict[str, str]],
    symbol: str = "SOXX",
) -> list[dict[str, str]]:
    if not soxx_rows:
        raise AllPlanetScanV2MarketActualsValidationError("SOXX normalized rows cannot be empty.")
    for column in [
        "date",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "vendor_change_pct",
        "source_market_file_path",
        "source_market_file_sha256",
        "source_market_min_date",
        "source_market_max_date",
    ]:
        if column not in soxx_rows[0]:
            raise AllPlanetScanV2MarketActualsValidationError(f"Normalized SOXX rows missing required column: {column}")

    scan_start, scan_end, start_date, end_date = _scan_utc_bounds(scan_start_utc, scan_end_utc)
    source_min = soxx_rows[0]["source_market_min_date"]
    source_max = soxx_rows[0]["source_market_max_date"]
    source_path = soxx_rows[0]["source_market_file_path"]
    source_sha = soxx_rows[0]["source_market_file_sha256"]
    by_date = {row["date"]: row for row in soxx_rows}
    trading_dates = [row["date"] for row in soxx_rows]

    output: list[dict[str, str]] = []
    current = start_date
    while current <= end_date:
        day = current.isoformat()
        source_row = by_date.get(day)
        prior_trading_date, next_trading_date = _trading_neighbor_dates(trading_dates, day)
        base = {
            "market_actuals_schema": MARKET_ACTUALS_SCHEMA,
            "market_actuals_version": MARKET_ACTUALS_VERSION,
            "date_utc": day,
            "symbol": symbol,
            "source_market_file_path": source_path,
            "source_market_file_sha256": source_sha,
            "source_market_min_date": source_min,
            "source_market_max_date": source_max,
            "scan_start_utc": scan_start,
            "scan_end_utc": scan_end,
            "trading_date": day if source_row is not None else "",
            "is_trading_day": _bool(source_row is not None),
            "actuals_available": _bool(source_row is not None and all(source_row.get(column, "") for column in ["open", "high", "low", "close"])),
            "prior_trading_date": prior_trading_date,
            "next_trading_date": next_trading_date,
        }
        flags: list[str] = []
        if source_row is None:
            flags.append("NON_TRADING_DATE")
            if day > source_max:
                flags.append("ACTUALS_AFTER_SOURCE_MAX_DATE")
            if day < source_min:
                flags.append("ACTUALS_BEFORE_SOURCE_MIN_DATE")
            row = {**base, **_blank_actual_fields()}
            row["data_quality_flags_json"] = _flags_json(flags)
            output.append({column: row.get(column, "") for column in MARKET_ACTUALS_COLUMNS})
            current += timedelta(days=1)
            continue

        row = {**base, **_blank_actual_fields()}
        for column in ["open", "high", "low", "close", "volume", "vendor_change_pct"]:
            row[column] = source_row.get(column, "")
        open_value = _float_value(source_row, "open")
        high_value = _float_value(source_row, "high")
        low_value = _float_value(source_row, "low")
        close_value = _float_value(source_row, "close")
        vendor_change = _float_value(source_row, "vendor_change_pct")
        if None in {open_value, high_value, low_value, close_value}:
            flags.append("MISSING_OHLCV")
        else:
            assert open_value is not None and high_value is not None and low_value is not None and close_value is not None
            prior_close = _float_value(by_date[prior_trading_date], "close") if prior_trading_date else None
            row["computed_close_to_close_return_pct"] = _computed_return(close_value, prior_close)
            row["gap_pct"] = _computed_return(open_value, prior_close)
            row["intraday_range_pct"] = "" if low_value == 0 else _format_float((high_value / low_value - 1.0) * 100.0)
            if high_value < max(open_value, close_value) or low_value > min(open_value, close_value):
                flags.append("NON_MONOTONIC_HIGH_LOW_OPEN_CLOSE")

            row_index = trading_dates.index(day)
            future_dates = trading_dates[row_index + 1 : row_index + 6]
            if len(future_dates) >= 1:
                next_close = _float_value(by_date[future_dates[0]], "close")
                row["next_1d_return_pct"] = _computed_return(next_close, close_value) if next_close is not None else ""
            if len(future_dates) >= 2:
                next_close = _float_value(by_date[future_dates[1]], "close")
                row["next_2d_return_pct"] = _computed_return(next_close, close_value) if next_close is not None else ""
            if len(future_dates) >= 5:
                fifth_close = _float_value(by_date[future_dates[4]], "close")
                row["next_5d_return_pct"] = _computed_return(fifth_close, close_value) if fifth_close is not None else ""
                future_highs = [_float_value(by_date[future_day], "high") for future_day in future_dates]
                future_lows = [_float_value(by_date[future_day], "low") for future_day in future_dates]
                if all(value is not None for value in future_highs + future_lows):
                    row["max_upside_next_5d_pct"] = _format_float((max(future_highs) / close_value - 1.0) * 100.0)  # type: ignore[arg-type]
                    row["max_drawdown_next_5d_pct"] = _format_float((min(future_lows) / close_value - 1.0) * 100.0)  # type: ignore[arg-type]
                closes = [close_value, *[_float_value(by_date[future_day], "close") for future_day in future_dates]]
                if all(value is not None and value != 0 for value in closes):
                    session_returns = [(closes[index + 1] / closes[index] - 1.0) * 100.0 for index in range(5)]  # type: ignore[operator]
                    row["realized_volatility_next_5d_pct"] = _format_float(pstdev(session_returns))
            else:
                flags.append("INSUFFICIENT_FORWARD_WINDOW")

            computed = _float_value(row, "computed_close_to_close_return_pct")
            if vendor_change is not None and abs(vendor_change) > 25.0:
                flags.append("EXTREME_VENDOR_CHANGE")
            if computed is not None and abs(computed) > 25.0:
                flags.append("EXTREME_COMPUTED_RETURN")
            if (
                computed is not None
                and vendor_change is not None
                and abs(vendor_change - computed) > 0.25
                and "EXTREME_VENDOR_CHANGE" not in flags
                and "EXTREME_COMPUTED_RETURN" not in flags
            ):
                flags.append("VENDOR_CHANGE_MISMATCH")
        row["data_quality_flags_json"] = _flags_json(flags)
        output.append({column: row.get(column, "") for column in MARKET_ACTUALS_COLUMNS})
        current += timedelta(days=1)

    validate_market_actuals_rows(output)
    return output


def validate_market_actuals_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2MarketActualsValidationError("Market actuals rows cannot be empty.")
    offenders = [
        column
        for column in MARKET_ACTUALS_COLUMNS
        for fragment in FORBIDDEN_MARKET_ACTUALS_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2MarketActualsValidationError(f"Market actuals sidecar contains forbidden columns: {offenders}")
    dates = [row["date_utc"] for row in rows]
    if dates != sorted(dates):
        raise AllPlanetScanV2MarketActualsValidationError("Market actuals rows are not sorted by date.")
    if len(dates) != len(set(dates)):
        raise AllPlanetScanV2MarketActualsValidationError("Market actuals sidecar contains duplicate date rows.")
    for row in rows:
        if list(row) != MARKET_ACTUALS_COLUMNS:
            raise AllPlanetScanV2MarketActualsValidationError("Market actuals columns are not in the expected order.")
        if row["market_actuals_schema"] != MARKET_ACTUALS_SCHEMA or row["market_actuals_version"] != MARKET_ACTUALS_VERSION:
            raise AllPlanetScanV2MarketActualsValidationError("Stale market actuals schema/version.")
        flags = json.loads(row["data_quality_flags_json"])
        if row["data_quality_flags_json"] != _compact_json(flags):
            raise AllPlanetScanV2MarketActualsValidationError("data_quality_flags_json is not deterministic.")
        if _truth(row["actuals_available"]):
            if not all(row[column] for column in ["open", "high", "low", "close"]):
                raise AllPlanetScanV2MarketActualsValidationError("Trading row marked available without OHLC values.")
        else:
            if any(row[column] for column in ["open", "high", "low", "close"]):
                raise AllPlanetScanV2MarketActualsValidationError("Unavailable actuals row contains OHLC values.")
    _validate_actuals_calendar_and_move_thresholds(rows, "Market actuals")


def build_market_actuals_audit_export(
    scan_start_utc: str,
    scan_end_utc: str,
    output_path: Path | str,
    source_csv_path: Path | str = DEFAULT_SOXX_HISTORICAL_CSV_PATH,
    symbol: str = "SOXX",
) -> dict[str, object]:
    soxx_rows = load_soxx_historical_csv(source_csv_path)
    rows = build_market_actuals_audit(scan_start_utc, scan_end_utc, soxx_rows, symbol=symbol)
    output = Path(output_path)
    physical_sha = _write_rows(output, rows)
    validate_market_actuals_export(output)
    return {
        "market_actuals_csv_path": output,
        "market_actuals_csv_sha256": physical_sha,
        "market_actuals_row_count": len(rows),
        "market_actuals_semantic_sha256": canonical_market_actuals_hash(output),
        "source_market_file_path": str(source_csv_path),
        "source_market_file_sha256": soxx_rows[0]["source_market_file_sha256"],
        "source_market_min_date": soxx_rows[0]["source_market_min_date"],
        "source_market_max_date": soxx_rows[0]["source_market_max_date"],
        "source_market_row_count": len(soxx_rows),
    }


def validate_market_actuals_export(market_actuals_csv_path: Path | str) -> dict[str, object]:
    fields, rows = _csv_rows(Path(market_actuals_csv_path))
    if fields != MARKET_ACTUALS_COLUMNS:
        raise AllPlanetScanV2MarketActualsValidationError("Market actuals columns are not in the expected order.")
    validate_market_actuals_rows(rows)
    return {
        "market_actuals_row_count": len(rows),
        "market_actuals_csv_sha256": sha256(Path(market_actuals_csv_path).read_bytes()).hexdigest(),
        "market_actuals_semantic_sha256": canonical_market_actuals_hash(market_actuals_csv_path),
    }


def canonical_market_actuals_hash(path: Path | str) -> str:
    fieldnames, rows = _csv_rows(Path(path))
    payload = {"fieldnames": fieldnames, "rows": rows}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

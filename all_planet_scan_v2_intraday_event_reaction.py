from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import csv
import json
import math
from pathlib import Path
import random
from typing import Callable, Iterable
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import swisseph as swe

from all_planet_scan_v2 import (
    ASPECTS,
    ASPECT_BODIES,
    BODIES,
    EXACT_RESIDUAL_TOLERANCE_DEG,
    SCANNER_VERSION,
    STATION_BODIES,
    PositionCache,
    aspect_residual,
    canonical_separation,
    context_orb_limit,
    jd_from_datetime,
    phase_from_local_orb,
)
from all_planet_scan_v2_daily_receiver_hits import (
    RECEIVER_HIT_ORB_DEGREES,
    RECEIVER_POINT_CATEGORIES,
    RECEIVER_POINT_ORDER,
    TRANSIT_BODY_ORDER,
    _closest_major_aspect,
    calculate_natal_receiver_points,
)
from all_planet_scan_v2_full_matrix_actuals import (
    COMBUSTION_APPLICABLE_BODIES,
    _circular_distance,
    _combustion_state_for,
    _dignity_for,
    _longitude_classification,
)
from all_planet_scan_v2_natal_chart_registry import build_natal_chart_registry


INTRADAY_EVENT_REACTION_SCHEMA = "APS_INTRADAY_EVENT_REACTION_V0_1"
INTRADAY_EVENT_REACTION_VERSION = "1.0.0"
ANALYSIS_ENGINE_VERSION = "APS_INTRADAY_REACTION_ENGINE_1.2.0"
EVENT_ENGINE_VERSION = "APS_INTRADAY_EVENT_ENGINE_1.1.0"
RECEIVER_ENGINE_VERSION = "APS_EVENT_TIME_RECEIVER_ENGINE_1.0.0"
BAR_CONTROL_ENGINE_VERSION = "APS_BAR_CONTROL_ENGINE_1.2.0"
NULL_TEST_VERSION = "APS_MATCHED_NULL_1.1.0"
PATH_COVERAGE_ENGINE_VERSION = "APS_REACTION_PATH_COVERAGE_ENGINE_1.0.0"

TARGET_CHART_ID = "SOXX_ETF_2001_07_10_12_00_ET"
TARGET_TIMEZONE = "America/New_York"
ET = ZoneInfo(TARGET_TIMEZONE)
UTC = timezone.utc
EVENT_CLUSTER_MINUTES = 20
COARSE_EVENT_STEP_MINUTES = 5
ROOT_TOLERANCE_SECONDS = 1.0
RANDOM_SEED = 2026071317
RANDOM_SAMPLE_COUNT = 500
MIN_NULL_UNIQUE_CONTROLS = 10
NULL_MINIMUM_FOR_DIRECTIONAL_CLAIM = 30
NULL_MINIMUM_FOR_MEDIUM_CONFIDENCE = 100
NULL_TARGET = 500
BAR_TIMESTAMP_SEMANTICS = {"BAR_START", "BAR_END"}
SOURCE_PHASE_SEGMENTS = {
    "PREMARKET": (time(4, 0), time(9, 30)),
    "REGULAR_SESSION": (time(9, 30), time(16, 0)),
    "AFTER_HOURS": (time(16, 0), time(20, 0)),
}
PATH_REASON_ORDER = (
    "KNOWN_SOURCE_GAP",
    "INTERNAL_MISSING_BARS_OTHER",
    "SOURCE_COVERAGE_NOT_STARTED",
    "SOURCE_COVERAGE_ENDED",
    "PARTIAL_SESSION_CUTOFF",
    "UNSUPPORTED_SOURCE_PHASE",
    "MARKET_CLOSED_INTERVAL",
    "REACTION_ENDPOINT_UNAVAILABLE",
    "NEXT_SESSION_OPEN_UNAVAILABLE",
    "NO_EXTENDED_HOURS_SOURCE",
    "INVALID_EVENT_TIME",
    "INVALID_ENDPOINT_TIME",
)
PATH_REASON_PRIORITY = {
    reason: index for index, reason in enumerate(PATH_REASON_ORDER)
}

CLASSICAL_BODIES = {"Sun", "Moon", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Rahu", "Ketu"}
OUTER_BODIES = {"Uranus", "Neptune", "Pluto"}
FAST_BODIES = {"Sun", "Moon", "Mercury", "Venus", "Mars"}
SLOW_BODIES = {"Jupiter", "Saturn", "Rahu", "Ketu", "Uranus", "Neptune", "Pluto"}
NODE_BODIES = {"Rahu", "Ketu"}
TT_BODY_ORDER = tuple(body for body in BODIES if body != "Ketu")
CHECKPOINT_TIMES = (time(9, 30), time(10, 30), time(12, 0), time(14, 0), time(15, 30), time(16, 0))
POINT_TYPE_PRIORITY = {
    "ANGLE": 0,
    "LUMINARY": 1,
    "NODE": 2,
    "PERSONAL": 3,
    "SLOW": 4,
    "OUTER": 5,
    "OTHER": 6,
}
NATURAL_TAGS = {
    "Sun": "NATURAL_MALEFIC",
    "Moon": "CONDITIONAL_LUMINARY",
    "Mercury": "CONDITIONAL",
    "Venus": "NATURAL_BENEFIC",
    "Mars": "NATURAL_MALEFIC",
    "Jupiter": "NATURAL_BENEFIC",
    "Saturn": "NATURAL_MALEFIC",
    "Rahu": "NODE",
    "Ketu": "NODE",
    "Uranus": "OUTER_OVERLAY",
    "Neptune": "OUTER_OVERLAY",
    "Pluto": "OUTER_OVERLAY",
}

EVENT_TYPES = {
    "SIGN_CHANGE",
    "NAKSHATRA_CHANGE",
    "PADA_CHANGE",
    "NAVAMSA_CHANGE",
    "TITHI_CHANGE",
    "PAKSHA_CHANGE",
    "MOON_PHASE_BOUNDARY",
    "KARANA_CHANGE",
    "NITYA_YOGA_CHANGE",
    "TRANSIT_TO_TRANSIT_ENTER_ORB",
    "TRANSIT_TO_TRANSIT_EXACT",
    "TRANSIT_TO_TRANSIT_EXIT_ORB",
    "TRANSIT_TO_NATAL_ENTER_ORB",
    "TRANSIT_TO_NATAL_EXACT",
    "TRANSIT_TO_NATAL_EXIT_ORB",
    "MOON_NODE_ENTER_TIGHT_ORB",
    "MOON_NODE_EXACT",
    "MOON_NODE_EXIT_TIGHT_ORB",
    "STATION_RETROGRADE",
    "STATION_DIRECT",
    "COMBUSTION_ENTER",
    "COMBUSTION_EXIT",
    "GANDANTA_ENTER",
    "GANDANTA_EXIT",
    "RECEIVER_TOP_CHANGE",
    "RECEIVER_CATEGORY_CHANGE",
    "RECEIVER_PHASE_CHANGE",
    "RECEIVER_MATRIX_CLASS_CHANGE",
    "SEQUENCE_STAGE_CHANGE",
    "OUTER_TRIANGLE_PHASE_CHANGE",
}

PROVENANCE_VALUES = {
    "EVENT_TIME_RECOMPUTED",
    "CHECKPOINT_RECOMPUTED",
    "DAILY_1200_CONTEXT",
    "STATIC_NATAL",
    "DERIVED_FROM_PRICE_PRE_EVENT",
    "DERIVED_FROM_PRICE_POST_EVENT",
    "UNAVAILABLE",
    "UNDOCUMENTED",
}


class AllPlanetScanV2IntradayEventReactionError(ValueError):
    """Raised when the optional intraday event-reaction export cannot be built."""


class AllPlanetScanV2IntradayPriceValidationError(AllPlanetScanV2IntradayEventReactionError):
    """Raised when an uploaded intraday OHLCV source is unusable."""


def _file_sha256(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _clean_scalar(value: object) -> object:
    if value is None:
        return None
    if isinstance(value, (np.bool_,)):
        return bool(value)
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating, float)):
        number = float(value)
        return None if math.isnan(number) else round(number, 9)
    if isinstance(value, (datetime, pd.Timestamp)):
        return value.isoformat()
    return value


def _compact_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=_clean_scalar)


def _bool(value: object) -> str:
    return "true" if bool(value) else "false"


def _truth(value: object) -> bool:
    return str(value).strip().lower() in {"true", "1", "yes"}


def _safe_float(value: object) -> float | None:
    if value in (None, ""):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(number) else number


def _pct(current: float | None, base: float | None) -> float | None:
    if current is None or base in (None, 0):
        return None
    return (current / base - 1.0) * 100.0


def _iso_et(value: datetime) -> str:
    return value.astimezone(ET).replace(microsecond=0).isoformat()


def _iso_utc(value: datetime) -> str:
    return value.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _write_csv(path: Path, rows: list[dict[str, object]], columns: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if columns is None:
        columns = []
        seen: set[str] = set()
        for row in rows:
            for key in row:
                if key not in seen:
                    seen.add(key)
                    columns.append(key)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({column: _clean_scalar(row.get(column)) for column in columns})


def _read_csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def _column_lookup(columns: Iterable[str]) -> dict[str, str]:
    return {str(column).strip().lower().replace("_", " "): str(column) for column in columns}


def _find_column(lookup: dict[str, str], aliases: Iterable[str]) -> str | None:
    for alias in aliases:
        normalized = alias.strip().lower().replace("_", " ")
        if normalized in lookup:
            return lookup[normalized]
    return None


def _parse_market_timestamp(frame: pd.DataFrame) -> tuple[pd.Series, str]:
    lookup = _column_lookup(frame.columns)
    date_column = _find_column(lookup, ("date", "trading date"))
    time_column = _find_column(lookup, ("time",))
    timestamp_column = _find_column(lookup, ("timestamp", "datetime", "date time", "timestamp utc"))
    if date_column and time_column and date_column != time_column:
        raw = frame[date_column].astype(str).str.strip() + " " + frame[time_column].astype(str).str.strip()
        source_name = f"{date_column}+{time_column}"
    elif timestamp_column:
        raw = frame[timestamp_column]
        source_name = timestamp_column
    elif date_column:
        raw = frame[date_column]
        source_name = date_column
    else:
        raise AllPlanetScanV2IntradayPriceValidationError(
            "Intraday OHLCV CSV is missing a timestamp/datetime/date column."
        )

    parsed = pd.to_datetime(raw, errors="coerce")
    if parsed.isna().any():
        count = int(parsed.isna().sum())
        raise AllPlanetScanV2IntradayPriceValidationError(
            f"Intraday OHLCV CSV contains {count} unparseable timestamps in {source_name}."
        )
    if getattr(parsed.dt, "tz", None) is None:
        try:
            localized = parsed.dt.tz_localize(ET, ambiguous="raise", nonexistent="raise")
        except Exception as exc:
            raise AllPlanetScanV2IntradayPriceValidationError(
                f"Naive intraday timestamps could not be localized to {TARGET_TIMEZONE}: {exc}"
            ) from exc
        return localized, "NAIVE_ASSUMED_AMERICA_NEW_YORK"
    return parsed.dt.tz_convert(ET), str(parsed.dt.tz)


def _numeric_series(frame: pd.DataFrame, column: str) -> pd.Series:
    values = frame[column].astype(str).str.replace(",", "", regex=False).str.strip()
    return pd.to_numeric(values, errors="coerce")


def _detect_bar_timestamp_semantics(
    frame: pd.DataFrame,
    granularity: int,
) -> str:
    """Detect whether regular-session timestamps identify bar starts or ends."""

    clocks = set(frame["timestamp_et"].dt.time)
    start_markers = {time(9, 30), (datetime.combine(date.min, time(16, 0)) - timedelta(minutes=granularity)).time()}
    end_markers = {
        (datetime.combine(date.min, time(9, 30)) + timedelta(minutes=granularity)).time(),
        time(16, 0),
    }
    start_score = sum(marker in clocks for marker in start_markers)
    end_score = sum(marker in clocks for marker in end_markers)
    if start_score == len(start_markers):
        return "BAR_START"
    if end_score == len(end_markers):
        return "BAR_END"
    raise AllPlanetScanV2IntradayPriceValidationError(
        "Could not determine whether intraday timestamps represent bar starts or bar ends."
    )


def _bar_start_from_timestamp(
    value: datetime,
    granularity: int,
    semantics: str,
) -> datetime:
    if semantics == "BAR_START":
        return value
    if semantics == "BAR_END":
        return value - timedelta(minutes=granularity)
    raise AllPlanetScanV2IntradayPriceValidationError(
        f"Unsupported bar timestamp semantics: {semantics}"
    )


def _source_supported_market_phases(frame: pd.DataFrame) -> list[str]:
    clocks = frame["timestamp_et"].dt.time
    phases: list[str] = []
    if ((clocks >= time(4, 0)) & (clocks < time(9, 30))).any():
        phases.append("PREMARKET")
    if ((clocks >= time(9, 30)) & (clocks < time(16, 0))).any():
        phases.append("REGULAR_SESSION")
    if ((clocks >= time(16, 0)) & (clocks < time(20, 0))).any():
        phases.append("AFTER_HOURS")
    return sorted(phases)


def _source_phase_for_bar_start(value: datetime) -> str | None:
    clock = value.timetz().replace(tzinfo=None)
    for phase, (start_clock, end_clock) in SOURCE_PHASE_SEGMENTS.items():
        if start_clock <= clock < end_clock:
            return phase
    return None


def _gap_identifier(start: datetime, end: datetime) -> str:
    return f"GAP_{start:%Y%m%d}_{start:%H%M}_{end:%H%M}"


def load_soxx_intraday_ohlcv_csv(path: Path | str) -> tuple[pd.DataFrame, dict[str, object]]:
    """Load a real 1-minute or 5-minute OHLCV file and normalize it to New York time."""

    source_path = Path(path)
    if not source_path.exists():
        raise AllPlanetScanV2IntradayPriceValidationError(f"Intraday OHLCV CSV not found: {source_path}")
    raw = pd.read_csv(source_path, dtype=str, keep_default_na=False)
    if raw.empty:
        raise AllPlanetScanV2IntradayPriceValidationError("Intraday OHLCV CSV has no rows.")
    lookup = _column_lookup(raw.columns)
    resolved: dict[str, str] = {}
    for required, aliases in {
        "open": ("open",),
        "high": ("high",),
        "low": ("low",),
        "close": ("close", "price"),
        "volume": ("volume", "vol", "vol."),
    }.items():
        column = _find_column(lookup, aliases)
        if column is None:
            raise AllPlanetScanV2IntradayPriceValidationError(
                f"Intraday OHLCV CSV is missing required market column: {required}"
            )
        resolved[required] = column

    timestamp_et, original_timezone = _parse_market_timestamp(raw)
    frame = pd.DataFrame({"timestamp_et": timestamp_et})
    for target, source in resolved.items():
        frame[target] = _numeric_series(raw, source)
    missing_numeric = frame[["open", "high", "low", "close", "volume"]].isna().any(axis=1)
    if missing_numeric.any():
        raise AllPlanetScanV2IntradayPriceValidationError(
            f"Intraday OHLCV CSV contains {int(missing_numeric.sum())} rows with invalid OHLCV values."
        )

    was_monotonic = bool(frame["timestamp_et"].is_monotonic_increasing)
    frame = frame.sort_values("timestamp_et").reset_index(drop=True)
    duplicate_count = int(frame["timestamp_et"].duplicated().sum())
    if duplicate_count:
        raise AllPlanetScanV2IntradayPriceValidationError(
            f"Intraday OHLCV CSV contains duplicate timestamps: {duplicate_count}"
        )
    impossible = (
        (frame["high"] < frame[["open", "close"]].max(axis=1))
        | (frame["low"] > frame[["open", "close"]].min(axis=1))
        | (frame["high"] < frame["low"])
        | (frame["volume"] < 0)
    )
    if impossible.any():
        examples = frame.loc[impossible, "timestamp_et"].head(3).map(lambda value: value.isoformat()).tolist()
        raise AllPlanetScanV2IntradayPriceValidationError(
            f"Intraday OHLCV CSV contains {int(impossible.sum())} impossible bars: {examples}"
        )

    frame["timestamp_utc"] = frame["timestamp_et"].dt.tz_convert(UTC)
    frame["trading_date"] = frame["timestamp_et"].dt.date.astype(str)
    frame["clock"] = frame["timestamp_et"].dt.time
    same_day_deltas = (
        frame.groupby("trading_date")["timestamp_et"].diff().dropna().dt.total_seconds().div(60.0)
    )
    regular_deltas = same_day_deltas[same_day_deltas <= 15.0]
    if regular_deltas.empty:
        raise AllPlanetScanV2IntradayPriceValidationError("Could not infer intraday bar granularity.")
    granularity = int(round(float(regular_deltas.mode().iloc[0])))
    if granularity not in {1, 5}:
        raise AllPlanetScanV2IntradayPriceValidationError(
            f"Unsupported intraday bar granularity: {granularity} minutes; only 1 or 5 are accepted."
        )
    bar_timestamp_semantics = _detect_bar_timestamp_semantics(frame, granularity)
    supported_market_phases = _source_supported_market_phases(frame)
    inconsistent = regular_deltas[~regular_deltas.round(6).eq(float(granularity))]
    warnings: list[str] = []
    if not was_monotonic:
        warnings.append("INPUT_TIMESTAMPS_REORDERED")
    if not inconsistent.empty:
        warnings.append(f"INTRADAY_INTERVAL_GAPS:{len(inconsistent)}")

    metadata = {
        "source_path": str(source_path),
        "source_filename": source_path.name,
        "source_sha256": _file_sha256(source_path),
        "row_count": len(frame),
        "price_granularity_minutes": granularity,
        "bar_timestamp_semantics": bar_timestamp_semantics,
        "source_supported_market_phases": supported_market_phases,
        "source_supported_market_phases_json": _compact_json(
            supported_market_phases
        ),
        "price_timezone_original": original_timezone,
        "price_timezone_normalized": TARGET_TIMEZONE,
        "first_available_bar_et": _iso_et(frame.iloc[0]["timestamp_et"].to_pydatetime()),
        "last_available_bar_et": _iso_et(frame.iloc[-1]["timestamp_et"].to_pydatetime()),
        "warnings": warnings,
    }
    return frame, metadata


def market_phase_for_event(event_et: datetime, target_day: date) -> str:
    if event_et.date() < target_day:
        if event_et.weekday() >= 5:
            return "WEEKEND_PRIOR"
        if event_et.timetz().replace(tzinfo=None) >= time(16, 0):
            return "AFTER_CLOSE_PRIOR"
        return "OVERNIGHT"
    clock = event_et.timetz().replace(tzinfo=None)
    if clock < time(4, 0):
        return "OVERNIGHT"
    if clock < time(9, 30):
        return "PREMARKET"
    if clock < time(10, 0):
        return "OPEN_0930_1000"
    if clock < time(10, 30):
        return "FIRST_HOUR_1000_1030"
    if clock < time(14, 0):
        return "MIDDAY_1030_1400"
    if clock < time(15, 30):
        return "POWER_HOUR_1400_1530"
    if clock < time(16, 0):
        return "CLOSE_1530_1600"
    return "AFTER_CLOSE"


def _daily_interval_gaps(
    daily: pd.DataFrame,
    day: date,
    granularity: int,
    bar_timestamp_semantics: str,
    source_supported_market_phases: Iterable[str],
) -> list[dict[str, object]]:
    if daily.empty:
        return []
    gaps: list[dict[str, object]] = []
    supported = set(source_supported_market_phases)
    source_bar_starts = [
        _bar_start_from_timestamp(
            value.to_pydatetime().replace(microsecond=0),
            granularity,
            bar_timestamp_semantics,
        )
        for value in daily["timestamp_et"]
    ]
    for phase in sorted(supported):
        if phase not in SOURCE_PHASE_SEGMENTS:
            continue
        phase_start_clock, phase_end_clock = SOURCE_PHASE_SEGMENTS[phase]
        phase_start = datetime.combine(day, phase_start_clock, ET)
        phase_end = datetime.combine(day, phase_end_clock, ET)
        actual = {
            value for value in source_bar_starts if phase_start <= value < phase_end
        }
        if not actual:
            continue
        first = min(actual)
        last = max(actual)
        expected: list[datetime] = []
        cursor = first
        while cursor <= last:
            expected.append(cursor)
            cursor += timedelta(minutes=granularity)
        missing = [value for value in expected if value not in actual]
        groups: list[list[datetime]] = []
        for value in missing:
            if (
                not groups
                or value - groups[-1][-1] != timedelta(minutes=granularity)
            ):
                groups.append([value])
            else:
                groups[-1].append(value)
        for group in groups:
            start = group[0]
            end = group[-1] + timedelta(minutes=granularity)
            gaps.append(
                {
                    "gap_id": _gap_identifier(start, end),
                    "trading_date": day.isoformat(),
                    "gap_start_et": _iso_et(start),
                    "gap_end_et": _iso_et(end),
                    "expected_bar_count": len(group),
                    "observed_bar_count": 0,
                    "missing_bar_count": len(group),
                    "market_phase": phase,
                    "source_supported_phase": True,
                    "regular_or_extended_hours": (
                        "REGULAR_SESSION"
                        if phase == "REGULAR_SESSION"
                        else "EXTENDED_HOURS"
                    ),
                    "detection_method": "EXPECTED_TIMESTAMP_SET_DIFFERENCE",
                }
            )
    return gaps


def build_price_validation_rows(
    frame: pd.DataFrame,
    selected_dates: list[date],
    granularity: int,
    bar_timestamp_semantics: str = "BAR_START",
    source_supported_market_phases: Iterable[str] = (
        "PREMARKET",
        "REGULAR_SESSION",
        "AFTER_HOURS",
    ),
) -> list[dict[str, object]]:
    expected_count = 390 if granularity == 1 else 78
    rows: list[dict[str, object]] = []
    for day in selected_dates:
        day_text = day.isoformat()
        daily = frame[frame["trading_date"] == day_text]
        regular = daily[(daily["clock"] >= time(9, 30)) & (daily["clock"] < time(16, 0))]
        premarket = daily[(daily["clock"] < time(9, 30))]
        after_hours = daily[(daily["clock"] >= time(16, 0))]
        interval_gaps = _daily_interval_gaps(
            daily,
            day,
            granularity,
            bar_timestamp_semantics,
            source_supported_market_phases,
        )
        extended = pd.concat((premarket, after_hours), ignore_index=True)
        if extended.empty:
            extended_volume_status = "UNAVAILABLE_SOURCE"
        elif (extended["volume"] == 0).all():
            extended_volume_status = "ZERO_REPORTED"
        else:
            extended_volume_status = "AVAILABLE"
        expected = {
            datetime.combine(day, time(9, 30), ET) + timedelta(minutes=granularity * index)
            for index in range(expected_count)
        }
        actual = {value.to_pydatetime() for value in regular["timestamp_et"]}
        missing = sorted(_iso_et(value) for value in expected - actual)
        complete_end = (
            ""
            if regular.empty
            else _iso_et(
                regular.iloc[-1]["timestamp_et"].to_pydatetime() + timedelta(minutes=granularity)
            )
        )
        rows.append(
            {
                "trading_date": day_text,
                "bar_timestamp_semantics": bar_timestamp_semantics,
                "source_supported_market_phases_json": _compact_json(
                    sorted(source_supported_market_phases)
                ),
                "first_available_bar_et": "" if daily.empty else _iso_et(daily.iloc[0]["timestamp_et"].to_pydatetime()),
                "last_available_bar_et": "" if daily.empty else _iso_et(daily.iloc[-1]["timestamp_et"].to_pydatetime()),
                "last_complete_bar_start_et": "" if regular.empty else _iso_et(regular.iloc[-1]["timestamp_et"].to_pydatetime()),
                "coverage_end_et": complete_end,
                "regular_session_bar_count": len(regular),
                "expected_regular_session_bar_count": expected_count,
                "extended_hours_available": _bool(not premarket.empty or not after_hours.empty),
                "premarket_available": _bool(not premarket.empty),
                "after_hours_available": _bool(not after_hours.empty),
                "session_status": "COMPLETE_SESSION" if len(regular) == expected_count and not missing else "PARTIAL_SESSION",
                "missing_regular_bar_count": len(missing),
                "missing_regular_bars_json": _compact_json(missing),
                "input_interval_gap_count": len(interval_gaps),
                "input_interval_gaps_json": _compact_json(interval_gaps),
                "extended_hours_volume_status": extended_volume_status,
                "price_validation_warnings_json": _compact_json(
                    sorted(
                        (
                            []
                            if len(regular) == expected_count and not missing
                            else ["PARTIAL_SESSION"]
                        )
                        + (["INPUT_INTERVAL_GAPS"] if interval_gaps else [])
                    )
                ),
            }
        )
    return rows


def _control_side(value: str) -> str:
    if value.startswith("BULL"):
        return "BULL"
    if value.startswith("BEAR"):
        return "BEAR"
    return "NEUTRAL"


def _control_class(score: int) -> str:
    if score >= 3:
        return "BULL_STRONG"
    if score == 2:
        return "BULL"
    if score <= -3:
        return "BEAR_STRONG"
    if score == -2:
        return "BEAR"
    return "NEUTRAL"


def add_bar_control_features(frame: pd.DataFrame, granularity: int) -> pd.DataFrame:
    """Calculate control from completed bar values; event lookups apply the completion gate."""

    featured = frame.copy().sort_values("timestamp_utc").reset_index(drop=True)
    featured["market_phase"] = [
        market_phase_for_event(value.to_pydatetime(), value.date())
        for value in featured["timestamp_et"]
    ]
    featured["ema20"] = featured["close"].ewm(span=20, adjust=False).mean()
    featured["ema50"] = featured["close"].ewm(span=50, adjust=False).mean()
    featured["bar_return_pct"] = featured["close"].pct_change() * 100.0
    vol_window = 30 if granularity == 1 else 6
    featured["pre_event_30m_vol_pct"] = featured["bar_return_pct"].rolling(
        vol_window, min_periods=max(3, vol_window // 2)
    ).std()
    for column, default in {
        "session_vwap": np.nan,
        "rolling_30m_midpoint": np.nan,
        "session_open": np.nan,
        "session_high_so_far": np.nan,
        "session_low_so_far": np.nan,
        "control_score": np.nan,
        "raw_control_state": "",
        "confirmed_control_state": "NEUTRAL",
        "control_flip": "",
    }.items():
        featured[column] = default

    persistence_bars = 15 if granularity == 1 else 3
    rolling_bars = 30 if granularity == 1 else 6
    for day in sorted(featured["trading_date"].unique()):
        index = featured.index[
            (featured["trading_date"] == day)
            & (featured["clock"] >= time(9, 30))
            & (featured["clock"] < time(16, 0))
        ]
        if len(index) == 0:
            continue
        regular = featured.loc[index].copy()
        typical = (regular["high"] + regular["low"] + regular["close"]) / 3.0
        cumulative_volume = regular["volume"].cumsum().replace(0, np.nan)
        featured.loc[index, "session_vwap"] = (typical * regular["volume"]).cumsum() / cumulative_volume
        featured.loc[index, "rolling_30m_midpoint"] = (
            regular["high"].rolling(rolling_bars, min_periods=1).max()
            + regular["low"].rolling(rolling_bars, min_periods=1).min()
        ) / 2.0
        featured.loc[index, "session_high_so_far"] = regular["high"].cummax()
        featured.loc[index, "session_low_so_far"] = regular["low"].cummin()
        session_open = float(regular.iloc[0]["open"])
        featured.loc[index, "session_open"] = session_open
        confirmed = "NEUTRAL"
        confirmed_side = "NEUTRAL"
        streak_side = "NEUTRAL"
        streak_count = 0
        for row_index in index:
            row = featured.loc[row_index]
            comparisons = (
                (float(row["close"]), session_open),
                (float(row["close"]), _safe_float(row["session_vwap"])),
                (_safe_float(row["ema20"]), _safe_float(row["ema50"])),
                (float(row["close"]), _safe_float(row["rolling_30m_midpoint"])),
            )
            score = 0
            for first, second in comparisons:
                if first is None or second is None:
                    continue
                score += 1 if first > second else (-1 if first < second else 0)
            raw_state = _control_class(score)
            side = _control_side(raw_state)
            if side == "NEUTRAL":
                streak_side = "NEUTRAL"
                streak_count = 0
            elif side == streak_side:
                streak_count += 1
            else:
                streak_side = side
                streak_count = 1
            if side != "NEUTRAL" and streak_count >= persistence_bars:
                if confirmed_side in {"BULL", "BEAR"} and side != confirmed_side:
                    featured.at[row_index, "control_flip"] = (
                        "CONTROL_FLIP_UP" if side == "BULL" else "CONTROL_FLIP_DOWN"
                    )
                confirmed = raw_state
                confirmed_side = side
            featured.at[row_index, "control_score"] = score
            featured.at[row_index, "raw_control_state"] = raw_state
            featured.at[row_index, "confirmed_control_state"] = confirmed
    return featured


def _natal_point_type(point: str) -> str:
    if point in {"ASC", "MC"}:
        return "ANGLE"
    if point in {"Sun", "Moon"}:
        return "LUMINARY"
    if point in {"Mercury", "Venus", "Mars"}:
        return "PERSONAL"
    if point in {"Jupiter", "Saturn"}:
        return "SLOW"
    if point in NODE_BODIES:
        return "NODE"
    if point in OUTER_BODIES:
        return "OUTER"
    return "OTHER"


def _transit_speed_tier(body: str) -> str:
    if body == "Moon":
        return "MOON_TO_NATAL"
    if body in NODE_BODIES:
        return "NODE_TO_NATAL"
    if body in OUTER_BODIES:
        return "OUTER_OVERLAY"
    if body in {"Jupiter", "Saturn"}:
        return "SLOW_TO_NATAL"
    return "FAST_TO_NATAL"


def _orb_bucket(orb: float) -> str:
    for threshold, label in (
        (0.25, "LE_0P25"),
        (0.50, "LE_0P50"),
        (1.00, "LE_1P00"),
        (2.00, "LE_2P00"),
        (3.00, "LE_3P00"),
    ):
        if orb <= threshold + 1e-12:
            return label
    return "GT_3P00"


def _phase_for_orb(
    body: str,
    natal_longitude: float,
    target: float,
    event_dt: datetime,
    cache: PositionCache,
    current_orb: float,
) -> str:
    jd = jd_from_datetime(event_dt)

    def orb_at_jd(value: float) -> float:
        longitude = cache.position(body, value).sidereal_longitude
        return abs(aspect_residual(longitude, natal_longitude, target))

    return phase_from_local_orb(current_orb, orb_at_jd, jd)


def _receiver_sort_key(hit: dict[str, object]) -> tuple[object, ...]:
    return (
        POINT_TYPE_PRIORITY.get(str(hit["natal_point_type"]), 99),
        float(hit["orb_deg"]),
        TRANSIT_BODY_ORDER.index(str(hit["transit_body"])),
        RECEIVER_POINT_ORDER.index(str(hit["natal_target"])),
        str(hit["aspect"]),
    )


def active_receiver_matrix_at(
    event_dt: datetime,
    cache: PositionCache,
    natal_points: dict[str, dict[str, object]],
) -> tuple[list[dict[str, object]], int]:
    """Evaluate all 12 x 14 candidates at one timestamp and return all active hits."""

    jd = jd_from_datetime(event_dt)
    hits: list[dict[str, object]] = []
    candidate_count = 0
    for transit_body in TRANSIT_BODY_ORDER:
        position = cache.position(transit_body, jd)
        classified = _longitude_classification(position.sidereal_longitude)
        for natal_target in RECEIVER_POINT_ORDER:
            candidate_count += 1
            natal_longitude = float(natal_points[natal_target]["longitude"])
            aspect, target, orb = _closest_major_aspect(position.sidereal_longitude, natal_longitude)
            if orb > RECEIVER_HIT_ORB_DEGREES + 1e-12:
                continue
            phase = (
                "EXACT"
                if orb <= EXACT_RESIDUAL_TOLERANCE_DEG + 1e-12
                else _phase_for_orb(transit_body, natal_longitude, target, event_dt, cache, orb)
            )
            speed_abs = abs(float(position.speed))
            estimated_days = None if speed_abs <= 1e-12 else orb / speed_abs
            point_type = _natal_point_type(natal_target)
            hits.append(
                {
                    "transit_body": transit_body,
                    "natal_target": natal_target,
                    "natal_point_type": point_type,
                    "receiver_category": RECEIVER_POINT_CATEGORIES[natal_target],
                    "aspect": aspect,
                    "orb_deg": orb,
                    "orb_bucket": _orb_bucket(orb),
                    "applying": phase == "APPLYING",
                    "exact": phase == "EXACT",
                    "separating": phase == "SEPARATING",
                    "phase": phase,
                    "days_to_exact": estimated_days if phase == "APPLYING" else None,
                    "days_since_exact": estimated_days if phase == "SEPARATING" else None,
                    "transit_speed_tier": _transit_speed_tier(transit_body),
                    "transit_body_sign": classified["sign"],
                    "transit_body_nakshatra": classified["nakshatra"],
                    "transit_body_pada": int(classified["nakshatra_pada"]),
                    "transit_body_navamsa": classified["navamsa_sign"],
                    "transit_body_dignity": _dignity_for(transit_body, classified["sign"]),
                    "transit_body_relation_to_sign_lord": "RELATIONSHIP_UNAVAILABLE",
                    "transit_body_relation_to_natal_body": "RELATIONSHIP_UNAVAILABLE",
                    "receiver_weight": 1.0 / (1.0 + POINT_TYPE_PRIORITY.get(point_type, 6)),
                    "transit_sidereal_longitude": position.sidereal_longitude,
                    "natal_sidereal_longitude": natal_longitude,
                }
            )
    hits.sort(key=_receiver_sort_key)
    for rank, hit in enumerate(hits, start=1):
        hit["rank"] = rank
    return hits, candidate_count


def _moon_phase_name(angle: float) -> str:
    normalized = angle % 360.0
    if normalized < 22.5 or normalized >= 337.5:
        return "NEW_MOON"
    if normalized < 67.5:
        return "WAXING_CRESCENT"
    if normalized < 112.5:
        return "FIRST_QUARTER"
    if normalized < 157.5:
        return "WAXING_GIBBOUS"
    if normalized < 202.5:
        return "FULL_MOON"
    if normalized < 247.5:
        return "WANING_GIBBOUS"
    if normalized < 292.5:
        return "LAST_QUARTER"
    return "WANING_CRESCENT"


def _gandanta_state(longitude: float) -> str:
    normalized = longitude % 360.0
    boundaries = (0.0, 120.0, 240.0)
    distance = min(_circular_distance(normalized, boundary) for boundary in boundaries)
    return "GANDANTA" if distance <= 1.0 else "CLEAR"


def _station_state(body: str, speed: float) -> str:
    if body in {"Sun", "Moon"}:
        return "NOT_APPLICABLE"
    if body in NODE_BODIES:
        return "EXCLUDED_BY_NODE_MODEL"
    if body not in STATION_BODIES:
        return "NOT_APPLICABLE"
    if abs(speed) <= 1e-5:
        return "STATION"
    return "RETROGRADE" if speed < 0 else "DIRECT"


def _snapshot_state(
    event_dt: datetime,
    cache: PositionCache,
    natal_points: dict[str, dict[str, object]],
    include_receivers: bool = True,
) -> dict[str, object]:
    jd = jd_from_datetime(event_dt)
    positions: dict[str, dict[str, object]] = {}
    sun_sidereal = cache.position("Sun", jd).sidereal_longitude
    for body in BODIES:
        position = cache.position(body, jd)
        classified = _longitude_classification(position.sidereal_longitude)
        distance_from_sun = (
            None if body == "Sun" else _circular_distance(position.sidereal_longitude, sun_sidereal)
        )
        positions[body] = {
            "tropical_longitude": position.longitude,
            "sidereal_longitude": position.sidereal_longitude,
            "sidereal_sign": classified["sign"],
            "degree_in_sign": _safe_float(classified["degree_in_sign"]),
            "nakshatra": classified["nakshatra"],
            "nakshatra_index": int(classified["nakshatra_index"]),
            "nakshatra_pada": int(classified["nakshatra_pada"]),
            "nakshatra_lord": classified["nakshatra_lord"],
            "navamsa_sign": classified["navamsa_sign"],
            "navamsa_lord": classified["navamsa_lord"],
            "speed": position.speed,
            "speed_abs": abs(position.speed),
            "retrograde": position.speed < 0,
            "station_state": _station_state(body, position.speed),
            "combustion_state": (
                _combustion_state_for(body, distance_from_sun)
                if body in COMBUSTION_APPLICABLE_BODIES
                else "NOT_APPLICABLE"
            ),
            "distance_from_sun_deg": distance_from_sun,
            "dignity": _dignity_for(body, classified["sign"]),
            "relation_to_sign_lord": "RELATIONSHIP_UNAVAILABLE",
            "house_from_soxx_lagna": None,
            "house_from_soxx_moon": None,
            "natural_benefic_malefic_tag": NATURAL_TAGS[body],
            "speed_tier": _transit_speed_tier(body),
            "classical_or_outer_overlay": "OUTER_OVERLAY" if body in OUTER_BODIES else "CLASSICAL",
            "gandanta_state": _gandanta_state(position.sidereal_longitude),
        }

    elongation = (
        float(positions["Moon"]["sidereal_longitude"])
        - float(positions["Sun"]["sidereal_longitude"])
    ) % 360.0
    tithi_float = elongation / 12.0
    tithi_index = int(tithi_float) + 1
    karana_index = int(elongation // 6.0) + 1
    yoga_index = int(
        (
            float(positions["Moon"]["sidereal_longitude"])
            + float(positions["Sun"]["sidereal_longitude"])
        )
        % 360.0
        // (360.0 / 27.0)
    ) + 1
    panchanga = {
        "tithi_index": tithi_index,
        "tithi_name": f"TITHI_{tithi_index:02d}",
        "tithi_pct_complete": (tithi_float - math.floor(tithi_float)) * 100.0,
        "paksha": "SHUKLA" if tithi_index <= 15 else "KRISHNA",
        "karana_index": karana_index,
        "karana_name": f"KARANA_{karana_index:02d}",
        "nitya_yoga_index": yoga_index,
        "nitya_yoga_name": f"YOGA_{yoga_index:02d}",
        "moon_phase_angle": elongation,
        "moon_phase_name": _moon_phase_name(elongation),
    }
    hits: list[dict[str, object]] = []
    candidate_count = 0
    if include_receivers:
        hits, candidate_count = active_receiver_matrix_at(event_dt, cache, natal_points)
    return {
        "datetime": event_dt,
        "jd": jd,
        "positions": positions,
        "panchanga": panchanga,
        "receiver_hits": hits,
        "receiver_candidate_count": candidate_count,
        "top_receiver": hits[0] if hits else None,
    }


def _time_grid(start: datetime, end: datetime, minutes: int = COARSE_EVENT_STEP_MINUTES) -> list[datetime]:
    values = [start]
    cursor = start
    while cursor + timedelta(minutes=minutes) < end:
        cursor += timedelta(minutes=minutes)
        values.append(cursor)
    if values[-1] != end:
        values.append(end)
    return values


def _bisect_transition(
    start: datetime,
    end: datetime,
    value_at: Callable[[datetime], object],
    start_value: object,
) -> datetime:
    left = start
    right = end
    for _ in range(40):
        if (right - left).total_seconds() <= ROOT_TOLERANCE_SECONDS:
            break
        middle = left + (right - left) / 2
        if value_at(middle) == start_value:
            left = middle
        else:
            right = middle
    return right.replace(microsecond=0)


def _bisect_numeric_root(
    start: datetime,
    end: datetime,
    value_at: Callable[[datetime], float],
) -> datetime:
    left = start
    right = end
    left_value = value_at(left)
    for _ in range(50):
        if (right - left).total_seconds() <= ROOT_TOLERANCE_SECONDS:
            break
        middle = left + (right - left) / 2
        middle_value = value_at(middle)
        if left_value == 0.0 or left_value * middle_value <= 0.0:
            right = middle
        else:
            left = middle
            left_value = middle_value
    return (left + (right - left) / 2).replace(microsecond=0)


def _signed_angular_delta_degrees(value: float) -> float:
    """Normalize an angular delta to [-180, 180)."""

    return (float(value) + 180.0) % 360.0 - 180.0


def _exact_branches_between(
    left_unwrapped: float,
    right_unwrapped: float,
    target_angle: float,
) -> list[float]:
    """Return every undirected-aspect branch crossed by an unwrapped interval."""

    low = min(left_unwrapped, right_unwrapped) - 1e-12
    high = max(left_unwrapped, right_unwrapped) + 1e-12
    target = float(target_angle)
    bases = (target,) if target in {0.0, 180.0} else (target, -target)
    branches: set[float] = set()
    for base in bases:
        first_k = math.floor((low - base) / 360.0) - 1
        last_k = math.ceil((high - base) / 360.0) + 1
        for branch_index in range(first_k, last_k + 1):
            branch = base + branch_index * 360.0
            if low <= branch <= high:
                branches.add(branch)
    return sorted(branches)


def solve_circular_aspect_exact_roots(
    start: datetime,
    end: datetime,
    relative_longitude_at: Callable[[datetime], float],
    target_angle: float,
) -> list[dict[str, object]]:
    """Solve exact undirected aspects using a signed, locally unwrapped residual.

    The previous folded residual represented conjunction and opposition as extrema,
    so a true perfection could enter and leave orb without crossing zero.  This
    helper selects the exact branch nearest the bracket and bisects its signed
    unwrapped residual instead.
    """

    left_raw = float(relative_longitude_at(start)) % 360.0
    right_raw = float(relative_longitude_at(end)) % 360.0
    right_unwrapped = left_raw + _signed_angular_delta_degrees(right_raw - left_raw)
    roots: list[dict[str, object]] = []
    for branch in _exact_branches_between(left_raw, right_unwrapped, target_angle):
        def residual_at(value: datetime, selected_branch: float = branch) -> float:
            raw = float(relative_longitude_at(value)) % 360.0
            unwrapped = left_raw + _signed_angular_delta_degrees(raw - left_raw)
            return unwrapped - selected_branch

        left_residual = residual_at(start)
        right_residual = residual_at(end)
        if not (
            left_residual == 0.0
            or right_residual == 0.0
            or left_residual * right_residual < 0.0
        ):
            continue
        root = _bisect_numeric_root(start, end, residual_at)
        exact_residual = abs(residual_at(root))
        roots.append(
            {
                "datetime": root,
                "branch_degrees": branch,
                "exact_residual_deg": exact_residual,
                "exact_solver_status": (
                    "EXACT_ROOT_VERIFIED"
                    if exact_residual <= EXACT_RESIDUAL_TOLERANCE_DEG + 1e-12
                    else "ROOT_OUTSIDE_EXACT_TOLERANCE"
                ),
            }
        )
    deduplicated: list[dict[str, object]] = []
    for root in sorted(roots, key=lambda value: value["datetime"]):
        if deduplicated and abs(
            (root["datetime"] - deduplicated[-1]["datetime"]).total_seconds()
        ) <= ROOT_TOLERANCE_SECONDS:
            if float(root["exact_residual_deg"]) < float(
                deduplicated[-1]["exact_residual_deg"]
            ):
                deduplicated[-1] = root
            continue
        deduplicated.append(root)
    return deduplicated


def _aspect_pass_identifier(
    prefix: str,
    target_day: date,
    body1: str,
    body2: str,
    aspect: str,
    anchor: datetime,
    pass_number: int,
) -> str:
    payload = "|".join(
        (
            prefix,
            target_day.isoformat(),
            body1,
            body2,
            aspect,
            _iso_utc(anchor),
            str(pass_number),
        )
    )
    return prefix + "_" + sha256(payload.encode("utf-8")).hexdigest()[:20].upper()


def _minimize_orb(
    start: datetime,
    end: datetime,
    orb_at: Callable[[datetime], float],
) -> datetime:
    left = start
    right = end
    for _ in range(55):
        if (right - left).total_seconds() <= ROOT_TOLERANCE_SECONDS:
            break
        third = (right - left) / 3
        first = left + third
        second = right - third
        if orb_at(first) <= orb_at(second):
            right = second
        else:
            left = first
    return (left + (right - left) / 2).replace(microsecond=0)


def _phase_from_orb_function(
    event_dt: datetime,
    current_orb: float,
    orb_at_datetime: Callable[[datetime], float],
) -> str:
    jd = jd_from_datetime(event_dt)

    def orb_at_jd(value: float) -> float:
        return orb_at_datetime(datetime.fromtimestamp((value - 2440587.5) * 86400.0, tz=UTC))

    return phase_from_local_orb(current_orb, orb_at_jd, jd)


def _tt_phase(
    event_dt: datetime,
    body1: str,
    body2: str,
    target: float,
    cache: PositionCache,
    current_orb: float,
) -> str:
    jd = jd_from_datetime(event_dt)

    def orb_at_jd(value: float) -> float:
        return abs(
            aspect_residual(
                cache.position(body1, value).longitude,
                cache.position(body2, value).longitude,
                target,
            )
        )

    return phase_from_local_orb(current_orb, orb_at_jd, jd)


def active_tt_aspects_at(event_dt: datetime, cache: PositionCache) -> tuple[list[dict[str, object]], int]:
    jd = jd_from_datetime(event_dt)
    rows: list[dict[str, object]] = []
    pair_search_count = 0
    for index, body1 in enumerate(TT_BODY_ORDER):
        for body2 in TT_BODY_ORDER[index + 1 :]:
            limit = context_orb_limit(body1, body2)
            if limit is None:
                continue
            pair_search_count += 1
            longitude1 = cache.position(body1, jd).longitude
            longitude2 = cache.position(body2, jd).longitude
            separation = canonical_separation(longitude1, longitude2)
            aspect, target = min(
                ASPECTS.items(),
                key=lambda item: (abs(separation - item[1]), item[1]),
            )
            orb = abs(separation - target)
            if orb > limit + 1e-12:
                continue
            phase = (
                "EXACT"
                if orb <= EXACT_RESIDUAL_TOLERANCE_DEG + 1e-12
                else _tt_phase(event_dt, body1, body2, target, cache, orb)
            )
            relative_speed = cache.position(body1, jd).speed - cache.position(body2, jd).speed
            rows.append(
                {
                    "body1": body1,
                    "body2": body2,
                    "aspect": aspect,
                    "target_degrees": target,
                    "orb_deg": orb,
                    "applying": phase == "APPLYING",
                    "exact": phase == "EXACT",
                    "separating": phase == "SEPARATING",
                    "phase": phase,
                    "orb_change_per_day": (
                        -abs(relative_speed) if phase == "APPLYING" else abs(relative_speed)
                    ),
                    "category": (
                        "outer"
                        if {body1, body2} & OUTER_BODIES
                        else "node"
                        if {body1, body2} & NODE_BODIES
                        else "moon"
                        if "Moon" in {body1, body2}
                        else "slow"
                        if {body1, body2} <= SLOW_BODIES
                        else "fast"
                    ),
                }
            )
    rows.sort(key=lambda row: (float(row["orb_deg"]), str(row["body1"]), str(row["body2"]), str(row["aspect"])))
    return rows, pair_search_count


def _outer_triangle_state(event_dt: datetime, cache: PositionCache) -> dict[str, object]:
    jd = jd_from_datetime(event_dt)
    legs = (
        ("Uranus", "Neptune", "SEXTILE", 60.0),
        ("Neptune", "Pluto", "SEXTILE", 60.0),
        ("Uranus", "Pluto", "TRINE", 120.0),
    )
    details: list[dict[str, object]] = []
    for body1, body2, aspect, target in legs:
        separation = canonical_separation(
            cache.position(body1, jd).longitude,
            cache.position(body2, jd).longitude,
        )
        orb = abs(separation - target)
        phase = _tt_phase(event_dt, body1, body2, target, cache, orb)
        details.append(
            {
                "body1": body1,
                "body2": body2,
                "aspect": aspect,
                "orb_deg": orb,
                "phase": phase,
            }
        )
    orbs = [float(row["orb_deg"]) for row in details]
    phases = [str(row["phase"]) for row in details]
    maximum = max(orbs)
    if maximum <= 0.5:
        band = "PEAK_0_5D"
    elif maximum <= 1.0:
        band = "EXTREME_1D"
    elif maximum <= 1.5:
        band = "VERY_TIGHT_1_5D"
    elif maximum <= 2.0:
        band = "TIGHT_2D"
    elif maximum <= 3.0:
        band = "WIDE_3D"
    else:
        band = "NONE"
    phase = (
        "EXACT"
        if any(value == "EXACT" for value in phases)
        else "APPROACHING"
        if all(value == "APPLYING" for value in phases)
        else "SEPARATING"
        if any(value == "SEPARATING" for value in phases)
        else "NONE"
    )
    return {
        "present": band != "NONE",
        "phase": phase,
        "tightness_band": band,
        "min_orb": min(orbs),
        "max_orb": maximum,
        "avg_orb": sum(orbs) / len(orbs),
        "detail": details,
    }


def _stack_max(values_by_body: dict[str, str]) -> tuple[int, str]:
    values = [value for value in values_by_body.values() if value]
    if not values:
        return 0, ""
    counts = Counter(values)
    canonical_order = [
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
    highest = max(counts.values())
    candidates = {value for value, count in counts.items() if count == highest}
    winner = next((value for value in canonical_order if value in candidates), sorted(candidates)[0])
    return highest, winner


def _event_depth_state(
    state: dict[str, object],
    tt_aspects: list[dict[str, object]],
    receiver_hits: list[dict[str, object]],
    triangle: dict[str, object],
) -> dict[str, object]:
    positions = state["positions"]
    rashi_count, rashi_sign = _stack_max(
        {body: str(positions[body]["sidereal_sign"]) for body in CLASSICAL_BODIES}
    )
    nakshatra_values = {
        body: str(positions[body]["nakshatra"]) for body in CLASSICAL_BODIES
    }
    nakshatra_count = max(Counter(nakshatra_values.values()).values()) if nakshatra_values else 0
    pada_values = {
        body: f"{positions[body]['nakshatra']}:{positions[body]['nakshatra_pada']}"
        for body in CLASSICAL_BODIES
    }
    pada_count = max(Counter(pada_values.values()).values()) if pada_values else 0
    navamsa_count, navamsa_sign = _stack_max(
        {body: str(positions[body]["navamsa_sign"]) for body in CLASSICAL_BODIES}
    )
    classical_longitudes = [
        float(positions[body]["sidereal_longitude"]) for body in CLASSICAL_BODIES
    ]
    pairwise = [
        _circular_distance(first, second)
        for index, first in enumerate(classical_longitudes)
        for second in classical_longitudes[index + 1 :]
    ]
    stack_counts = {
        threshold: sum(1 for value in pairwise if value <= threshold)
        for threshold in (0.25, 0.50, 1.00)
    }
    tight_tt_05 = sum(float(row["orb_deg"]) <= 0.5 for row in tt_aspects)
    tight_tt_10 = sum(float(row["orb_deg"]) <= 1.0 for row in tt_aspects)
    fast_to_slow = sum(
        float(row["orb_deg"]) <= 1.0
        and bool({str(row["body1"]), str(row["body2"])} & FAST_BODIES)
        and bool({str(row["body1"]), str(row["body2"])} & SLOW_BODIES)
        for row in tt_aspects
    )
    moon_node_distance = min(
        _circular_distance(
            float(positions["Moon"]["sidereal_longitude"]),
            float(positions[node]["sidereal_longitude"]),
        )
        for node in NODE_BODIES
    )
    dignity_values = {
        "EXALTED": 2.0,
        "OWN_SIGN": 1.25,
        "NEUTRAL": 0.0,
        "DEBILITATED": -2.0,
    }
    dignities = [
        dignity_values.get(str(positions[body]["dignity"]))
        for body in CLASSICAL_BODIES
    ]
    dignity_scores = [value for value in dignities if value is not None]
    dignity_component = (sum(dignity_scores) / len(dignity_scores)) if dignity_scores else 0.0
    detail_score = (
        min(rashi_count, 5) / 2.5
        + min(nakshatra_count, 5) / 2.5
        + min(pada_count, 4) / 2.0
        + min(stack_counts[1.0], 5) / 2.5
        + min(tight_tt_10, 8) / 4.0
        + min(len(receiver_hits), 10) / 5.0
        + (1.0 if triangle["tightness_band"] in {"PEAK_0_5D", "EXTREME_1D"} else 0.0)
        + dignity_component
    )
    return {
        "event_detail_depth_score_total": detail_score,
        "event_rashi_stack_max_count": rashi_count,
        "event_rashi_stack_max_sign": rashi_sign,
        "event_nakshatra_stack_max_count": nakshatra_count,
        "event_pada_stack_max_count": pada_count,
        "event_navamsa_stack_max_count": navamsa_count,
        "event_navamsa_stack_max_sign": navamsa_sign,
        "event_subdegree_stack_count_0p25": stack_counts[0.25],
        "event_subdegree_stack_count_0p50": stack_counts[0.50],
        "event_subdegree_stack_count_1p00": stack_counts[1.0],
        "event_tt_tight_count_0p50": tight_tt_05,
        "event_tt_tight_count_1p00": tight_tt_10,
        "event_fast_to_slow_tight_count_1p00": fast_to_slow,
        "event_moon_node_distance_deg": moon_node_distance,
    }


def _event_receiver_matrix_class(
    receiver_hits: list[dict[str, object]],
    tt_aspects: list[dict[str, object]],
    triangle: dict[str, object],
) -> str:
    receiver_active = bool(receiver_hits)
    slow_container = any(
        {str(row["body1"]), str(row["body2"])} <= SLOW_BODIES for row in tt_aspects
    )
    fast_trigger = any(
        bool({str(row["body1"]), str(row["body2"])} & FAST_BODIES)
        and bool({str(row["body1"]), str(row["body2"])} & SLOW_BODIES)
        for row in tt_aspects
    )
    mars_hits = [row for row in receiver_hits if row["transit_body"] == "Mars"]
    moon_hits = [row for row in receiver_hits if row["transit_body"] == "Moon"]
    fresh_mars = any(row["applying"] or row["exact"] for row in mars_hits)
    mars_releasing = bool(mars_hits) and all(row["separating"] for row in mars_hits)
    if not receiver_active and not slow_container and not fast_trigger:
        return "NO_GLOBAL_NO_RECEIVER"
    if receiver_active and mars_releasing:
        return "MARS_RELEASING_WITH_RECEIVER"
    if receiver_active and fresh_mars:
        return "FRESH_MARS_WITH_RECEIVER"
    if receiver_active and moon_hits and slow_container:
        return "MOON_RELEASE_WITH_RECEIVER"
    if receiver_active and triangle["present"]:
        return "RARE_CONTAINER_WITH_RECEIVER"
    if receiver_active and (slow_container or fast_trigger):
        return "GLOBAL_AND_RECEIVER"
    if receiver_active:
        return "RECEIVER_ONLY"
    return "GLOBAL_ONLY"


def _event_sequence_stage(
    receiver_hits: list[dict[str, object]],
    tt_aspects: list[dict[str, object]],
) -> str:
    active = [*receiver_hits, *tt_aspects]
    if not active:
        return "INACTIVE"
    if any(bool(row.get("exact")) for row in active):
        return "ACTIVATED"
    applying = sum(bool(row.get("applying")) for row in active)
    separating = sum(bool(row.get("separating")) for row in active)
    if applying and not separating:
        return "LOADING"
    if separating and not applying:
        return "RELEASING"
    if any(
        bool(row.get("applying"))
        and (
            str(row.get("transit_body", "")) in FAST_BODIES
            or str(row.get("body1", "")) in FAST_BODIES
            or str(row.get("body2", "")) in FAST_BODIES
        )
        for row in active
    ):
        return "ACTIVATED"
    return "RELEASING"


def _event_state_summary(
    event_dt: datetime,
    cache: PositionCache,
    natal_points: dict[str, dict[str, object]],
) -> dict[str, object]:
    state = _snapshot_state(event_dt, cache, natal_points, include_receivers=True)
    tt_aspects, tt_pair_search_count = active_tt_aspects_at(event_dt, cache)
    triangle = _outer_triangle_state(event_dt, cache)
    receiver_hits = state["receiver_hits"]
    depth = _event_depth_state(state, tt_aspects, receiver_hits, triangle)
    return {
        "state": state,
        "tt_aspects": tt_aspects,
        "tt_pair_search_count": tt_pair_search_count,
        "triangle": triangle,
        "receiver_matrix_class": _event_receiver_matrix_class(receiver_hits, tt_aspects, triangle),
        "sequence_stage": _event_sequence_stage(receiver_hits, tt_aspects),
        "depth": depth,
    }


def _build_search_windows(
    featured: pd.DataFrame,
    selected_dates: list[date],
) -> list[dict[str, object]]:
    regular_dates = sorted(
        date.fromisoformat(value)
        for value in featured.loc[
            (featured["clock"] >= time(9, 30)) & (featured["clock"] < time(16, 0)),
            "trading_date",
        ].unique()
    )
    windows: list[dict[str, object]] = []
    for day in selected_dates:
        previous = [value for value in regular_dates if value < day]
        if not previous:
            raise AllPlanetScanV2IntradayPriceValidationError(
                f"Intraday price file lacks a prior trading session for event warm-up: {day}"
            )
        previous_day = previous[-1]
        windows.append(
            {
                "target_trading_date": day.isoformat(),
                "window_start_et": datetime.combine(previous_day, time(16, 0), ET),
                "window_end_et": datetime.combine(day, time(16, 0), ET),
                "previous_trading_date": previous_day.isoformat(),
            }
        )
    return windows


def _event_identity(
    event_type: str,
    event_dt: datetime,
    body1: str,
    body2: str,
    aspect: str,
    aspect_pass_id: str = "",
) -> str:
    payload = "|".join(
        (event_type, _iso_utc(event_dt), body1, body2, aspect, aspect_pass_id)
    )
    return "APSIE_" + sha256(payload.encode("utf-8")).hexdigest()[:24].upper()


def _event_record(
    *,
    target_day: date,
    event_dt: datetime,
    event_type: str,
    body1: str,
    body2: str = "",
    aspect: str = "",
    aspect_system: str = "",
    orb_at_event: float | None = None,
    orb_before: float | None = None,
    orb_after: float | None = None,
    root_solver: str = "BISECTION",
    timing_status: str = "ROOT_SOLVED",
    aspect_pass_id: str = "",
    tn_aspect_pass_id: str = "",
    aspect_pass_status: str = "",
    minimum_residual_deg: float | None = None,
    exact_residual_deg: float | None = None,
    exact_solver_status: str = "",
) -> dict[str, object]:
    applying_before = (
        orb_before is not None
        and orb_at_event is not None
        and orb_before > orb_at_event + 1e-12
    )
    separating_after = (
        orb_after is not None
        and orb_at_event is not None
        and orb_after > orb_at_event + 1e-12
    )
    exact = event_type.endswith("_EXACT") or event_type in {"STATION_RETROGRADE", "STATION_DIRECT", "MOON_NODE_EXACT"}
    change_per_day = None
    if orb_before is not None and orb_after is not None:
        change_per_day = (orb_after - orb_before) * 43200.0
    return {
        "event_id": _event_identity(
            event_type,
            event_dt,
            body1,
            body2,
            aspect,
            tn_aspect_pass_id or aspect_pass_id,
        ),
        "event_time_et": _iso_et(event_dt),
        "event_time_utc": _iso_utc(event_dt),
        "target_trading_date": target_day.isoformat(),
        "market_phase": market_phase_for_event(event_dt.astimezone(ET), target_day),
        "body1": body1,
        "body2_or_natal_target": body2,
        "event_type": event_type,
        "aspect": aspect,
        "aspect_system": aspect_system,
        "orb_before_deg": orb_before,
        "orb_at_event_deg": orb_at_event,
        "orb_after_deg": orb_after,
        "applying_before": applying_before,
        "exact": exact,
        "separating_after": separating_after,
        "orb_change_per_day": change_per_day,
        "days_to_exact_before": 0.0 if exact else None,
        "days_since_exact_after": 0.0 if exact else None,
        "root_solver": root_solver,
        "root_tolerance_seconds": ROOT_TOLERANCE_SECONDS,
        "timing_exactness_status": timing_status,
        "aspect_pass_id": aspect_pass_id,
        "tn_aspect_pass_id": tn_aspect_pass_id,
        "aspect_pass_status": aspect_pass_status,
        "minimum_residual_deg": minimum_residual_deg,
        "exact_residual_deg": exact_residual_deg,
        "exact_solver_status": exact_solver_status,
        "classical_or_outer_overlay": (
            "OUTER_OVERLAY" if body1 in OUTER_BODIES or body2 in OUTER_BODIES else "CLASSICAL"
        ),
    }


def _orb_probe(
    event_dt: datetime,
    orb_at: Callable[[datetime], float],
    seconds: float = 1.0,
) -> tuple[float, float, float]:
    before = orb_at(event_dt - timedelta(seconds=seconds))
    current = orb_at(event_dt)
    after = orb_at(event_dt + timedelta(seconds=seconds))
    return before, current, after


def _deduplicate_events(rows: list[dict[str, object]]) -> list[dict[str, object]]:
    output: list[dict[str, object]] = []
    seen: set[str] = set()
    for row in sorted(
        rows,
        key=lambda value: (
            str(value["event_time_utc"]),
            str(value["event_type"]),
            str(value["body1"]),
            str(value["body2_or_natal_target"]),
            str(value["aspect"]),
        ),
    ):
        event_id = str(row["event_id"])
        if event_id in seen:
            continue
        seen.add(event_id)
        output.append(row)
    return output


def discover_intraday_events(
    cache: PositionCache,
    natal_points: dict[str, dict[str, object]],
    windows: list[dict[str, object]],
    progress_callback: Callable[[float, str], None] | None = None,
    cancel_checker: Callable[[], bool] | None = None,
    exact_solver_pass_audit: list[dict[str, object]] | None = None,
) -> list[dict[str, object]]:
    """Discover boundary, TT, and TN events with a coarse bracket and one-second roots."""

    events: list[dict[str, object]] = []
    for window_index, window in enumerate(windows):
        if cancel_checker is not None and cancel_checker():
            raise AllPlanetScanV2IntradayEventReactionError("Intraday event-reaction scan canceled.")
        target_day = date.fromisoformat(str(window["target_trading_date"]))
        times = _time_grid(window["window_start_et"], window["window_end_et"])
        states = [_event_state_summary(value, cache, natal_points) for value in times]
        tt_active_passes: dict[tuple[str, str, str], dict[str, object]] = {}
        tn_active_passes: dict[tuple[str, str, str], dict[str, object]] = {}
        tt_pass_numbers: Counter[tuple[str, str, str]] = Counter()
        tn_pass_numbers: Counter[tuple[str, str, str]] = Counter()
        for index in range(1, len(states)):
            previous = states[index - 1]
            current = states[index]
            previous_dt = times[index - 1]
            current_dt = times[index]

            for body in BODIES:
                for state_key, event_type in (
                    ("sidereal_sign", "SIGN_CHANGE"),
                    ("nakshatra", "NAKSHATRA_CHANGE"),
                    ("nakshatra_pada", "PADA_CHANGE"),
                    ("navamsa_sign", "NAVAMSA_CHANGE"),
                ):
                    old_value = previous["state"]["positions"][body][state_key]
                    new_value = current["state"]["positions"][body][state_key]
                    if old_value == new_value:
                        continue

                    def value_at(value: datetime, selected_body: str = body, selected_key: str = state_key) -> object:
                        longitude = cache.position(selected_body, jd_from_datetime(value)).sidereal_longitude
                        classified = _longitude_classification(longitude)
                        return {
                            "sidereal_sign": classified["sign"],
                            "nakshatra": classified["nakshatra"],
                            "nakshatra_pada": int(classified["nakshatra_pada"]),
                            "navamsa_sign": classified["navamsa_sign"],
                        }[selected_key]

                    event_dt = _bisect_transition(previous_dt, current_dt, value_at, old_value)
                    events.append(
                        _event_record(
                            target_day=target_day,
                            event_dt=event_dt,
                            event_type=event_type,
                            body1=body,
                            body2=f"{old_value}->{new_value}",
                            aspect_system="SIDEREAL_LAHIRI_BOUNDARY",
                        )
                    )

                old_gandanta = previous["state"]["positions"][body]["gandanta_state"]
                new_gandanta = current["state"]["positions"][body]["gandanta_state"]
                if old_gandanta != new_gandanta:
                    event_dt = _bisect_transition(
                        previous_dt,
                        current_dt,
                        lambda value, selected_body=body: _gandanta_state(
                            cache.position(selected_body, jd_from_datetime(value)).sidereal_longitude
                        ),
                        old_gandanta,
                    )
                    events.append(
                        _event_record(
                            target_day=target_day,
                            event_dt=event_dt,
                            event_type="GANDANTA_ENTER" if new_gandanta == "GANDANTA" else "GANDANTA_EXIT",
                            body1=body,
                            aspect_system="SIDEREAL_LAHIRI_BOUNDARY",
                        )
                    )

                if body in STATION_BODIES:
                    old_speed = float(previous["state"]["positions"][body]["speed"])
                    new_speed = float(current["state"]["positions"][body]["speed"])
                    if old_speed == 0.0 or new_speed == 0.0 or old_speed * new_speed < 0.0:
                        speed_at = lambda value, selected_body=body: cache.position(
                            selected_body, jd_from_datetime(value)
                        ).speed
                        event_dt = _bisect_numeric_root(previous_dt, current_dt, speed_at)
                        events.append(
                            _event_record(
                                target_day=target_day,
                                event_dt=event_dt,
                                event_type="STATION_RETROGRADE" if new_speed < 0 else "STATION_DIRECT",
                                body1=body,
                                aspect_system="MOTION_BOUNDARY",
                                orb_at_event=abs(speed_at(event_dt)),
                                orb_before=abs(speed_at(event_dt - timedelta(seconds=1))),
                                orb_after=abs(speed_at(event_dt + timedelta(seconds=1))),
                            )
                        )

                if body in COMBUSTION_APPLICABLE_BODIES:
                    old_state = previous["state"]["positions"][body]["combustion_state"]
                    new_state = current["state"]["positions"][body]["combustion_state"]
                    if old_state != new_state and ("CLEAR" in {old_state, new_state}):
                        def combustion_at(value: datetime, selected_body: str = body) -> str:
                            jd = jd_from_datetime(value)
                            distance = _circular_distance(
                                cache.position(selected_body, jd).sidereal_longitude,
                                cache.position("Sun", jd).sidereal_longitude,
                            )
                            return _combustion_state_for(selected_body, distance)

                        event_dt = _bisect_transition(
                            previous_dt, current_dt, combustion_at, old_state
                        )
                        events.append(
                            _event_record(
                                target_day=target_day,
                                event_dt=event_dt,
                                event_type="COMBUSTION_EXIT" if new_state == "CLEAR" else "COMBUSTION_ENTER",
                                body1=body,
                                body2=f"{old_state}->{new_state}",
                                aspect_system="SIDEREAL_SOLAR_DISTANCE",
                            )
                        )

            for state_key, event_type, body in (
                ("tithi_index", "TITHI_CHANGE", "Moon"),
                ("paksha", "PAKSHA_CHANGE", "Moon"),
                ("moon_phase_name", "MOON_PHASE_BOUNDARY", "Moon"),
                ("karana_index", "KARANA_CHANGE", "Moon"),
                ("nitya_yoga_index", "NITYA_YOGA_CHANGE", "Sun"),
            ):
                old_value = previous["state"]["panchanga"][state_key]
                new_value = current["state"]["panchanga"][state_key]
                if old_value == new_value:
                    continue

                def panchanga_at(value: datetime, selected_key: str = state_key) -> object:
                    return _snapshot_state(
                        value, cache, natal_points, include_receivers=False
                    )["panchanga"][selected_key]

                event_dt = _bisect_transition(previous_dt, current_dt, panchanga_at, old_value)
                events.append(
                    _event_record(
                        target_day=target_day,
                        event_dt=event_dt,
                        event_type=event_type,
                        body1=body,
                        body2=f"{old_value}->{new_value}",
                        aspect_system="PANCHANGA",
                    )
                )

            for pair_index, body1 in enumerate(TT_BODY_ORDER):
                for body2 in TT_BODY_ORDER[pair_index + 1 :]:
                    limit = context_orb_limit(body1, body2)
                    if limit is None:
                        continue
                    for aspect_name, target in ASPECTS.items():
                        key = (body1, body2, aspect_name)

                        def tt_residual(value: datetime, first=body1, second=body2, degrees=target) -> float:
                            jd = jd_from_datetime(value)
                            return aspect_residual(
                                cache.position(first, jd).longitude,
                                cache.position(second, jd).longitude,
                                degrees,
                            )

                        def tt_relative(value: datetime, first=body1, second=body2) -> float:
                            jd = jd_from_datetime(value)
                            return (
                                cache.position(first, jd).longitude
                                - cache.position(second, jd).longitude
                            ) % 360.0

                        old_residual = tt_residual(previous_dt)
                        new_residual = tt_residual(current_dt)
                        old_orb = abs(old_residual)
                        new_orb = abs(new_residual)
                        old_active = old_orb <= limit
                        new_active = new_orb <= limit
                        if old_active and key not in tt_active_passes:
                            tt_pass_numbers[key] += 1
                            tt_active_passes[key] = {
                                "pass_id": _aspect_pass_identifier(
                                    "TTAP",
                                    target_day,
                                    body1,
                                    body2,
                                    aspect_name,
                                    previous_dt,
                                    tt_pass_numbers[key],
                                ),
                                "entry_time_et": "",
                                "minimum_residual_deg": old_orb,
                                "exact_emitted": False,
                            }
                        if old_active != new_active:
                            threshold = lambda value, residual=tt_residual, orb_limit=limit: abs(
                                residual(value)
                            ) - orb_limit
                            event_dt = _bisect_numeric_root(previous_dt, current_dt, threshold)
                            orb_at = lambda value, residual=tt_residual: abs(residual(value))
                            before, current_orb, after = _orb_probe(event_dt, orb_at)
                            if new_active:
                                tt_pass_numbers[key] += 1
                                pass_id = _aspect_pass_identifier(
                                    "TTAP",
                                    target_day,
                                    body1,
                                    body2,
                                    aspect_name,
                                    event_dt,
                                    tt_pass_numbers[key],
                                )
                                tt_active_passes[key] = {
                                    "pass_id": pass_id,
                                    "entry_time_et": _iso_et(event_dt),
                                    "minimum_residual_deg": current_orb,
                                    "exact_emitted": False,
                                }
                            else:
                                pass_id = str(
                                    tt_active_passes.get(key, {}).get("pass_id", "")
                                )
                            events.append(
                                _event_record(
                                    target_day=target_day,
                                    event_dt=event_dt,
                                    event_type=(
                                        "TRANSIT_TO_TRANSIT_ENTER_ORB"
                                        if new_active
                                        else "TRANSIT_TO_TRANSIT_EXIT_ORB"
                                    ),
                                    body1=body1,
                                    body2=body2,
                                    aspect=aspect_name,
                                    aspect_system="TROPICAL_MAJOR_ASPECT",
                                    orb_at_event=current_orb,
                                    orb_before=before,
                                    orb_after=after,
                                    aspect_pass_id=pass_id,
                                    aspect_pass_status=(
                                        "PASS_ACTIVE"
                                        if new_active
                                        else "PASS_COMPLETE"
                                    ),
                                )
                            )
                            if not new_active:
                                completed = tt_active_passes.pop(key, None)
                                if (
                                    completed is not None
                                    and not bool(completed["exact_emitted"])
                                    and exact_solver_pass_audit is not None
                                ):
                                    exact_solver_pass_audit.append(
                                        {
                                            "aspect_system": "TT",
                                            "body1": body1,
                                            "body2_or_natal_target": body2,
                                            "aspect": aspect_name,
                                            "aspect_pass_id": pass_id,
                                            "entry_time_et": completed["entry_time_et"],
                                            "exact_time_et": "",
                                            "exit_time_et": _iso_et(event_dt),
                                            "minimum_residual_deg": completed[
                                                "minimum_residual_deg"
                                            ],
                                            "event_status": "NEAR_MISS_NO_EXACT",
                                            "explanation": (
                                                "Orb pass reversed or exited without crossing "
                                                "the selected exact branch."
                                            ),
                                        }
                                    )
                        active_pass = tt_active_passes.get(key)
                        if active_pass is not None:
                            active_pass["minimum_residual_deg"] = min(
                                float(active_pass["minimum_residual_deg"]),
                                old_orb,
                                new_orb,
                            )
                        for solved in solve_circular_aspect_exact_roots(
                            previous_dt,
                            current_dt,
                            tt_relative,
                            target,
                        ):
                            if solved["exact_solver_status"] != "EXACT_ROOT_VERIFIED":
                                continue
                            event_dt = solved["datetime"]
                            active_pass = tt_active_passes.get(key)
                            if active_pass is None or bool(active_pass["exact_emitted"]):
                                tt_pass_numbers[key] += 1
                                active_pass = {
                                    "pass_id": _aspect_pass_identifier(
                                        "TTAP",
                                        target_day,
                                        body1,
                                        body2,
                                        aspect_name,
                                        event_dt,
                                        tt_pass_numbers[key],
                                    ),
                                    "entry_time_et": "",
                                    "minimum_residual_deg": float(
                                        solved["exact_residual_deg"]
                                    ),
                                    "exact_emitted": False,
                                }
                                tt_active_passes[key] = active_pass
                            pass_id = str(active_pass["pass_id"])
                            orb_at = lambda value, residual=tt_residual: abs(residual(value))
                            before, current_orb, after = _orb_probe(event_dt, orb_at)
                            events.append(
                                _event_record(
                                    target_day=target_day,
                                    event_dt=event_dt,
                                    event_type="TRANSIT_TO_TRANSIT_EXACT",
                                    body1=body1,
                                    body2=body2,
                                    aspect=aspect_name,
                                    aspect_system="TROPICAL_MAJOR_ASPECT",
                                    orb_at_event=current_orb,
                                    orb_before=before,
                                    orb_after=after,
                                    root_solver="SIGNED_UNWRAPPED_BISECTION",
                                    aspect_pass_id=pass_id,
                                    aspect_pass_status="EXACT_EVENT_EMITTED",
                                    minimum_residual_deg=float(
                                        solved["exact_residual_deg"]
                                    ),
                                    exact_residual_deg=float(
                                        solved["exact_residual_deg"]
                                    ),
                                    exact_solver_status=str(
                                        solved["exact_solver_status"]
                                    ),
                                )
                            )
                            active_pass["exact_emitted"] = True
                            active_pass["minimum_residual_deg"] = min(
                                float(active_pass["minimum_residual_deg"]),
                                float(solved["exact_residual_deg"]),
                            )
                            if exact_solver_pass_audit is not None:
                                exact_solver_pass_audit.append(
                                    {
                                        "aspect_system": "TT",
                                        "body1": body1,
                                        "body2_or_natal_target": body2,
                                        "aspect": aspect_name,
                                        "aspect_pass_id": pass_id,
                                        "entry_time_et": active_pass[
                                            "entry_time_et"
                                        ],
                                        "exact_time_et": _iso_et(event_dt),
                                        "exit_time_et": "",
                                        "minimum_residual_deg": float(
                                            solved["exact_residual_deg"]
                                        ),
                                        "event_status": "EXACT_EVENT_EMITTED",
                                        "explanation": (
                                            "Signed unwrapped relative longitude crossed "
                                            "the selected exact branch."
                                        ),
                                    }
                                )

            previous_hits = {
                (str(row["transit_body"]), str(row["natal_target"]), str(row["aspect"])): row
                for row in previous["state"]["receiver_hits"]
            }
            current_hits = {
                (str(row["transit_body"]), str(row["natal_target"]), str(row["aspect"])): row
                for row in current["state"]["receiver_hits"]
            }
            for key in sorted(set(previous_hits) | set(current_hits)):
                old_hit = previous_hits.get(key)
                new_hit = current_hits.get(key)
                transit_body, natal_target, aspect_name = key
                hit = new_hit or old_hit
                target = float(ASPECTS[aspect_name])
                natal_longitude = float(natal_points[natal_target]["longitude"])

                def tn_residual(
                    value: datetime,
                    selected_body: str = transit_body,
                    longitude: float = natal_longitude,
                    degrees: float = target,
                ) -> float:
                    return aspect_residual(
                        cache.position(selected_body, jd_from_datetime(value)).sidereal_longitude,
                        longitude,
                        degrees,
                    )

                def tn_relative(
                    value: datetime,
                    selected_body: str = transit_body,
                    longitude: float = natal_longitude,
                ) -> float:
                    return (
                        cache.position(
                            selected_body, jd_from_datetime(value)
                        ).sidereal_longitude
                        - longitude
                    ) % 360.0

                old_orb = abs(tn_residual(previous_dt))
                new_orb = abs(tn_residual(current_dt))
                if old_hit is not None and key not in tn_active_passes:
                    tn_pass_numbers[key] += 1
                    tn_active_passes[key] = {
                        "pass_id": _aspect_pass_identifier(
                            "TNAP",
                            target_day,
                            transit_body,
                            natal_target,
                            aspect_name,
                            previous_dt,
                            tn_pass_numbers[key],
                        ),
                        "entry_time_et": "",
                        "minimum_residual_deg": old_orb,
                        "exact_emitted": False,
                    }

                if (old_hit is None) != (new_hit is None):
                    threshold = lambda value, residual=tn_residual: abs(residual(value)) - RECEIVER_HIT_ORB_DEGREES
                    event_dt = _bisect_numeric_root(previous_dt, current_dt, threshold)
                    orb_at = lambda value, residual=tn_residual: abs(residual(value))
                    before, current_orb, after = _orb_probe(event_dt, orb_at)
                    if new_hit is not None:
                        tn_pass_numbers[key] += 1
                        pass_id = _aspect_pass_identifier(
                            "TNAP",
                            target_day,
                            transit_body,
                            natal_target,
                            aspect_name,
                            event_dt,
                            tn_pass_numbers[key],
                        )
                        tn_active_passes[key] = {
                            "pass_id": pass_id,
                            "entry_time_et": _iso_et(event_dt),
                            "minimum_residual_deg": current_orb,
                            "exact_emitted": False,
                        }
                    else:
                        pass_id = str(
                            tn_active_passes.get(key, {}).get("pass_id", "")
                        )
                    events.append(
                        _event_record(
                            target_day=target_day,
                            event_dt=event_dt,
                            event_type=(
                                "TRANSIT_TO_NATAL_ENTER_ORB"
                                if new_hit is not None
                                else "TRANSIT_TO_NATAL_EXIT_ORB"
                            ),
                            body1=transit_body,
                            body2=natal_target,
                            aspect=aspect_name,
                            aspect_system="SIDEREAL_LAHIRI_NATAL_MAJOR_ASPECT",
                            orb_at_event=current_orb,
                            orb_before=before,
                            orb_after=after,
                            tn_aspect_pass_id=pass_id,
                            aspect_pass_status=(
                                "PASS_ACTIVE"
                                if new_hit is not None
                                else "PASS_COMPLETE"
                            ),
                        )
                    )
                    if new_hit is None:
                        completed = tn_active_passes.pop(key, None)
                        if (
                            completed is not None
                            and not bool(completed["exact_emitted"])
                            and exact_solver_pass_audit is not None
                        ):
                            exact_solver_pass_audit.append(
                                {
                                    "aspect_system": "TN",
                                    "body1": transit_body,
                                    "body2_or_natal_target": natal_target,
                                    "aspect": aspect_name,
                                    "aspect_pass_id": pass_id,
                                    "entry_time_et": completed["entry_time_et"],
                                    "exact_time_et": "",
                                    "exit_time_et": _iso_et(event_dt),
                                    "minimum_residual_deg": completed[
                                        "minimum_residual_deg"
                                    ],
                                    "event_status": "NEAR_MISS_NO_EXACT",
                                    "explanation": (
                                        "Natal orb pass reversed or exited without "
                                        "crossing the selected exact branch."
                                    ),
                                }
                            )
                active_pass = tn_active_passes.get(key)
                if active_pass is not None:
                    active_pass["minimum_residual_deg"] = min(
                        float(active_pass["minimum_residual_deg"]),
                        old_orb,
                        new_orb,
                    )
                if old_hit is not None or new_hit is not None:
                    for solved in solve_circular_aspect_exact_roots(
                        previous_dt,
                        current_dt,
                        tn_relative,
                        target,
                    ):
                        if solved["exact_solver_status"] != "EXACT_ROOT_VERIFIED":
                            continue
                        event_dt = solved["datetime"]
                        active_pass = tn_active_passes.get(key)
                        if active_pass is None or bool(active_pass["exact_emitted"]):
                            tn_pass_numbers[key] += 1
                            active_pass = {
                                "pass_id": _aspect_pass_identifier(
                                    "TNAP",
                                    target_day,
                                    transit_body,
                                    natal_target,
                                    aspect_name,
                                    event_dt,
                                    tn_pass_numbers[key],
                                ),
                                "entry_time_et": "",
                                "minimum_residual_deg": float(
                                    solved["exact_residual_deg"]
                                ),
                                "exact_emitted": False,
                            }
                            tn_active_passes[key] = active_pass
                        pass_id = str(active_pass["pass_id"])
                        orb_at = lambda value, residual=tn_residual: abs(residual(value))
                        before, current_orb, after = _orb_probe(event_dt, orb_at)
                        events.append(
                            _event_record(
                                target_day=target_day,
                                event_dt=event_dt,
                                event_type="TRANSIT_TO_NATAL_EXACT",
                                body1=transit_body,
                                body2=natal_target,
                                aspect=aspect_name,
                                aspect_system="SIDEREAL_LAHIRI_NATAL_MAJOR_ASPECT",
                                orb_at_event=current_orb,
                                orb_before=before,
                                orb_after=after,
                                root_solver="SIGNED_UNWRAPPED_BISECTION",
                                tn_aspect_pass_id=pass_id,
                                aspect_pass_status="EXACT_EVENT_EMITTED",
                                minimum_residual_deg=float(
                                    solved["exact_residual_deg"]
                                ),
                                exact_residual_deg=float(
                                    solved["exact_residual_deg"]
                                ),
                                exact_solver_status=str(
                                    solved["exact_solver_status"]
                                ),
                            )
                        )
                        active_pass["exact_emitted"] = True
                        active_pass["minimum_residual_deg"] = min(
                            float(active_pass["minimum_residual_deg"]),
                            float(solved["exact_residual_deg"]),
                        )
                        if exact_solver_pass_audit is not None:
                            exact_solver_pass_audit.append(
                                {
                                    "aspect_system": "TN",
                                    "body1": transit_body,
                                    "body2_or_natal_target": natal_target,
                                    "aspect": aspect_name,
                                    "aspect_pass_id": pass_id,
                                    "entry_time_et": active_pass["entry_time_et"],
                                    "exact_time_et": _iso_et(event_dt),
                                    "exit_time_et": "",
                                    "minimum_residual_deg": float(
                                        solved["exact_residual_deg"]
                                    ),
                                    "event_status": "EXACT_EVENT_EMITTED",
                                    "explanation": (
                                        "Signed unwrapped transit-to-natal residual "
                                        "crossed the selected exact branch."
                                    ),
                                }
                            )

            old_top = previous["state"]["top_receiver"]
            new_top = current["state"]["top_receiver"]
            old_identity = (
                None
                if old_top is None
                else (old_top["transit_body"], old_top["natal_target"])
            )
            new_identity = (
                None
                if new_top is None
                else (new_top["transit_body"], new_top["natal_target"])
            )
            if old_identity != new_identity and (old_top or new_top):
                hit = new_top or old_top
                events.append(
                    _event_record(
                        target_day=target_day,
                        event_dt=current_dt,
                        event_type="RECEIVER_TOP_CHANGE",
                        body1=str(hit["transit_body"]),
                        body2=str(hit["natal_target"]),
                        aspect=str(hit["aspect"]),
                        aspect_system="EVENT_TIME_RECEIVER_RANK",
                        orb_at_event=float(hit["orb_deg"]),
                        root_solver="COARSE_CHANGE_DETECTION",
                        timing_status="PROXY_ONLY",
                    )
                )
            if old_top and new_top and old_top["receiver_category"] != new_top["receiver_category"]:
                events.append(
                    _event_record(
                        target_day=target_day,
                        event_dt=current_dt,
                        event_type="RECEIVER_CATEGORY_CHANGE",
                        body1=str(new_top["transit_body"]),
                        body2=str(new_top["natal_target"]),
                        aspect=str(new_top["aspect"]),
                        aspect_system="EVENT_TIME_RECEIVER_RANK",
                        orb_at_event=float(new_top["orb_deg"]),
                        root_solver="COARSE_CHANGE_DETECTION",
                        timing_status="PROXY_ONLY",
                    )
                )
            if (
                old_top
                and new_top
                and old_identity == new_identity
                and old_top["phase"] != new_top["phase"]
            ):
                events.append(
                    _event_record(
                        target_day=target_day,
                        event_dt=current_dt,
                        event_type="RECEIVER_PHASE_CHANGE",
                        body1=str(new_top["transit_body"]),
                        body2=str(new_top["natal_target"]),
                        aspect=str(new_top["aspect"]),
                        aspect_system="EVENT_TIME_RECEIVER_PHASE",
                        orb_at_event=float(new_top["orb_deg"]),
                        root_solver="COARSE_CHANGE_DETECTION",
                        timing_status="PROXY_ONLY",
                    )
                )

            for previous_key, current_key, event_type in (
                (
                    previous["receiver_matrix_class"],
                    current["receiver_matrix_class"],
                    "RECEIVER_MATRIX_CLASS_CHANGE",
                ),
                (
                    previous["sequence_stage"],
                    current["sequence_stage"],
                    "SEQUENCE_STAGE_CHANGE",
                ),
                (
                    previous["triangle"]["phase"],
                    current["triangle"]["phase"],
                    "OUTER_TRIANGLE_PHASE_CHANGE",
                ),
            ):
                if previous_key != current_key:
                    events.append(
                        _event_record(
                            target_day=target_day,
                            event_dt=current_dt,
                            event_type=event_type,
                            body1="SYSTEM",
                            body2=f"{previous_key}->{current_key}",
                            aspect_system="EVENT_TIME_DERIVED_STATE",
                            root_solver="COARSE_CHANGE_DETECTION",
                            timing_status="PROXY_ONLY",
                        )
                    )

            previous_distance = min(
                _circular_distance(
                    float(previous["state"]["positions"]["Moon"]["sidereal_longitude"]),
                    float(previous["state"]["positions"][node]["sidereal_longitude"]),
                )
                for node in NODE_BODIES
            )
            current_distance = min(
                _circular_distance(
                    float(current["state"]["positions"]["Moon"]["sidereal_longitude"]),
                    float(current["state"]["positions"][node]["sidereal_longitude"]),
                )
                for node in NODE_BODIES
            )
            if (previous_distance <= 1.0) != (current_distance <= 1.0):
                nearest_node = min(
                    NODE_BODIES,
                    key=lambda node: _circular_distance(
                        float(current["state"]["positions"]["Moon"]["sidereal_longitude"]),
                        float(current["state"]["positions"][node]["sidereal_longitude"]),
                    ),
                )
                node_longitude = float(natal_points[nearest_node]["longitude"])

                def node_distance(value: datetime, selected_node: str = nearest_node) -> float:
                    jd = jd_from_datetime(value)
                    return _circular_distance(
                        cache.position("Moon", jd).sidereal_longitude,
                        cache.position(selected_node, jd).sidereal_longitude,
                    )

                event_dt = _bisect_numeric_root(
                    previous_dt,
                    current_dt,
                    lambda value: node_distance(value) - 1.0,
                )
                before, current_orb, after = _orb_probe(event_dt, node_distance)
                events.append(
                    _event_record(
                        target_day=target_day,
                        event_dt=event_dt,
                        event_type=(
                            "MOON_NODE_ENTER_TIGHT_ORB"
                            if current_distance <= 1.0
                            else "MOON_NODE_EXIT_TIGHT_ORB"
                        ),
                        body1="Moon",
                        body2=nearest_node,
                        aspect="CONJUNCTION_OR_OPPOSITION",
                        aspect_system="SIDEREAL_NODE_AXIS",
                        orb_at_event=current_orb,
                        orb_before=before,
                        orb_after=after,
                    )
                )

        if progress_callback is not None:
            progress_callback(
                (window_index + 1) / max(len(windows), 1),
                f"{target_day.isoformat()}: {len(events)} raw events discovered",
            )
    return _deduplicate_events(events)


def cluster_intraday_events(events: list[dict[str, object]]) -> list[dict[str, object]]:
    grouped: dict[str, list[dict[str, object]]] = defaultdict(list)
    for event in events:
        grouped[str(event["target_trading_date"])].append(event)
    clusters: list[dict[str, object]] = []
    for day in sorted(grouped):
        day_events = sorted(grouped[day], key=lambda row: str(row["event_time_utc"]))
        member_groups: list[list[dict[str, object]]] = []
        for event in day_events:
            event_dt = datetime.fromisoformat(str(event["event_time_utc"]).replace("Z", "+00:00"))
            if not member_groups:
                member_groups.append([event])
                continue
            previous_dt = datetime.fromisoformat(
                str(member_groups[-1][-1]["event_time_utc"]).replace("Z", "+00:00")
            )
            if event_dt - previous_dt <= timedelta(minutes=EVENT_CLUSTER_MINUTES):
                member_groups[-1].append(event)
            else:
                member_groups.append([event])

        for members in member_groups:
            start_dt = datetime.fromisoformat(str(members[0]["event_time_utc"]).replace("Z", "+00:00")).astimezone(ET)
            end_dt = datetime.fromisoformat(str(members[-1]["event_time_utc"]).replace("Z", "+00:00")).astimezone(ET)
            sorted_ids = sorted(str(member["event_id"]) for member in members)
            dedupe_key = "|".join(
                [day, _iso_et(start_dt), _iso_et(end_dt), *sorted_ids]
            )
            cluster_id = "APSIC_" + sha256(dedupe_key.encode("utf-8")).hexdigest()[:24].upper()
            bodies = {
                str(member["body1"])
                for member in members
                if str(member["body1"]) in set(BODIES)
            }
            body2_values = {
                str(member["body2_or_natal_target"])
                for member in members
                if str(member["body2_or_natal_target"]) in set(BODIES)
            }
            all_bodies = bodies | body2_values
            tt_members = [
                member
                for member in members
                if str(member["event_type"]).startswith("TRANSIT_TO_TRANSIT")
            ]
            tn_members = [
                member
                for member in members
                if str(member["event_type"]).startswith("TRANSIT_TO_NATAL")
            ]
            natal_types = [_natal_point_type(str(member["body2_or_natal_target"])) for member in tn_members]
            numeric_orbs = [
                value
                for value in (_safe_float(member.get("orb_at_event_deg")) for member in members)
                if value is not None
            ]
            clusters.append(
                {
                    "event_cluster_id": cluster_id,
                    "target_trading_date": day,
                    "event_cluster_start_et": _iso_et(start_dt),
                    "event_cluster_end_et": _iso_et(end_dt),
                    "cluster_duration_minutes": (end_dt - start_dt).total_seconds() / 60.0,
                    "cluster_member_count": len(members),
                    "cluster_members_json": _compact_json(members),
                    "cluster_member_ids_json": _compact_json(sorted_ids),
                    "classical_body_count": len(all_bodies & CLASSICAL_BODIES),
                    "outer_overlay_body_count": len(all_bodies & OUTER_BODIES),
                    "fast_body_count": len(all_bodies & FAST_BODIES),
                    "slow_body_count": len(all_bodies & SLOW_BODIES),
                    "Moon_present": _bool("Moon" in all_bodies),
                    "Mercury_present": _bool("Mercury" in all_bodies),
                    "Venus_present": _bool("Venus" in all_bodies),
                    "Mars_present": _bool("Mars" in all_bodies),
                    "Sun_present": _bool("Sun" in all_bodies),
                    "node_present": _bool(bool(all_bodies & NODE_BODIES)),
                    "outer_overlay_present": _bool(bool(all_bodies & OUTER_BODIES)),
                    "tt_event_count": len(tt_members),
                    "tn_event_count": len(tn_members),
                    "natal_angle_hit_present": _bool("ANGLE" in natal_types),
                    "natal_luminary_hit_present": _bool("LUMINARY" in natal_types),
                    "natal_node_hit_present": _bool("NODE" in natal_types),
                    "minimum_orb_deg": min(numeric_orbs) if numeric_orbs else None,
                    "applying_count": sum(bool(member.get("applying_before")) for member in members),
                    "exact_count": sum(bool(member.get("exact")) for member in members),
                    "separating_count": sum(bool(member.get("separating_after")) for member in members),
                    "market_phase": str(members[0]["market_phase"]),
                    "_event_time": start_dt,
                    "_members": members,
                }
            )
    identities = [str(row["event_cluster_id"]) for row in clusters]
    if len(identities) != len(set(identities)):
        raise AllPlanetScanV2IntradayEventReactionError("Duplicate event-cluster IDs were generated.")
    return clusters


def _slow_field_context(
    tt_aspects: list[dict[str, object]],
    triangle: dict[str, object],
) -> dict[str, object]:
    slow_aspects = [
        row
        for row in tt_aspects
        if {str(row["body1"]), str(row["body2"])} <= SLOW_BODIES
    ]
    return {
        "slow_container_present": bool(slow_aspects),
        "slow_aspect_count": len(slow_aspects),
        "outer_triangle_present": bool(triangle["present"]),
        "outer_triangle_tightness_band": triangle["tightness_band"],
    }


def _event_provenance() -> dict[str, str]:
    return {
        "event_all_graha_state_json": "EVENT_TIME_RECOMPUTED",
        "event_all_active_tt_aspects_json": "EVENT_TIME_RECOMPUTED",
        "event_all_active_tn_hits_json": "EVENT_TIME_RECOMPUTED",
        "event_top_receiver_body": "EVENT_TIME_RECOMPUTED",
        "event_top_receiver_target": "EVENT_TIME_RECOMPUTED",
        "event_top_receiver_category": "EVENT_TIME_RECOMPUTED",
        "event_top_receiver_orb": "EVENT_TIME_RECOMPUTED",
        "event_receiver_hit_count": "EVENT_TIME_RECOMPUTED",
        "event_receiver_matrix_class": "EVENT_TIME_RECOMPUTED",
        "event_sequence_stage": "EVENT_TIME_RECOMPUTED",
        "event_outer_triangle_phase": "EVENT_TIME_RECOMPUTED",
        "event_outer_triangle_orb": "EVENT_TIME_RECOMPUTED",
        "event_detail_depth_score_total": "EVENT_TIME_RECOMPUTED",
        "daily_1200_receiver_matrix_class": "DAILY_1200_CONTEXT",
        "daily_1200_sequence_stage": "DAILY_1200_CONTEXT",
        "daily_receiver_checkpoint_timeline_json": "CHECKPOINT_RECOMPUTED",
        "controller_before_event": "DERIVED_FROM_PRICE_PRE_EVENT",
        "control_score_before_event": "DERIVED_FROM_PRICE_PRE_EVENT",
        "returns_after_event": "DERIVED_FROM_PRICE_POST_EVENT",
        "chart_id": "STATIC_NATAL",
    }


def attach_event_time_state(
    clusters: list[dict[str, object]],
    cache: PositionCache,
    natal_points: dict[str, dict[str, object]],
    full_matrix_by_date: dict[str, dict[str, str]],
    full_matrix_path: Path,
    intraday_path: Path,
    registry_row: dict[str, str],
    progress_callback: Callable[[float, str], None] | None = None,
    cancel_checker: Callable[[], bool] | None = None,
) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    full_sha = _file_sha256(full_matrix_path)
    price_sha = _file_sha256(intraday_path)
    provenance = _event_provenance()
    for index, cluster in enumerate(clusters):
        if cancel_checker is not None and cancel_checker():
            raise AllPlanetScanV2IntradayEventReactionError("Intraday event-reaction scan canceled.")
        event_dt = cluster["_event_time"]
        summary = _event_state_summary(event_dt, cache, natal_points)
        state = summary["state"]
        receiver_hits = state["receiver_hits"]
        candidate_count = int(state["receiver_candidate_count"])
        if candidate_count != len(TRANSIT_BODY_ORDER) * len(RECEIVER_POINT_ORDER):
            raise AllPlanetScanV2IntradayEventReactionError(
                f"Incomplete event-time TN search at {event_dt}: {candidate_count}"
            )
        top = receiver_hits[0] if receiver_hits else None
        triangle = summary["triangle"]
        source = full_matrix_by_date.get(str(cluster["target_trading_date"]), {})
        slow_context = _slow_field_context(summary["tt_aspects"], triangle)
        row = {
            **{key: value for key, value in cluster.items() if not key.startswith("_")},
            "intraday_event_reaction_schema": INTRADAY_EVENT_REACTION_SCHEMA,
            "intraday_event_reaction_version": INTRADAY_EVENT_REACTION_VERSION,
            "chart_id": TARGET_CHART_ID,
            "natal_chart_datetime_et": (
                f"{registry_row['event_date']}T{registry_row['event_time_local']}[{registry_row['timezone']}]"
            ),
            "natal_chart_datetime_utc": registry_row["event_datetime_utc"],
            "natal_chart_timezone": registry_row["timezone"],
            "ayanamsha_name": registry_row["ayanamsha_name"],
            "ayanamsha_value": source.get("ayanamsha_value", ""),
            "node_type": registry_row["node_type"],
            "ephemeris_source": source.get("ephemeris_source", "Swiss Ephemeris"),
            "scanner_version": source.get("scanner_version", SCANNER_VERSION),
            "full_matrix_input_filename": full_matrix_path.name,
            "full_matrix_input_sha256": full_sha,
            "intraday_price_filename": intraday_path.name,
            "intraday_price_sha256": price_sha,
            "analysis_engine_version": ANALYSIS_ENGINE_VERSION,
            "event_engine_version": EVENT_ENGINE_VERSION,
            "receiver_engine_version": RECEIVER_ENGINE_VERSION,
            "bar_control_engine_version": BAR_CONTROL_ENGINE_VERSION,
            "null_test_version": NULL_TEST_VERSION,
            "event_all_graha_state_json": _compact_json(state["positions"]),
            "event_all_active_tt_aspects_json": _compact_json(summary["tt_aspects"]),
            "event_all_active_tn_hits_json": _compact_json(receiver_hits),
            "event_tn_candidate_search_count": candidate_count,
            "event_tt_pair_search_count": summary["tt_pair_search_count"],
            "event_top_receiver_body": "" if top is None else top["transit_body"],
            "event_top_receiver_target": "" if top is None else top["natal_target"],
            "event_top_receiver_aspect": "" if top is None else top["aspect"],
            "event_top_receiver_category": "" if top is None else top["receiver_category"],
            "event_top_receiver_orb": "" if top is None else top["orb_deg"],
            "event_top_receiver_phase": "" if top is None else top["phase"],
            "event_top_receiver_rank": "" if top is None else top["rank"],
            "event_receiver_hit_count": len(receiver_hits),
            "event_tight_receiver_count_0p25": sum(float(hit["orb_deg"]) <= 0.25 for hit in receiver_hits),
            "event_tight_receiver_count_0p50": sum(float(hit["orb_deg"]) <= 0.50 for hit in receiver_hits),
            "event_tight_receiver_count_1p00": sum(float(hit["orb_deg"]) <= 1.00 for hit in receiver_hits),
            "event_receiver_matrix_class": summary["receiver_matrix_class"],
            "event_sequence_stage": summary["sequence_stage"],
            "event_sequence_stage_unavailable_reason": "",
            "event_outer_triangle_present": _bool(triangle["present"]),
            "event_outer_triangle_phase": triangle["phase"],
            "event_outer_triangle_min_orb": triangle["min_orb"],
            "event_outer_triangle_max_orb": triangle["max_orb"],
            "event_outer_triangle_avg_orb": triangle["avg_orb"],
            "event_outer_triangle_detail_json": _compact_json(triangle["detail"]),
            "event_slow_field_context": _compact_json(slow_context),
            **summary["depth"],
            "event_panchanga_json": _compact_json(state["panchanga"]),
            "event_field_provenance_json": _compact_json(provenance),
            "field_time_scope_summary": "FULL_EVENT_TIME",
            "daily_1200_receiver_matrix_class": source.get("receiver_matrix_class", ""),
            "daily_1200_sequence_stage": source.get("sequence_stage", ""),
            "daily_1200_outer_triangle_phase": source.get("outer_triangle_phase", ""),
            "daily_1200_outer_triangle_orb": source.get("outer_triangle_max_orb", ""),
            "daily_1200_detail_depth_score_total": source.get("detail_depth_score_total", ""),
            "daily_1200_slow_field_context": _compact_json(
                {
                    "slow_container_present": _truth(source.get("slow_container_present", "")),
                    "rare_slow_container_present": _truth(source.get("rare_slow_container_present", "")),
                    "outer_triangle_tightness_band": source.get("outer_triangle_tightness_band", ""),
                }
            ),
            "tt_node_axis_coverage_status": "TT_NODE_AXIS_DEDUPED_VIA_RAHU",
            "relationship_status": "RELATIONSHIP_UNAVAILABLE",
        }
        rows.append(row)
        if progress_callback is not None and (
            index == len(clusters) - 1 or index % max(1, len(clusters) // 20) == 0
        ):
            progress_callback(
                (index + 1) / max(len(clusters), 1),
                f"{index + 1}/{len(clusters)} event-time receiver matrices",
            )
    return rows


def build_receiver_checkpoints(
    selected_dates: list[date],
    price_validation_rows: list[dict[str, object]],
    cache: PositionCache,
    natal_points: dict[str, dict[str, object]],
    event_rows: list[dict[str, object]],
) -> tuple[list[dict[str, object]], dict[str, str], dict[str, str]]:
    validation = {str(row["trading_date"]): row for row in price_validation_rows}
    audit_rows: list[dict[str, object]] = []
    timelines: dict[str, str] = {}
    persistence_by_day: dict[str, str] = {}
    event_tops_by_day: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    for row in event_rows:
        event_tops_by_day[str(row["target_trading_date"])].append(
            (
                str(row["event_top_receiver_body"]),
                str(row["event_top_receiver_target"]),
                str(row["event_top_receiver_category"]),
            )
        )

    for day in selected_dates:
        day_text = day.isoformat()
        coverage_end_text = str(validation[day_text].get("coverage_end_et", ""))
        coverage_end = (
            datetime.fromisoformat(coverage_end_text) if coverage_end_text else datetime.min.replace(tzinfo=ET)
        )
        day_rows: list[dict[str, object]] = []
        for checkpoint in CHECKPOINT_TIMES:
            checkpoint_dt = datetime.combine(day, checkpoint, ET)
            price_coverage_available = checkpoint_dt <= coverage_end
            hits, candidate_count = active_receiver_matrix_at(
                checkpoint_dt, cache, natal_points
            )
            top = hits[0] if hits else None
            checkpoint_row = {
                "trading_date": day_text,
                "checkpoint_time_et": _iso_et(checkpoint_dt),
                "checkpoint_available": "true",
                "checkpoint_price_coverage_available": _bool(
                    price_coverage_available
                ),
                "event_tn_candidate_search_count": candidate_count,
                "top_receiver_body": "" if top is None else top["transit_body"],
                "top_receiver_target": "" if top is None else top["natal_target"],
                "top_receiver_category": "" if top is None else top["receiver_category"],
                "top_receiver_aspect": "" if top is None else top["aspect"],
                "top_receiver_orb": "" if top is None else top["orb_deg"],
                "top_receiver_phase": "" if top is None else top["phase"],
                "all_hits_le_0p50_json": _compact_json(
                    [hit for hit in hits if float(hit["orb_deg"]) <= 0.5]
                ),
                "all_hits_le_1p00_json": _compact_json(hits),
            }
            day_rows.append(checkpoint_row)
            audit_rows.append(checkpoint_row)

        available_rows = day_rows
        identities = [
            (
                str(row["top_receiver_body"]),
                str(row["top_receiver_target"]),
                str(row["top_receiver_category"]),
            )
            for row in available_rows
            if row["top_receiver_body"]
        ]
        categories = [identity[2] for identity in identities]
        event_identities = [
            identity for identity in event_tops_by_day.get(day_text, []) if identity[0]
        ]
        if validation[day_text]["session_status"] == "PARTIAL_SESSION":
            persistence = "PARTIAL_SESSION_UNVERIFIED"
        elif identities and len(set(identities)) == 1:
            persistence = (
                "CONTINUOUS_EVENT_TIME_PERSISTENCE"
                if not event_identities or set(event_identities) <= {identities[0]}
                else "CHECKPOINT_ONLY_PERSISTENCE"
            )
        elif categories and len(set(categories)) == 1:
            persistence = "CATEGORY_PERSISTENCE"
        elif len(set(identities)) > 1:
            persistence = "RECEIVER_HANDOFF"
        else:
            persistence = "NO_PERSISTENCE"
        for row in day_rows:
            row["receiver_persistence_class"] = persistence
        timelines[day_text] = _compact_json(day_rows)
        persistence_by_day[day_text] = persistence
    return audit_rows, timelines, persistence_by_day


def build_daily_market_context(
    featured: pd.DataFrame,
    selected_dates: list[date],
    validation_rows: list[dict[str, object]],
    granularity: int,
) -> dict[str, dict[str, object]]:
    validation = {str(row["trading_date"]): row for row in validation_rows}
    regular_all = featured[
        (featured["clock"] >= time(9, 30)) & (featured["clock"] < time(16, 0))
    ]
    contexts: dict[str, dict[str, object]] = {}
    for day in selected_dates:
        day_text = day.isoformat()
        regular = regular_all[regular_all["trading_date"] == day_text]
        previous_rows = regular_all[regular_all["trading_date"] < day_text]
        previous_close = (
            None if previous_rows.empty else float(previous_rows.iloc[-1]["close"])
        )
        premarket_rows = featured[
            (featured["trading_date"] == day_text)
            & (featured["clock"] < time(9, 30))
            & (
                featured["timestamp_et"] + pd.Timedelta(minutes=granularity)
                <= datetime.combine(day, time(9, 30), ET)
            )
        ]
        premarket_last_price = (
            None if premarket_rows.empty else float(premarket_rows.iloc[-1]["close"])
        )
        premarket_indication = _pct(premarket_last_price, previous_close)
        if premarket_indication is None:
            premarket_label = "PREMARKET_UNAVAILABLE"
        elif premarket_indication >= 1.5:
            premarket_label = "PREMARKET_UP"
        elif premarket_indication <= -1.5:
            premarket_label = "PREMARKET_DOWN"
        else:
            premarket_label = "PREMARKET_NEUTRAL"
        if regular.empty:
            contexts[day_text] = {
                "previous_close": previous_close,
                "prior_cash_close": previous_close,
                "premarket_last_price": premarket_last_price,
                "premarket_indication_pct": premarket_indication,
                "premarket_label": premarket_label,
                "cash_open": None,
                "cash_session_open": None,
                "official_gap_pct": None,
                "official_gap_label": "",
                "opening_control_checkpoint_et": "",
                "opening_control_score": None,
                "opening_control_class": "",
                "opening_branch": "",
                "session_high": None,
                "session_low": None,
                "session_close": None,
                "gap_pct": None,
                "open_to_close_return_pct": None,
                "close_to_close_return_pct": None,
                "intraday_range_pct": None,
                "close_location_in_range": None,
                "high_time_et": "",
                "low_time_et": "",
                "bar_fight_type": "NO_REGULAR_SESSION",
                "opening_stance": "UNKNOWN",
            }
            continue
        cash_open = float(regular.iloc[0]["open"])
        session_close = float(regular.iloc[-1]["close"])
        session_high = float(regular["high"].max())
        session_low = float(regular["low"].min())
        high_row = regular.loc[regular["high"].idxmax()]
        low_row = regular.loc[regular["low"].idxmin()]
        gap = _pct(cash_open, previous_close)
        if gap is None:
            official_gap_label = ""
        elif gap >= 1.5:
            official_gap_label = "GAP_UP"
        elif gap <= -1.5:
            official_gap_label = "GAP_DOWN"
        else:
            official_gap_label = "NO_BIG_GAP"
        opening_bar_count = 15 if granularity == 1 else 3
        expected_opening_starts = {
            datetime.combine(day, time(9, 30), ET)
            + timedelta(minutes=granularity * index)
            for index in range(opening_bar_count)
        }
        actual_opening_starts = {
            value.to_pydatetime().replace(microsecond=0)
            for value in regular["timestamp_et"]
        }
        if expected_opening_starts <= actual_opening_starts:
            opening_start = max(expected_opening_starts)
            opening_row = regular[
                regular["timestamp_et"] == opening_start
            ].iloc[0]
            opening_control_score = int(float(opening_row["control_score"]))
            opening_control_class = _control_class(opening_control_score)
            opening_checkpoint = _iso_et(
                opening_row["timestamp_et"].to_pydatetime()
                + timedelta(minutes=granularity)
            )
        else:
            opening_control_score = None
            opening_control_class = ""
            opening_checkpoint = ""
        if not opening_control_class:
            opening_branch = ""
        elif official_gap_label == "GAP_UP":
            opening_branch = (
                "GAP_UP_CONTINUATION_CANDIDATE"
                if opening_control_class in {"BULL", "BULL_STRONG"}
                else "GAP_UP_FADE_CANDIDATE"
                if opening_control_class in {"BEAR", "BEAR_STRONG"}
                else "GAP_UP_UNRESOLVED"
            )
        elif official_gap_label == "GAP_DOWN":
            opening_branch = (
                "GAP_DOWN_CONTINUATION_CANDIDATE"
                if opening_control_class in {"BEAR", "BEAR_STRONG"}
                else "GAP_DOWN_REVERSAL_CANDIDATE"
                if opening_control_class in {"BULL", "BULL_STRONG"}
                else "GAP_DOWN_UNRESOLVED"
            )
        else:
            opening_branch = (
                "NO_GAP_BULL_CONTROL"
                if opening_control_class in {"BULL", "BULL_STRONG"}
                else "NO_GAP_BEAR_CONTROL"
                if opening_control_class in {"BEAR", "BEAR_STRONG"}
                else "NO_GAP_WAIT_FOR_FIRST_EVENT"
            )
        open_to_close = _pct(session_close, cash_open)
        close_to_close = _pct(session_close, previous_close)
        if gap is not None and gap >= 0.25:
            opening_stance = "GAP_UP"
        elif gap is not None and gap <= -0.25:
            opening_stance = "GAP_DOWN"
        else:
            opening_stance = "NO_MATERIAL_GAP"
        if open_to_close is None:
            fight = "UNRESOLVED"
        elif opening_stance == "GAP_UP":
            fight = (
                "GAP_UP_CONTINUATION"
                if open_to_close > 0.5
                else "GAP_UP_FADE"
                if open_to_close < -0.5
                else "GAP_UP_STALL"
            )
        elif opening_stance == "GAP_DOWN":
            fight = (
                "GAP_DOWN_REVERSAL"
                if open_to_close > 0.5
                else "GAP_DOWN_CONTINUATION"
                if open_to_close < -0.5
                else "GAP_DOWN_STALL"
            )
        else:
            fight = (
                "NO_GAP_UP_SESSION"
                if open_to_close > 0.5
                else "NO_GAP_DOWN_SESSION"
                if open_to_close < -0.5
                else "NO_GAP_SIDEWAYS"
            )
        contexts[day_text] = {
            "previous_close": previous_close,
            "prior_cash_close": previous_close,
            "premarket_last_price": premarket_last_price,
            "premarket_indication_pct": premarket_indication,
            "premarket_label": premarket_label,
            "cash_open": cash_open,
            "cash_session_open": cash_open,
            "official_gap_pct": gap,
            "official_gap_label": official_gap_label,
            "opening_control_checkpoint_et": opening_checkpoint,
            "opening_control_score": opening_control_score,
            "opening_control_class": opening_control_class,
            "opening_branch": opening_branch,
            "session_high": session_high,
            "session_low": session_low,
            "session_close": session_close,
            "gap_pct": gap,
            "open_to_close_return_pct": open_to_close,
            "close_to_close_return_pct": close_to_close,
            "intraday_range_pct": (
                (session_high / session_low - 1.0) * 100.0 if session_low else None
            ),
            "close_location_in_range": (
                (session_close - session_low) / (session_high - session_low)
                if session_high != session_low
                else 0.5
            ),
            "high_time_et": _iso_et(high_row["timestamp_et"].to_pydatetime()),
            "low_time_et": _iso_et(low_row["timestamp_et"].to_pydatetime()),
            "bar_fight_type": fight,
            "opening_stance": opening_stance,
            "session_status": validation[day_text]["session_status"],
        }
    return contexts


def _completed_bar_before(
    featured: pd.DataFrame,
    event_dt: datetime,
    granularity: int,
    regular_only: bool = False,
) -> pd.Series | None:
    eligible = featured[
        featured["timestamp_et"] + pd.Timedelta(minutes=granularity) <= event_dt
    ]
    if regular_only:
        eligible = eligible[
            (eligible["trading_date"] == event_dt.date().isoformat())
            & (eligible["clock"] >= time(9, 30))
            & (eligible["clock"] < time(16, 0))
        ]
    return None if eligible.empty else eligible.iloc[-1]


def _event_bar(
    featured: pd.DataFrame,
    event_dt: datetime,
    granularity: int,
) -> pd.Series | None:
    eligible = featured[
        (featured["timestamp_et"] <= event_dt)
        & (featured["timestamp_et"] + pd.Timedelta(minutes=granularity) > event_dt)
    ]
    return None if eligible.empty else eligible.iloc[-1]


def _completed_bar_at(
    featured: pd.DataFrame,
    target_dt: datetime,
    granularity: int,
) -> pd.Series | None:
    eligible = featured[
        featured["timestamp_et"] + pd.Timedelta(minutes=granularity) <= target_dt
    ]
    if eligible.empty:
        return None
    last = eligible.iloc[-1]
    if target_dt - last["timestamp_et"].to_pydatetime() > timedelta(minutes=granularity * 2):
        return None
    return last


def _completed_close_at(
    featured: pd.DataFrame,
    target_dt: datetime,
    granularity: int,
) -> float | None:
    last = _completed_bar_at(featured, target_dt, granularity)
    return None if last is None else float(last["close"])


def _controller_at(
    featured: pd.DataFrame,
    target_dt: datetime,
    granularity: int,
) -> str:
    bar = _completed_bar_before(featured, target_dt, granularity, regular_only=True)
    return "" if bar is None else str(bar["confirmed_control_state"])


def _market_pre_event_state(
    featured: pd.DataFrame,
    event_dt: datetime,
    granularity: int,
    target_day: date,
    daily_market_context: dict[str, object],
) -> dict[str, object]:
    regular_bar = _completed_bar_before(
        featured, event_dt, granularity, regular_only=True
    )
    actual_bar = _completed_bar_before(featured, event_dt, granularity)
    prior_cash_close = _safe_float(daily_market_context.get("prior_cash_close"))
    cash_session_open = _safe_float(daily_market_context.get("cash_session_open"))
    if actual_bar is None:
        actual_price = prior_cash_close
        actual_timestamp = ""
        actual_bar_start = ""
        actual_bar_end = ""
        source = (
            "PRIOR_CASH_CLOSE_FALLBACK"
            if prior_cash_close is not None
            else "UNAVAILABLE"
        )
    else:
        actual_price = float(actual_bar["close"])
        bar_start = actual_bar["timestamp_et"].to_pydatetime()
        actual_timestamp = _iso_et(bar_start + timedelta(minutes=granularity))
        actual_bar_start = _iso_et(bar_start)
        actual_bar_end = _iso_et(bar_start + timedelta(minutes=granularity))
        clock = bar_start.timetz().replace(tzinfo=None)
        if time(9, 30) <= clock < time(16, 0) and bar_start.date() == target_day:
            source = "REGULAR_SESSION_BAR"
        elif time(4, 0) <= clock < time(9, 30) and bar_start.date() == target_day:
            source = "PREMARKET_BAR"
        elif clock >= time(16, 0):
            source = "AFTER_HOURS_BAR"
        else:
            source = "OVERNIGHT_BAR"
    base_fields = {
        "price_before_event_actual": actual_price,
        "price_before_event_timestamp_et": actual_timestamp,
        "price_before_event_bar_start_et": actual_bar_start,
        "price_before_event_bar_end_et": actual_bar_end,
        "price_before_event_source": source,
        # Deprecated compatibility alias. It must remain identical to the actual denominator.
        "price_before_event": actual_price,
        "prior_cash_close": prior_cash_close,
        "cash_session_open": cash_session_open,
        "premarket_reaction_quality": (
            "OPENING_STANCE_ONLY"
            if source == "PRIOR_CASH_CLOSE_FALLBACK"
            else "CONTINUOUS_EXTENDED_HOURS"
            if source in {"PREMARKET_BAR", "AFTER_HOURS_BAR", "OVERNIGHT_BAR"}
            else "REGULAR_SESSION"
            if source == "REGULAR_SESSION_BAR"
            else "UNAVAILABLE"
        ),
    }
    if regular_bar is None:
        return {
            **base_fields,
            "controller_before_event": "",
            "control_score_before_event": None,
            "session_open": cash_session_open,
            "session_vwap_before_event": None,
            "EMA20_before_event": None,
            "EMA50_before_event": None,
            "rolling_30m_midpoint_before_event": None,
            "distance_from_open_before_event_pct": None,
            "distance_from_vwap_before_event_pct": None,
            "distance_from_session_high_before_event_pct": None,
            "distance_from_session_low_before_event_pct": None,
            "pre_event_30m_realized_volatility_pct": None,
        }
    close = float(regular_bar["close"])
    return {
        **base_fields,
        "controller_before_event": str(regular_bar["confirmed_control_state"]),
        "control_score_before_event": int(float(regular_bar["control_score"])),
        "session_open": _safe_float(regular_bar["session_open"]),
        "session_vwap_before_event": _safe_float(regular_bar["session_vwap"]),
        "EMA20_before_event": _safe_float(regular_bar["ema20"]),
        "EMA50_before_event": _safe_float(regular_bar["ema50"]),
        "rolling_30m_midpoint_before_event": _safe_float(regular_bar["rolling_30m_midpoint"]),
        "distance_from_open_before_event_pct": _pct(close, _safe_float(regular_bar["session_open"])),
        "distance_from_vwap_before_event_pct": _pct(close, _safe_float(regular_bar["session_vwap"])),
        "distance_from_session_high_before_event_pct": _pct(
            close, _safe_float(regular_bar["session_high_so_far"])
        ),
        "distance_from_session_low_before_event_pct": _pct(
            close, _safe_float(regular_bar["session_low_so_far"])
        ),
        "pre_event_30m_realized_volatility_pct": _safe_float(
            regular_bar["pre_event_30m_vol_pct"]
        ),
    }


def _reaction_window(
    featured: pd.DataFrame,
    event_dt: datetime,
    horizon_minutes: int,
) -> pd.DataFrame:
    return featured[
        (featured["timestamp_et"] >= event_dt)
        & (featured["timestamp_et"] < event_dt + timedelta(minutes=horizon_minutes))
    ]


def _ceil_to_bar_start(value: datetime, granularity: int) -> datetime:
    midnight = datetime.combine(value.date(), time(0, 0), ET)
    elapsed = (value - midnight).total_seconds() / 60.0
    bucket = math.ceil(elapsed / granularity - 1e-12) * granularity
    return midnight + timedelta(minutes=bucket)


def _as_et_datetime(value: datetime | str) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=ET)
    return parsed.astimezone(ET)


def _sorted_path_reasons(values: Iterable[str]) -> list[str]:
    return sorted(
        set(values),
        key=lambda value: (PATH_REASON_PRIORITY.get(value, len(PATH_REASON_ORDER)), value),
    )


def _expected_path_bar_starts(
    path_start: datetime,
    path_end: datetime,
    granularity: int,
) -> list[datetime]:
    expected: list[datetime] = []
    cursor = _ceil_to_bar_start(path_start, granularity)
    while cursor < path_end:
        expected.append(cursor)
        cursor += timedelta(minutes=granularity)
    return expected


def audit_reaction_path_coverage(
    *,
    event_cluster_id: str,
    path_start_et: datetime | str,
    path_end_et: datetime | str,
    reaction_horizon: str,
    bar_interval_minutes: int,
    bar_timestamp_semantics: str,
    actual_bar_timestamps: Iterable[datetime],
    expected_market_schedule: Iterable[date | str],
    source_supported_market_phases: Iterable[str],
    source_coverage_start_et: datetime | str,
    source_coverage_end_et: datetime | str,
    known_source_gaps: Iterable[dict[str, object]],
    session_status: str,
    endpoint_available: bool,
    endpoint_return_available: bool,
    endpoint_bar_start_et: datetime | str | None = None,
    endpoint_bar_end_et: datetime | str | None = None,
    target_trading_date: date | str | None = None,
) -> dict[str, object]:
    """Classify path coverage without changing endpoint-return arithmetic."""

    try:
        path_start = _as_et_datetime(path_start_et).replace(microsecond=0)
    except (TypeError, ValueError):
        return {
            "horizon": reaction_horizon,
            "status": "UNAVAILABLE",
            "reason_codes": ["INVALID_EVENT_TIME"],
            "gap_ids": [],
            "path_start_et": "",
            "path_end_et": "",
            "expected_bar_count": 0,
            "observed_bar_count": 0,
            "missing_bar_count": 0,
            "first_missing_bar_et": None,
            "last_missing_bar_et": None,
            "endpoint_available": False,
            "endpoint_return_available": False,
            "mfe_mae_available": False,
            "reaction_endpoint_bar_start_et": None,
            "reaction_endpoint_bar_end_et": None,
            "event_cluster_id": event_cluster_id,
        }
    try:
        path_end = _as_et_datetime(path_end_et).replace(microsecond=0)
    except (TypeError, ValueError):
        return {
            "horizon": reaction_horizon,
            "status": "UNAVAILABLE",
            "reason_codes": ["INVALID_ENDPOINT_TIME"],
            "gap_ids": [],
            "path_start_et": _iso_et(path_start),
            "path_end_et": "",
            "expected_bar_count": 0,
            "observed_bar_count": 0,
            "missing_bar_count": 0,
            "first_missing_bar_et": None,
            "last_missing_bar_et": None,
            "endpoint_available": False,
            "endpoint_return_available": False,
            "mfe_mae_available": False,
            "reaction_endpoint_bar_start_et": None,
            "reaction_endpoint_bar_end_et": None,
            "event_cluster_id": event_cluster_id,
        }
    if path_end <= path_start:
        return {
            "horizon": reaction_horizon,
            "status": "NOT_APPLICABLE",
            "reason_codes": [],
            "gap_ids": [],
            "path_start_et": _iso_et(path_start),
            "path_end_et": _iso_et(path_end),
            "expected_bar_count": 0,
            "observed_bar_count": 0,
            "missing_bar_count": 0,
            "first_missing_bar_et": None,
            "last_missing_bar_et": None,
            "endpoint_available": False,
            "endpoint_return_available": False,
            "mfe_mae_available": False,
            "reaction_endpoint_bar_start_et": None,
            "reaction_endpoint_bar_end_et": None,
            "event_cluster_id": event_cluster_id,
        }

    if bar_timestamp_semantics not in BAR_TIMESTAMP_SEMANTICS:
        raise AllPlanetScanV2IntradayPriceValidationError(
            f"Unsupported bar timestamp semantics: {bar_timestamp_semantics}"
        )
    granularity = int(bar_interval_minutes)
    actual = {
        _bar_start_from_timestamp(
            _as_et_datetime(value).replace(microsecond=0),
            granularity,
            bar_timestamp_semantics,
        )
        for value in actual_bar_timestamps
    }
    schedule_dates = {
        value.isoformat() if isinstance(value, date) else str(value)
        for value in expected_market_schedule
    }
    supported = set(source_supported_market_phases)
    coverage_start = _as_et_datetime(source_coverage_start_et).replace(microsecond=0)
    coverage_end = _as_et_datetime(source_coverage_end_et).replace(microsecond=0)
    target_day = (
        None
        if target_trading_date in (None, "")
        else target_trading_date
        if isinstance(target_trading_date, date)
        else date.fromisoformat(str(target_trading_date))
    )
    expected = _expected_path_bar_starts(path_start, path_end, granularity)
    missing = [stamp for stamp in expected if stamp not in actual]
    reasons: list[str] = []
    gap_ids: set[str] = set()
    parsed_gaps: list[tuple[str, datetime, datetime]] = []
    for gap in known_source_gaps:
        try:
            parsed_gaps.append(
                (
                    str(gap["gap_id"]),
                    _as_et_datetime(str(gap["gap_start_et"])),
                    _as_et_datetime(str(gap["gap_end_et"])),
                )
            )
        except (KeyError, TypeError, ValueError):
            continue

    for stamp in missing:
        bar_end = stamp + timedelta(minutes=granularity)
        phase = _source_phase_for_bar_start(stamp)
        if bar_end <= coverage_start:
            reasons.append("SOURCE_COVERAGE_NOT_STARTED")
            continue
        if stamp >= coverage_end:
            reasons.append("SOURCE_COVERAGE_ENDED")
            if (
                session_status == "PARTIAL_SESSION"
                and target_day is not None
                and stamp.date() == target_day
                and phase == "REGULAR_SESSION"
            ):
                reasons.append("PARTIAL_SESSION_CUTOFF")
            continue
        if stamp.weekday() >= 5:
            reasons.append("MARKET_CLOSED_INTERVAL")
            continue
        if phase is None:
            reasons.append("UNSUPPORTED_SOURCE_PHASE")
            continue
        if phase == "REGULAR_SESSION" and stamp.date().isoformat() not in schedule_dates:
            reasons.append("MARKET_CLOSED_INTERVAL")
            continue
        if phase not in supported:
            reasons.append(
                "NO_EXTENDED_HOURS_SOURCE"
                if phase in {"PREMARKET", "AFTER_HOURS"}
                else "UNSUPPORTED_SOURCE_PHASE"
            )
            continue
        matched_gap = False
        for gap_id, gap_start, gap_end in parsed_gaps:
            if gap_start < bar_end and gap_end > stamp:
                gap_ids.add(gap_id)
                matched_gap = True
        if matched_gap:
            reasons.append("KNOWN_SOURCE_GAP")
        elif (
            session_status == "PARTIAL_SESSION"
            and target_day is not None
            and stamp.date() == target_day
            and phase == "REGULAR_SESSION"
        ):
            reasons.append("PARTIAL_SESSION_CUTOFF")
        else:
            reasons.append("INTERNAL_MISSING_BARS_OTHER")

    if not endpoint_available:
        reasons.append(
            "NEXT_SESSION_OPEN_UNAVAILABLE"
            if reaction_horizon == "next_open"
            else "REACTION_ENDPOINT_UNAVAILABLE"
        )
        if path_end > coverage_end:
            reasons.append("SOURCE_COVERAGE_ENDED")
        if session_status == "PARTIAL_SESSION" and target_day is not None:
            reasons.append("PARTIAL_SESSION_CUTOFF")

    ordered_reasons = _sorted_path_reasons(reasons)
    unavailable_reasons = {
        "SOURCE_COVERAGE_NOT_STARTED",
        "SOURCE_COVERAGE_ENDED",
        "PARTIAL_SESSION_CUTOFF",
        "UNSUPPORTED_SOURCE_PHASE",
        "MARKET_CLOSED_INTERVAL",
        "REACTION_ENDPOINT_UNAVAILABLE",
        "NEXT_SESSION_OPEN_UNAVAILABLE",
        "NO_EXTENDED_HOURS_SOURCE",
        "INVALID_EVENT_TIME",
        "INVALID_ENDPOINT_TIME",
    }
    if any(reason in unavailable_reasons for reason in ordered_reasons):
        status = "UNAVAILABLE"
    elif ordered_reasons:
        status = "INCOMPLETE"
    elif endpoint_available:
        status = "COMPLETE"
    else:
        status = "UNAVAILABLE"
    observed = len(expected) - len(missing)
    endpoint_start = (
        None
        if endpoint_bar_start_et in (None, "")
        else _iso_et(_as_et_datetime(endpoint_bar_start_et))
    )
    endpoint_end = (
        None
        if endpoint_bar_end_et in (None, "")
        else _iso_et(_as_et_datetime(endpoint_bar_end_et))
    )
    return {
        "horizon": reaction_horizon,
        "status": status,
        "reason_codes": ordered_reasons,
        "gap_ids": sorted(gap_ids),
        "path_start_et": _iso_et(path_start),
        "path_end_et": _iso_et(path_end),
        "expected_bar_count": len(expected),
        "observed_bar_count": observed,
        "missing_bar_count": len(missing),
        "first_missing_bar_et": None if not missing else _iso_et(min(missing)),
        "last_missing_bar_et": None if not missing else _iso_et(max(missing)),
        "endpoint_available": bool(endpoint_available),
        "endpoint_return_available": bool(endpoint_return_available),
        "mfe_mae_available": status == "COMPLETE" and bool(endpoint_available),
        "reaction_endpoint_bar_start_et": endpoint_start,
        "reaction_endpoint_bar_end_et": endpoint_end,
        "event_cluster_id": event_cluster_id,
    }


def _reaction_path_complete(
    featured: pd.DataFrame,
    event_dt: datetime,
    end_dt: datetime,
    granularity: int,
) -> bool:
    if end_dt <= event_dt:
        return True
    cursor = _ceil_to_bar_start(event_dt, granularity)
    expected: set[datetime] = set()
    while cursor < end_dt:
        expected.add(cursor)
        cursor += timedelta(minutes=granularity)
    actual = {
        value.to_pydatetime().replace(microsecond=0)
        for value in featured.loc[
            (featured["timestamp_et"] >= _ceil_to_bar_start(event_dt, granularity))
            & (featured["timestamp_et"] < end_dt),
            "timestamp_et",
        ]
    }
    return bool(expected) and expected <= actual


def _reaction_metrics(
    featured: pd.DataFrame,
    event_dt: datetime,
    target_day: date,
    granularity: int,
    session_status: str,
    premarket_available: bool,
    daily_market_context: dict[str, object],
    extended_hours_volume_status: str = "",
    *,
    event_cluster_id: str = "",
    bar_timestamp_semantics: str = "BAR_START",
    actual_bar_timestamps: Iterable[datetime] = (),
    expected_market_schedule: Iterable[date | str] = (),
    source_supported_market_phases: Iterable[str] = (),
    source_coverage_start_et: datetime | str | None = None,
    source_coverage_end_et: datetime | str | None = None,
    known_source_gaps: Iterable[dict[str, object]] = (),
) -> dict[str, object]:
    phase = market_phase_for_event(event_dt, target_day)
    pre_event = _market_pre_event_state(
        featured,
        event_dt,
        granularity,
        target_day,
        daily_market_context,
    )
    before_regular = _completed_bar_before(
        featured, event_dt, granularity, regular_only=True
    )
    if phase in {"OVERNIGHT", "WEEKEND_PRIOR", "AFTER_CLOSE_PRIOR", "PREMARKET"} and not premarket_available:
        return {
            **pre_event,
            "reaction_availability_reason": "PRICE_REACTION_UNAVAILABLE_BEFORE_OPEN",
        }
    base = _safe_float(pre_event.get("price_before_event_actual"))
    if base is None:
        return {
            **pre_event,
            "reaction_availability_reason": "NO_COMPLETED_BAR_BEFORE_EVENT",
        }

    event_bar = _event_bar(featured, event_dt, granularity)
    close_dt = datetime.combine(target_day, time(16, 0), ET)
    regular = featured[
        (featured["trading_date"] == target_day.isoformat())
        & (featured["clock"] >= time(9, 30))
        & (featured["clock"] < time(16, 0))
    ]
    session_complete = session_status == "COMPLETE_SESSION"
    next_regular = featured[
        (featured["trading_date"] > target_day.isoformat())
        & (featured["clock"] >= time(9, 30))
        & (
            featured["clock"]
            < (
                datetime.combine(target_day, time(9, 30), ET)
                + timedelta(minutes=granularity)
            ).time()
        )
    ]
    endpoint_targets = {
        label: event_dt + timedelta(minutes=minutes)
        for label, minutes in (("5m", 5), ("15m", 15), ("30m", 30), ("60m", 60))
    }
    endpoint_bars = {
        label: _completed_bar_at(featured, target, granularity)
        for label, target in endpoint_targets.items()
    }
    endpoint_closes = {
        label: None if bar is None else float(bar["close"])
        for label, bar in endpoint_bars.items()
    }
    to_close_bar = (
        regular.iloc[-1]
        if session_complete and not regular.empty and event_dt <= close_dt
        else None
    )
    next_open_bar = None if next_regular.empty else next_regular.iloc[0]
    coverage_start = (
        source_coverage_start_et
        if source_coverage_start_et is not None
        else featured.iloc[0]["timestamp_et"].to_pydatetime()
    )
    coverage_end = (
        source_coverage_end_et
        if source_coverage_end_et is not None
        else featured.iloc[-1]["timestamp_et"].to_pydatetime()
        + timedelta(minutes=granularity)
    )
    actual_timestamps = (
        list(actual_bar_timestamps)
        if actual_bar_timestamps
        else [value.to_pydatetime() for value in featured["timestamp_et"]]
    )
    schedule = (
        list(expected_market_schedule)
        if expected_market_schedule
        else sorted(featured["trading_date"].unique())
    )
    supported_phases = (
        list(source_supported_market_phases)
        if source_supported_market_phases
        else _source_supported_market_phases(featured)
    )
    metrics: dict[str, object] = {
        **pre_event,
        "bar_timestamp_semantics": bar_timestamp_semantics,
        "source_supported_market_phases_json": _compact_json(
            sorted(supported_phases)
        ),
        "event_bar_start_et": "" if event_bar is None else _iso_et(event_bar["timestamp_et"].to_pydatetime()),
        "event_bar_end_et": (
            ""
            if event_bar is None
            else _iso_et(
                event_bar["timestamp_et"].to_pydatetime()
                + timedelta(minutes=granularity)
            )
        ),
        "event_inside_bar": _bool(event_bar is not None),
        "same_bar_control_flip_ambiguity": _bool(
            granularity == 5
            and event_bar is not None
            and str(event_bar.get("control_flip", "")) != ""
        ),
        "return_event_to_5m_pct": _pct(
            endpoint_closes["5m"],
            base,
        ),
        "return_event_to_15m_pct": _pct(
            endpoint_closes["15m"],
            base,
        ),
        "return_event_to_30m_pct": _pct(
            endpoint_closes["30m"],
            base,
        ),
        "return_event_to_60m_pct": _pct(
            endpoint_closes["60m"],
            base,
        ),
        "return_event_to_close_pct": (
            _pct(float(regular.iloc[-1]["close"]), base)
            if session_complete and not regular.empty and event_dt <= close_dt
            else None
        ),
        "return_event_to_next_open_pct": (
            None
            if next_regular.empty
            else _pct(float(next_regular.iloc[0]["open"]), base)
        ),
        "controller_after_15m": _controller_at(
            featured, event_dt + timedelta(minutes=15), granularity
        ),
        "controller_after_30m": _controller_at(
            featured, event_dt + timedelta(minutes=30), granularity
        ),
        "controller_after_60m": _controller_at(
            featured, event_dt + timedelta(minutes=60), granularity
        ),
        "controller_at_close": (
            _controller_at(featured, close_dt, granularity) if session_complete else ""
        ),
        "volume_event_bar": None if event_bar is None else float(event_bar["volume"]),
        "extended_hours_volume_status": extended_hours_volume_status,
    }
    coverage_records: list[dict[str, object]] = []
    for label, target in endpoint_targets.items():
        endpoint_bar = endpoint_bars[label]
        coverage_records.append(
            audit_reaction_path_coverage(
                event_cluster_id=event_cluster_id,
                path_start_et=event_dt,
                path_end_et=target,
                reaction_horizon=label,
                bar_interval_minutes=granularity,
                bar_timestamp_semantics=bar_timestamp_semantics,
                actual_bar_timestamps=actual_timestamps,
                expected_market_schedule=schedule,
                source_supported_market_phases=supported_phases,
                source_coverage_start_et=coverage_start,
                source_coverage_end_et=coverage_end,
                known_source_gaps=known_source_gaps,
                session_status=session_status,
                endpoint_available=endpoint_bar is not None,
                endpoint_return_available=metrics[f"return_event_to_{label}_pct"]
                is not None,
                endpoint_bar_start_et=(
                    None
                    if endpoint_bar is None
                    else endpoint_bar["timestamp_et"].to_pydatetime()
                ),
                endpoint_bar_end_et=(
                    None
                    if endpoint_bar is None
                    else endpoint_bar["timestamp_et"].to_pydatetime()
                    + timedelta(minutes=granularity)
                ),
                target_trading_date=target_day,
            )
        )
    coverage_records.append(
        audit_reaction_path_coverage(
            event_cluster_id=event_cluster_id,
            path_start_et=event_dt,
            path_end_et=close_dt,
            reaction_horizon="to_close",
            bar_interval_minutes=granularity,
            bar_timestamp_semantics=bar_timestamp_semantics,
            actual_bar_timestamps=actual_timestamps,
            expected_market_schedule=schedule,
            source_supported_market_phases=supported_phases,
            source_coverage_start_et=coverage_start,
            source_coverage_end_et=coverage_end,
            known_source_gaps=known_source_gaps,
            session_status=session_status,
            endpoint_available=to_close_bar is not None,
            endpoint_return_available=metrics["return_event_to_close_pct"] is not None,
            endpoint_bar_start_et=(
                None
                if to_close_bar is None
                else to_close_bar["timestamp_et"].to_pydatetime()
            ),
            endpoint_bar_end_et=(
                None
                if to_close_bar is None
                else to_close_bar["timestamp_et"].to_pydatetime()
                + timedelta(minutes=granularity)
            ),
            target_trading_date=target_day,
        )
    )
    next_open_path_start = (
        _as_et_datetime(coverage_end)
        if next_open_bar is None
        else next_open_bar["timestamp_et"].to_pydatetime()
    )
    next_open_path_end = next_open_path_start + timedelta(minutes=granularity)
    coverage_records.append(
        audit_reaction_path_coverage(
            event_cluster_id=event_cluster_id,
            path_start_et=next_open_path_start,
            path_end_et=next_open_path_end,
            reaction_horizon="next_open",
            bar_interval_minutes=granularity,
            bar_timestamp_semantics=bar_timestamp_semantics,
            actual_bar_timestamps=actual_timestamps,
            expected_market_schedule=schedule,
            source_supported_market_phases=supported_phases,
            source_coverage_start_et=coverage_start,
            source_coverage_end_et=coverage_end,
            known_source_gaps=known_source_gaps,
            session_status=session_status,
            endpoint_available=next_open_bar is not None,
            endpoint_return_available=metrics["return_event_to_next_open_pct"]
            is not None,
            endpoint_bar_start_et=(
                None
                if next_open_bar is None
                else next_open_bar["timestamp_et"].to_pydatetime()
            ),
            endpoint_bar_end_et=(
                None
                if next_open_bar is None
                else next_open_bar["timestamp_et"].to_pydatetime()
                + timedelta(minutes=granularity)
            ),
            target_trading_date=target_day,
        )
    )
    coverage_by_horizon = {
        str(record["horizon"]): record for record in coverage_records
    }
    for label in ("5m", "15m", "30m", "60m", "to_close"):
        record = coverage_by_horizon[label]
        metrics[f"reaction_path_complete_{label}"] = _bool(
            record["status"] == "COMPLETE"
        )
        metrics[f"reaction_path_status_{label}"] = record["status"]
        metrics[f"reaction_path_reason_codes_{label}_json"] = _compact_json(
            record["reason_codes"]
        )
        metrics[f"reaction_path_gap_ids_{label}_json"] = _compact_json(
            record["gap_ids"]
        )
    metrics["reaction_path_coverage_json"] = _compact_json(coverage_records)
    metrics["mfe_mae_availability_reason_json"] = _compact_json(
        {
            label: coverage_by_horizon[label]["reason_codes"]
            for label in ("15m", "30m", "60m", "to_close")
            if not coverage_by_horizon[label]["mfe_mae_available"]
        }
    )
    prior20 = featured[featured["timestamp_et"] < event_dt].tail(20)
    volume_mean = _safe_float(prior20["volume"].mean()) if not prior20.empty else None
    volume_std = _safe_float(prior20["volume"].std(ddof=0)) if not prior20.empty else None
    volume = _safe_float(metrics["volume_event_bar"])
    event_is_extended = phase in {
        "OVERNIGHT",
        "WEEKEND_PRIOR",
        "AFTER_CLOSE_PRIOR",
        "PREMARKET",
        "AFTER_CLOSE",
    }
    metrics["volume_zscore_prior_20_bars"] = (
        None
        if volume is None
        or volume_mean is None
        or volume_std in (None, 0)
        or (event_is_extended and extended_hours_volume_status != "AVAILABLE")
        else (volume - volume_mean) / volume_std
    )
    for label, minutes in (("15m", 15), ("30m", 30), ("60m", 60)):
        window = _reaction_window(featured, event_dt, minutes)
        metrics[f"MFE_{label}_pct"] = (
            None
            if window.empty or not coverage_by_horizon[label]["mfe_mae_available"]
            else _pct(float(window["high"].max()), base)
        )
        metrics[f"MAE_{label}_pct"] = (
            None
            if window.empty or not coverage_by_horizon[label]["mfe_mae_available"]
            else _pct(float(window["low"].min()), base)
        )
    to_close = featured[
        (featured["timestamp_et"] >= event_dt)
        & (featured["timestamp_et"] < close_dt)
    ]
    metrics["MFE_to_close_pct"] = (
        None
        if not session_complete
        or to_close.empty
        or not coverage_by_horizon["to_close"]["mfe_mae_available"]
        else _pct(float(to_close["high"].max()), base)
    )
    metrics["MAE_to_close_pct"] = (
        None
        if not session_complete
        or to_close.empty
        or not coverage_by_horizon["to_close"]["mfe_mae_available"]
        else _pct(float(to_close["low"].min()), base)
    )
    required_horizons = [
        metrics["return_event_to_15m_pct"],
        metrics["return_event_to_30m_pct"],
        metrics["return_event_to_60m_pct"],
    ]
    core_statuses = {
        str(coverage_by_horizon[label]["status"])
        for label in ("15m", "30m", "60m")
    }
    if "INCOMPLETE" in core_statuses:
        metrics["reaction_path_status"] = "INCOMPLETE_INTERNAL_BARS"
    elif core_statuses != {"COMPLETE"}:
        metrics["reaction_path_status"] = "UNAVAILABLE_PATH_COVERAGE"
    else:
        metrics["reaction_path_status"] = "COMPLETE"
    metrics["reaction_availability_reason"] = (
        "INCOMPLETE_INTERNAL_BARS"
        if metrics["reaction_path_status"] == "INCOMPLETE_INTERNAL_BARS"
        and all(value is not None for value in required_horizons)
        else ""
        if all(value is not None for value in required_horizons)
        else "INCOMPLETE_FUTURE_ROOM"
    )
    if before_regular is None and phase not in {
        "OPEN_0930_1000",
        "FIRST_HOUR_1000_1030",
        "MIDDAY_1030_1400",
        "POWER_HOUR_1400_1530",
        "CLOSE_1530_1600",
    }:
        metrics["controller_before_event"] = ""
    return metrics


def _is_sustained_control(value: str, side: str) -> bool:
    return _control_side(value) == side


def classify_observed_event_role(
    metrics: dict[str, object],
    market_phase: str,
    session_status: str,
) -> str:
    if market_phase in {"AFTER_CLOSE_PRIOR", "WEEKEND_PRIOR", "AFTER_CLOSE"}:
        return "AFTER_CLOSE_NEXT_SESSION_CANDIDATE"
    if session_status == "PARTIAL_SESSION" and metrics.get("reaction_availability_reason"):
        return "UNRESOLVED_PARTIAL_SESSION"
    if _truth(metrics.get("same_bar_control_flip_ambiguity", "")):
        return "UNRESOLVED_PRICE_GRANULARITY"
    before = _control_side(str(metrics.get("controller_before_event", "")))
    after15 = _control_side(str(metrics.get("controller_after_15m", "")))
    after60 = _control_side(str(metrics.get("controller_after_60m", "")))
    r5 = _safe_float(metrics.get("return_event_to_5m_pct"))
    r15 = _safe_float(metrics.get("return_event_to_15m_pct"))
    r30 = _safe_float(metrics.get("return_event_to_30m_pct"))
    r60 = _safe_float(metrics.get("return_event_to_60m_pct"))
    if before == "BULL" and after60 == "BEAR":
        return "CONTROL_FLIP_DOWN"
    if before == "BEAR" and after60 == "BULL":
        return "CONTROL_FLIP_UP"
    if r15 is None or r30 is None or r60 is None:
        return "UNRESOLVED_PARTIAL_SESSION"
    if r15 > 0 and r30 > 0 and r60 > 0 and after60 == "BULL":
        return "BULL_REINFORCING" if before == "BULL" else "BULL_ATTACKING_BEAR_CONTROL"
    if r15 < 0 and r30 < 0 and r60 < 0 and after60 == "BEAR":
        return "BEAR_REINFORCING" if before == "BEAR" else "BEAR_ATTACKING_BULL_CONTROL"
    if r5 is not None and r5 > 0 and (r60 < 0 or after60 != "BULL"):
        return "FAILED_BULL_PUNCH"
    if r5 is not None and r5 < 0 and (r60 > 0 or after60 != "BEAR"):
        return "FAILED_BEAR_PUNCH"
    mfe = _safe_float(metrics.get("MFE_30m_pct"))
    mae = _safe_float(metrics.get("MAE_30m_pct"))
    if abs(r30) < 0.25 and (
        (mfe is not None and mfe >= 0.5) or (mae is not None and mae <= -0.5)
    ):
        return "VOLATILITY_ONLY"
    if before == after15 == after60 and abs(r30) < 0.25:
        return "NO_DIRECTIONAL_REACTION"
    return "NO_DIRECTIONAL_REACTION"


def classify_conditional_event_branch(
    opening_control_class: str,
    metrics: dict[str, object],
) -> str:
    """Classify observed post-event market expression without astrology semantics."""

    opening_side = _control_side(opening_control_class)
    after60 = _control_side(str(metrics.get("controller_after_60m", "")))
    r5 = _safe_float(metrics.get("return_event_to_5m_pct"))
    r15 = _safe_float(metrics.get("return_event_to_15m_pct"))
    r30 = _safe_float(metrics.get("return_event_to_30m_pct"))
    r60 = _safe_float(metrics.get("return_event_to_60m_pct"))
    if r15 is None or r30 is None or r60 is None:
        return "NO_CONFIRMED_EVENT_EDGE"
    if opening_side == "BULL" and r15 > 0 and r30 > 0 and r60 > 0 and after60 == "BULL":
        return "BULL_CONTINUATION"
    if opening_side == "BULL" and r15 < 0 and r60 < 0 and after60 == "BEAR":
        return "FAILED_RALLY_BEAR_FLIP"
    if opening_side == "BEAR" and r15 < 0 and r30 < 0 and r60 < 0 and after60 == "BEAR":
        return "BEAR_CONTINUATION"
    if opening_side == "BEAR" and r15 > 0 and r60 > 0 and after60 == "BULL":
        return "CAPITULATION_BULL_REVERSAL"
    initial = r5 if r5 is not None else r15
    if initial > 0 and r60 < 0:
        return "FAILED_BULL_PUNCH"
    if initial < 0 and r60 > 0:
        return "FAILED_BEAR_PUNCH"
    return "NO_CONFIRMED_EVENT_EDGE"


def attach_price_reactions(
    rows: list[dict[str, object]],
    featured: pd.DataFrame,
    granularity: int,
    price_validation_rows: list[dict[str, object]],
    daily_context: dict[str, dict[str, object]],
    checkpoint_timelines: dict[str, str],
    persistence_by_day: dict[str, str],
    progress_callback: Callable[[float, str], None] | None = None,
    cancel_checker: Callable[[], bool] | None = None,
) -> list[dict[str, object]]:
    validation = {str(row["trading_date"]): row for row in price_validation_rows}
    actual_bar_timestamps = tuple(
        value.to_pydatetime().replace(microsecond=0)
        for value in featured["timestamp_et"]
    )
    expected_market_schedule = sorted(
        featured.loc[
            (featured["clock"] >= time(9, 30))
            & (featured["clock"] < time(16, 0)),
            "trading_date",
        ].unique()
    )
    first_validation = price_validation_rows[0]
    bar_timestamp_semantics = str(
        first_validation.get("bar_timestamp_semantics", "BAR_START")
    )
    source_supported_market_phases = json.loads(
        str(first_validation.get("source_supported_market_phases_json", "[]"))
    )
    source_coverage_start = actual_bar_timestamps[0]
    source_coverage_end = actual_bar_timestamps[-1] + timedelta(
        minutes=granularity
    )
    known_source_gaps = [
        gap
        for validation_row in price_validation_rows
        for gap in json.loads(str(validation_row["input_interval_gaps_json"]))
    ]
    output: list[dict[str, object]] = []
    for index, row in enumerate(rows):
        if cancel_checker is not None and cancel_checker():
            raise AllPlanetScanV2IntradayEventReactionError("Intraday event-reaction scan canceled.")
        event_dt = datetime.fromisoformat(str(row["event_cluster_start_et"])).astimezone(ET)
        day_text = str(row["target_trading_date"])
        day = date.fromisoformat(day_text)
        validation_row = validation[day_text]
        metrics = _reaction_metrics(
            featured,
            event_dt,
            day,
            granularity,
            str(validation_row["session_status"]),
            _truth(validation_row["premarket_available"]),
            daily_context[day_text],
            str(validation_row["extended_hours_volume_status"]),
            event_cluster_id=str(row["event_cluster_id"]),
            bar_timestamp_semantics=bar_timestamp_semantics,
            actual_bar_timestamps=actual_bar_timestamps,
            expected_market_schedule=expected_market_schedule,
            source_supported_market_phases=source_supported_market_phases,
            source_coverage_start_et=source_coverage_start,
            source_coverage_end_et=source_coverage_end,
            known_source_gaps=known_source_gaps,
        )
        context = daily_context[day_text]
        high_time = (
            datetime.fromisoformat(str(context["high_time_et"]))
            if context.get("high_time_et")
            else None
        )
        low_time = (
            datetime.fromisoformat(str(context["low_time_et"]))
            if context.get("low_time_et")
            else None
        )
        role = classify_observed_event_role(
            metrics, str(row["market_phase"]), str(validation_row["session_status"])
        )
        conditional_branch = classify_conditional_event_branch(
            str(context.get("opening_control_class", "")), metrics
        )
        late = (
            (role.startswith("BULL") and low_time is not None and event_dt > low_time)
            or (role.startswith("BEAR") and high_time is not None and event_dt > high_time)
        )
        if late and role not in {
            "AFTER_CLOSE_NEXT_SESSION_CANDIDATE",
            "UNRESOLVED_PRICE_GRANULARITY",
            "UNRESOLVED_PARTIAL_SESSION",
        }:
            role = "LATE_EVENT_NOT_CAUSAL"
        output.append(
            {
                **row,
                "price_granularity_minutes": granularity,
                "price_timezone_original": "",
                "price_timezone_normalized": TARGET_TIMEZONE,
                "first_available_bar_et": validation_row["first_available_bar_et"],
                "last_available_bar_et": validation_row["last_available_bar_et"],
                "last_complete_bar_start_et": validation_row["last_complete_bar_start_et"],
                "coverage_end_et": validation_row["coverage_end_et"],
                "regular_session_bar_count": validation_row["regular_session_bar_count"],
                "extended_hours_available": validation_row["extended_hours_available"],
                "premarket_available": validation_row["premarket_available"],
                "after_hours_available": validation_row["after_hours_available"],
                "session_status": validation_row["session_status"],
                "price_validation_warnings_json": validation_row["price_validation_warnings_json"],
                "input_interval_gap_count": validation_row["input_interval_gap_count"],
                "input_interval_gaps_json": validation_row["input_interval_gaps_json"],
                "extended_hours_volume_status": validation_row[
                    "extended_hours_volume_status"
                ],
                "daily_receiver_checkpoint_timeline_json": checkpoint_timelines[day_text],
                "receiver_persistence_class": persistence_by_day[day_text],
                **metrics,
                **context,
                "observed_event_role": role,
                "conditional_event_branch": conditional_branch,
                "late_event_flag": _bool(late),
                "crosses_cash_open": _bool(
                    event_dt < datetime.combine(day, time(9, 30), ET)
                    <= event_dt + timedelta(minutes=60)
                ),
                "crosses_regular_close": _bool(
                    event_dt < datetime.combine(day, time(16, 0), ET)
                    <= event_dt + timedelta(minutes=60)
                ),
                "minutes_to_cash_open": (
                    datetime.combine(day, time(9, 30), ET) - event_dt
                ).total_seconds()
                / 60.0,
                "cash_open_distance_bin": int(
                    round(
                        (
                            datetime.combine(day, time(9, 30), ET) - event_dt
                        ).total_seconds()
                        / 60.0
                        / 5.0
                    )
                    * 5
                ),
                "leakage_check": "PASS_COMPLETED_BARS_ONLY",
            }
        )
        if progress_callback is not None and (
            index == len(rows) - 1 or index % max(1, len(rows) // 20) == 0
        ):
            progress_callback(
                (index + 1) / max(len(rows), 1),
                f"{index + 1}/{len(rows)} cluster reactions",
            )
    return output


def _percentile(values: list[float], actual: float | None) -> float | None:
    if actual is None or not values:
        return None
    return sum(value <= actual for value in values) / len(values) * 100.0


def _candidate_crosses_boundary(
    candidate_dt: datetime,
    target_day: date,
    boundary: time,
) -> bool:
    boundary_dt = datetime.combine(target_day, boundary, ET)
    return candidate_dt < boundary_dt <= candidate_dt + timedelta(minutes=60)


def build_matched_null_tests(
    rows: list[dict[str, object]],
    featured: pd.DataFrame,
    granularity: int,
    daily_context: dict[str, dict[str, object]],
    progress_callback: Callable[[float, str], None] | None = None,
    cancel_checker: Callable[[], bool] | None = None,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    rng = random.Random(RANDOM_SEED)
    event_times = [
        datetime.fromisoformat(str(row["event_cluster_start_et"])).astimezone(ET)
        for row in rows
    ]
    candidates = featured.copy()
    bar_timestamp_semantics = _detect_bar_timestamp_semantics(
        featured, granularity
    )
    source_supported_market_phases = _source_supported_market_phases(featured)
    actual_bar_timestamps = tuple(
        value.to_pydatetime().replace(microsecond=0)
        for value in featured["timestamp_et"]
    )
    expected_market_schedule = sorted(
        featured.loc[
            (featured["clock"] >= time(9, 30))
            & (featured["clock"] < time(16, 0)),
            "trading_date",
        ].unique()
    )
    known_source_gaps = [
        gap
        for day_text in sorted(featured["trading_date"].unique())
        for gap in _daily_interval_gaps(
            featured[featured["trading_date"] == day_text],
            date.fromisoformat(str(day_text)),
            granularity,
            bar_timestamp_semantics,
            source_supported_market_phases,
        )
    ]
    source_coverage_start = actual_bar_timestamps[0]
    source_coverage_end = actual_bar_timestamps[-1] + timedelta(
        minutes=granularity
    )
    output: list[dict[str, object]] = []
    audits: list[dict[str, object]] = []
    for index, row in enumerate(rows):
        if cancel_checker is not None and cancel_checker():
            raise AllPlanetScanV2IntradayEventReactionError("Intraday event-reaction scan canceled.")
        event_dt = event_times[index]
        day = date.fromisoformat(str(row["target_trading_date"]))
        phase = str(row["market_phase"])
        minutes_to_open = _safe_float(row.get("minutes_to_cash_open"))
        crosses_open = _truth(row.get("crosses_cash_open"))
        crosses_close = _truth(row.get("crosses_regular_close"))
        actual_vol = _safe_float(row.get("pre_event_30m_realized_volatility_pct"))

        pool_records: list[dict[str, object]] = []
        for candidate in candidates.to_dict("records"):
            candidate_dt = pd.Timestamp(candidate["timestamp_et"]).to_pydatetime()
            candidate_day = candidate_dt.date()
            candidate_phase = market_phase_for_event(candidate_dt, candidate_day)
            compatible_phases = {
                "AFTER_CLOSE_PRIOR": {"AFTER_CLOSE"},
                "WEEKEND_PRIOR": {"AFTER_CLOSE", "OVERNIGHT", "PREMARKET"},
            }.get(phase, {phase})
            if candidate_phase not in compatible_phases:
                continue
            if _candidate_crosses_boundary(candidate_dt, candidate_day, time(9, 30)) != crosses_open:
                continue
            if _candidate_crosses_boundary(candidate_dt, candidate_day, time(16, 0)) != crosses_close:
                continue
            candidate_minutes = (
                datetime.combine(candidate_day, time(9, 30), ET) - candidate_dt
            ).total_seconds() / 60.0
            if minutes_to_open is not None and abs(candidate_minutes - minutes_to_open) > 15.0:
                continue
            if any(abs((candidate_dt - event_time).total_seconds()) <= 20 * 60 for event_time in event_times):
                continue
            candidate_vol = _safe_float(candidate.get("pre_event_30m_vol_pct"))
            if actual_vol is not None and candidate_vol is not None and abs(candidate_vol - actual_vol) > max(0.10, abs(actual_vol) * 0.75):
                continue
            pool_records.append(candidate)

        same_day_pool = [
            record
            for record in pool_records
            if str(record["trading_date"]) == day.isoformat()
        ]
        event_stance = str(row.get("opening_stance", ""))
        same_stance_pool = [
            record
            for record in pool_records
            if str(
                daily_context.get(str(record["trading_date"]), {}).get(
                    "opening_stance", ""
                )
            )
            == event_stance
        ]
        matching_level = (
            "SAME_DAY_STRICT"
            if len(same_day_pool) >= MIN_NULL_UNIQUE_CONTROLS
            else "COMPARABLE_DAYS_SAME_OPENING_STANCE"
            if len(same_stance_pool) >= MIN_NULL_UNIQUE_CONTROLS
            else "COMPARABLE_DAYS_STRICT"
        )
        if len(same_day_pool) >= MIN_NULL_UNIQUE_CONTROLS:
            pool_records = same_day_pool
        elif len(same_stance_pool) >= MIN_NULL_UNIQUE_CONTROLS:
            pool_records = same_stance_pool
        unique_count = len(pool_records)
        warnings: list[str] = []
        if unique_count < NULL_MINIMUM_FOR_DIRECTIONAL_CLAIM:
            warnings.append("NULL_TEST_UNDERPOWERED")
        sample_records = (
            list(pool_records)
            if unique_count <= NULL_TARGET
            else rng.sample(pool_records, NULL_TARGET)
        )

        samples: list[dict[str, object]] = []
        for candidate in sample_records:
            candidate_dt = pd.Timestamp(candidate["timestamp_et"]).to_pydatetime()
            candidate_day = candidate_dt.date()
            sample = _reaction_metrics(
                featured,
                candidate_dt,
                candidate_day,
                granularity,
                "COMPLETE_SESSION",
                True,
                daily_context.get(candidate_day.isoformat(), {}),
                "AVAILABLE",
                event_cluster_id=f"NULL_{candidate_dt.isoformat()}",
                bar_timestamp_semantics=bar_timestamp_semantics,
                actual_bar_timestamps=actual_bar_timestamps,
                expected_market_schedule=expected_market_schedule,
                source_supported_market_phases=source_supported_market_phases,
                source_coverage_start_et=source_coverage_start,
                source_coverage_end_et=source_coverage_end,
                known_source_gaps=known_source_gaps,
            )
            samples.append(sample)
        null_row: dict[str, object] = {
            "event_cluster_id": row["event_cluster_id"],
            "target_trading_date": row["target_trading_date"],
            "null_sample_requested": RANDOM_SAMPLE_COUNT,
            "null_sample_obtained": len(samples),
            "null_unique_control_count": unique_count,
            "null_matching_level": matching_level,
            "null_matching_warnings": _compact_json(sorted(warnings)),
            "crosses_cash_open": row["crosses_cash_open"],
            "crosses_regular_close": row["crosses_regular_close"],
            "minutes_to_cash_open": row["minutes_to_cash_open"],
            "cash_open_distance_bin": row.get("cash_open_distance_bin", ""),
            "same_open_boundary_status": "true",
            "same_market_phase": "true",
            "same_opening_stance": _bool(
                matching_level == "COMPARABLE_DAYS_SAME_OPENING_STANCE"
                or matching_level == "SAME_DAY_STRICT"
            ),
            "same_pre_event_volatility_bucket": "true",
            "null_test_status": (
                "NULL_TEST_UNDERPOWERED"
                if len(samples) < NULL_MINIMUM_FOR_DIRECTIONAL_CLAIM
                else "NULL_TEST_DIRECTIONAL_MINIMUM_MET"
                if len(samples) < NULL_MINIMUM_FOR_MEDIUM_CONFIDENCE
                else "NULL_TEST_MEDIUM_CONFIDENCE_MINIMUM_MET"
                if len(samples) < NULL_TARGET
                else "NULL_TEST_TARGET_MET"
            ),
        }
        suffixes = ("5m", "15m", "30m", "60m", "close")
        key_by_suffix = {
            "5m": "return_event_to_5m_pct",
            "15m": "return_event_to_15m_pct",
            "30m": "return_event_to_30m_pct",
            "60m": "return_event_to_60m_pct",
            "close": "return_event_to_close_pct",
        }
        for suffix in suffixes:
            key = key_by_suffix[suffix]
            values = sorted(
                value
                for value in (_safe_float(sample.get(key)) for sample in samples)
                if value is not None
            )
            actual = _safe_float(row.get(key))
            null_row[f"percentile_{suffix}"] = _percentile(values, actual)
            null_row[f"null_{suffix}_p10"] = (
                None if not values else float(np.percentile(values, 10))
            )
            null_row[f"null_{suffix}_median"] = (
                None if not values else float(np.percentile(values, 50))
            )
            null_row[f"null_{suffix}_p90"] = (
                None if not values else float(np.percentile(values, 90))
            )
        output.append({**row, **null_row})
        audits.append(null_row)
        if progress_callback is not None and (
            index == len(rows) - 1 or index % max(1, len(rows) // 20) == 0
        ):
            progress_callback(
                (index + 1) / max(len(rows), 1),
                f"{index + 1}/{len(rows)} matched null tests",
            )
    return output, audits


def apply_first_punch_classification(
    rows: list[dict[str, object]],
    featured: pd.DataFrame,
    granularity: int,
    daily_context: dict[str, dict[str, object]],
) -> list[dict[str, object]]:
    by_day: dict[str, list[dict[str, object]]] = defaultdict(list)
    for row in rows:
        row["first_bull_punch_status"] = "NONE"
        row["first_bear_punch_status"] = "NONE"
        row["first_punch_confidence"] = "NONE"
        row["first_bull_punch_candidate"] = "false"
        row["first_bear_punch_candidate"] = "false"
        row["passes_first_punch_0p50"] = "false"
        row["passes_first_punch_0p75"] = "false"
        row["passes_first_punch_1p00"] = "false"
        by_day[str(row["target_trading_date"])].append(row)

    for day, day_rows in by_day.items():
        regular = featured[
            (featured["trading_date"] == day)
            & (featured["clock"] >= time(9, 30))
            & (featured["clock"] < time(16, 0))
        ]
        for side in ("BULL", "BEAR"):
            transitions = regular[
                regular["confirmed_control_state"].map(_control_side).eq(side)
            ]
            if transitions.empty:
                continue
            transition_dt = transitions.iloc[0]["timestamp_et"].to_pydatetime() + timedelta(
                minutes=granularity
            )
            candidates: list[tuple[float, float, dict[str, object]]] = []
            for row in day_rows:
                event_dt = datetime.fromisoformat(
                    str(row["event_cluster_start_et"])
                ).astimezone(ET)
                lead = (transition_dt - event_dt).total_seconds() / 60.0
                if not (0 <= lead <= 30):
                    continue
                reaction = _safe_float(row.get("return_event_to_30m_pct"))
                if reaction is None or not _truth(
                    row.get("reaction_path_complete_30m")
                ):
                    continue
                directional = reaction if side == "BULL" else -reaction
                if directional < 0.50:
                    continue
                if _truth(row.get("same_bar_control_flip_ambiguity")) and granularity == 5:
                    row[f"first_{side.lower()}_punch_status"] = "UNRESOLVED_5M_SAME_BAR"
                    row["first_punch_confidence"] = "NONE"
                    continue
                null_count = int(_safe_float(row.get("null_sample_obtained")) or 0)
                if null_count < MIN_NULL_UNIQUE_CONTROLS:
                    row[f"first_{side.lower()}_punch_status"] = (
                        "UNRESOLVED_NULL_UNDERPOWERED"
                    )
                    row["first_punch_confidence"] = "NONE"
                    continue
                if _control_side(str(row.get("controller_after_30m", ""))) != side:
                    continue
                context = daily_context[day]
                relevant_time = (
                    datetime.fromisoformat(str(context["low_time_et"]))
                    if side == "BULL" and context.get("low_time_et")
                    else datetime.fromisoformat(str(context["high_time_et"]))
                    if side == "BEAR" and context.get("high_time_et")
                    else None
                )
                if relevant_time is not None and event_dt > relevant_time:
                    continue
                percentile = _safe_float(row.get("percentile_30m"))
                null_directional = null_count >= NULL_MINIMUM_FOR_DIRECTIONAL_CLAIM
                null_medium = null_count >= NULL_MINIMUM_FOR_MEDIUM_CONFIDENCE
                null_target_met = null_count >= NULL_TARGET
                extreme = (
                    null_directional
                    and
                    percentile is not None
                    and (percentile >= 90.0 if side == "BULL" else percentile <= 10.0)
                )
                candidates.append((-lead, -directional, row))
                row["passes_first_punch_0p50"] = _bool(directional >= 0.50)
                row["passes_first_punch_0p75"] = _bool(directional >= 0.75)
                row["passes_first_punch_1p00"] = _bool(directional >= 1.00)
                row["_first_punch_extreme"] = extreme
                row["_first_punch_null_medium"] = null_medium
                row["_first_punch_null_target"] = null_target_met
            if not candidates:
                continue
            candidates.sort(key=lambda item: (item[0], item[1], str(item[2]["event_cluster_id"])))
            chosen = candidates[0][2]
            chosen[f"first_{side.lower()}_punch_candidate"] = "true"
            chosen[f"first_{side.lower()}_punch_status"] = "CANDIDATE_IDENTIFIED"
            lead = -candidates[0][0]
            extreme = bool(chosen.pop("_first_punch_extreme", False))
            null_medium = bool(chosen.pop("_first_punch_null_medium", False))
            null_target_met = bool(chosen.pop("_first_punch_null_target", False))
            if granularity == 1 and lead <= 15 and extreme and null_target_met:
                confidence = "HIGH"
            elif lead <= 30 and extreme and null_medium:
                confidence = "MEDIUM"
            else:
                confidence = "LOW"
            chosen["first_punch_confidence"] = confidence
        for row in day_rows:
            row.pop("_first_punch_extreme", None)
            row.pop("_first_punch_null_medium", None)
            row.pop("_first_punch_null_target", None)
    return rows


def build_daily_opening_branch_summary(
    rows: list[dict[str, object]],
    daily_context: dict[str, dict[str, object]],
    price_validation_rows: list[dict[str, object]],
    price_input_sha256: str,
    featured: pd.DataFrame,
    granularity: int,
) -> list[dict[str, object]]:
    validation = {str(row["trading_date"]): row for row in price_validation_rows}
    grouped: dict[str, list[dict[str, object]]] = defaultdict(list)
    for row in rows:
        grouped[str(row["target_trading_date"])].append(row)
    output: list[dict[str, object]] = []
    for day in sorted(daily_context):
        context = daily_context[day]
        opening_checkpoint_text = str(
            context.get("opening_control_checkpoint_et", "")
        )
        opening_checkpoint = (
            None
            if not opening_checkpoint_text
            else datetime.fromisoformat(opening_checkpoint_text).astimezone(ET)
        )
        after_checkpoint = sorted(
            (
                row
                for row in grouped.get(day, [])
                if opening_checkpoint is not None
                and datetime.fromisoformat(
                    str(row["event_cluster_start_et"])
                ).astimezone(ET)
                >= opening_checkpoint
            ),
            key=lambda row: str(row["event_cluster_start_et"]),
        )
        candidates: list[dict[str, object]] = []
        endpoint_unavailable_count = 0
        for row in after_checkpoint:
            coverage = {
                str(item["horizon"]): item
                for item in json.loads(str(row["reaction_path_coverage_json"]))
            }
            sixty = coverage["60m"]
            if not sixty["endpoint_available"]:
                endpoint_unavailable_count += 1
                continue
            if (
                str(row.get("field_time_scope_summary", ""))
                != "FULL_EVENT_TIME"
                or int(row.get("event_tn_candidate_search_count", 0)) != 168
                or _truth(row.get("late_event_flag", ""))
                or _truth(row.get("same_bar_control_flip_ambiguity", ""))
                or not str(row.get("observed_event_role", ""))
            ):
                continue
            candidates.append(row)
        first = candidates[0] if candidates else None
        session_status = str(validation.get(day, {}).get("session_status", ""))
        if first is not None:
            first_status = "QUALIFYING_EVENT_FOUND"
            conditional_branch = str(
                first.get("conditional_event_branch", "")
                or "NO_CONFIRMED_EVENT_EDGE"
            )
            null_count = int(_safe_float(first.get("null_sample_obtained")) or 0)
            evidence_status = (
                "NULL_VALIDATED"
                if null_count >= NULL_MINIMUM_FOR_DIRECTIONAL_CLAIM
                else "NULL_UNDERPOWERED"
            )
        elif session_status == "PARTIAL_SESSION":
            first_status = "UNAVAILABLE_PARTIAL_SESSION"
            conditional_branch = "UNAVAILABLE_PARTIAL_SESSION"
            evidence_status = "UNAVAILABLE"
        elif after_checkpoint and endpoint_unavailable_count == len(after_checkpoint):
            first_status = "UNAVAILABLE_PRICE_PATH"
            conditional_branch = "UNAVAILABLE_PRICE_PATH"
            evidence_status = "UNAVAILABLE"
        else:
            first_status = "NO_QUALIFYING_EVENT"
            conditional_branch = "NO_QUALIFYING_EVENT"
            evidence_status = "NO_EVENT"

        opening_side = _control_side(str(context.get("opening_control_class", "")))
        regular = featured[
            (featured["trading_date"] == day)
            & (featured["clock"] >= time(9, 30))
            & (featured["clock"] < time(16, 0))
        ]
        post_opening = (
            regular
            if opening_checkpoint is None
            else regular[
                regular["timestamp_et"]
                + pd.Timedelta(minutes=granularity)
                >= opening_checkpoint
            ]
        )
        transition_rows = post_opening[
            post_opening["confirmed_control_state"]
            .map(_control_side)
            .isin({"BULL", "BEAR"} - {opening_side})
        ]
        transition_time = (
            ""
            if transition_rows.empty
            else _iso_et(
                transition_rows.iloc[0]["timestamp_et"].to_pydatetime()
                + timedelta(minutes=granularity)
            )
        )
        final_fight = str(context.get("bar_fight_type", ""))
        expected_final = {
            "GAP_UP_CONTINUATION_CANDIDATE": "GAP_UP_CONTINUATION",
            "GAP_UP_FADE_CANDIDATE": "GAP_UP_FADE",
            "GAP_DOWN_CONTINUATION_CANDIDATE": "GAP_DOWN_CONTINUATION",
            "GAP_DOWN_REVERSAL_CANDIDATE": "GAP_DOWN_REVERSAL",
            "NO_GAP_BULL_CONTROL": "NO_GAP_UP_SESSION",
            "NO_GAP_BEAR_CONTROL": "NO_GAP_DOWN_SESSION",
            "NO_GAP_WAIT_FOR_FIRST_EVENT": "NO_GAP_SIDEWAYS",
        }.get(str(context.get("opening_branch", "")), "")
        transition_detected = bool(
            transition_time or (expected_final and final_fight != expected_final)
        )
        output.append(
            {
                "trading_date": day,
                "prior_cash_close": context.get("prior_cash_close"),
                "premarket_last_price": context.get("premarket_last_price"),
                "premarket_indication_pct": context.get("premarket_indication_pct"),
                "premarket_label": context.get("premarket_label", ""),
                "cash_session_open": context.get("cash_session_open"),
                "official_gap_pct": context.get("official_gap_pct"),
                "official_gap_label": context.get("official_gap_label", ""),
                "opening_control_checkpoint_et": context.get(
                    "opening_control_checkpoint_et", ""
                ),
                "opening_control_score": context.get("opening_control_score"),
                "opening_control_class": context.get("opening_control_class", ""),
                "opening_branch": context.get("opening_branch", ""),
                "opening_branch_time_et": opening_checkpoint_text,
                "first_qualifying_event_cluster_id": (
                    "" if first is None else first["event_cluster_id"]
                ),
                "first_qualifying_event_time_et": (
                    "" if first is None else first["event_cluster_start_et"]
                ),
                "first_qualifying_event_status": first_status,
                "conditional_event_branch": conditional_branch,
                "conditional_event_branch_evidence_status": evidence_status,
                "branch_transition_detected": _bool(transition_detected),
                "branch_transition_time_et": transition_time,
                "branch_transition_from": (
                    context.get("opening_branch", "")
                    if transition_detected
                    else ""
                ),
                "branch_transition_to": final_fight if transition_detected else "",
                "final_bar_fight_type": final_fight,
                "bar_fight_type": context.get("bar_fight_type", ""),
                "session_status": session_status,
                "price_input_sha256": price_input_sha256,
                "event_engine_version": EVENT_ENGINE_VERSION,
            }
        )
    return output


def build_path_coverage_audit(
    rows: list[dict[str, object]],
    price_input_sha256: str,
) -> list[dict[str, object]]:
    audit_rows: list[dict[str, object]] = []
    for row in rows:
        coverage = json.loads(str(row["reaction_path_coverage_json"]))
        for item in coverage:
            audit_rows.append(
                {
                    "event_cluster_id": row["event_cluster_id"],
                    "target_trading_date": row["target_trading_date"],
                    "event_time_et": row["event_cluster_start_et"],
                    "market_phase": row["market_phase"],
                    "reaction_horizon": item["horizon"],
                    "path_start_et": item["path_start_et"],
                    "path_end_et": item["path_end_et"],
                    "bar_timestamp_semantics": row["bar_timestamp_semantics"],
                    "expected_bar_count": item["expected_bar_count"],
                    "observed_bar_count": item["observed_bar_count"],
                    "missing_bar_count": item["missing_bar_count"],
                    "path_status": item["status"],
                    "reason_codes_json": _compact_json(item["reason_codes"]),
                    "gap_ids_json": _compact_json(item["gap_ids"]),
                    "first_missing_bar_et": item["first_missing_bar_et"],
                    "last_missing_bar_et": item["last_missing_bar_et"],
                    "endpoint_available": _bool(item["endpoint_available"]),
                    "endpoint_return_available": _bool(
                        item["endpoint_return_available"]
                    ),
                    "mfe_mae_available": _bool(item["mfe_mae_available"]),
                    "session_status": row["session_status"],
                    "price_input_sha256": price_input_sha256,
                    "event_engine_version": EVENT_ENGINE_VERSION,
                    "path_coverage_engine_version": PATH_COVERAGE_ENGINE_VERSION,
                }
            )
    audit_rows.sort(
        key=lambda row: (
            str(row["target_trading_date"]),
            str(row["event_time_et"]),
            str(row["event_cluster_id"]),
            str(row["reaction_horizon"]),
        )
    )
    return audit_rows


def build_path_coverage_summary(
    rows: list[dict[str, object]],
    audit_rows: list[dict[str, object]],
) -> dict[str, object]:
    status_counts = Counter(str(row["path_status"]) for row in audit_rows)
    windows_by_reason: Counter[str] = Counter()
    rows_by_reason: dict[str, set[str]] = defaultdict(set)
    windows_by_gap: Counter[str] = Counter()
    rows_by_gap: dict[str, set[str]] = defaultdict(set)
    horizon_reason: dict[str, Counter[str]] = defaultdict(Counter)
    date_reason: dict[str, Counter[str]] = defaultdict(Counter)
    rows_with_noncomplete: set[str] = set()
    for row in audit_rows:
        cluster_id = str(row["event_cluster_id"])
        status = str(row["path_status"])
        if status in {"INCOMPLETE", "UNAVAILABLE"}:
            rows_with_noncomplete.add(cluster_id)
        reasons = json.loads(str(row["reason_codes_json"]))
        gaps = json.loads(str(row["gap_ids_json"]))
        for reason in reasons:
            windows_by_reason[reason] += 1
            rows_by_reason[reason].add(cluster_id)
            horizon_reason[str(row["reaction_horizon"])][reason] += 1
            date_reason[str(row["target_trading_date"])][reason] += 1
        for gap_id in gaps:
            windows_by_gap[gap_id] += 1
            rows_by_gap[gap_id].add(cluster_id)
    return {
        "path_coverage_engine_version": PATH_COVERAGE_ENGINE_VERSION,
        "total_event_rows": len(rows),
        "total_horizon_windows": len(audit_rows),
        "complete_horizon_windows": status_counts["COMPLETE"],
        "incomplete_horizon_windows": status_counts["INCOMPLETE"],
        "unavailable_horizon_windows": status_counts["UNAVAILABLE"],
        "not_applicable_horizon_windows": status_counts["NOT_APPLICABLE"],
        "unique_rows_with_any_incomplete_path": len(rows_with_noncomplete),
        "horizon_windows_by_reason_code": dict(sorted(windows_by_reason.items())),
        "unique_rows_by_reason_code": {
            key: len(value) for key, value in sorted(rows_by_reason.items())
        },
        "horizon_windows_by_gap_id": dict(sorted(windows_by_gap.items())),
        "unique_rows_by_gap_id": {
            key: len(value) for key, value in sorted(rows_by_gap.items())
        },
        "horizon_windows_by_horizon_and_reason": {
            key: dict(sorted(value.items()))
            for key, value in sorted(horizon_reason.items())
        },
        "horizon_windows_by_date_and_reason": {
            key: dict(sorted(value.items()))
            for key, value in sorted(date_reason.items())
        },
    }


def _when_known_map() -> dict[str, str]:
    return {
        "event_all_graha_state_json": "EVENT_TIME",
        "event_all_active_tt_aspects_json": "EVENT_TIME",
        "event_all_active_tn_hits_json": "EVENT_TIME",
        "event_receiver_matrix_class": "EVENT_TIME",
        "event_sequence_stage": "EVENT_TIME",
        "controller_before_event": "PRE_EVENT",
        "control_score_before_event": "PRE_EVENT",
        "premarket_label": "PRE_OPEN",
        "official_gap_label": "AT_OPEN_0930",
        "opening_control_class": "AT_0945_OR_EQUIVALENT",
        "opening_branch": "AT_0945_OR_EQUIVALENT",
        "return_event_to_5m_pct": "PLUS_5M",
        "return_event_to_15m_pct": "PLUS_15M",
        "return_event_to_30m_pct": "PLUS_30M",
        "return_event_to_60m_pct": "PLUS_60M",
        "return_event_to_close_pct": "POST_CLOSE",
        "return_event_to_next_open_pct": "NEXT_OPEN",
        "observed_event_role": "PLUS_60M",
        "conditional_event_branch": "PLUS_60M",
        "first_bull_punch_status": "PLUS_60M",
        "first_bear_punch_status": "PLUS_60M",
        "daily_1200_receiver_matrix_class": "EVENT_TIME",
        "daily_1200_sequence_stage": "EVENT_TIME",
    }


def finalize_event_rows(rows: list[dict[str, object]]) -> list[dict[str, object]]:
    when_known = _when_known_map()
    for row in rows:
        row["when_known_json"] = _compact_json(when_known)
        row["price_timezone_original"] = row.get("price_timezone_original", "")
        row["price_timezone_normalized"] = TARGET_TIMEZONE
    rows.sort(
        key=lambda row: (
            str(row["target_trading_date"]),
            str(row["event_cluster_start_et"]),
            str(row["event_cluster_id"]),
        )
    )
    return rows


def build_event_coverage_audit(
    raw_events: list[dict[str, object]],
    windows: list[dict[str, object]],
) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    events_by_day: dict[str, list[dict[str, object]]] = defaultdict(list)
    for event in raw_events:
        events_by_day[str(event["target_trading_date"])].append(event)
    tt_pair_counts = {
        body: sum(
            1
            for index, first in enumerate(TT_BODY_ORDER)
            for second in TT_BODY_ORDER[index + 1 :]
            if body in {first, second} and context_orb_limit(first, second) is not None
        )
        for body in BODIES
    }
    for window in windows:
        day = str(window["target_trading_date"])
        day_events = events_by_day.get(day, [])
        for body in BODIES:
            body_events = [
                event
                for event in day_events
                if body
                in {
                    str(event["body1"]),
                    str(event["body2_or_natal_target"]),
                }
            ]
            event_types = Counter(str(event["event_type"]) for event in body_events)
            event_times = sorted(str(event["event_time_et"]) for event in body_events)
            station_status = (
                "NOT_APPLICABLE"
                if body in {"Sun", "Moon"}
                else "EXCLUDED_BY_NODE_MODEL"
                if body in NODE_BODIES
                else "SEARCH_PERFORMED"
            )
            warning = "TT_NODE_AXIS_DEDUPED_VIA_RAHU" if body == "Ketu" else ""
            rows.append(
                {
                    "trading_date": day,
                    "body": body,
                    "classical_or_outer_overlay": (
                        "OUTER_OVERLAY" if body in OUTER_BODIES else "CLASSICAL"
                    ),
                    "sign_boundary_search_performed": "true",
                    "sign_change_count": event_types["SIGN_CHANGE"],
                    "nakshatra_boundary_search_performed": "true",
                    "nakshatra_change_count": event_types["NAKSHATRA_CHANGE"],
                    "pada_boundary_search_performed": "true",
                    "pada_change_count": event_types["PADA_CHANGE"],
                    "navamsa_boundary_search_performed": "true",
                    "navamsa_change_count": event_types["NAVAMSA_CHANGE"],
                    "station_search_performed": station_status,
                    "station_event_count": (
                        event_types["STATION_RETROGRADE"]
                        + event_types["STATION_DIRECT"]
                    ),
                    "combustion_search_performed": (
                        "true"
                        if body in COMBUSTION_APPLICABLE_BODIES
                        else "NOT_APPLICABLE"
                    ),
                    "combustion_event_count": (
                        event_types["COMBUSTION_ENTER"]
                        + event_types["COMBUSTION_EXIT"]
                    ),
                    "tt_pair_search_count": tt_pair_counts[body],
                    "tt_enter_orb_count": event_types["TRANSIT_TO_TRANSIT_ENTER_ORB"],
                    "tt_exact_count": event_types["TRANSIT_TO_TRANSIT_EXACT"],
                    "tt_exit_orb_count": event_types["TRANSIT_TO_TRANSIT_EXIT_ORB"],
                    "tn_target_search_count": len(RECEIVER_POINT_ORDER),
                    "tn_enter_orb_count": event_types["TRANSIT_TO_NATAL_ENTER_ORB"],
                    "tn_exact_count": event_types["TRANSIT_TO_NATAL_EXACT"],
                    "tn_exit_orb_count": event_types["TRANSIT_TO_NATAL_EXIT_ORB"],
                    "first_event_time_et": event_times[0] if event_times else "",
                    "last_event_time_et": event_times[-1] if event_times else "",
                    "coverage_start_et": _iso_et(window["window_start_et"]),
                    "coverage_end_et": _iso_et(window["window_end_et"]),
                    "coverage_complete": "true",
                    "coverage_warning": warning,
                }
            )
    return rows


def build_field_provenance_audit() -> list[dict[str, str]]:
    rows = [
        {"field_name": field, "source": source}
        for field, source in sorted(_event_provenance().items())
    ]
    rows.extend(
        [
            {"field_name": "dignity", "source": "EVENT_TIME_RECOMPUTED"},
            {"field_name": "sign-lord relationship", "source": "UNDOCUMENTED"},
            {"field_name": "nakshatra", "source": "EVENT_TIME_RECOMPUTED"},
            {"field_name": "pada", "source": "EVENT_TIME_RECOMPUTED"},
            {"field_name": "navamsa", "source": "EVENT_TIME_RECOMPUTED"},
            {
                "field_name": "all active transit-to-natal hits",
                "source": "EVENT_TIME_RECOMPUTED",
            },
            {
                "field_name": "daily_1200_receiver_matrix_class",
                "source": "DAILY_1200_CONTEXT",
            },
            {
                "field_name": "daily_1200_sequence_stage",
                "source": "DAILY_1200_CONTEXT",
            },
        ]
    )
    for row in rows:
        if row["source"] not in PROVENANCE_VALUES:
            raise AllPlanetScanV2IntradayEventReactionError(
                f"Invalid provenance source: {row}"
            )
    return rows


def build_exact_event_solver_acceptance_audit(
    raw_events: list[dict[str, object]],
    solver_pass_rows: list[dict[str, object]],
) -> list[dict[str, object]]:
    """Resolve every frozen July exactness case explicitly."""

    lifecycle: dict[str, dict[str, str]] = defaultdict(dict)
    for event in raw_events:
        pass_id = str(
            event.get("tn_aspect_pass_id") or event.get("aspect_pass_id") or ""
        )
        if not pass_id:
            continue
        event_type = str(event["event_type"])
        if event_type.endswith("ENTER_ORB"):
            lifecycle[pass_id]["entry_time_et"] = str(event["event_time_et"])
        elif event_type.endswith("EXACT"):
            lifecycle[pass_id]["exact_time_et"] = str(event["event_time_et"])
        elif event_type.endswith("EXIT_ORB"):
            lifecycle[pass_id]["exit_time_et"] = str(event["event_time_et"])

    expected = (
        ("TT", "Moon", "Uranus", "CONJUNCTION", "2026-07-11", "2026-07-11"),
        ("TT", "Moon", "Mars", "CONJUNCTION", "2026-07-11", "2026-07-11"),
        ("TT", "Moon", "Mercury", "CONJUNCTION", "2026-07-14", "2026-07-14"),
        ("TT", "Sun", "Moon", "CONJUNCTION", "2026-07-14", "2026-07-14"),
        ("TT", "Moon", "Jupiter", "CONJUNCTION", "2026-07-14", "2026-07-15"),
        ("TT", "Moon", "Pluto", "OPPOSITION", "2026-07-15", "2026-07-15"),
        ("TT", "Moon", "Rahu", "OPPOSITION", "2026-07-16", "2026-07-17"),
        ("TT", "Moon", "Venus", "CONJUNCTION", "2026-07-17", "2026-07-17"),
        ("TN", "Moon", "Saturn", "CONJUNCTION", "2026-07-11", "2026-07-11"),
        ("TN", "Moon", "Pluto", "OPPOSITION", "2026-07-11", "2026-07-11"),
        ("TN", "Moon", "Uranus", "OPPOSITION", "2026-07-16", "2026-07-16"),
    )
    rows: list[dict[str, object]] = []
    for system, body1, body2, aspect, start_day, end_day in expected:
        matches: list[dict[str, object]] = []
        for candidate in solver_pass_rows:
            if str(candidate.get("aspect_system")) != system:
                continue
            candidate_bodies = {
                str(candidate.get("body1")),
                str(candidate.get("body2_or_natal_target")),
            }
            expected_bodies = {body1, body2}
            if system == "TT" and candidate_bodies != expected_bodies:
                continue
            if system == "TN" and (
                str(candidate.get("body1")) != body1
                or str(candidate.get("body2_or_natal_target")) != body2
            ):
                continue
            if str(candidate.get("aspect")) != aspect:
                continue
            time_text = str(
                candidate.get("exact_time_et")
                or candidate.get("entry_time_et")
                or candidate.get("exit_time_et")
                or ""
            )
            if not time_text:
                continue
            event_day = datetime.fromisoformat(time_text).date().isoformat()
            if start_day <= event_day <= end_day:
                matches.append(candidate)
        exact_matches = [
            candidate
            for candidate in matches
            if candidate.get("event_status") == "EXACT_EVENT_EMITTED"
        ]
        selected = min(
            exact_matches or matches,
            key=lambda candidate: float(
                candidate.get("minimum_residual_deg") or float("inf")
            ),
            default=None,
        )
        if selected is None:
            status = "SOURCE_ASSUMPTION_INCORRECT"
            selected = {}
            explanation = (
                "No configured orb pass for this asserted body/aspect/date case "
                "was found in the selected search windows."
            )
        else:
            status = str(selected["event_status"])
            explanation = str(selected.get("explanation", ""))
        pass_id = str(selected.get("aspect_pass_id", ""))
        times = lifecycle.get(pass_id, {})
        rows.append(
            {
                "body1": body1,
                "body2_or_natal_target": body2,
                "aspect": aspect,
                "aspect_pass_id": pass_id,
                "entry_time_et": times.get(
                    "entry_time_et", str(selected.get("entry_time_et", ""))
                ),
                "exact_time_et": times.get(
                    "exact_time_et", str(selected.get("exact_time_et", ""))
                ),
                "exit_time_et": times.get(
                    "exit_time_et", str(selected.get("exit_time_et", ""))
                ),
                "minimum_residual_deg": selected.get("minimum_residual_deg"),
                "event_status": status,
                "explanation": explanation,
            }
        )
    return rows


def validate_intraday_event_reaction_rows(
    rows: list[dict[str, object]],
    selected_dates: list[date],
) -> dict[str, object]:
    if not rows:
        raise AllPlanetScanV2IntradayEventReactionError(
            "Intraday event search produced no event clusters."
        )
    cluster_ids = [str(row["event_cluster_id"]) for row in rows]
    if len(cluster_ids) != len(set(cluster_ids)):
        raise AllPlanetScanV2IntradayEventReactionError(
            "Intraday event-reaction output contains duplicate event clusters."
        )
    allowed_dates = {value.isoformat() for value in selected_dates}
    if any(str(row["target_trading_date"]) not in allowed_dates for row in rows):
        raise AllPlanetScanV2IntradayEventReactionError(
            "Intraday output contains rows outside the selected app date range."
        )
    required_json = (
        "cluster_members_json",
        "event_all_graha_state_json",
        "event_all_active_tt_aspects_json",
        "event_all_active_tn_hits_json",
        "event_panchanga_json",
        "event_field_provenance_json",
        "daily_receiver_checkpoint_timeline_json",
        "reaction_path_coverage_json",
        "mfe_mae_availability_reason_json",
        "when_known_json",
    )
    for row in rows:
        if int(row["event_tn_candidate_search_count"]) != 168:
            raise AllPlanetScanV2IntradayEventReactionError(
                f"Incomplete TN matrix in cluster {row['event_cluster_id']}"
            )
        for column in required_json:
            try:
                json.loads(str(row[column]))
            except (TypeError, ValueError, json.JSONDecodeError) as exc:
                raise AllPlanetScanV2IntradayEventReactionError(
                    f"Invalid {column} in cluster {row['event_cluster_id']}"
                ) from exc
        provenance = json.loads(str(row["event_field_provenance_json"]))
        if provenance.get("event_receiver_matrix_class") != "EVENT_TIME_RECOMPUTED":
            raise AllPlanetScanV2IntradayEventReactionError(
                "Event receiver matrix class is not marked event-time recomputed."
            )
        if provenance.get("event_sequence_stage") != "EVENT_TIME_RECOMPUTED":
            raise AllPlanetScanV2IntradayEventReactionError(
                "Event sequence stage is not marked event-time recomputed."
            )
        graha_state = json.loads(str(row["event_all_graha_state_json"]))
        if set(graha_state) != set(BODIES):
            raise AllPlanetScanV2IntradayEventReactionError(
                f"Incomplete 12-body event state in cluster {row['event_cluster_id']}"
            )
        when_known = json.loads(str(row["when_known_json"]))
        if when_known.get("controller_before_event") != "PRE_EVENT":
            raise AllPlanetScanV2IntradayEventReactionError(
                "Controller-before field has invalid when-known provenance."
            )
    return {
        "row_count": len(rows),
        "complete_event_time_tn_matrix_count": sum(
            int(row["event_tn_candidate_search_count"]) == 168 for row in rows
        ),
        "unknown_unsupported_sequence_stage_count": sum(
            str(row["event_sequence_stage"]) == "UNKNOWN_UNSUPPORTED" for row in rows
        ),
    }


def _load_full_matrix_context(
    path: Path,
    start_date: date,
    end_date: date,
) -> tuple[dict[str, dict[str, str]], dict[str, str]]:
    rows = _read_csv_rows(path)
    if not rows:
        raise AllPlanetScanV2IntradayEventReactionError(
            f"Strict full-matrix input has no rows: {path}"
        )
    required = {
        "trading_date",
        "chart_id",
        "candidate_time_label",
        "primary_working_candidate",
        "receiver_matrix_class",
        "sequence_stage",
    }
    missing = sorted(required - set(rows[0]))
    if missing:
        raise AllPlanetScanV2IntradayEventReactionError(
            f"Strict full-matrix input is missing required columns: {missing}"
        )
    target: dict[str, dict[str, str]] = {}
    for row in rows:
        day_text = row["trading_date"]
        if not (start_date.isoformat() <= day_text <= end_date.isoformat()):
            continue
        if row["chart_id"] != TARGET_CHART_ID:
            continue
        if row["candidate_time_label"] != "12:00:00":
            continue
        if not _truth(row["primary_working_candidate"]):
            continue
        if day_text in target:
            raise AllPlanetScanV2IntradayEventReactionError(
                f"Duplicate strict full-matrix date: {day_text}"
            )
        target[day_text] = row
    if not target:
        raise AllPlanetScanV2IntradayEventReactionError(
            "Strict SOXX 12:00 full-matrix input has no rows in the selected range."
        )
    return target, rows[0]


def _emit_engine_progress(
    callback: Callable[[dict[str, object]], None] | None,
    phase_index: int,
    phase_name: str,
    progress: float,
    detail: str,
) -> None:
    if callback is None:
        return
    callback(
        {
            "phase_index": phase_index,
            "phase_total": 5,
            "phase_name": phase_name,
            "progress": max(0.0, min(1.0, progress)),
            "detail": detail,
        }
    )


def build_intraday_event_reaction_export(
    *,
    full_matrix_csv_path: Path | str,
    intraday_price_csv_path: Path | str,
    output_csv_path: Path | str,
    internal_audit_dir: Path | str,
    scan_start_date: date,
    scan_end_date: date,
    progress_callback: Callable[[dict[str, object]], None] | None = None,
    cancel_checker: Callable[[], bool] | None = None,
) -> dict[str, object]:
    """Build the optional strict-SOXX event-time reaction CSV and internal audits."""

    full_matrix_path = Path(full_matrix_csv_path)
    intraday_path = Path(intraday_price_csv_path)
    output_path = Path(output_csv_path)
    audit_dir = Path(internal_audit_dir)
    if not full_matrix_path.exists():
        raise AllPlanetScanV2IntradayEventReactionError(
            f"Strict full-matrix input not found: {full_matrix_path}"
        )
    full_matrix_by_date, metadata_template = _load_full_matrix_context(
        full_matrix_path, scan_start_date, scan_end_date
    )
    price, price_metadata = load_soxx_intraday_ohlcv_csv(intraday_path)
    granularity = int(price_metadata["price_granularity_minutes"])
    featured = add_bar_control_features(price, granularity)
    regular_dates = sorted(
        date.fromisoformat(value)
        for value in featured.loc[
            (featured["clock"] >= time(9, 30))
            & (featured["clock"] < time(16, 0))
            & (featured["trading_date"] >= scan_start_date.isoformat())
            & (featured["trading_date"] <= scan_end_date.isoformat()),
            "trading_date",
        ].unique()
    )
    if not regular_dates:
        raise AllPlanetScanV2IntradayPriceValidationError(
            "Uploaded intraday OHLCV file contains no regular-session bars in the selected range."
        )
    missing_context = sorted(
        day.isoformat() for day in regular_dates if day.isoformat() not in full_matrix_by_date
    )
    if missing_context:
        raise AllPlanetScanV2IntradayEventReactionError(
            f"Strict full-matrix input is missing selected trading dates: {missing_context}"
        )
    price_validation_rows = build_price_validation_rows(
        featured,
        regular_dates,
        granularity,
        str(price_metadata["bar_timestamp_semantics"]),
        list(price_metadata["source_supported_market_phases"]),
    )
    windows = _build_search_windows(featured, regular_dates)
    daily_context = build_daily_market_context(
        featured, regular_dates, price_validation_rows, granularity
    )
    registry_row = next(
        row
        for row in build_natal_chart_registry()
        if row["chart_id"] == TARGET_CHART_ID
    )
    natal_points = calculate_natal_receiver_points(registry_row)
    cache = PositionCache()

    _emit_engine_progress(
        progress_callback, 1, "Event discovery", 0.0, "Starting adaptive astrology event search"
    )
    solver_pass_rows: list[dict[str, object]] = []
    raw_events = discover_intraday_events(
        cache,
        natal_points,
        windows,
        progress_callback=lambda progress, detail: _emit_engine_progress(
            progress_callback, 1, "Event discovery", progress, detail
        ),
        cancel_checker=cancel_checker,
        exact_solver_pass_audit=solver_pass_rows,
    )
    clusters = cluster_intraday_events(raw_events)
    _emit_engine_progress(
        progress_callback,
        1,
        "Event discovery",
        1.0,
        f"{len(raw_events)} events grouped into {len(clusters)} clusters",
    )

    _emit_engine_progress(
        progress_callback,
        2,
        "Event-time receiver recalculation",
        0.0,
        "Calculating complete 12 x 14 receiver matrices",
    )
    event_rows = attach_event_time_state(
        clusters,
        cache,
        natal_points,
        full_matrix_by_date,
        full_matrix_path,
        intraday_path,
        registry_row,
        progress_callback=lambda progress, detail: _emit_engine_progress(
            progress_callback,
            2,
            "Event-time receiver recalculation",
            progress,
            detail,
        ),
        cancel_checker=cancel_checker,
    )
    checkpoint_audit, checkpoint_timelines, persistence_by_day = build_receiver_checkpoints(
        regular_dates,
        price_validation_rows,
        cache,
        natal_points,
        event_rows,
    )

    _emit_engine_progress(
        progress_callback,
        3,
        "Price reaction calculation",
        0.0,
        "Measuring completed-bar control and post-event reactions",
    )
    reaction_rows = attach_price_reactions(
        event_rows,
        featured,
        granularity,
        price_validation_rows,
        daily_context,
        checkpoint_timelines,
        persistence_by_day,
        progress_callback=lambda progress, detail: _emit_engine_progress(
            progress_callback, 3, "Price reaction calculation", progress, detail
        ),
        cancel_checker=cancel_checker,
    )

    _emit_engine_progress(
        progress_callback,
        4,
        "Matched null tests",
        0.0,
        "Building market-phase and cash-open matched controls",
    )
    null_joined, null_audit = build_matched_null_tests(
        reaction_rows,
        featured,
        granularity,
        daily_context,
        progress_callback=lambda progress, detail: _emit_engine_progress(
            progress_callback, 4, "Matched null tests", progress, detail
        ),
        cancel_checker=cancel_checker,
    )
    final_rows = finalize_event_rows(
        apply_first_punch_classification(
            null_joined, featured, granularity, daily_context
        )
    )
    for row in final_rows:
        row["price_timezone_original"] = price_metadata["price_timezone_original"]
        row["price_timezone_normalized"] = price_metadata[
            "price_timezone_normalized"
        ]
    validation = validate_intraday_event_reaction_rows(final_rows, regular_dates)

    _emit_engine_progress(
        progress_callback, 5, "CSV generation", 0.0, "Writing event CSV and internal audits"
    )
    audit_dir.mkdir(parents=True, exist_ok=True)
    coverage_rows = build_event_coverage_audit(raw_events, windows)
    provenance_rows = build_field_provenance_audit()
    exact_solver_audit = build_exact_event_solver_acceptance_audit(
        raw_events, solver_pass_rows
    )
    opening_summary_rows = build_daily_opening_branch_summary(
        final_rows,
        daily_context,
        price_validation_rows,
        str(price_metadata["source_sha256"]),
        featured,
        granularity,
    )
    path_coverage_audit = build_path_coverage_audit(
        final_rows, str(price_metadata["source_sha256"])
    )
    path_coverage_summary = build_path_coverage_summary(
        final_rows, path_coverage_audit
    )
    event_matrix_audit = [
        {
            "event_cluster_id": row["event_cluster_id"],
            "target_trading_date": row["target_trading_date"],
            "event_cluster_start_et": row["event_cluster_start_et"],
            "event_tn_candidate_search_count": row["event_tn_candidate_search_count"],
            "event_receiver_hit_count": row["event_receiver_hit_count"],
            "event_top_receiver_body": row["event_top_receiver_body"],
            "event_top_receiver_target": row["event_top_receiver_target"],
            "event_receiver_matrix_class": row["event_receiver_matrix_class"],
            "event_sequence_stage": row["event_sequence_stage"],
            "matrix_complete": _bool(int(row["event_tn_candidate_search_count"]) == 168),
        }
        for row in final_rows
    ]
    paths = {
        "event_coverage_audit_path": audit_dir / "event_coverage_audit.csv",
        "event_field_provenance_path": audit_dir / "event_field_provenance.csv",
        "price_validation_path": audit_dir / "price_validation.csv",
        "receiver_checkpoint_audit_path": audit_dir / "receiver_checkpoint_audit.csv",
        "event_time_receiver_matrix_audit_path": audit_dir
        / "event_time_receiver_matrix_audit.csv",
        "null_test_audit_path": audit_dir / "null_test_audit.csv",
        "exact_event_solver_audit_path": audit_dir / "exact_event_solver_audit.csv",
        "daily_opening_branch_summary_path": audit_dir
        / "daily_opening_branch_summary.csv",
        "path_coverage_audit_path": audit_dir / "path_coverage_audit.csv",
        "path_coverage_summary_path": audit_dir / "path_coverage_summary.json",
        "intraday_engine_summary_path": audit_dir / "intraday_engine_summary.json",
    }
    _write_csv(paths["event_coverage_audit_path"], coverage_rows)
    _write_csv(paths["event_field_provenance_path"], provenance_rows)
    _write_csv(paths["price_validation_path"], price_validation_rows)
    _write_csv(paths["receiver_checkpoint_audit_path"], checkpoint_audit)
    _write_csv(paths["event_time_receiver_matrix_audit_path"], event_matrix_audit)
    _write_csv(paths["null_test_audit_path"], null_audit)
    _write_csv(paths["exact_event_solver_audit_path"], exact_solver_audit)
    _write_csv(paths["daily_opening_branch_summary_path"], opening_summary_rows)
    _write_csv(paths["path_coverage_audit_path"], path_coverage_audit)
    paths["path_coverage_summary_path"].write_text(
        json.dumps(
            path_coverage_summary,
            ensure_ascii=False,
            sort_keys=True,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    _write_csv(output_path, final_rows)

    coverage_complete = all(_truth(row["coverage_complete"]) for row in coverage_rows)
    complete_matrices = int(validation["complete_event_time_tn_matrix_count"])
    exact_events = [
        row
        for row in raw_events
        if str(row["event_type"]).endswith("_EXACT")
        and str(row["event_type"]).startswith("TRANSIT_TO_")
    ]
    exact_ids = [
        str(row.get("tn_aspect_pass_id") or row.get("aspect_pass_id") or "")
        for row in exact_events
    ]
    exactness_pass = all(
        str(row.get("exact_solver_status")) == "EXACT_ROOT_VERIFIED"
        and (_safe_float(row.get("exact_residual_deg")) or 0.0)
        <= EXACT_RESIDUAL_TOLERANCE_DEG + 1e-12
        for row in exact_events
    ) and len(exact_ids) == len(set(exact_ids))
    path_incomplete_count = int(
        path_coverage_summary["unique_rows_with_any_incomplete_path"]
    )
    partial_sessions = [
        row["trading_date"]
        for row in price_validation_rows
        if row["session_status"] == "PARTIAL_SESSION"
    ]
    if not exactness_pass:
        coverage_verdict = "EVENT_EXACTNESS_COVERAGE_FAILED"
    elif not coverage_complete or complete_matrices != len(final_rows):
        coverage_verdict = "PARTIAL_INTRADAY_EVENT_COVERAGE"
    elif (
        int(path_coverage_summary["incomplete_horizon_windows"])
        or int(path_coverage_summary["unavailable_horizon_windows"])
        or partial_sessions
    ):
        coverage_verdict = "PRICE_PATH_COVERAGE_PARTIAL"
    else:
        coverage_verdict = "FULL_INTRADAY_EVENT_COVERAGE_VERIFIED"
    summary = {
        "intraday_event_reaction_schema": INTRADAY_EVENT_REACTION_SCHEMA,
        "intraday_event_reaction_version": INTRADAY_EVENT_REACTION_VERSION,
        "analysis_engine_version": ANALYSIS_ENGINE_VERSION,
        "selected_start_date": scan_start_date.isoformat(),
        "selected_end_date": scan_end_date.isoformat(),
        "selected_trading_dates": [value.isoformat() for value in regular_dates],
        "full_matrix_input_filename": full_matrix_path.name,
        "full_matrix_input_sha256": _file_sha256(full_matrix_path),
        "intraday_price_filename": intraday_path.name,
        "intraday_price_sha256": _file_sha256(intraday_path),
        "price_granularity_minutes": granularity,
        "bar_timestamp_semantics": price_metadata["bar_timestamp_semantics"],
        "source_supported_market_phases": price_metadata[
            "source_supported_market_phases"
        ],
        "raw_event_count": len(raw_events),
        "event_cluster_row_count": len(final_rows),
        "complete_event_time_tn_matrix_count": complete_matrices,
        "unknown_unsupported_sequence_stage_count": validation[
            "unknown_unsupported_sequence_stage_count"
        ],
        "partial_session_dates": partial_sessions,
        "tt_exact_event_count": sum(
            row["event_type"] == "TRANSIT_TO_TRANSIT_EXACT"
            for row in raw_events
        ),
        "tn_exact_event_count": sum(
            row["event_type"] == "TRANSIT_TO_NATAL_EXACT"
            for row in raw_events
        ),
        "input_interval_gap_count": sum(
            int(row["input_interval_gap_count"])
            for row in price_validation_rows
        ),
        "reaction_path_incomplete_row_count": path_incomplete_count,
        "path_coverage_summary": path_coverage_summary,
        "coverage_verdict": coverage_verdict,
        "implementation_verdict": "PHASE2_2_PATH_PROVENANCE_READY",
        "warnings": sorted(set(price_metadata["warnings"])),
    }
    paths["intraday_engine_summary_path"].write_text(
        json.dumps(summary, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    _emit_engine_progress(
        progress_callback,
        5,
        "CSV generation",
        1.0,
        f"{len(final_rows)} event-cluster rows written",
    )
    return {
        "intraday_event_reaction_csv_path": output_path,
        "intraday_event_reaction_csv_filename": output_path.name,
        "intraday_event_reaction_csv_sha256": _file_sha256(output_path),
        "intraday_event_reaction_row_count": len(final_rows),
        "intraday_raw_event_count": len(raw_events),
        "intraday_complete_event_time_tn_matrix_count": complete_matrices,
        "intraday_unknown_unsupported_sequence_stage_count": validation[
            "unknown_unsupported_sequence_stage_count"
        ],
        "intraday_coverage_verdict": coverage_verdict,
        "intraday_price_granularity_minutes": granularity,
        "intraday_price_filename": intraday_path.name,
        "intraday_price_sha256": _file_sha256(intraday_path),
        "intraday_price_timezone_original": price_metadata["price_timezone_original"],
        "intraday_price_timezone_normalized": price_metadata[
            "price_timezone_normalized"
        ],
        **paths,
    }

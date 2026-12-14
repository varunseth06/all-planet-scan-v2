from __future__ import annotations

import csv
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path

import swisseph as swe

from all_planet_scan_v2 import (
    ASPECTS,
    EXACT_RESIDUAL_TOLERANCE_DEG,
    NODE_TYPE,
    PHASE_COMPARE_EPSILON_DEG,
    PHASE_PROBE_SECONDS,
    SCANNER_VERSION,
    SCHEMA_VERSION,
    SWE_BODY_IDS,
    aspect_residual,
    canonical_separation,
    jd_from_datetime,
    normalize_longitude,
    phase_from_local_orb,
)
from all_planet_scan_v2_natal_chart_registry import (
    NATAL_CHART_REGISTRY_SCHEMA,
    NATAL_CHART_REGISTRY_VERSION,
    validate_natal_chart_registry_rows,
)
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION


DAILY_RECEIVER_HITS_SCHEMA = "APS_DAILY_NATAL_RECEIVER_HITS_V0_1"
DAILY_RECEIVER_HITS_VERSION = "0.1.0"
RECEIVER_HIT_ORB_DEGREES = 1.0

TRANSIT_BODY_ORDER = ("Sun", "Moon", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu")
RECEIVER_POINT_ORDER = ("ASC", "MC", "Moon", "Sun", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu")
CHART_ID_ORDER = (
    "SOX_INDEX_1993_12_01_09_30_ET",
    "SOXX_ETF_2001_07_10_12_00_ET",
    "SOXX_ETF_2001_07_10_09_30_ET",
    "SOXX_ETF_2001_07_10_16_00_ET",
)
PLANET_RECEIVER_POINTS = ("Sun", "Moon", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu")
ANGLE_RECEIVER_POINTS = ("ASC", "MC")
MAJOR_ASPECTS = tuple((name, ASPECTS[name]) for name in ("CONJUNCTION", "SEXTILE", "SQUARE", "TRINE", "OPPOSITION"))
PHASES = ("APPLYING", "EXACT", "SEPARATING")

FAST_TRANSIT_BODIES = {"Sun", "Moon", "Mercury", "Venus", "Mars"}
NON_LUNAR_FAST_TRANSIT_BODIES = {"Sun", "Mercury", "Venus", "Mars"}
SLOW_TRANSIT_BODIES = {"Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu"}
OUTER_TRANSIT_BODIES = {"Uranus", "Neptune", "Pluto"}
NODE_TRANSIT_BODIES = {"Rahu", "Ketu"}

RECEIVER_POINT_CATEGORIES = {
    "ASC": "ANGLE",
    "MC": "ANGLE",
    "Moon": "MOON",
    "Sun": "VISIBILITY",
    "Mercury": "COMPUTATION",
    "Venus": "VALUE",
    "Mars": "FORCE",
    "Jupiter": "EXPANSION",
    "Saturn": "RESTRICTION",
    "Uranus": "DISCONTINUITY",
    "Neptune": "CLARITY",
    "Pluto": "CONCENTRATION",
    "Rahu": "NODE",
    "Ketu": "NODE",
}
CATEGORY_COLUMN_MAP = {
    "ANGLE": "angle_hit_count",
    "MOON": "moon_hit_count",
    "VISIBILITY": "visibility_hit_count",
    "COMPUTATION": "computation_hit_count",
    "VALUE": "value_hit_count",
    "FORCE": "force_hit_count",
    "EXPANSION": "expansion_hit_count",
    "RESTRICTION": "restriction_hit_count",
    "DISCONTINUITY": "discontinuity_hit_count",
    "CLARITY": "clarity_hit_count",
    "CONCENTRATION": "concentration_hit_count",
    "NODE": "node_hit_count",
}

FORBIDDEN_RECEIVER_HITS_COLUMN_FRAGMENTS = [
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

REQUIRED_ENRICHED_COLUMNS = [
    "schema_version",
    "scanner_version",
    "export_schema_version",
    "scan_start_utc",
    "scan_end_utc",
    "event_id",
    "event_time_utc",
    "event_label",
    *[f"{body}_sidereal_longitude" for body in TRANSIT_BODY_ORDER],
    *[f"{body}_longitude_speed" for body in TRANSIT_BODY_ORDER],
    *[f"{body}_retrograde" for body in TRANSIT_BODY_ORDER],
]
REQUIRED_REGISTRY_COLUMNS = [
    "natal_chart_registry_schema",
    "natal_chart_registry_version",
    "chart_id",
    "entity_name",
    "chart_type",
    "event_time_local",
    "event_datetime_utc",
    "timezone",
    "location_label",
    "latitude",
    "longitude",
    "candidate_priority",
    "primary_working_candidate",
    "time_confidence",
    "zodiac_frame",
    "ayanamsha_name",
    "node_type",
    "receiver_points_enabled_json",
    "prohibited_methods_json",
]

DAILY_RECEIVER_HITS_COLUMNS = [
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
    "receiver_points_scope",
    "source_schema_version",
    "source_scanner_version",
    "source_export_schema_version",
    "source_registry_schema",
    "source_registry_version",
    "scan_start_utc",
    "scan_end_utc",
    "natal_utc_datetime",
    "natal_timezone",
    "natal_location_name",
    "natal_latitude",
    "natal_longitude",
    "zodiac_frame",
    "ayanamsha_name",
    "node_type",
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
    "receiver_hits_json",
    "receiver_summary_json",
]


class AllPlanetScanV2DailyReceiverHitsError(ValueError):
    """Raised when daily receiver-hit generation cannot proceed."""


class AllPlanetScanV2DailyReceiverHitsValidationError(AllPlanetScanV2DailyReceiverHitsError):
    """Raised when a daily receiver-hit sidecar fails validation."""


def _compact_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _date_range(start: date, end: date) -> list[date]:
    days: list[date] = []
    current = start
    while current <= end:
        days.append(current)
        current += timedelta(days=1)
    return days


def _format_float(value: float) -> str:
    rounded = round(float(value), 9)
    if rounded == 0.0:
        rounded = 0.0
    return str(rounded)


def _round_float(value: float) -> float:
    rounded = round(float(value), 9)
    if rounded == 0.0:
        rounded = 0.0
    return rounded


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=DAILY_RECEIVER_HITS_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def _require_columns(rows: list[dict[str, str]], columns: list[str], label: str) -> None:
    if not rows:
        return
    missing = [column for column in columns if column not in rows[0]]
    if missing:
        raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Missing required {label} columns: {missing}")


def _validate_enriched_rows(enriched_rows: list[dict[str, str]]) -> dict[str, str]:
    _require_columns(enriched_rows, REQUIRED_ENRICHED_COLUMNS, "enriched")
    if not enriched_rows:
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Receiver hits require at least one enriched event row.")
    metadata = {
        "schema_version": enriched_rows[0]["schema_version"],
        "scanner_version": enriched_rows[0]["scanner_version"],
        "export_schema_version": enriched_rows[0]["export_schema_version"],
        "scan_start_utc": enriched_rows[0]["scan_start_utc"],
        "scan_end_utc": enriched_rows[0]["scan_end_utc"],
    }
    for row in enriched_rows:
        for column, expected in metadata.items():
            if row.get(column) != expected:
                raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Mixed enriched metadata in {column}.")
    if metadata["schema_version"] != SCHEMA_VERSION:
        raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Stale raw schema for receiver hits: {metadata['schema_version']}")
    if metadata["scanner_version"] != SCANNER_VERSION:
        raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Stale scanner version for receiver hits: {metadata['scanner_version']}")
    if metadata["export_schema_version"] != EXPORT_SCHEMA_VERSION:
        raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Stale enriched export schema for receiver hits: {metadata['export_schema_version']}")
    return metadata


def _validate_registry_rows(registry_rows: list[dict[str, str]]) -> None:
    _require_columns(registry_rows, REQUIRED_REGISTRY_COLUMNS, "natal registry")
    validate_natal_chart_registry_rows(registry_rows)
    for row in registry_rows:
        _validate_registry_row_for_receiver_hits(row)


def _validate_registry_row_for_receiver_hits(row: dict[str, str]) -> None:
    _require_columns([row], REQUIRED_REGISTRY_COLUMNS, "natal registry")
    if row["natal_chart_registry_schema"] != NATAL_CHART_REGISTRY_SCHEMA:
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Stale natal chart registry schema.")
    if row["natal_chart_registry_version"] != NATAL_CHART_REGISTRY_VERSION:
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Stale natal chart registry version.")
    if row["zodiac_frame"] != "SIDEREAL_LAHIRI" or row["ayanamsha_name"] != "LAHIRI" or row["node_type"] != NODE_TYPE:
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Unsupported natal registry frame metadata.")
    receiver_payload = json.loads(row["receiver_points_enabled_json"])
    prohibited_payload = json.loads(row["prohibited_methods_json"])
    if receiver_payload["houses"]["enabled"] is not False or receiver_payload["houses"]["status"] != "PROHIBITED":
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Houses must remain prohibited for receiver hits.")
    for prohibited in ["houses", "dashas", "full_shadbala", "vargas"]:
        if prohibited not in prohibited_payload.get("prohibited_until_verified_time", []):
            raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Missing prohibited method: {prohibited}")


def _swe_sidereal_longitude(body: str, jd: float) -> float:
    swe.set_sid_mode(swe.SIDM_LAHIRI)
    if body == "Ketu":
        return normalize_longitude(_swe_sidereal_longitude("Rahu", jd) + 180.0)
    raw_sidereal, _ = swe.calc_ut(jd, SWE_BODY_IDS[body], swe.FLG_SWIEPH | swe.FLG_SPEED | swe.FLG_SIDEREAL)
    return normalize_longitude(float(raw_sidereal[0]))


def calculate_natal_receiver_points(registry_row: dict[str, str]) -> dict[str, dict[str, object]]:
    """Calculate registered natal receiver points without exporting house cusps."""

    _validate_registry_row_for_receiver_hits(registry_row)
    jd = jd_from_datetime(_parse_utc(registry_row["event_datetime_utc"]))
    lat = float(registry_row["latitude"])
    lon = float(registry_row["longitude"])
    points: dict[str, dict[str, object]] = {}
    receiver_payload = json.loads(registry_row["receiver_points_enabled_json"])

    for point in PLANET_RECEIVER_POINTS:
        if point == "Moon":
            status = receiver_payload["moon"]["status"]
        else:
            status = receiver_payload["date_stable_planets"]["status"]
        points[point] = {
            "longitude": _swe_sidereal_longitude(point, jd),
            "category": RECEIVER_POINT_CATEGORIES[point],
            "status": status,
        }

    swe.set_sid_mode(swe.SIDM_LAHIRI)
    try:
        _, ascmc = swe.houses_ex(jd, lat, lon, b"P", swe.FLG_SIDEREAL)
        asc = normalize_longitude(float(ascmc[0]))
        mc = normalize_longitude(float(ascmc[1]))
    except Exception:
        _, ascmc = swe.houses_ex(jd, lat, lon, b"P")
        ayanamsha = swe.get_ayanamsa_ut(jd)
        asc = normalize_longitude(float(ascmc[0]) - ayanamsha)
        mc = normalize_longitude(float(ascmc[1]) - ayanamsha)

    for point, longitude in (("ASC", asc), ("MC", mc)):
        points[point] = {
            "longitude": longitude,
            "category": RECEIVER_POINT_CATEGORIES[point],
            "status": receiver_payload["angles"]["status"],
        }

    ketu_error = canonical_separation(points["Ketu"]["longitude"], normalize_longitude(points["Rahu"]["longitude"] + 180.0))
    if ketu_error > 1e-8:
        raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Natal node antipodality failure: {ketu_error}")

    return {point: points[point] for point in RECEIVER_POINT_ORDER}


def _candidate_time_label(registry_row: dict[str, str]) -> str:
    return registry_row["event_time_local"]


def _closest_major_aspect(transit_longitude: float, receiver_longitude: float) -> tuple[str, float, float]:
    separation = canonical_separation(transit_longitude, receiver_longitude)
    aspect, target = min(MAJOR_ASPECTS, key=lambda item: (abs(separation - item[1]), item[1]))
    return aspect, target, abs(separation - target)


def _receiver_orb_at(body: str, natal_longitude: float, target: float, jd: float) -> float:
    transit_longitude = _swe_sidereal_longitude(body, jd)
    return abs(aspect_residual(transit_longitude, natal_longitude, target))


def _receiver_phase(body: str, natal_longitude: float, event_dt: datetime, target: float, current_orb: float) -> str:
    jd = jd_from_datetime(event_dt)

    def orb_at_jd(value: float) -> float:
        return _receiver_orb_at(body, natal_longitude, target, value)

    phase = phase_from_local_orb(current_orb, orb_at_jd, jd)
    if phase in PHASES:
        return phase
    slopes: list[float] = []
    for seconds in PHASE_PROBE_SECONDS:
        delta = seconds / 86400.0
        before = orb_at_jd(jd - delta)
        after = orb_at_jd(jd + delta)
        if abs(after - before) > PHASE_COMPARE_EPSILON_DEG:
            slopes.append(after - before)
    if slopes:
        return "APPLYING" if sorted(slopes)[len(slopes) // 2] < 0.0 else "SEPARATING"
    return "EXACT"


def _event_hit_records(row: dict[str, str], chart_id: str, natal_points: dict[str, dict[str, object]]) -> list[dict[str, object]]:
    event_dt = _parse_utc(row["event_time_utc"])
    records: list[dict[str, object]] = []
    for transit_body in TRANSIT_BODY_ORDER:
        transit_longitude = float(row[f"{transit_body}_sidereal_longitude"])
        for receiver_point in RECEIVER_POINT_ORDER:
            natal_longitude = float(natal_points[receiver_point]["longitude"])
            aspect, target, orb = _closest_major_aspect(transit_longitude, natal_longitude)
            if orb > RECEIVER_HIT_ORB_DEGREES + 1e-12:
                continue
            phase = "EXACT" if orb <= EXACT_RESIDUAL_TOLERANCE_DEG + 1e-12 else _receiver_phase(transit_body, natal_longitude, event_dt, target, orb)
            records.append(
                {
                    "event_id": row["event_id"],
                    "event_time_utc": row["event_time_utc"],
                    "event_label": row["event_label"],
                    "chart_id": chart_id,
                    "transit_body": transit_body,
                    "receiver_point": receiver_point,
                    "receiver_category": RECEIVER_POINT_CATEGORIES[receiver_point],
                    "aspect": aspect,
                    "target_degrees": _round_float(target),
                    "orb_degrees": _round_float(orb),
                    "phase": phase,
                    "transit_sidereal_lahiri_longitude": _round_float(transit_longitude),
                    "natal_sidereal_lahiri_longitude": _round_float(natal_longitude),
                }
            )
    return records


def _sort_hits(hits: list[dict[str, object]]) -> list[dict[str, object]]:
    return sorted(
        hits,
        key=lambda hit: (
            str(hit["event_time_utc"]),
            str(hit["event_id"]),
            TRANSIT_BODY_ORDER.index(str(hit["transit_body"])),
            RECEIVER_POINT_ORDER.index(str(hit["receiver_point"])),
            float(hit["target_degrees"]),
            float(hit["orb_degrees"]),
        ),
    )


def _empty_counts() -> dict[str, int]:
    return {
        "receiver_hit_count": 0,
        "receiver_applying_count": 0,
        "receiver_exact_count": 0,
        "receiver_separating_count": 0,
        "angle_hit_count": 0,
        "moon_hit_count": 0,
        "visibility_hit_count": 0,
        "computation_hit_count": 0,
        "value_hit_count": 0,
        "force_hit_count": 0,
        "expansion_hit_count": 0,
        "restriction_hit_count": 0,
        "discontinuity_hit_count": 0,
        "clarity_hit_count": 0,
        "concentration_hit_count": 0,
        "node_hit_count": 0,
        "transit_fast_hit_count": 0,
        "transit_non_lunar_fast_hit_count": 0,
        "transit_slow_hit_count": 0,
        "transit_outer_hit_count": 0,
        "transit_node_hit_count": 0,
        "transit_mars_hit_count": 0,
        "transit_moon_hit_count": 0,
    }


def _counts_from_hits(hits: list[dict[str, object]]) -> dict[str, int]:
    counts = _empty_counts()
    counts["receiver_hit_count"] = len(hits)
    for hit in hits:
        phase = str(hit["phase"])
        receiver_category = str(hit["receiver_category"])
        transit_body = str(hit["transit_body"])
        counts[f"receiver_{phase.lower()}_count"] += 1
        counts[CATEGORY_COLUMN_MAP[receiver_category]] += 1
        if transit_body in FAST_TRANSIT_BODIES:
            counts["transit_fast_hit_count"] += 1
        if transit_body in NON_LUNAR_FAST_TRANSIT_BODIES:
            counts["transit_non_lunar_fast_hit_count"] += 1
        if transit_body in SLOW_TRANSIT_BODIES:
            counts["transit_slow_hit_count"] += 1
        if transit_body in OUTER_TRANSIT_BODIES:
            counts["transit_outer_hit_count"] += 1
        if transit_body in NODE_TRANSIT_BODIES:
            counts["transit_node_hit_count"] += 1
        if transit_body == "Mars":
            counts["transit_mars_hit_count"] += 1
        if transit_body == "Moon":
            counts["transit_moon_hit_count"] += 1
    return counts


def _top_hit(hits: list[dict[str, object]]) -> dict[str, object] | None:
    if not hits:
        return None
    return min(hits, key=lambda hit: float(hit["orb_degrees"]))


def _summary_json(hits: list[dict[str, object]], counts: dict[str, int], top_hit: dict[str, object] | None) -> str:
    return _compact_json(
        {
            "receiver_hit_count": counts["receiver_hit_count"],
            "category_counts": {
                "ANGLE": counts["angle_hit_count"],
                "MOON": counts["moon_hit_count"],
                "VISIBILITY": counts["visibility_hit_count"],
                "COMPUTATION": counts["computation_hit_count"],
                "VALUE": counts["value_hit_count"],
                "FORCE": counts["force_hit_count"],
                "EXPANSION": counts["expansion_hit_count"],
                "RESTRICTION": counts["restriction_hit_count"],
                "DISCONTINUITY": counts["discontinuity_hit_count"],
                "CLARITY": counts["clarity_hit_count"],
                "CONCENTRATION": counts["concentration_hit_count"],
                "NODE": counts["node_hit_count"],
            },
            "transit_group_counts": {
                "fast": counts["transit_fast_hit_count"],
                "non_lunar_fast": counts["transit_non_lunar_fast_hit_count"],
                "slow": counts["transit_slow_hit_count"],
                "outer": counts["transit_outer_hit_count"],
                "node": counts["transit_node_hit_count"],
                "mars": counts["transit_mars_hit_count"],
                "moon": counts["transit_moon_hit_count"],
            },
            "top_hit": {
                "event_id": "" if top_hit is None else top_hit["event_id"],
                "transit_body": "" if top_hit is None else top_hit["transit_body"],
                "receiver_point": "" if top_hit is None else top_hit["receiver_point"],
                "aspect": "" if top_hit is None else top_hit["aspect"],
                "orb_degrees": "" if top_hit is None else top_hit["orb_degrees"],
                "phase": "" if top_hit is None else top_hit["phase"],
                "receiver_category": "" if top_hit is None else top_hit["receiver_category"],
            },
        }
    )


def build_daily_receiver_hits_from_enriched_rows(
    enriched_rows: list[dict[str, str]],
    natal_registry_rows: list[dict[str, str]],
    scan_start_utc: str | datetime,
    scan_end_utc: str | datetime,
) -> list[dict[str, str]]:
    _validate_registry_rows(natal_registry_rows)
    metadata = _validate_enriched_rows(enriched_rows)
    start_dt = _parse_utc(scan_start_utc) if isinstance(scan_start_utc, str) else scan_start_utc.astimezone(timezone.utc)
    end_dt = _parse_utc(scan_end_utc) if isinstance(scan_end_utc, str) else scan_end_utc.astimezone(timezone.utc)
    dates = _date_range(start_dt.date(), end_dt.date())
    rows_by_date: dict[str, list[dict[str, str]]] = {day.isoformat(): [] for day in dates}
    for row in enriched_rows:
        event_day = _parse_utc(row["event_time_utc"]).date().isoformat()
        if event_day in rows_by_date:
            rows_by_date[event_day].append(row)

    natal_points_by_chart = {registry_row["chart_id"]: calculate_natal_receiver_points(registry_row) for registry_row in natal_registry_rows}
    output: list[dict[str, str]] = []
    for day in dates:
        date_key = day.isoformat()
        event_rows = sorted(rows_by_date[date_key], key=lambda row: (row["event_time_utc"], row["event_id"]))
        for registry_row in natal_registry_rows:
            chart_id = registry_row["chart_id"]
            hits: list[dict[str, object]] = []
            for event_row in event_rows:
                hits.extend(_event_hit_records(event_row, chart_id, natal_points_by_chart[chart_id]))
            hits = _sort_hits(hits)
            counts = _counts_from_hits(hits)
            top = _top_hit(hits)
            row: dict[str, str] = {
                "receiver_hits_schema": DAILY_RECEIVER_HITS_SCHEMA,
                "receiver_hits_version": DAILY_RECEIVER_HITS_VERSION,
                "date_utc": date_key,
                "chart_id": chart_id,
                "entity_name": registry_row["entity_name"],
                "chart_type": registry_row["chart_type"],
                "candidate_time_label": _candidate_time_label(registry_row),
                "candidate_priority": registry_row["candidate_priority"],
                "primary_working_candidate": registry_row["primary_working_candidate"],
                "chart_time_quality": registry_row["time_confidence"],
                "receiver_points_scope": "DATE_STABLE_PLANETS_PLUS_CANDIDATE_MOON_ANGLES",
                "source_schema_version": metadata["schema_version"],
                "source_scanner_version": metadata["scanner_version"],
                "source_export_schema_version": metadata["export_schema_version"],
                "source_registry_schema": registry_row["natal_chart_registry_schema"],
                "source_registry_version": registry_row["natal_chart_registry_version"],
                "scan_start_utc": metadata["scan_start_utc"],
                "scan_end_utc": metadata["scan_end_utc"],
                "natal_utc_datetime": registry_row["event_datetime_utc"],
                "natal_timezone": registry_row["timezone"],
                "natal_location_name": registry_row["location_label"],
                "natal_latitude": registry_row["latitude"],
                "natal_longitude": registry_row["longitude"],
                "zodiac_frame": registry_row["zodiac_frame"],
                "ayanamsha_name": registry_row["ayanamsha_name"],
                "node_type": registry_row["node_type"],
                **{column: str(counts[column]) for column in counts},
                "top_receiver_hit": "" if top is None else f'{top["transit_body"]} {top["aspect"]} {top["receiver_point"]}',
                "top_receiver_event_id": "" if top is None else str(top["event_id"]),
                "top_receiver_event_time_utc": "" if top is None else str(top["event_time_utc"]),
                "top_receiver_event_label": "" if top is None else str(top["event_label"]),
                "top_receiver_transit_body": "" if top is None else str(top["transit_body"]),
                "top_receiver_point": "" if top is None else str(top["receiver_point"]),
                "top_receiver_aspect": "" if top is None else str(top["aspect"]),
                "top_receiver_orb": "" if top is None else _format_float(float(top["orb_degrees"])),
                "top_receiver_phase": "" if top is None else str(top["phase"]),
                "top_receiver_category": "" if top is None else str(top["receiver_category"]),
                "receiver_hits_json": _compact_json(hits),
                "receiver_summary_json": _summary_json(hits, counts, top),
            }
            output.append({column: row.get(column, "") for column in DAILY_RECEIVER_HITS_COLUMNS})
    validate_daily_receiver_hits_rows(output)
    return output


def validate_daily_receiver_hits_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Daily receiver hits cannot be empty.")
    offenders = [
        column
        for column in DAILY_RECEIVER_HITS_COLUMNS
        for fragment in FORBIDDEN_RECEIVER_HITS_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Daily receiver hits contain forbidden columns: {offenders}")
    sox_columns = [column for column in DAILY_RECEIVER_HITS_COLUMNS if "SOX" in column.upper()]
    if sox_columns:
        raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Daily receiver hits contain SOX/SOXX-specific columns: {sox_columns}")

    keys = [(row["date_utc"], row["chart_id"]) for row in rows]
    if len(keys) != len(set(keys)):
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Duplicate date_utc/chart_id receiver rows.")
    sorted_rows = sorted(
        rows,
        key=lambda row: (
            row["date_utc"],
            CHART_ID_ORDER.index(row["chart_id"]) if row["chart_id"] in CHART_ID_ORDER else len(CHART_ID_ORDER),
        ),
    )
    if rows != sorted_rows:
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Daily receiver hits rows are not deterministically sorted.")

    for row in rows:
        if list(row) != DAILY_RECEIVER_HITS_COLUMNS:
            raise AllPlanetScanV2DailyReceiverHitsValidationError("Daily receiver hits columns are not in the expected order.")
        if row["receiver_hits_schema"] != DAILY_RECEIVER_HITS_SCHEMA:
            raise AllPlanetScanV2DailyReceiverHitsValidationError("Stale receiver hits schema.")
        if row["receiver_hits_version"] != DAILY_RECEIVER_HITS_VERSION:
            raise AllPlanetScanV2DailyReceiverHitsValidationError("Stale receiver hits version.")
        if row["source_schema_version"] != SCHEMA_VERSION or row["source_scanner_version"] != SCANNER_VERSION:
            raise AllPlanetScanV2DailyReceiverHitsValidationError("Stale receiver hits source raw metadata.")
        if row["source_export_schema_version"] != EXPORT_SCHEMA_VERSION:
            raise AllPlanetScanV2DailyReceiverHitsValidationError("Stale receiver hits source export schema.")
        if row["source_registry_schema"] != NATAL_CHART_REGISTRY_SCHEMA or row["source_registry_version"] != NATAL_CHART_REGISTRY_VERSION:
            raise AllPlanetScanV2DailyReceiverHitsValidationError("Stale receiver hits source registry metadata.")

        hits = json.loads(row["receiver_hits_json"])
        if row["receiver_hits_json"] != _compact_json(hits):
            raise AllPlanetScanV2DailyReceiverHitsValidationError("receiver_hits_json is not deterministic.")
        counts = _counts_from_hits(hits)
        for column, expected in counts.items():
            if int(row[column]) != expected:
                raise AllPlanetScanV2DailyReceiverHitsValidationError(f"Receiver hit count mismatch for {column}.")
        if int(row["receiver_hit_count"]) != len(hits):
            raise AllPlanetScanV2DailyReceiverHitsValidationError("receiver_hit_count does not match JSON length.")

        previous_key = None
        for hit in hits:
            if set(hit) != {
                "event_id",
                "event_time_utc",
                "event_label",
                "chart_id",
                "transit_body",
                "receiver_point",
                "receiver_category",
                "aspect",
                "target_degrees",
                "orb_degrees",
                "phase",
                "transit_sidereal_lahiri_longitude",
                "natal_sidereal_lahiri_longitude",
            }:
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Invalid receiver hit JSON keys.")
            if hit["chart_id"] != row["chart_id"]:
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Receiver hit chart_id mismatch.")
            if hit["transit_body"] not in TRANSIT_BODY_ORDER or hit["receiver_point"] not in RECEIVER_POINT_ORDER:
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Invalid transit body or receiver point.")
            if hit["receiver_category"] != RECEIVER_POINT_CATEGORIES[hit["receiver_point"]]:
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Receiver category mismatch.")
            if hit["aspect"] not in dict(MAJOR_ASPECTS) or hit["phase"] not in PHASES:
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Invalid receiver aspect or phase.")
            if float(hit["orb_degrees"]) > RECEIVER_HIT_ORB_DEGREES + 1e-12:
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Receiver hit exceeds locked orb.")
            sort_key = (
                hit["event_time_utc"],
                hit["event_id"],
                TRANSIT_BODY_ORDER.index(hit["transit_body"]),
                RECEIVER_POINT_ORDER.index(hit["receiver_point"]),
                float(hit["target_degrees"]),
                float(hit["orb_degrees"]),
            )
            if previous_key is not None and previous_key > sort_key:
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Receiver hit JSON records are not sorted.")
            previous_key = sort_key

        top = _top_hit(hits)
        if top is None:
            if any(row[column] for column in ["top_receiver_hit", "top_receiver_event_id", "top_receiver_transit_body", "top_receiver_orb"]):
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Top receiver fields must be blank when no hit exists.")
        else:
            if row["top_receiver_hit"] != f'{top["transit_body"]} {top["aspect"]} {top["receiver_point"]}':
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Top receiver hit label mismatch.")
            if row["top_receiver_event_id"] != top["event_id"] or row["top_receiver_phase"] != top["phase"]:
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Top receiver scalar mismatch.")
            if float(row["top_receiver_orb"]) != float(top["orb_degrees"]):
                raise AllPlanetScanV2DailyReceiverHitsValidationError("Top receiver orb mismatch.")

        summary = json.loads(row["receiver_summary_json"])
        if row["receiver_summary_json"] != _compact_json(summary):
            raise AllPlanetScanV2DailyReceiverHitsValidationError("receiver_summary_json is not deterministic.")
        if summary != json.loads(_summary_json(hits, counts, top)):
            raise AllPlanetScanV2DailyReceiverHitsValidationError("receiver_summary_json does not match scalar evidence.")


def build_daily_receiver_hits_export(
    enriched_csv_path: Path | str,
    natal_registry_csv_path: Path | str,
    output_path: Path | str,
) -> dict[str, object]:
    _, enriched_rows = _csv_rows(Path(enriched_csv_path))
    _, registry_rows = _csv_rows(Path(natal_registry_csv_path))
    metadata = _validate_enriched_rows(enriched_rows)
    receiver_rows = build_daily_receiver_hits_from_enriched_rows(
        enriched_rows,
        registry_rows,
        metadata["scan_start_utc"],
        metadata["scan_end_utc"],
    )
    output = Path(output_path)
    physical_sha = _write_rows(output, receiver_rows)
    validate_daily_receiver_hits_export(enriched_csv_path, natal_registry_csv_path, output)
    return {
        "daily_receiver_hits_csv_path": output,
        "daily_receiver_hits_csv_sha256": physical_sha,
        "daily_receiver_hits_row_count": len(receiver_rows),
        "daily_receiver_hits_semantic_sha256": canonical_daily_receiver_hits_hash(output),
    }


def validate_daily_receiver_hits_export(
    enriched_csv_path: Path | str,
    natal_registry_csv_path: Path | str,
    daily_receiver_hits_csv_path: Path | str,
) -> dict[str, object]:
    _, enriched_rows = _csv_rows(Path(enriched_csv_path))
    _, registry_rows = _csv_rows(Path(natal_registry_csv_path))
    fields, receiver_rows = _csv_rows(Path(daily_receiver_hits_csv_path))
    if fields != DAILY_RECEIVER_HITS_COLUMNS:
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Daily receiver hits columns are not in the expected order.")
    metadata = _validate_enriched_rows(enriched_rows)
    expected_rows = build_daily_receiver_hits_from_enriched_rows(
        enriched_rows,
        registry_rows,
        metadata["scan_start_utc"],
        metadata["scan_end_utc"],
    )
    validate_daily_receiver_hits_rows(receiver_rows)
    if receiver_rows != expected_rows:
        raise AllPlanetScanV2DailyReceiverHitsValidationError("Daily receiver hits content does not match rebuilt evidence.")
    return {
        "daily_receiver_hits_row_count": len(receiver_rows),
        "daily_receiver_hits_csv_sha256": sha256(Path(daily_receiver_hits_csv_path).read_bytes()).hexdigest(),
        "daily_receiver_hits_semantic_sha256": canonical_daily_receiver_hits_hash(daily_receiver_hits_csv_path),
    }


def canonical_daily_receiver_hits_hash(path: Path | str) -> str:
    fieldnames, rows = _csv_rows(Path(path))
    payload = {"fieldnames": fieldnames, "rows": rows}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

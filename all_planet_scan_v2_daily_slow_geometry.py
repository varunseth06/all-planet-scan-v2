from __future__ import annotations

import csv
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import json
from itertools import combinations
from pathlib import Path

import swisseph as swe

from all_planet_scan_v2 import (
    ASPECTS,
    EXACT_RESIDUAL_TOLERANCE_DEG,
    NODE_TYPE,
    SCANNER_VERSION,
    SCHEMA_VERSION,
    PositionCache,
    applying_or_separating,
    aspect_residual,
    canonical_separation,
    jd_from_datetime,
    normalize_longitude,
)
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION


DAILY_SLOW_GEOMETRY_SCHEMA = "APS_DAILY_SLOW_GEOMETRY_V0_1"
DAILY_SLOW_GEOMETRY_VERSION = "0.1.0"

SLOW_BODIES = ("Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu")
MAJOR_ASPECTS = (
    ("CONJUNCTION", 0.0),
    ("SEXTILE", 60.0),
    ("SQUARE", 90.0),
    ("TRINE", 120.0),
    ("OPPOSITION", 180.0),
)
PHASES = ("APPLYING", "EXACT", "SEPARATING")
OUTER_TRIANGLE_COMPONENTS = (
    ("Uranus", "Neptune", "SEXTILE", 60.0, "uranus_neptune_sextile"),
    ("Neptune", "Pluto", "SEXTILE", 60.0, "neptune_pluto_sextile"),
    ("Uranus", "Pluto", "TRINE", 120.0, "uranus_pluto_trine"),
)

FORBIDDEN_SLOW_GEOMETRY_COLUMN_FRAGMENTS = [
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

BODY_COLUMNS = [
    f"{body}_{suffix}"
    for body in SLOW_BODIES
    for suffix in ("tropical_longitude", "sidereal_lahiri_longitude", "longitude_speed", "retrograde")
]

SLOW_PAIR_COLUMNS = [
    "slow_pair_count_within_3deg",
    "slow_pair_count_within_2deg",
    "slow_pair_count_within_1_5deg",
    "slow_pair_count_within_1deg",
    "slow_pair_count_within_0_5deg",
    "slow_pair_applying_count",
    "slow_pair_exact_count",
    "slow_pair_separating_count",
    "tightest_slow_pair",
    "tightest_slow_pair_aspect",
    "tightest_slow_pair_orb",
    "tightest_slow_pair_phase",
    "slow_geometry_pairs_json",
]

OUTER_TRIANGLE_COLUMNS = [
    "uranus_neptune_sextile_orb",
    "uranus_neptune_sextile_phase",
    "neptune_pluto_sextile_orb",
    "neptune_pluto_sextile_phase",
    "uranus_pluto_trine_orb",
    "uranus_pluto_trine_phase",
    "outer_triangle_active_3deg",
    "outer_triangle_active_2deg",
    "outer_triangle_active_1_5deg",
    "outer_triangle_active_1deg",
    "outer_triangle_active_0_5deg",
    "outer_triangle_max_orb",
    "outer_triangle_mean_orb",
    "outer_triangle_all_applying",
    "outer_triangle_any_exact",
    "outer_triangle_tightness_band",
]

DAILY_SLOW_GEOMETRY_COLUMNS = [
    "slow_geometry_schema",
    "slow_geometry_version",
    "date_utc",
    "snapshot_time_utc",
    "source_schema_version",
    "source_scanner_version",
    "source_export_schema_version",
    "ephemeris_version",
    "ayanamsha_name",
    "node_type",
    "scan_start_utc",
    "scan_end_utc",
    *BODY_COLUMNS,
    *SLOW_PAIR_COLUMNS,
    *OUTER_TRIANGLE_COLUMNS,
]


class AllPlanetScanV2DailySlowGeometryError(ValueError):
    """Raised when daily slow-geometry generation cannot proceed."""


class AllPlanetScanV2DailySlowGeometryValidationError(AllPlanetScanV2DailySlowGeometryError):
    """Raised when a daily slow-geometry sidecar fails validation."""


def _parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _date_range(start: date, end: date) -> list[date]:
    days: list[date] = []
    current = start
    while current <= end:
        days.append(current)
        current += timedelta(days=1)
    return days


def _snapshot_time(day: date) -> datetime:
    return datetime.combine(day, time(12, 0, 0), tzinfo=timezone.utc)


def _iso_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _format_float(value: float) -> str:
    rounded = round(float(value), 9)
    if rounded == 0.0:
        rounded = 0.0
    return str(rounded)


def _bool(value: bool) -> str:
    return "true" if value else "false"


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=DAILY_SLOW_GEOMETRY_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def _specific_orb(cache: PositionCache, body_a: str, body_b: str, jd: float, target: float) -> float:
    pos_a = cache.position(body_a, jd)
    pos_b = cache.position(body_b, jd)
    return abs(aspect_residual(pos_a.longitude, pos_b.longitude, target))


def _specific_aspect_record(
    cache: PositionCache,
    body_a: str,
    body_b: str,
    aspect: str,
    target: float,
    jd: float,
) -> dict[str, object]:
    orb = _specific_orb(cache, body_a, body_b, jd, target)
    phase = applying_or_separating(cache, body_a, body_b, jd, target)
    return {
        "body_a": body_a,
        "body_b": body_b,
        "aspect": aspect,
        "target_degrees": round(target, 9),
        "orb_degrees": round(orb, 9),
        "phase": phase,
    }


def _closest_major_aspect(cache: PositionCache, body_a: str, body_b: str, jd: float) -> dict[str, object]:
    pos_a = cache.position(body_a, jd)
    pos_b = cache.position(body_b, jd)
    separation = canonical_separation(pos_a.longitude, pos_b.longitude)
    aspect, target = min(MAJOR_ASPECTS, key=lambda item: (abs(separation - item[1]), item[1]))
    orb = abs(separation - target)
    phase = "EXACT" if orb <= EXACT_RESIDUAL_TOLERANCE_DEG + 1e-12 else applying_or_separating(cache, body_a, body_b, jd, target)
    return {
        "body_a": body_a,
        "body_b": body_b,
        "aspect": aspect,
        "target_degrees": round(target, 9),
        "orb_degrees": round(orb, 9),
        "phase": phase,
    }


def _triangle_band(max_orb: float) -> str:
    if max_orb > 3.0:
        return "NONE"
    if max_orb > 2.0:
        return "WIDE_3D"
    if max_orb > 1.5:
        return "TIGHT_2D"
    if max_orb > 1.0:
        return "VERY_TIGHT_1_5D"
    if max_orb > 0.5:
        return "EXTREME_1D"
    return "PEAK_0_5D"


def build_daily_slow_geometry(scan_start_utc: str, scan_end_utc: str) -> list[dict[str, str]]:
    start_date = _parse_utc(scan_start_utc).date()
    end_date = _parse_utc(scan_end_utc).date()
    if start_date > end_date:
        raise AllPlanetScanV2DailySlowGeometryValidationError("scan_start_utc must be on or before scan_end_utc.")

    cache = PositionCache()
    rows: list[dict[str, str]] = []
    body_order = {body: index for index, body in enumerate(SLOW_BODIES)}
    for day in _date_range(start_date, end_date):
        snapshot = _snapshot_time(day)
        jd = jd_from_datetime(snapshot)
        row: dict[str, str] = {
            "slow_geometry_schema": DAILY_SLOW_GEOMETRY_SCHEMA,
            "slow_geometry_version": DAILY_SLOW_GEOMETRY_VERSION,
            "date_utc": day.isoformat(),
            "snapshot_time_utc": _iso_utc(snapshot),
            "source_schema_version": SCHEMA_VERSION,
            "source_scanner_version": SCANNER_VERSION,
            "source_export_schema_version": EXPORT_SCHEMA_VERSION,
            "ephemeris_version": str(swe.version),
            "ayanamsha_name": "LAHIRI",
            "node_type": NODE_TYPE,
            "scan_start_utc": scan_start_utc,
            "scan_end_utc": scan_end_utc,
        }

        for body in SLOW_BODIES:
            pos = cache.position(body, jd)
            row[f"{body}_tropical_longitude"] = _format_float(normalize_longitude(pos.longitude))
            row[f"{body}_sidereal_lahiri_longitude"] = _format_float(normalize_longitude(pos.sidereal_longitude))
            row[f"{body}_longitude_speed"] = _format_float(pos.speed)
            row[f"{body}_retrograde"] = "TRUE" if pos.retrograde else "FALSE"

        records: list[dict[str, object]] = []
        for body_a, body_b in combinations(SLOW_BODIES, 2):
            record = _closest_major_aspect(cache, body_a, body_b, jd)
            if float(record["orb_degrees"]) <= 3.0 + 1e-9:
                records.append(record)
        records.sort(key=lambda item: (body_order[str(item["body_a"])], body_order[str(item["body_b"])], float(item["target_degrees"])))

        row["slow_pair_count_within_3deg"] = str(sum(float(record["orb_degrees"]) <= 3.0 + 1e-9 for record in records))
        row["slow_pair_count_within_2deg"] = str(sum(float(record["orb_degrees"]) <= 2.0 + 1e-9 for record in records))
        row["slow_pair_count_within_1_5deg"] = str(sum(float(record["orb_degrees"]) <= 1.5 + 1e-9 for record in records))
        row["slow_pair_count_within_1deg"] = str(sum(float(record["orb_degrees"]) <= 1.0 + 1e-9 for record in records))
        row["slow_pair_count_within_0_5deg"] = str(sum(float(record["orb_degrees"]) <= 0.5 + 1e-9 for record in records))
        row["slow_pair_applying_count"] = str(sum(record["phase"] == "APPLYING" for record in records))
        row["slow_pair_exact_count"] = str(sum(record["phase"] == "EXACT" for record in records))
        row["slow_pair_separating_count"] = str(sum(record["phase"] == "SEPARATING" for record in records))

        if records:
            tightest = min(records, key=lambda item: float(item["orb_degrees"]))
            row["tightest_slow_pair"] = f"{tightest['body_a']}|{tightest['body_b']}"
            row["tightest_slow_pair_aspect"] = str(tightest["aspect"])
            row["tightest_slow_pair_orb"] = _format_float(float(tightest["orb_degrees"]))
            row["tightest_slow_pair_phase"] = str(tightest["phase"])
        else:
            row["tightest_slow_pair"] = ""
            row["tightest_slow_pair_aspect"] = ""
            row["tightest_slow_pair_orb"] = ""
            row["tightest_slow_pair_phase"] = ""
        row["slow_geometry_pairs_json"] = json.dumps(records, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

        triangle_records = [
            _specific_aspect_record(cache, body_a, body_b, aspect, target, jd)
            for body_a, body_b, aspect, target, _prefix in OUTER_TRIANGLE_COMPONENTS
        ]
        for record, (_body_a, _body_b, _aspect, _target, prefix) in zip(triangle_records, OUTER_TRIANGLE_COMPONENTS):
            row[f"{prefix}_orb"] = _format_float(float(record["orb_degrees"]))
            row[f"{prefix}_phase"] = str(record["phase"])
        triangle_orbs = [float(record["orb_degrees"]) for record in triangle_records]
        triangle_phases = [str(record["phase"]) for record in triangle_records]
        max_orb = max(triangle_orbs)
        row["outer_triangle_active_3deg"] = _bool(all(orb <= 3.0 + 1e-9 for orb in triangle_orbs))
        row["outer_triangle_active_2deg"] = _bool(all(orb <= 2.0 + 1e-9 for orb in triangle_orbs))
        row["outer_triangle_active_1_5deg"] = _bool(all(orb <= 1.5 + 1e-9 for orb in triangle_orbs))
        row["outer_triangle_active_1deg"] = _bool(all(orb <= 1.0 + 1e-9 for orb in triangle_orbs))
        row["outer_triangle_active_0_5deg"] = _bool(all(orb <= 0.5 + 1e-9 for orb in triangle_orbs))
        row["outer_triangle_max_orb"] = _format_float(max_orb)
        row["outer_triangle_mean_orb"] = _format_float(sum(triangle_orbs) / 3.0)
        row["outer_triangle_all_applying"] = _bool(all(phase == "APPLYING" for phase in triangle_phases))
        row["outer_triangle_any_exact"] = _bool(any(phase == "EXACT" for phase in triangle_phases))
        row["outer_triangle_tightness_band"] = _triangle_band(max_orb)

        rows.append({column: row.get(column, "") for column in DAILY_SLOW_GEOMETRY_COLUMNS})

    validate_daily_slow_geometry_rows(rows)
    return rows


def validate_daily_slow_geometry_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2DailySlowGeometryValidationError("Daily slow-geometry CSV has no rows.")
    offenders = [
        column
        for column in DAILY_SLOW_GEOMETRY_COLUMNS
        for fragment in FORBIDDEN_SLOW_GEOMETRY_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2DailySlowGeometryValidationError(f"Daily slow geometry contains forbidden columns: {offenders}")
    expected_dates = [day.isoformat() for day in _date_range(_parse_utc(rows[0]["scan_start_utc"]).date(), _parse_utc(rows[0]["scan_end_utc"]).date())]
    if [row["date_utc"] for row in rows] != expected_dates:
        raise AllPlanetScanV2DailySlowGeometryValidationError("Daily slow geometry date range is incomplete or unordered.")
    for row in rows:
        if row["slow_geometry_schema"] != DAILY_SLOW_GEOMETRY_SCHEMA:
            raise AllPlanetScanV2DailySlowGeometryValidationError("Stale daily slow-geometry schema.")
        if row["slow_geometry_version"] != DAILY_SLOW_GEOMETRY_VERSION:
            raise AllPlanetScanV2DailySlowGeometryValidationError("Stale daily slow-geometry version.")
        if row["source_schema_version"] != SCHEMA_VERSION or row["source_scanner_version"] != SCANNER_VERSION:
            raise AllPlanetScanV2DailySlowGeometryValidationError("Stale raw scanner metadata in daily slow geometry.")
        if row["source_export_schema_version"] != EXPORT_SCHEMA_VERSION:
            raise AllPlanetScanV2DailySlowGeometryValidationError("Stale enriched export metadata in daily slow geometry.")
        for body in SLOW_BODIES:
            for suffix in ("tropical_longitude", "sidereal_lahiri_longitude", "longitude_speed"):
                float(row[f"{body}_{suffix}"])
            if row[f"{body}_retrograde"] not in {"TRUE", "FALSE"}:
                raise AllPlanetScanV2DailySlowGeometryValidationError(f"Invalid retrograde value for {body}.")
        if canonical_separation(float(row["Ketu_tropical_longitude"]), float(row["Rahu_tropical_longitude"]) + 180.0) > 1e-8:
            raise AllPlanetScanV2DailySlowGeometryValidationError("Rahu/Ketu tropical antipodality failure.")
        if canonical_separation(float(row["Ketu_sidereal_lahiri_longitude"]), float(row["Rahu_sidereal_lahiri_longitude"]) + 180.0) > 1e-8:
            raise AllPlanetScanV2DailySlowGeometryValidationError("Rahu/Ketu sidereal antipodality failure.")

        records = json.loads(row["slow_geometry_pairs_json"])
        if not isinstance(records, list):
            raise AllPlanetScanV2DailySlowGeometryValidationError("slow_geometry_pairs_json must be a list.")
        for record in records:
            if set(record) != {"body_a", "body_b", "aspect", "target_degrees", "orb_degrees", "phase"}:
                raise AllPlanetScanV2DailySlowGeometryValidationError("Invalid slow-geometry pair record.")
            if record["body_a"] not in SLOW_BODIES or record["body_b"] not in SLOW_BODIES:
                raise AllPlanetScanV2DailySlowGeometryValidationError("Invalid slow-geometry pair body.")
            if record["aspect"] not in ASPECTS or record["phase"] not in PHASES:
                raise AllPlanetScanV2DailySlowGeometryValidationError("Invalid slow-geometry pair aspect or phase.")
            if float(record["orb_degrees"]) > 3.0 + 1e-9:
                raise AllPlanetScanV2DailySlowGeometryValidationError("Slow-geometry pair record outside 3 degrees.")

        for threshold, column in [
            (3.0, "slow_pair_count_within_3deg"),
            (2.0, "slow_pair_count_within_2deg"),
            (1.5, "slow_pair_count_within_1_5deg"),
            (1.0, "slow_pair_count_within_1deg"),
            (0.5, "slow_pair_count_within_0_5deg"),
        ]:
            if int(row[column]) != sum(float(record["orb_degrees"]) <= threshold + 1e-9 for record in records):
                raise AllPlanetScanV2DailySlowGeometryValidationError(f"Slow pair count mismatch for {column}.")
        phases = [record["phase"] for record in records]
        if int(row["slow_pair_applying_count"]) != phases.count("APPLYING"):
            raise AllPlanetScanV2DailySlowGeometryValidationError("Slow applying count mismatch.")
        if int(row["slow_pair_exact_count"]) != phases.count("EXACT"):
            raise AllPlanetScanV2DailySlowGeometryValidationError("Slow exact count mismatch.")
        if int(row["slow_pair_separating_count"]) != phases.count("SEPARATING"):
            raise AllPlanetScanV2DailySlowGeometryValidationError("Slow separating count mismatch.")

        triangle_orbs = [
            float(row["uranus_neptune_sextile_orb"]),
            float(row["neptune_pluto_sextile_orb"]),
            float(row["uranus_pluto_trine_orb"]),
        ]
        triangle_phases = [
            row["uranus_neptune_sextile_phase"],
            row["neptune_pluto_sextile_phase"],
            row["uranus_pluto_trine_phase"],
        ]
        if any(phase not in PHASES for phase in triangle_phases):
            raise AllPlanetScanV2DailySlowGeometryValidationError("Invalid outer triangle phase.")
        max_orb = max(triangle_orbs)
        if abs(float(row["outer_triangle_max_orb"]) - max_orb) > 1e-9:
            raise AllPlanetScanV2DailySlowGeometryValidationError("Outer triangle max-orb mismatch.")
        if abs(float(row["outer_triangle_mean_orb"]) - sum(triangle_orbs) / 3.0) > 1e-9:
            raise AllPlanetScanV2DailySlowGeometryValidationError("Outer triangle mean-orb mismatch.")
        if row["outer_triangle_tightness_band"] != _triangle_band(max_orb):
            raise AllPlanetScanV2DailySlowGeometryValidationError("Outer triangle band mismatch.")


def build_daily_slow_geometry_export(scan_start_utc: str, scan_end_utc: str, output_path: Path | str) -> dict[str, object]:
    output = Path(output_path)
    rows = build_daily_slow_geometry(scan_start_utc, scan_end_utc)
    physical_sha = _write_rows(output, rows)
    validate_daily_slow_geometry_export(output)
    return {
        "daily_slow_geometry_csv_path": output,
        "daily_slow_geometry_csv_sha256": physical_sha,
        "daily_slow_geometry_row_count": len(rows),
        "daily_slow_geometry_semantic_sha256": canonical_daily_slow_geometry_hash(output),
    }


def validate_daily_slow_geometry_export(path: Path | str) -> dict[str, object]:
    output = Path(path)
    fieldnames, rows = _csv_rows(output)
    if fieldnames != DAILY_SLOW_GEOMETRY_COLUMNS:
        raise AllPlanetScanV2DailySlowGeometryValidationError("Daily slow-geometry columns are not in the expected order.")
    validate_daily_slow_geometry_rows(rows)
    return {
        "daily_slow_geometry_row_count": len(rows),
        "daily_slow_geometry_csv_sha256": sha256(output.read_bytes()).hexdigest(),
        "daily_slow_geometry_semantic_sha256": canonical_daily_slow_geometry_hash(output),
    }


def canonical_daily_slow_geometry_hash(path: Path | str) -> str:
    fieldnames, rows = _csv_rows(Path(path))
    payload = {"fieldnames": fieldnames, "rows": rows}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

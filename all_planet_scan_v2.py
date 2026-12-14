from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import csv
import json
import math
import numbers
from pathlib import Path
from typing import Callable
import uuid

import pandas as pd
import swisseph as swe


FEATURE_KEY = "all_planet_scan_v2"
FEATURE_NAME = "All Planet Raw Scan v2"
SCANNER_VERSION = "2.0.7"
SCHEMA_VERSION = "APS_RAW_V2_3"
STORAGE_ROOT = Path("storage/all_planet_scan_v2")
MAX_SCAN_DAYS = 365 * 30
EPSILON = 1e-10
BOUNDARY_EPSILON_DEG = 1e-9
SOLAR_CONTACT_SEARCH_GUARD_DAYS = 120.0

FRAME = "geocentric apparent ecliptic"
PRIMARY_ZODIAC = "TROPICAL"
SECONDARY_ZODIAC = "LAHIRI_SIDEREAL"
NODE_TYPE = "True Node"
ASPECT_STEP_HOURS = 3
STATION_STEP_HOURS = 12
INGRESS_STEP_HOURS = 6
EXACT_RESIDUAL_TOLERANCE_DEG = 0.03
STATION_SAMPLE_DELTA_DAYS = 0.25
PHASE_PROBE_SECONDS = (1.0, 5.0, 15.0, 60.0)
PHASE_COMPARE_EPSILON_DEG = 1e-9

ProgressCallback = Callable[[dict[str, object]], None]
CancelChecker = Callable[[], bool]


class AllPlanetScanV2Cancelled(RuntimeError):
    """Raised when a cooperative All Planet Scan v2 run is canceled."""


def _check_cancel(cancel_checker: CancelChecker | None) -> None:
    if cancel_checker is not None and cancel_checker():
        raise AllPlanetScanV2Cancelled("All Planet Scan v2 was canceled.")


def _emit_progress(progress_callback: ProgressCallback | None, *, progress: float, message: str, detail: str = "") -> None:
    if progress_callback is None:
        return
    progress_callback(
        {
            "progress": max(0.0, min(1.0, progress)),
            "message": message,
            "detail": detail,
        }
    )

BODIES = [
    "Sun",
    "Moon",
    "Mercury",
    "Venus",
    "Mars",
    "Jupiter",
    "Saturn",
    "Uranus",
    "Neptune",
    "Pluto",
    "Rahu",
    "Ketu",
]
ASPECT_BODIES = [body for body in BODIES if body != "Ketu"]
STATION_BODIES = ["Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Uranus", "Neptune", "Pluto"]
INGRESS_BODIES = ["Sun", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu"]
FAST_ECLIPSE_ACTIVATORS = ["Moon", "Mercury", "Venus", "Mars"]
OUTER_BODIES = {"Uranus", "Neptune", "Pluto"}
CLASSICAL_SLOW_BODIES = {"Jupiter", "Saturn"}
MOON_BODIES = {"Moon"}
FAST_BODIES = {"Sun", "Mercury", "Venus", "Mars"}
NODE_AXIS_BODIES = {"Rahu", "Ketu"}
SLOW_ALL_BODIES = CLASSICAL_SLOW_BODIES | OUTER_BODIES

SWE_BODY_IDS = {
    "Sun": swe.SUN,
    "Moon": swe.MOON,
    "Mercury": swe.MERCURY,
    "Venus": swe.VENUS,
    "Mars": swe.MARS,
    "Jupiter": swe.JUPITER,
    "Saturn": swe.SATURN,
    "Uranus": swe.URANUS,
    "Neptune": swe.NEPTUNE,
    "Pluto": swe.PLUTO,
    "Rahu": swe.TRUE_NODE,
}
ASPECTS = {
    "CONJUNCTION": 0.0,
    "SEXTILE": 60.0,
    "SQUARE": 90.0,
    "TRINE": 120.0,
    "OPPOSITION": 180.0,
}
ASPECT_BRANCHES = {
    "CONJUNCTION": [0.0],
    "SEXTILE": [-60.0, 60.0],
    "SQUARE": [-90.0, 90.0],
    "TRINE": [-120.0, 120.0],
    "OPPOSITION": [180.0],
}
SIGNS = [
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
NAKSHATRAS = [
    "Ashwini",
    "Bharani",
    "Krittika",
    "Rohini",
    "Mrigashira",
    "Ardra",
    "Punarvasu",
    "Pushya",
    "Ashlesha",
    "Magha",
    "Purva Phalguni",
    "Uttara Phalguni",
    "Hasta",
    "Chitra",
    "Swati",
    "Vishakha",
    "Anuradha",
    "Jyeshtha",
    "Mula",
    "Purva Ashadha",
    "Uttara Ashadha",
    "Shravana",
    "Dhanishta",
    "Shatabhisha",
    "Purva Bhadrapada",
    "Uttara Bhadrapada",
    "Revati",
]

BASE_COLUMNS = [
    "schema_version",
    "scanner_version",
    "ephemeris_version",
    "generated_at_utc",
    "scan_start_utc",
    "scan_end_utc",
    "event_id",
    "event_type",
    "event_subtype",
    "event_time_utc",
    "event_label",
    "body_a",
    "body_b",
    "canonical_body_pair",
    "aspect_name",
    "aspect_degrees",
    "canonical_separation_degrees",
    "signed_residual_degrees",
    "exact_residual_degrees",
    "relative_speed_degrees_per_day",
    "root_bracket_start_utc",
    "root_bracket_end_utc",
    "solver_iterations",
    "node_axis_equivalent_body",
    "node_axis_equivalent_aspect",
    "station_body",
    "station_direction",
    "station_speed_before",
    "station_speed_at",
    "station_speed_after",
    "ingress_body",
    "ingress_zodiac",
    "ingress_from_sign",
    "ingress_to_sign",
    "eclipse_id",
    "eclipse_type",
    "eclipse_maximum_utc",
    "eclipse_tropical_longitude",
    "eclipse_sidereal_longitude",
    "eclipse_nakshatra",
    "eclipse_pada",
    "eclipse_node_distance_degrees",
    "tithi_number",
    "paksha",
    "karana",
    "nitya_yoga",
    "moon_nakshatra",
    "moon_pada",
    "nearest_previous_eclipse_id",
    "nearest_previous_eclipse_utc",
    "days_since_previous_eclipse",
    "nearest_next_eclipse_id",
    "nearest_next_eclipse_utc",
    "days_until_next_eclipse",
    "active_context_aspect_count",
    "active_context_aspects_json",
    "active_solar_eclipse_degree_contacts_json",
    "retrograde_bodies",
    "lahiri_ayanamsha_degrees",
]
BODY_COLUMNS = [
    f"{body}_{suffix}"
    for body in BODIES
    for suffix in [
        "tropical_longitude",
        "tropical_sign",
        "sidereal_longitude",
        "sidereal_sign",
        "nakshatra",
        "pada",
        "latitude",
        "longitude_speed",
        "retrograde",
    ]
]
CSV_COLUMNS = BASE_COLUMNS + BODY_COLUMNS


@dataclass(frozen=True)
class AllPlanetScanV2Config:
    start_date: date
    end_date: date
    storage_root: Path = STORAGE_ROOT
    market_actuals_csv_path: Path | None = None
    intraday_price_csv_path: Path | None = None


@dataclass(frozen=True)
class AcceptanceCsvMetadata:
    path: Path
    sha256: str
    schema_version: str
    scanner_version: str
    scan_start_utc: str
    scan_end_utc: str
    row_count: int


class AllPlanetScanV2StaleArtifactError(ValueError):
    """Raised when an acceptance audit is pointed at stale or mixed-version CSV output."""


@dataclass(frozen=True)
class BodyPosition:
    longitude: float
    latitude: float
    speed: float
    sidereal_longitude: float

    @property
    def retrograde(self) -> bool:
        return self.speed < 0


class PositionCache:
    def __init__(self) -> None:
        swe.set_sid_mode(swe.SIDM_LAHIRI)
        self._cache: dict[tuple[str, float], BodyPosition] = {}

    def position(self, body: str, jd: float) -> BodyPosition:
        key = (body, round(jd, 10))
        if key in self._cache:
            return self._cache[key]
        flags = swe.FLG_SWIEPH | swe.FLG_SPEED
        if body == "Ketu":
            rahu = self.position("Rahu", jd)
            pos = BodyPosition(
                longitude=normalize_longitude(rahu.longitude + 180.0),
                latitude=-rahu.latitude,
                speed=rahu.speed,
                sidereal_longitude=normalize_longitude(rahu.sidereal_longitude + 180.0),
            )
        else:
            raw_tropical, _ = swe.calc_ut(jd, SWE_BODY_IDS[body], flags)
            raw_sidereal, _ = swe.calc_ut(jd, SWE_BODY_IDS[body], flags | swe.FLG_SIDEREAL)
            longitude = normalize_longitude(raw_tropical[0])
            pos = BodyPosition(
                longitude=longitude,
                latitude=float(raw_tropical[1]),
                speed=float(raw_tropical[3]),
                sidereal_longitude=normalize_longitude(raw_sidereal[0]),
            )
        self._cache[key] = pos
        return pos


def normalize_longitude(value: float) -> float:
    normalized = value % 360.0
    if abs(normalized - 360.0) <= EPSILON or abs(normalized) <= EPSILON:
        normalized = 0.0
    return normalized


def normalize_degrees(value: float) -> float:
    return normalize_longitude(value)


def snap_zodiac_boundary(longitude: float, epsilon_deg: float = 1e-7) -> float:
    normalized = normalize_longitude(longitude)
    nearest_boundary = round(normalized / 30.0) * 30.0
    if abs(normalized - nearest_boundary) <= epsilon_deg:
        return normalize_longitude(nearest_boundary)
    if abs(normalized - 360.0) <= epsilon_deg:
        return 0.0
    return normalized


def canonical_separation(lon_a: float, lon_b: float) -> float:
    return abs(((lon_a - lon_b + 180.0) % 360.0) - 180.0)


def aspect_residual(lon_a: float, lon_b: float, aspect_degrees: float) -> float:
    return canonical_separation(lon_a, lon_b) - aspect_degrees


def sign_name(longitude: float) -> str:
    return SIGNS[int(normalize_longitude(longitude) // 30.0) % 12]


def sign_index(longitude: float) -> int:
    return int(normalize_longitude(longitude) // 30.0) % 12


def sign_index_from_name_or_index(sign: str | int) -> int:
    if isinstance(sign, int):
        if 0 <= sign < 12:
            return sign
        raise ValueError(f"Sign index must be in 0..11, got {sign}.")
    if sign not in SIGNS:
        raise ValueError(f"Unknown sign: {sign}.")
    return SIGNS.index(sign)


def crossed_ingress_boundary_longitude(from_sign: str | int, to_sign: str | int) -> float:
    from_index = sign_index_from_name_or_index(from_sign)
    to_index = sign_index_from_name_or_index(to_sign)
    if to_index == (from_index + 1) % 12:
        return normalize_longitude(to_index * 30.0)
    if to_index == (from_index - 1) % 12:
        return normalize_longitude(from_index * 30.0)
    raise ValueError(f"Ingress transition must be adjacent, got {SIGNS[from_index]} -> {SIGNS[to_index]}.")


def node_ingress_counterpart_override(
    ingress_body: str,
    from_sign: str | int,
    to_sign: str | int,
    canonical_longitude: float,
) -> tuple[str, float, str]:
    if ingress_body not in NODE_AXIS_BODIES:
        raise ValueError(f"Node ingress counterpart requires Rahu or Ketu, got {ingress_body}.")
    # Validate the ingress transition, including direct node cases should they appear in input data.
    crossed_ingress_boundary_longitude(from_sign, to_sign)
    to_index = sign_index_from_name_or_index(to_sign)
    opposite_body = "Ketu" if ingress_body == "Rahu" else "Rahu"
    opposite_longitude = normalize_longitude(canonical_longitude + 180.0)
    opposite_sign = SIGNS[(to_index + 6) % 12]
    return opposite_body, opposite_longitude, opposite_sign


def station_direction_retrograde_state(station_direction: str) -> bool:
    if station_direction == "DIRECT":
        return False
    if station_direction == "RETROGRADE":
        return True
    raise ValueError(f"Unsupported station direction: {station_direction}.")


def nakshatra_pada(longitude: float) -> tuple[str, int]:
    normalized = normalize_longitude(longitude)
    segment = 360.0 / 27.0
    pada_size = segment / 4.0
    global_pada_index = min(107, max(0, int(math.floor((normalized + BOUNDARY_EPSILON_DEG) / pada_size))))
    nak_index = min(26, global_pada_index // 4)
    pada = (global_pada_index % 4) + 1
    return NAKSHATRAS[nak_index], min(4, max(1, pada))


def jd_from_datetime(value: datetime) -> float:
    utc_value = value.astimezone(timezone.utc)
    hour = utc_value.hour + utc_value.minute / 60.0 + utc_value.second / 3600.0 + utc_value.microsecond / 3_600_000_000.0
    return swe.julday(utc_value.year, utc_value.month, utc_value.day, hour)


def datetime_from_jd(jd: float) -> datetime:
    year, month, day, hour = swe.revjul(jd)
    whole_hour = int(hour)
    minute_float = (hour - whole_hour) * 60.0
    minute = int(minute_float)
    second_float = (minute_float - minute) * 60.0
    second = int(second_float)
    microsecond = int(round((second_float - second) * 1_000_000))
    if microsecond >= 1_000_000:
        second += 1
        microsecond -= 1_000_000
    return datetime(year, month, day, whole_hour, minute, second, microsecond, tzinfo=timezone.utc)


def iso_utc_from_jd(jd: float) -> str:
    return iso_utc(datetime_from_jd(jd))


def iso_utc(value: datetime) -> str:
    utc_value = value.astimezone(timezone.utc)
    timespec = "microseconds" if utc_value.microsecond else "seconds"
    return utc_value.isoformat(timespec=timespec).replace("+00:00", "Z")


def iso_contact_utc_from_jd(jd: float) -> str:
    value = datetime_from_jd(jd)
    rounded_microsecond = int(round(value.microsecond / 10_000.0) * 10_000)
    if rounded_microsecond >= 1_000_000:
        value = value + timedelta(seconds=1)
        rounded_microsecond = 0
    value = value.replace(microsecond=rounded_microsecond)
    if rounded_microsecond:
        return value.strftime("%Y-%m-%dT%H:%M:%S") + f".{rounded_microsecond // 10_000:02d}Z"
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def date_range(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def event_id_for(parts: list[object]) -> str:
    payload = "|".join("" if value is None else str(value) for value in [SCHEMA_VERSION, *parts])
    return "APSV2_" + sha256(payload.encode("utf-8")).hexdigest()[:20].upper()


def canonical_pair(body_a: str, body_b: str) -> tuple[str, str]:
    order = {body: index for index, body in enumerate(BODIES)}
    return tuple(sorted([body_a, body_b], key=lambda body: order[body]))  # type: ignore[return-value]


def signed_relative_near_target(cache: PositionCache, body_a: str, body_b: str, jd: float, target: float) -> float:
    raw = cache.position(body_a, jd).longitude - cache.position(body_b, jd).longitude
    while raw - target > 180.0:
        raw -= 360.0
    while raw - target <= -180.0:
        raw += 360.0
    return raw - target


def bisection_root(func, start_jd: float, end_jd: float, tolerance_seconds: float = 0.5) -> tuple[float, int]:
    left, right = start_jd, end_jd
    f_left = func(left)
    f_right = func(right)
    iterations = 0
    if abs(f_left) < 1e-12:
        return left, iterations
    if abs(f_right) < 1e-12:
        return right, iterations
    for iterations in range(1, 80):
        midpoint = (left + right) / 2.0
        f_mid = func(midpoint)
        if abs((right - left) * 86400.0) <= tolerance_seconds or abs(f_mid) < 1e-12:
            return midpoint, iterations
        if f_left * f_mid <= 0:
            right = midpoint
            f_right = f_mid
        else:
            left = midpoint
            f_left = f_mid
    return (left + right) / 2.0, iterations


def branch_targets_between(left: float, right: float, base_targets: list[float]) -> list[float]:
    lower, upper = sorted([left, right])
    targets: list[float] = []
    min_k = math.floor((lower - 180.0) / 360.0) - 1
    max_k = math.ceil((upper + 180.0) / 360.0) + 1
    for k in range(min_k, max_k + 1):
        for base in base_targets:
            target = k * 360.0 + base
            if lower - 1e-9 <= target <= upper + 1e-9:
                targets.append(target)
    return sorted(set(round(target, 12) for target in targets))


def detect_exact_aspects(
    config: AllPlanetScanV2Config,
    cache: PositionCache,
    start_jd: float,
    end_jd: float,
    eclipse_seeds: list[dict[str, object]],
    progress_callback: ProgressCallback | None = None,
    cancel_checker: CancelChecker | None = None,
) -> list[dict[str, object]]:
    step = ASPECT_STEP_HOURS / 24.0
    scan_start = start_jd - step
    scan_end = end_jd + step
    samples: list[float] = []
    jd = scan_start
    while jd <= scan_end + 1e-9:
        samples.append(jd)
        jd += step
    seeds: dict[str, dict[str, object]] = {}
    eclipse_jds = [float(seed["event_jd"]) for seed in eclipse_seeds]
    aspect_pairs = [
        (body_a, body_b)
        for body_a_index, body_a in enumerate(ASPECT_BODIES)
        for body_b in ASPECT_BODIES[body_a_index + 1 :]
        if {body_a, body_b} != {"Rahu", "Ketu"}
    ]
    total_pairs = len(aspect_pairs)
    for pair_index, (body_a, body_b) in enumerate(aspect_pairs, start=1):
            _check_cancel(cancel_checker)
            _emit_progress(
                progress_callback,
                progress=(pair_index - 1) / total_pairs if total_pairs else 1.0,
                message=f"Detecting exact aspects for {body_a} / {body_b}",
                detail=f"Aspect body pair {pair_index} of {total_pairs}",
            )
            rel_values = [cache.position(body_a, sample).longitude - cache.position(body_b, sample).longitude for sample in samples]
            unwrapped = [rel_values[0]]
            for value in rel_values[1:]:
                adjusted = value
                while adjusted - unwrapped[-1] > 180.0:
                    adjusted -= 360.0
                while adjusted - unwrapped[-1] <= -180.0:
                    adjusted += 360.0
                unwrapped.append(adjusted)
            for idx in range(len(samples) - 1):
                left_jd = samples[idx]
                right_jd = samples[idx + 1]
                if right_jd < start_jd - 1e-9 or left_jd > end_jd + 1e-9:
                    continue
                for aspect_name, aspect_degrees in ASPECTS.items():
                    targets = branch_targets_between(unwrapped[idx], unwrapped[idx + 1], ASPECT_BRANCHES[aspect_name])
                    for target in targets:
                        f_left = signed_relative_near_target(cache, body_a, body_b, left_jd, target)
                        f_right = signed_relative_near_target(cache, body_a, body_b, right_jd, target)
                        if f_left * f_right > 0:
                            continue
                        root_jd, iterations = bisection_root(
                            lambda root: signed_relative_near_target(cache, body_a, body_b, root, target),
                            left_jd,
                            right_jd,
                        )
                        if root_jd < start_jd - 1e-9 or root_jd > end_jd + 1e-9:
                            continue
                        if {body_a, body_b} == {"Sun", "Moon"} and aspect_name in {"CONJUNCTION", "OPPOSITION"}:
                            if any(abs(root_jd - eclipse_jd) <= 0.5 for eclipse_jd in eclipse_jds):
                                continue
                        pos_a = cache.position(body_a, root_jd)
                        pos_b = cache.position(body_b, root_jd)
                        final_residual = abs(aspect_residual(pos_a.longitude, pos_b.longitude, aspect_degrees))
                        if final_residual > EXACT_RESIDUAL_TOLERANCE_DEG + 1e-9:
                            continue
                        pair_a, pair_b = canonical_pair(body_a, body_b)
                        event_id = event_id_for(["ASPECT", pair_a, pair_b, aspect_name, iso_utc_from_jd(root_jd)])
                        seeds[event_id] = {
                            "event_id": event_id,
                            "event_type": "ASPECT",
                            "event_subtype": aspect_name,
                            "event_jd": root_jd,
                            "event_label": f"{pair_a} {aspect_name} {pair_b}",
                            "body_a": pair_a,
                            "body_b": pair_b,
                            "canonical_body_pair": f"{pair_a}|{pair_b}",
                            "aspect_name": aspect_name,
                            "aspect_degrees": aspect_degrees,
                            "canonical_separation_degrees": canonical_separation(pos_a.longitude, pos_b.longitude),
                            "signed_residual_degrees": signed_relative_near_target(cache, body_a, body_b, root_jd, target),
                            "exact_residual_degrees": final_residual,
                            "relative_speed_degrees_per_day": pos_a.speed - pos_b.speed,
                            "root_bracket_start_utc": iso_utc_from_jd(left_jd),
                            "root_bracket_end_utc": iso_utc_from_jd(right_jd),
                            "solver_iterations": iterations,
                            **node_axis_equivalence(pair_a, pair_b, aspect_name),
                        }
    _emit_progress(
        progress_callback,
        progress=1.0,
        message="Exact aspect detection complete",
        detail=f"Detected {len(seeds)} exact aspect events",
    )
    return sorted(seeds.values(), key=lambda seed: (float(seed["event_jd"]), str(seed["event_id"])))


def node_axis_equivalence(body_a: str, body_b: str, aspect_name: str) -> dict[str, str]:
    if "Rahu" not in {body_a, body_b}:
        return {"node_axis_equivalent_body": "", "node_axis_equivalent_aspect": ""}
    mapping = {
        "CONJUNCTION": "OPPOSITION",
        "OPPOSITION": "CONJUNCTION",
        "SQUARE": "SQUARE",
        "TRINE": "SEXTILE",
        "SEXTILE": "TRINE",
    }
    return {"node_axis_equivalent_body": "Ketu", "node_axis_equivalent_aspect": mapping.get(aspect_name, "")}


def detect_stations(
    config: AllPlanetScanV2Config,
    cache: PositionCache,
    start_jd: float,
    end_jd: float,
    progress_callback: ProgressCallback | None = None,
    cancel_checker: CancelChecker | None = None,
) -> list[dict[str, object]]:
    step = STATION_STEP_HOURS / 24.0
    seeds: dict[str, dict[str, object]] = {}
    for body_index, body in enumerate(STATION_BODIES, start=1):
        _check_cancel(cancel_checker)
        _emit_progress(
            progress_callback,
            progress=(body_index - 1) / len(STATION_BODIES),
            message=f"Detecting stations for {body}",
            detail=f"Station body {body_index} of {len(STATION_BODIES)}",
        )
        jd = start_jd - step
        prev_jd = jd
        prev_speed = cache.position(body, prev_jd).speed
        jd += step
        while jd <= end_jd + step + 1e-9:
            speed = cache.position(body, jd).speed
            if prev_speed == 0 or speed == 0 or prev_speed * speed < 0:
                root_jd, iterations = bisection_root(lambda root: cache.position(body, root).speed, prev_jd, jd)
                if start_jd - 1e-9 <= root_jd <= end_jd + 1e-9:
                    before = cache.position(body, root_jd - STATION_SAMPLE_DELTA_DAYS).speed
                    after = cache.position(body, root_jd + STATION_SAMPLE_DELTA_DAYS).speed
                    direction = "DIRECT" if before < 0 <= after else "RETROGRADE" if before > 0 >= after else ""
                    event_id = event_id_for(["STATION", body, direction, iso_utc_from_jd(root_jd)])
                    seeds[event_id] = {
                        "event_id": event_id,
                        "event_type": "STATION",
                        "event_subtype": direction,
                        "event_jd": root_jd,
                        "event_label": f"{body} STATION {direction}".strip(),
                        "station_body": body,
                        "station_direction": direction,
                        "station_speed_before": before,
                        "station_speed_at": cache.position(body, root_jd).speed,
                        "station_speed_after": after,
                        "solver_iterations": iterations,
                    }
            prev_jd = jd
            prev_speed = speed
            jd += step
    _emit_progress(
        progress_callback,
        progress=1.0,
        message="Station detection complete",
        detail=f"Detected {len(seeds)} station events",
    )
    return sorted(seeds.values(), key=lambda seed: (float(seed["event_jd"]), str(seed["event_id"])))


def longitude_for_zodiac(cache: PositionCache, body: str, jd: float, zodiac: str) -> float:
    pos = cache.position(body, jd)
    return pos.sidereal_longitude if zodiac == "LAHIRI_SIDEREAL" else pos.longitude


def detect_ingresses(
    config: AllPlanetScanV2Config,
    cache: PositionCache,
    start_jd: float,
    end_jd: float,
    progress_callback: ProgressCallback | None = None,
    cancel_checker: CancelChecker | None = None,
) -> list[dict[str, object]]:
    step = INGRESS_STEP_HOURS / 24.0
    seeds: dict[str, dict[str, object]] = {}
    total_checks = len(INGRESS_BODIES) * 2
    check_index = 0
    for body in INGRESS_BODIES:
        for zodiac in ["TROPICAL", "LAHIRI_SIDEREAL"]:
            _check_cancel(cancel_checker)
            check_index += 1
            _emit_progress(
                progress_callback,
                progress=(check_index - 1) / total_checks if total_checks else 1.0,
                message=f"Detecting {zodiac.lower().replace('_', ' ')} ingresses for {body}",
                detail=f"Ingress scan {check_index} of {total_checks}",
            )
            jd = start_jd - step
            prev_jd = jd
            prev_sign = sign_index(longitude_for_zodiac(cache, body, prev_jd, zodiac))
            jd += step
            while jd <= end_jd + step + 1e-9:
                current_sign = sign_index(longitude_for_zodiac(cache, body, jd, zodiac))
                if current_sign != prev_sign:
                    root_jd, iterations = refine_sign_change(cache, body, zodiac, prev_jd, jd, prev_sign, current_sign)
                    if start_jd - 1e-9 <= root_jd <= end_jd + 1e-9:
                        from_sign = SIGNS[prev_sign]
                        to_sign = SIGNS[current_sign]
                        boundary_longitude = crossed_ingress_boundary_longitude(prev_sign, current_sign)
                        event_id = event_id_for(["INGRESS", body, zodiac, from_sign, to_sign, iso_utc_from_jd(root_jd)])
                        seeds[event_id] = {
                            "event_id": event_id,
                            "event_type": "INGRESS",
                            "event_subtype": zodiac,
                            "event_jd": root_jd,
                            "event_label": f"{body} {zodiac} INGRESS {from_sign} TO {to_sign}",
                            "ingress_body": body,
                            "ingress_zodiac": zodiac,
                            "ingress_from_sign": from_sign,
                            "ingress_to_sign": to_sign,
                            "ingress_boundary_longitude": boundary_longitude,
                            "solver_iterations": iterations,
                        }
                prev_jd = jd
                prev_sign = current_sign
                jd += step
    _emit_progress(
        progress_callback,
        progress=1.0,
        message="Ingress detection complete",
        detail=f"Detected {len(seeds)} ingress events",
    )
    return sorted(seeds.values(), key=lambda seed: (float(seed["event_jd"]), str(seed["event_id"])))


def refine_sign_change(
    cache: PositionCache,
    body: str,
    zodiac: str,
    left_jd: float,
    right_jd: float,
    left_sign: int,
    right_sign: int,
) -> tuple[float, int]:
    left = left_jd
    right = right_jd
    iterations = 0
    for iterations in range(1, 80):
        midpoint = (left + right) / 2.0
        midpoint_sign = sign_index(longitude_for_zodiac(cache, body, midpoint, zodiac))
        if abs((right - left) * 86400.0) <= 0.5:
            return midpoint, iterations
        if midpoint_sign == left_sign:
            left = midpoint
        else:
            right = midpoint
    return (left + right) / 2.0, iterations


def detect_eclipses(cache: PositionCache, start_jd: float, end_jd: float) -> list[dict[str, object]]:
    seeds: list[dict[str, object]] = []
    for eclipse_kind, func in [("SOLAR", swe.sol_eclipse_when_glob), ("LUNAR", swe.lun_eclipse_when)]:
        jd = start_jd - 35.0
        while jd <= end_jd + 35.0:
            try:
                flag, times = func(jd, swe.FLG_SWIEPH)
            except Exception:
                break
            event_jd = float(times[0])
            if event_jd <= jd + 1e-8:
                jd += 1.0
                continue
            if start_jd - 1e-9 <= event_jd <= end_jd + 1e-9:
                eclipse_type = eclipse_type_name(eclipse_kind, flag)
                pos_sun = cache.position("Sun", event_jd)
                pos_moon = cache.position("Moon", event_jd)
                event_lon = pos_sun.longitude if eclipse_kind == "SOLAR" else pos_moon.longitude
                sidereal_lon = pos_sun.sidereal_longitude if eclipse_kind == "SOLAR" else pos_moon.sidereal_longitude
                nak, pada = nakshatra_pada(sidereal_lon)
                node_distance = min(
                    canonical_separation(event_lon, cache.position("Rahu", event_jd).longitude),
                    canonical_separation(event_lon, cache.position("Ketu", event_jd).longitude),
                )
                eclipse_id = event_id_for(["ECLIPSE", eclipse_kind, iso_utc_from_jd(event_jd)])
                seeds.append(
                    {
                        "event_id": eclipse_id,
                        "event_type": "ECLIPSE",
                        "event_subtype": eclipse_kind,
                        "event_jd": event_jd,
                        "event_label": f"{eclipse_kind} ECLIPSE",
                        "eclipse_id": eclipse_id,
                        "eclipse_type": eclipse_type,
                        "eclipse_maximum_utc": iso_utc_from_jd(event_jd),
                        "eclipse_tropical_longitude": event_lon,
                        "eclipse_sidereal_longitude": sidereal_lon,
                        "eclipse_nakshatra": nak,
                        "eclipse_pada": pada,
                        "eclipse_node_distance_degrees": node_distance,
                    }
                )
            jd = event_jd + 20.0
    return sorted(seeds, key=lambda seed: (float(seed["event_jd"]), str(seed["event_id"])))


def eclipse_type_name(kind: str, flag: int) -> str:
    parts = [kind]
    for bit, name in [
        (getattr(swe, "ECL_TOTAL", 0), "TOTAL"),
        (getattr(swe, "ECL_ANNULAR", 0), "ANNULAR"),
        (getattr(swe, "ECL_PARTIAL", 0), "PARTIAL"),
        (getattr(swe, "ECL_PENUMBRAL", 0), "PENUMBRAL"),
    ]:
        if bit and flag & bit:
            parts.append(name)
            break
    return "_".join(parts)


def context_orb_limit(body_a: str, body_b: str) -> float | None:
    pair = {body_a, body_b}
    if pair & MOON_BODIES:
        return 1.0
    if "Rahu" in pair:
        return 2.0
    if pair <= SLOW_ALL_BODIES:
        return 3.0
    if pair & FAST_BODIES and pair & OUTER_BODIES:
        return 2.0
    if pair & FAST_BODIES and pair & CLASSICAL_SLOW_BODIES:
        return 1.5
    return None


def context_orb(body_a: str, body_b: str) -> float | None:
    return context_orb_limit(body_a, body_b)


def active_context_aspects(
    cache: PositionCache,
    jd: float,
    exclude_pair: str = "",
    exclude_aspect: str = "",
) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for idx, body_a in enumerate(ASPECT_BODIES):
        for body_b in ASPECT_BODIES[idx + 1 :]:
            if {body_a, body_b} == {"Rahu", "Ketu"}:
                continue
            pair_a, pair_b = canonical_pair(body_a, body_b)
            pair_label = f"{pair_a}|{pair_b}"
            pos_a = cache.position(pair_a, jd)
            pos_b = cache.position(pair_b, jd)
            sep = canonical_separation(pos_a.longitude, pos_b.longitude)
            limit = context_orb_limit(pair_a, pair_b)
            if limit is None:
                continue
            for aspect_name, target in ASPECTS.items():
                if pair_label == exclude_pair and aspect_name == exclude_aspect:
                    continue
                orb = abs(sep - target)
                if orb <= limit + 1e-9:
                    phase = applying_or_separating(cache, pair_a, pair_b, jd, target)
                    rows.append(
                        {
                            "body_a": pair_a,
                            "body_b": pair_b,
                            "aspect": aspect_name,
                            "target_degrees": target,
                            "orb_degrees": round(orb, 6),
                            "phase": phase,
                        }
                    )
    return sorted(rows, key=lambda row: (float(row["orb_degrees"]), str(row["body_a"]), str(row["body_b"]), str(row["aspect"])))


def applying_or_separating(cache: PositionCache, body_a: str, body_b: str, jd: float, target: float) -> str:
    def orb_at_jd(value: float) -> float:
        return abs(aspect_residual(cache.position(body_a, value).longitude, cache.position(body_b, value).longitude, target))

    return phase_from_local_orb(orb_at_jd(jd), orb_at_jd, jd)


def phase_from_local_orb(current_orb: float, orb_at_jd, jd: float) -> str:
    if current_orb <= EXACT_RESIDUAL_TOLERANCE_DEG + 1e-12:
        return "EXACT"
    votes: list[str] = []
    for seconds in PHASE_PROBE_SECONDS:
        delta = seconds / 86400.0
        before = orb_at_jd(jd - delta)
        after = orb_at_jd(jd + delta)
        if before - current_orb > PHASE_COMPARE_EPSILON_DEG and current_orb - after > PHASE_COMPARE_EPSILON_DEG:
            votes.append("APPLYING")
        elif current_orb - before > PHASE_COMPARE_EPSILON_DEG and after - current_orb > PHASE_COMPARE_EPSILON_DEG:
            votes.append("SEPARATING")
    if votes:
        applying_votes = votes.count("APPLYING")
        separating_votes = votes.count("SEPARATING")
        if applying_votes != separating_votes:
            return "APPLYING" if applying_votes > separating_votes else "SEPARATING"

    slopes: list[float] = []
    for seconds in PHASE_PROBE_SECONDS:
        delta = seconds / 86400.0
        before = orb_at_jd(jd - delta)
        after = orb_at_jd(jd + delta)
        if abs(after - before) > PHASE_COMPARE_EPSILON_DEG:
            slopes.append(after - before)
    if slopes:
        median_slope = sorted(slopes)[len(slopes) // 2]
        return "APPLYING" if median_slope < 0.0 else "SEPARATING"
    return "EXACT"


def eclipse_proximity(jd: float, eclipses: list[dict[str, object]]) -> dict[str, object]:
    previous = [seed for seed in eclipses if float(seed["event_jd"]) < jd - 1e-9]
    next_rows = [seed for seed in eclipses if float(seed["event_jd"]) > jd + 1e-9]
    previous_seed = max(previous, key=lambda seed: float(seed["event_jd"])) if previous else None
    next_seed = min(next_rows, key=lambda seed: float(seed["event_jd"])) if next_rows else None
    return {
        "nearest_previous_eclipse_id": previous_seed.get("eclipse_id", "") if previous_seed else "",
        "nearest_previous_eclipse_utc": previous_seed.get("eclipse_maximum_utc", "") if previous_seed else "",
        "days_since_previous_eclipse": round(jd - float(previous_seed["event_jd"]), 6) if previous_seed else "",
        "nearest_next_eclipse_id": next_seed.get("eclipse_id", "") if next_seed else "",
        "nearest_next_eclipse_utc": next_seed.get("eclipse_maximum_utc", "") if next_seed else "",
        "days_until_next_eclipse": round(float(next_seed["event_jd"]) - jd, 6) if next_seed else "",
    }


def solar_contact_residual(cache: PositionCache, body: str, eclipse_longitude: float, aspect_name: str, jd: float) -> float:
    return abs(aspect_residual(cache.position(body, jd).longitude, eclipse_longitude, ASPECTS[aspect_name]))


def solar_contact_signed_near_target(cache: PositionCache, body: str, eclipse_longitude: float, jd: float, target: float) -> float:
    raw = cache.position(body, jd).longitude - eclipse_longitude
    while raw - target > 180.0:
        raw -= 360.0
    while raw - target <= -180.0:
        raw += 360.0
    return raw - target


def solar_contact_phase(cache: PositionCache, body: str, eclipse_longitude: float, aspect_name: str, jd: float) -> str:
    def orb_at_jd(value: float) -> float:
        return solar_contact_residual(cache, body, eclipse_longitude, aspect_name, value)

    return phase_from_local_orb(orb_at_jd(jd), orb_at_jd, jd)


def refine_threshold_crossing(func, left_jd: float, right_jd: float, threshold: float = 1.0, tolerance_seconds: float = 0.001) -> float:
    left = left_jd
    right = right_jd
    left_value = func(left) - threshold
    for _ in range(80):
        midpoint = (left + right) / 2.0
        mid_value = func(midpoint) - threshold
        if abs((right - left) * 86400.0) <= tolerance_seconds:
            return midpoint
        if left_value * mid_value <= 0:
            right = midpoint
        else:
            left = midpoint
            left_value = mid_value
    return (left + right) / 2.0


def minimize_residual(func, left_jd: float, right_jd: float) -> float:
    left = left_jd
    right = right_jd
    for _ in range(80):
        mid1 = left + (right - left) / 3.0
        mid2 = right - (right - left) / 3.0
        if func(mid1) < func(mid2):
            right = mid2
        else:
            left = mid1
        if abs((right - left) * 86400.0) <= 0.5:
            break
    return (left + right) / 2.0


def exact_roots_in_contact_window(
    cache: PositionCache,
    body: str,
    eclipse_longitude: float,
    aspect_name: str,
    start_jd: float,
    end_jd: float,
) -> list[float]:
    step = 0.5 / 24.0
    samples: list[float] = []
    jd = start_jd
    while jd <= end_jd + 1e-9:
        samples.append(jd)
        jd += step
    if samples[-1] < end_jd:
        samples.append(end_jd)
    rel_values = [cache.position(body, sample).longitude - eclipse_longitude for sample in samples]
    unwrapped = [rel_values[0]]
    for value in rel_values[1:]:
        adjusted = value
        while adjusted - unwrapped[-1] > 180.0:
            adjusted -= 360.0
        while adjusted - unwrapped[-1] <= -180.0:
            adjusted += 360.0
        unwrapped.append(adjusted)
    roots: list[float] = []
    for idx in range(len(samples) - 1):
        for target in branch_targets_between(unwrapped[idx], unwrapped[idx + 1], ASPECT_BRANCHES[aspect_name]):
            left_value = solar_contact_signed_near_target(cache, body, eclipse_longitude, samples[idx], target)
            right_value = solar_contact_signed_near_target(cache, body, eclipse_longitude, samples[idx + 1], target)
            if left_value * right_value > 0:
                continue
            root_jd, _ = bisection_root(
                lambda root, target=target: solar_contact_signed_near_target(cache, body, eclipse_longitude, root, target),
                samples[idx],
                samples[idx + 1],
                tolerance_seconds=0.001,
            )
            if start_jd - 1e-9 <= root_jd <= end_jd + 1e-9:
                residual = solar_contact_residual(cache, body, eclipse_longitude, aspect_name, root_jd)
                if residual <= EXACT_RESIDUAL_TOLERANCE_DEG + 1e-9:
                    roots.append(root_jd)
    unique: list[float] = []
    for root in sorted(roots):
        if not unique or abs((root - unique[-1]) * 86400.0) > 2.0:
            unique.append(root)
    return unique


def build_solar_eclipse_contact_windows(
    cache: PositionCache,
    scan_start_jd: float,
    scan_end_jd: float,
    solar_eclipses: list[dict[str, object]],
) -> list[dict[str, object]]:
    windows: list[dict[str, object]] = []
    step = 1.0 / 24.0
    for eclipse in solar_eclipses:
        eclipse_jd = float(eclipse["event_jd"])
        eclipse_lon = float(eclipse["eclipse_tropical_longitude"])
        base_window_scan_start = min(scan_start_jd, eclipse_jd) - SOLAR_CONTACT_SEARCH_GUARD_DAYS
        base_window_scan_end = max(scan_end_jd, eclipse_jd) + SOLAR_CONTACT_SEARCH_GUARD_DAYS
        if base_window_scan_start > base_window_scan_end:
            continue
        for body in FAST_ECLIPSE_ACTIVATORS:
            for aspect_name in ["CONJUNCTION", "SQUARE", "OPPOSITION"]:
                func = lambda root, body=body, aspect_name=aspect_name: solar_contact_residual(cache, body, eclipse_lon, aspect_name, root)
                window_scan_start = base_window_scan_start
                window_scan_end = base_window_scan_end
                backstop = 0
                while func(window_scan_start) <= 1.0 + 1e-9 and backstop < 10:
                    window_scan_start -= SOLAR_CONTACT_SEARCH_GUARD_DAYS
                    backstop += 1
                backstop = 0
                while func(window_scan_end) <= 1.0 + 1e-9 and backstop < 10:
                    window_scan_end += SOLAR_CONTACT_SEARCH_GUARD_DAYS
                    backstop += 1
                samples: list[float] = []
                jd = window_scan_start
                while jd <= window_scan_end + 1e-9:
                    samples.append(jd)
                    jd += step
                if samples[-1] < window_scan_end:
                    samples.append(window_scan_end)
                active_intervals: list[tuple[float, float]] = []
                active_start: float | None = None
                previous_jd = samples[0]
                previous_active = func(previous_jd) <= 1.0 + 1e-9
                if previous_active:
                    active_start = previous_jd
                for current_jd in samples[1:]:
                    current_active = func(current_jd) <= 1.0 + 1e-9
                    if not previous_active and current_active:
                        active_start = refine_threshold_crossing(func, previous_jd, current_jd)
                    if previous_active and not current_active and active_start is not None:
                        active_end = refine_threshold_crossing(func, previous_jd, current_jd)
                        active_intervals.append((active_start, active_end))
                        active_start = None
                    previous_jd = current_jd
                    previous_active = current_active
                if previous_active and active_start is not None:
                    active_intervals.append((active_start, samples[-1]))
                for active_start_jd, active_end_jd in active_intervals:
                    if body == "Moon" and aspect_name == "CONJUNCTION" and active_start_jd <= eclipse_jd <= active_end_jd:
                        continue
                    exact_roots = exact_roots_in_contact_window(cache, body, eclipse_lon, aspect_name, active_start_jd, active_end_jd)
                    if exact_roots:
                        closest_jd = exact_roots[0]
                        minimum_orb = 0.0
                    else:
                        closest_jd = minimize_residual(func, active_start_jd, active_end_jd)
                        minimum_orb = func(closest_jd)
                    exact_times = [iso_contact_utc_from_jd(root) for root in exact_roots]
                    exact_time = exact_times[0] if exact_times else ""
                    start_utc = iso_contact_utc_from_jd(active_start_jd)
                    end_utc = iso_contact_utc_from_jd(active_end_jd)
                    contact_window_id = event_id_for(["SOLAR_ECLIPSE_CONTACT_WINDOW", eclipse["eclipse_id"], body, aspect_name, start_utc])
                    windows.append(
                        {
                            "contact_window_id": contact_window_id,
                            "source_eclipse_id": eclipse["eclipse_id"],
                            "source_eclipse_utc": eclipse["eclipse_maximum_utc"],
                            "source_eclipse_tropical_longitude": round(eclipse_lon, 9),
                            "activation_body": body,
                            "aspect": aspect_name,
                            "window_start_jd": active_start_jd,
                            "window_end_jd": active_end_jd,
                            "window_start_utc": start_utc,
                            "window_end_utc": end_utc,
                            "exact_time_utc": exact_time,
                            "exact_times_utc": exact_times,
                            "exact_pass_count": len(exact_times),
                            "closest_approach_time_utc": iso_contact_utc_from_jd(closest_jd),
                            "minimum_orb_degrees": round(minimum_orb, 9),
                        }
                    )
    return sorted(windows, key=lambda row: (str(row["source_eclipse_utc"]), str(row["activation_body"]), str(row["aspect"]), str(row["contact_window_id"])))


def active_solar_eclipse_degree_contacts(cache: PositionCache, jd: float, windows: list[dict[str, object]]) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for window in windows:
        if float(window["window_start_jd"]) - 1e-9 <= jd <= float(window["window_end_jd"]) + 1e-9:
            current_orb = solar_contact_residual(
                cache,
                str(window["activation_body"]),
                float(window["source_eclipse_tropical_longitude"]),
                str(window["aspect"]),
                jd,
            )
            if current_orb <= 1.0 + 1e-9:
                phase = solar_contact_phase(
                    cache,
                    str(window["activation_body"]),
                    float(window["source_eclipse_tropical_longitude"]),
                    str(window["aspect"]),
                    jd,
                )
                rows.append(
                    {
                        "contact_window_id": window["contact_window_id"],
                        "source_eclipse_id": window["source_eclipse_id"],
                        "source_eclipse_utc": window["source_eclipse_utc"],
                        "source_eclipse_tropical_longitude": window["source_eclipse_tropical_longitude"],
                        "activation_body": window["activation_body"],
                        "aspect": window["aspect"],
                        "current_orb_degrees": round(current_orb, 9),
                        "phase": phase,
                        "window_start_utc": window["window_start_utc"],
                        "exact_time_utc": window["exact_time_utc"],
                        "exact_times_utc": window["exact_times_utc"],
                        "exact_pass_count": window["exact_pass_count"],
                        "closest_approach_time_utc": window["closest_approach_time_utc"],
                        "minimum_orb_degrees": window["minimum_orb_degrees"],
                        "window_end_utc": window["window_end_utc"],
                        "days_from_eclipse": round(jd - _jd_from_iso(str(window["source_eclipse_utc"])), 9),
                    }
                )
    return sorted(rows, key=lambda row: (str(row["source_eclipse_utc"]), str(row["activation_body"]), str(row["aspect"]), str(row["contact_window_id"])))


def _jd_from_iso(value: str) -> float:
    return jd_from_datetime(datetime.fromisoformat(value.replace("Z", "+00:00")))


def panchanga(cache: PositionCache, jd: float) -> dict[str, object]:
    sun_sid = cache.position("Sun", jd).sidereal_longitude
    moon_sid = cache.position("Moon", jd).sidereal_longitude
    elongation = normalize_degrees(moon_sid - sun_sid)
    tithi = int(elongation // 12.0) + 1
    yoga_index = int(normalize_degrees(sun_sid + moon_sid) // (360.0 / 27.0)) + 1
    karana_index = int(elongation // 6.0) + 1
    moon_nak, moon_pada = nakshatra_pada(moon_sid)
    return {
        "tithi_number": tithi,
        "paksha": "SHUKLA" if tithi <= 15 else "KRISHNA",
        "karana": f"KARANA_{karana_index}",
        "nitya_yoga": f"YOGA_{yoga_index}",
        "moon_nakshatra": moon_nak,
        "moon_pada": moon_pada,
    }


def snapshot_columns(
    cache: PositionCache,
    jd: float,
    coordinate_overrides: dict[tuple[str, str], tuple[float, str]] | None = None,
    retrograde_overrides: dict[str, bool] | None = None,
) -> dict[str, object]:
    coordinate_overrides = coordinate_overrides or {}
    retrograde_overrides = retrograde_overrides or {}
    row: dict[str, object] = {}
    for body in BODIES:
        pos = cache.position(body, jd)
        tropical_longitude = pos.longitude
        tropical_sign = sign_name(pos.longitude)
        sidereal_longitude = pos.sidereal_longitude
        sidereal_sign = sign_name(pos.sidereal_longitude)
        if (body, "TROPICAL") in coordinate_overrides:
            tropical_longitude, tropical_sign = coordinate_overrides[(body, "TROPICAL")]
        if (body, "LAHIRI_SIDEREAL") in coordinate_overrides:
            sidereal_longitude, sidereal_sign = coordinate_overrides[(body, "LAHIRI_SIDEREAL")]
        nak, pada = nakshatra_pada(sidereal_longitude)
        retrograde = retrograde_overrides.get(body, pos.retrograde)
        row.update(
            {
                f"{body}_tropical_longitude": round(normalize_longitude(tropical_longitude), 9),
                f"{body}_tropical_sign": tropical_sign,
                f"{body}_sidereal_longitude": round(normalize_longitude(sidereal_longitude), 9),
                f"{body}_sidereal_sign": sidereal_sign,
                f"{body}_nakshatra": nak,
                f"{body}_pada": pada,
                f"{body}_latitude": round(pos.latitude, 9),
                f"{body}_longitude_speed": round(pos.speed, 9),
                f"{body}_retrograde": "TRUE" if retrograde else "FALSE",
            }
        )
    return row


def retrograde_bodies_from_snapshot(row: dict[str, object]) -> str:
    return ";".join(body for body in BODIES if str(row.get(f"{body}_retrograde", "")) == "TRUE")


def validate_station_retrograde_snapshot(row: dict[str, object]) -> None:
    if row.get("event_type") != "STATION":
        return
    body = str(row.get("station_body", ""))
    expected = "TRUE" if station_direction_retrograde_state(str(row.get("station_direction", ""))) else "FALSE"
    actual = str(row.get(f"{body}_retrograde", ""))
    listed = body in str(row.get("retrograde_bodies", "")).split(";")
    if actual != expected or listed != (expected == "TRUE"):
        raise ValueError(
            f"STATION row contradiction for {body}: station_direction={row.get('station_direction')} "
            f"but {body}_retrograde={actual} and retrograde_bodies={row.get('retrograde_bodies')}."
        )


def build_row(
    seed: dict[str, object],
    cache: PositionCache,
    generated_at: str,
    scan_start_utc: str,
    scan_end_utc: str,
    eclipses_for_proximity: list[dict[str, object]],
    solar_contact_windows: list[dict[str, object]],
) -> dict[str, object]:
    jd = float(seed["event_jd"])
    row = {column: "" for column in CSV_COLUMNS}
    row.update(
        {
            "schema_version": SCHEMA_VERSION,
            "scanner_version": SCANNER_VERSION,
            "ephemeris_version": swe.version,
            "generated_at_utc": generated_at,
            "scan_start_utc": scan_start_utc,
            "scan_end_utc": scan_end_utc,
            "event_id": seed["event_id"],
            "event_type": seed["event_type"],
            "event_subtype": seed.get("event_subtype", ""),
            "event_time_utc": iso_utc_from_jd(jd),
            "event_label": seed.get("event_label", ""),
        }
    )
    for key, value in seed.items():
        if key in row:
            row[key] = value
    exclude_pair = str(seed.get("canonical_body_pair", ""))
    exclude_aspect = str(seed.get("aspect_name", ""))
    context = active_context_aspects(cache, jd, exclude_pair=exclude_pair, exclude_aspect=exclude_aspect)
    if seed.get("event_type") == "ECLIPSE":
        intrinsic_aspect = "CONJUNCTION" if seed.get("event_subtype") == "SOLAR" else "OPPOSITION"
        context = [
            item
            for item in context
            if not (
                {str(item.get("body_a", "")), str(item.get("body_b", ""))} == {"Sun", "Moon"}
                and str(item.get("aspect", "")) == intrinsic_aspect
            )
        ]
    row["active_context_aspect_count"] = len(context)
    row["active_context_aspects_json"] = json.dumps(context, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    contacts = active_solar_eclipse_degree_contacts(cache, jd, solar_contact_windows)
    row["active_solar_eclipse_degree_contacts_json"] = json.dumps(contacts, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    row.update(eclipse_proximity(jd, eclipses_for_proximity))
    row.update(panchanga(cache, jd))
    coordinate_overrides: dict[tuple[str, str], tuple[float, str]] = {}
    if seed.get("event_type") == "INGRESS":
        body = str(seed.get("ingress_body", ""))
        zodiac = str(seed.get("ingress_zodiac", ""))
        to_sign = str(seed.get("ingress_to_sign", ""))
        boundary = snap_zodiac_boundary(float(seed.get("ingress_boundary_longitude", 0.0)))
        if body and zodiac:
            coordinate_overrides[(body, zodiac)] = (boundary, to_sign)
            if body in NODE_AXIS_BODIES:
                opposite_body, opposite_longitude, opposite_sign = node_ingress_counterpart_override(
                    body,
                    str(seed.get("ingress_from_sign", "")),
                    to_sign,
                    boundary,
                )
                coordinate_overrides[(opposite_body, zodiac)] = (opposite_longitude, opposite_sign)
    retrograde_overrides: dict[str, bool] = {}
    if seed.get("event_type") == "STATION":
        station_body = str(seed.get("station_body", ""))
        if station_body:
            retrograde_overrides[station_body] = station_direction_retrograde_state(str(seed.get("station_direction", "")))
    row.update(snapshot_columns(cache, jd, coordinate_overrides=coordinate_overrides, retrograde_overrides=retrograde_overrides))
    row["retrograde_bodies"] = retrograde_bodies_from_snapshot(row)
    validate_station_retrograde_snapshot(row)
    row["lahiri_ayanamsha_degrees"] = round(float(swe.get_ayanamsa_ut(jd)), 9)
    return row


def validate_config(config: AllPlanetScanV2Config) -> None:
    if config.start_date > config.end_date:
        raise ValueError("Start date must be on or before end date.")
    if (config.end_date - config.start_date).days + 1 > MAX_SCAN_DAYS:
        raise ValueError(f"Date range exceeds the configured maximum of {MAX_SCAN_DAYS} days.")


def csv_safe(value: object) -> object:
    if isinstance(value, str) and value[:1] in {"=", "+", "-", "@"}:
        return "'" + value
    return value


def csv_number_safe(value: object) -> object:
    if isinstance(value, numbers.Real) and not isinstance(value, bool) and float(value) == 0.0:
        return 0.0
    return value


def write_csv(path: Path, frame: pd.DataFrame) -> str:
    safe_frame = frame.copy()
    for column in safe_frame.columns:
        safe_frame[column] = safe_frame[column].map(csv_number_safe)
        if safe_frame[column].dtype == object:
            safe_frame[column] = safe_frame[column].map(csv_safe)
    safe_frame.to_csv(path, index=False, encoding="utf-8", quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
    return sha256(path.read_bytes()).hexdigest()


def canonical_dataset_hash(frame: pd.DataFrame) -> str:
    stable = frame.drop(columns=["generated_at_utc"], errors="ignore").to_csv(index=False, lineterminator="\n")
    return sha256(stable.encode("utf-8")).hexdigest()


def _single_metadata_value(frame: pd.DataFrame, column: str, path: Path) -> str:
    if column not in frame.columns:
        raise AllPlanetScanV2StaleArtifactError(f"STALE_APS_V2_ARTIFACT: {path} is missing {column}.")
    values = {str(value) for value in frame[column].dropna().unique()}
    if len(values) != 1:
        raise AllPlanetScanV2StaleArtifactError(
            f"STALE_APS_V2_ARTIFACT: {path} has mixed or missing {column}: {sorted(values)}."
        )
    return next(iter(values))


def validate_current_acceptance_csv(
    path: Path | str,
    *,
    expected_schema_version: str = SCHEMA_VERSION,
    expected_scanner_version: str = SCANNER_VERSION,
    expected_scan_start_utc: str | None = None,
    expected_scan_end_utc: str | None = None,
) -> AcceptanceCsvMetadata:
    csv_path = Path(path)
    if not csv_path.exists():
        raise AllPlanetScanV2StaleArtifactError(f"STALE_APS_V2_ARTIFACT: expected CSV does not exist: {csv_path}.")
    try:
        frame = pd.read_csv(csv_path, dtype=str)
    except Exception as exc:
        raise AllPlanetScanV2StaleArtifactError(f"STALE_APS_V2_ARTIFACT: cannot read {csv_path}: {exc}.") from exc
    if frame.empty:
        raise AllPlanetScanV2StaleArtifactError(f"STALE_APS_V2_ARTIFACT: {csv_path} has no rows.")

    schema_version = _single_metadata_value(frame, "schema_version", csv_path)
    scanner_version = _single_metadata_value(frame, "scanner_version", csv_path)
    scan_start_utc = _single_metadata_value(frame, "scan_start_utc", csv_path)
    scan_end_utc = _single_metadata_value(frame, "scan_end_utc", csv_path)

    if schema_version != expected_schema_version:
        raise AllPlanetScanV2StaleArtifactError(
            f"STALE_APS_V2_ARTIFACT: {csv_path} schema_version={schema_version}; expected {expected_schema_version}."
        )
    if scanner_version != expected_scanner_version:
        raise AllPlanetScanV2StaleArtifactError(
            f"STALE_APS_V2_ARTIFACT: {csv_path} scanner_version={scanner_version}; expected {expected_scanner_version}."
        )
    if expected_scan_start_utc is not None and scan_start_utc != expected_scan_start_utc:
        raise AllPlanetScanV2StaleArtifactError(
            f"STALE_APS_V2_ARTIFACT: {csv_path} scan_start_utc={scan_start_utc}; expected {expected_scan_start_utc}."
        )
    if expected_scan_end_utc is not None and scan_end_utc != expected_scan_end_utc:
        raise AllPlanetScanV2StaleArtifactError(
            f"STALE_APS_V2_ARTIFACT: {csv_path} scan_end_utc={scan_end_utc}; expected {expected_scan_end_utc}."
        )

    return AcceptanceCsvMetadata(
        path=csv_path,
        sha256=sha256(csv_path.read_bytes()).hexdigest(),
        schema_version=schema_version,
        scanner_version=scanner_version,
        scan_start_utc=scan_start_utc,
        scan_end_utc=scan_end_utc,
        row_count=len(frame),
    )


def select_current_acceptance_csv(
    paths: list[Path | str],
    *,
    expected_schema_version: str = SCHEMA_VERSION,
    expected_scanner_version: str = SCANNER_VERSION,
    expected_scan_start_utc: str | None = None,
    expected_scan_end_utc: str | None = None,
) -> AcceptanceCsvMetadata:
    rejected: list[str] = []
    accepted: list[AcceptanceCsvMetadata] = []
    for path in paths:
        try:
            accepted.append(
                validate_current_acceptance_csv(
                    path,
                    expected_schema_version=expected_schema_version,
                    expected_scanner_version=expected_scanner_version,
                    expected_scan_start_utc=expected_scan_start_utc,
                    expected_scan_end_utc=expected_scan_end_utc,
                )
            )
        except AllPlanetScanV2StaleArtifactError as exc:
            rejected.append(str(exc))
    if not accepted:
        details = " | ".join(rejected) if rejected else "no candidate paths were provided"
        raise AllPlanetScanV2StaleArtifactError(f"STALE_APS_V2_ARTIFACT: no current acceptance CSV found ({details}).")
    return sorted(accepted, key=lambda item: str(item.path))[0]


def build_all_planet_scan_v2_csv(
    config: AllPlanetScanV2Config,
    progress_callback: ProgressCallback | None = None,
    cancel_checker: CancelChecker | None = None,
) -> dict[str, object]:
    _check_cancel(cancel_checker)
    _emit_progress(progress_callback, progress=0.0, message="Validating raw scanner configuration")
    validate_config(config)
    started_at = datetime.now(timezone.utc)
    generated_at = iso_utc(started_at)
    run_id = "APSV2_" + uuid.uuid4().hex.upper()
    run_dir = Path(config.storage_root) / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    cache = PositionCache()
    scan_start = datetime.combine(config.start_date, time.min, tzinfo=timezone.utc)
    scan_end = datetime.combine(config.end_date, time.max, tzinfo=timezone.utc).replace(microsecond=0)
    start_jd = jd_from_datetime(scan_start)
    end_jd = jd_from_datetime(scan_end)
    _check_cancel(cancel_checker)
    _emit_progress(progress_callback, progress=0.05, message="Detecting eclipse context")
    eclipse_context_seeds = detect_eclipses(cache, start_jd - 800.0, end_jd + 800.0)
    eclipse_seeds = [seed for seed in eclipse_context_seeds if start_jd - 1e-9 <= float(seed["event_jd"]) <= end_jd + 1e-9]
    _check_cancel(cancel_checker)
    _emit_progress(progress_callback, progress=0.15, message="Detecting exact aspects")

    def aspect_progress(update: dict[str, object]) -> None:
        _emit_progress(
            progress_callback,
            progress=0.15 + 0.40 * float(update.get("progress", 0.0) or 0.0),
            message=str(update.get("message", "Detecting exact aspects")),
            detail=str(update.get("detail", "")),
        )

    aspect_seeds = detect_exact_aspects(config, cache, start_jd, end_jd, eclipse_seeds, aspect_progress, cancel_checker)
    _check_cancel(cancel_checker)

    def station_progress(update: dict[str, object]) -> None:
        _emit_progress(
            progress_callback,
            progress=0.55 + 0.10 * float(update.get("progress", 0.0) or 0.0),
            message=str(update.get("message", "Detecting stations")),
            detail=str(update.get("detail", "")),
        )

    station_seeds = detect_stations(config, cache, start_jd, end_jd, station_progress, cancel_checker)
    _check_cancel(cancel_checker)

    def ingress_progress(update: dict[str, object]) -> None:
        _emit_progress(
            progress_callback,
            progress=0.65 + 0.10 * float(update.get("progress", 0.0) or 0.0),
            message=str(update.get("message", "Detecting ingresses")),
            detail=str(update.get("detail", "")),
        )

    ingress_seeds = detect_ingresses(config, cache, start_jd, end_jd, ingress_progress, cancel_checker)
    _check_cancel(cancel_checker)
    _emit_progress(progress_callback, progress=0.78, message="Building solar eclipse contact windows")
    solar_eclipses = [
        seed
        for seed in eclipse_context_seeds
        if seed["event_subtype"] == "SOLAR" and start_jd - 15.0 - 1e-9 <= float(seed["event_jd"]) <= end_jd + 15.0 + 1e-9
    ]
    solar_contact_windows = build_solar_eclipse_contact_windows(cache, start_jd, end_jd, solar_eclipses)
    _check_cancel(cancel_checker)
    seeds = [*aspect_seeds, *station_seeds, *ingress_seeds, *eclipse_seeds]
    _emit_progress(progress_callback, progress=0.85, message="Building raw event rows", detail=f"{len(seeds)} events detected")
    rows = [
        build_row(seed, cache, generated_at, iso_utc(scan_start), iso_utc(scan_end), eclipse_context_seeds, solar_contact_windows)
        for seed in seeds
    ]
    _check_cancel(cancel_checker)
    frame = pd.DataFrame(rows, columns=CSV_COLUMNS)
    if not frame.empty:
        frame = frame.sort_values(
            ["event_time_utc", "event_type", "canonical_body_pair", "aspect_name", "event_id"],
            kind="mergesort",
        ).reset_index(drop=True)
    _emit_progress(progress_callback, progress=0.92, message="Writing and validating raw scanner CSV", detail=f"{len(frame)} rows")
    dataset_hash = canonical_dataset_hash(frame)
    filename = f"all_planet_scan_v2_{config.start_date.isoformat()}_{config.end_date.isoformat()}.csv"
    output_path = run_dir / filename
    output_sha256 = write_csv(output_path, frame)
    acceptance_metadata = validate_current_acceptance_csv(
        output_path,
        expected_scan_start_utc=iso_utc(scan_start),
        expected_scan_end_utc=iso_utc(scan_end),
    )
    _check_cancel(cancel_checker)
    _emit_progress(progress_callback, progress=1.0, message="Raw scanner CSV complete", detail=f"{len(frame)} rows")
    duration = (datetime.now(timezone.utc) - started_at).total_seconds()
    return {
        "run_id": run_id,
        "run_dir": run_dir,
        "csv_path": output_path,
        "csv_filename": filename,
        "rows": frame,
        "row_count": len(frame),
        "scan_duration_seconds": round(duration, 6),
        "canonical_dataset_hash": dataset_hash,
        "output_sha256": output_sha256,
        "acceptance_metadata": acceptance_metadata,
    }

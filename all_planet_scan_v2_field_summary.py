from __future__ import annotations

import json
from typing import Iterable

from all_planet_scan_v2 import BODIES


FIELD_SUMMARY_SCHEMA = "APS_FIELD_SUMMARY_V0_1"
FIELD_SUMMARY_VERSION = "0.1.0"
FIELD_SUMMARY_ZODIAC_FRAME = "SIDEREAL_LAHIRI"

FIELD_SUMMARY_COLUMNS = [
    "field_summary_schema",
    "field_summary_version",
    "rashi_groups_json",
    "nakshatra_groups_json",
    "pada_groups_json",
    "within_1_degree_pairs_json",
    "rashi_group_count",
    "rashi_max_body_count",
    "rashi_max_non_lunar_force_count",
    "nakshatra_group_count",
    "nakshatra_max_body_count",
    "nakshatra_max_non_lunar_force_count",
    "pada_group_count",
    "pada_max_body_count",
    "pada_max_non_lunar_force_count",
    "within_1_degree_pair_count",
    "within_1_degree_unique_body_count",
    "within_1_degree_non_lunar_force_count",
]


class AllPlanetScanV2FieldSummaryError(ValueError):
    """Raised when event-level field summaries cannot be built."""


class AllPlanetScanV2FieldSummaryValidationError(AllPlanetScanV2FieldSummaryError):
    """Raised when event-level field summary validation fails."""


def canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _body_index(body: str) -> int:
    try:
        return BODIES.index(body)
    except ValueError as exc:
        raise AllPlanetScanV2FieldSummaryValidationError(f"Unknown body: {body}") from exc


def _ordered_bodies(bodies: Iterable[str]) -> list[str]:
    unique = list(dict.fromkeys(bodies))
    return sorted(unique, key=_body_index)


def nodal_deduplicated_force_count(bodies: Iterable[str], *, exclude_moon: bool = False) -> int:
    forces: set[str] = set()
    for body in bodies:
        if exclude_moon and body == "Moon":
            continue
        if body in {"Rahu", "Ketu"}:
            forces.add("NODE_AXIS")
        else:
            forces.add(body)
    return len(forces)


def _required_columns_for_body(body: str) -> list[str]:
    return [
        f"{body}_sidereal_longitude",
        f"{body}_vedic_rashi",
        f"{body}_vedic_rashi_index",
        f"{body}_vedic_nakshatra",
        f"{body}_vedic_nakshatra_index",
        f"{body}_vedic_nakshatra_pada",
    ]


def _require_body_fields(enriched_row: dict[str, str], body: str) -> None:
    missing = [column for column in _required_columns_for_body(body) if enriched_row.get(column, "") == ""]
    if missing:
        raise AllPlanetScanV2FieldSummaryValidationError(
            f"Missing required Vedic field(s) for {body}: {', '.join(missing)}"
        )


def _parse_int(value: str, *, label: str) -> int:
    try:
        return int(value)
    except ValueError as exc:
        raise AllPlanetScanV2FieldSummaryValidationError(f"Invalid integer {label}: {value}") from exc


def _parse_float(value: str, *, label: str) -> float:
    try:
        return float(value)
    except ValueError as exc:
        raise AllPlanetScanV2FieldSummaryValidationError(f"Invalid numeric {label}: {value}") from exc


def _group_counts(bodies: list[str]) -> dict[str, int]:
    return {
        "body_count": len(bodies),
        "non_lunar_body_count": sum(1 for body in bodies if body != "Moon"),
        "force_count": nodal_deduplicated_force_count(bodies),
        "non_lunar_force_count": nodal_deduplicated_force_count(bodies, exclude_moon=True),
    }


def build_rashi_groups(enriched_row: dict[str, str]) -> list[dict[str, object]]:
    grouped: dict[tuple[int, str], list[str]] = {}
    for body in BODIES:
        _require_body_fields(enriched_row, body)
        rashi = enriched_row[f"{body}_vedic_rashi"]
        rashi_index = _parse_int(enriched_row[f"{body}_vedic_rashi_index"], label=f"{body}_vedic_rashi_index")
        grouped.setdefault((rashi_index, rashi), []).append(body)
    results: list[dict[str, object]] = []
    for (rashi_index, rashi), bodies in sorted(grouped.items(), key=lambda item: item[0][0]):
        ordered = _ordered_bodies(bodies)
        if len(ordered) < 2:
            continue
        results.append(
            {
                "rashi": rashi,
                "rashi_index": rashi_index,
                "bodies": ordered,
                **_group_counts(ordered),
            }
        )
    return results


def build_nakshatra_groups(enriched_row: dict[str, str]) -> list[dict[str, object]]:
    grouped: dict[tuple[int, str], list[str]] = {}
    for body in BODIES:
        _require_body_fields(enriched_row, body)
        nakshatra = enriched_row[f"{body}_vedic_nakshatra"]
        nakshatra_index = _parse_int(enriched_row[f"{body}_vedic_nakshatra_index"], label=f"{body}_vedic_nakshatra_index")
        grouped.setdefault((nakshatra_index, nakshatra), []).append(body)
    results: list[dict[str, object]] = []
    for (nakshatra_index, nakshatra), bodies in sorted(grouped.items(), key=lambda item: item[0][0]):
        ordered = _ordered_bodies(bodies)
        if len(ordered) < 2:
            continue
        results.append(
            {
                "nakshatra": nakshatra,
                "nakshatra_index": nakshatra_index,
                "bodies": ordered,
                **_group_counts(ordered),
            }
        )
    return results


def build_pada_groups(enriched_row: dict[str, str]) -> list[dict[str, object]]:
    grouped: dict[tuple[int, str, int], list[str]] = {}
    for body in BODIES:
        _require_body_fields(enriched_row, body)
        nakshatra = enriched_row[f"{body}_vedic_nakshatra"]
        nakshatra_index = _parse_int(enriched_row[f"{body}_vedic_nakshatra_index"], label=f"{body}_vedic_nakshatra_index")
        pada = _parse_int(enriched_row[f"{body}_vedic_nakshatra_pada"], label=f"{body}_vedic_nakshatra_pada")
        grouped.setdefault((nakshatra_index, nakshatra, pada), []).append(body)
    results: list[dict[str, object]] = []
    for (nakshatra_index, nakshatra, pada), bodies in sorted(grouped.items(), key=lambda item: (item[0][0], item[0][2])):
        ordered = _ordered_bodies(bodies)
        if len(ordered) < 2:
            continue
        results.append(
            {
                "nakshatra": nakshatra,
                "nakshatra_index": nakshatra_index,
                "pada": pada,
                "bodies": ordered,
                **_group_counts(ordered),
            }
        )
    return results


def _format_deg(value: float) -> float:
    if value == 0.0:
        value = 0.0
    return float(format(value, ".9f"))


def build_within_one_degree_pairs(enriched_row: dict[str, str]) -> list[dict[str, object]]:
    from all_planet_scan_v2_proximity import PROXIMITY_EPSILON_DEG, circular_distance_deg, iter_body_pairs

    pairs: list[dict[str, object]] = []
    for body_a, body_b in iter_body_pairs():
        _require_body_fields(enriched_row, body_a)
        _require_body_fields(enriched_row, body_b)
        longitude_a = _parse_float(enriched_row[f"{body_a}_sidereal_longitude"], label=f"{body_a}_sidereal_longitude")
        longitude_b = _parse_float(enriched_row[f"{body_b}_sidereal_longitude"], label=f"{body_b}_sidereal_longitude")
        separation = circular_distance_deg(longitude_a, longitude_b)
        if separation <= 1.0 + PROXIMITY_EPSILON_DEG:
            pairs.append(
                {
                    "body_a": body_a,
                    "body_b": body_b,
                    "separation_deg": _format_deg(separation),
                }
            )
    return pairs


def _summary_count_columns(prefix: str, groups: list[dict[str, object]]) -> dict[str, str]:
    return {
        f"{prefix}_group_count": str(len(groups)),
        f"{prefix}_max_body_count": str(max((int(group["body_count"]) for group in groups), default=0)),
        f"{prefix}_max_non_lunar_force_count": str(max((int(group["non_lunar_force_count"]) for group in groups), default=0)),
    }


def build_event_field_summary(enriched_row: dict[str, str]) -> dict[str, str]:
    rashi_groups = build_rashi_groups(enriched_row)
    nakshatra_groups = build_nakshatra_groups(enriched_row)
    pada_groups = build_pada_groups(enriched_row)
    within_one_pairs = build_within_one_degree_pairs(enriched_row)
    pair_bodies = _ordered_bodies([body for pair in within_one_pairs for body in (str(pair["body_a"]), str(pair["body_b"]))])
    summary = {
        "field_summary_schema": FIELD_SUMMARY_SCHEMA,
        "field_summary_version": FIELD_SUMMARY_VERSION,
        "rashi_groups_json": canonical_json(rashi_groups),
        "nakshatra_groups_json": canonical_json(nakshatra_groups),
        "pada_groups_json": canonical_json(pada_groups),
        "within_1_degree_pairs_json": canonical_json(within_one_pairs),
        **_summary_count_columns("rashi", rashi_groups),
        **_summary_count_columns("nakshatra", nakshatra_groups),
        **_summary_count_columns("pada", pada_groups),
        "within_1_degree_pair_count": str(len(within_one_pairs)),
        "within_1_degree_unique_body_count": str(len(pair_bodies)),
        "within_1_degree_non_lunar_force_count": str(nodal_deduplicated_force_count(pair_bodies, exclude_moon=True)),
    }
    return {column: summary[column] for column in FIELD_SUMMARY_COLUMNS}


def _parse_json_array(value: str, *, label: str) -> list[dict[str, object]]:
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as exc:
        raise AllPlanetScanV2FieldSummaryValidationError(f"Invalid {label} JSON") from exc
    if not isinstance(parsed, list):
        raise AllPlanetScanV2FieldSummaryValidationError(f"{label} must be a JSON array.")
    return parsed


def _validate_body_list(bodies: object, *, label: str) -> list[str]:
    if not isinstance(bodies, list) or not all(isinstance(body, str) for body in bodies):
        raise AllPlanetScanV2FieldSummaryValidationError(f"{label} bodies must be a string list.")
    if len(bodies) != len(set(bodies)):
        raise AllPlanetScanV2FieldSummaryValidationError(f"{label} contains duplicate bodies.")
    if bodies != _ordered_bodies(bodies):
        raise AllPlanetScanV2FieldSummaryValidationError(f"{label} bodies are not in canonical order.")
    if len(bodies) < 2:
        raise AllPlanetScanV2FieldSummaryValidationError(f"{label} singleton group was emitted.")
    return bodies


def _validate_groups(summary: dict[str, str], enriched_row: dict[str, str], *, kind: str) -> list[dict[str, object]]:
    groups = _parse_json_array(summary[f"{kind}_groups_json"], label=kind)
    keys: set[tuple[object, ...]] = set()
    for group in groups:
        bodies = _validate_body_list(group.get("bodies"), label=kind)
        if kind == "rashi":
            key = (group.get("rashi_index"), group.get("rashi"))
            for body in bodies:
                if group.get("rashi") != enriched_row[f"{body}_vedic_rashi"]:
                    raise AllPlanetScanV2FieldSummaryValidationError("Rashi group disagrees with enriched row.")
                if int(group.get("rashi_index", -1)) != int(enriched_row[f"{body}_vedic_rashi_index"]):
                    raise AllPlanetScanV2FieldSummaryValidationError("Rashi index disagrees with enriched row.")
        elif kind == "nakshatra":
            key = (group.get("nakshatra_index"), group.get("nakshatra"))
            for body in bodies:
                if group.get("nakshatra") != enriched_row[f"{body}_vedic_nakshatra"]:
                    raise AllPlanetScanV2FieldSummaryValidationError("Nakshatra group disagrees with enriched row.")
                if int(group.get("nakshatra_index", -1)) != int(enriched_row[f"{body}_vedic_nakshatra_index"]):
                    raise AllPlanetScanV2FieldSummaryValidationError("Nakshatra index disagrees with enriched row.")
        else:
            key = (group.get("nakshatra_index"), group.get("nakshatra"), group.get("pada"))
            for body in bodies:
                if group.get("nakshatra") != enriched_row[f"{body}_vedic_nakshatra"]:
                    raise AllPlanetScanV2FieldSummaryValidationError("Pada group nakshatra disagrees with enriched row.")
                if int(group.get("nakshatra_index", -1)) != int(enriched_row[f"{body}_vedic_nakshatra_index"]):
                    raise AllPlanetScanV2FieldSummaryValidationError("Pada group nakshatra index disagrees with enriched row.")
                if int(group.get("pada", -1)) != int(enriched_row[f"{body}_vedic_nakshatra_pada"]):
                    raise AllPlanetScanV2FieldSummaryValidationError("Pada group disagrees with enriched row.")
        if key in keys:
            raise AllPlanetScanV2FieldSummaryValidationError(f"Duplicate {kind} group key.")
        keys.add(key)
        expected_counts = _group_counts(bodies)
        for count_key, expected_value in expected_counts.items():
            if int(group.get(count_key, -1)) != expected_value:
                raise AllPlanetScanV2FieldSummaryValidationError(f"{kind} {count_key} mismatch.")
    if int(summary[f"{kind}_group_count"]) != len(groups):
        raise AllPlanetScanV2FieldSummaryValidationError(f"{kind}_group_count mismatch.")
    if int(summary[f"{kind}_max_body_count"]) != max((int(group["body_count"]) for group in groups), default=0):
        raise AllPlanetScanV2FieldSummaryValidationError(f"{kind}_max_body_count mismatch.")
    if int(summary[f"{kind}_max_non_lunar_force_count"]) != max((int(group["non_lunar_force_count"]) for group in groups), default=0):
        raise AllPlanetScanV2FieldSummaryValidationError(f"{kind}_max_non_lunar_force_count mismatch.")
    return groups


def validate_event_field_summary(summary: dict[str, str], enriched_row: dict[str, str]) -> None:
    for column in FIELD_SUMMARY_COLUMNS:
        if summary.get(column, "") == "":
            raise AllPlanetScanV2FieldSummaryValidationError(f"Missing field summary column: {column}")
    if summary["field_summary_schema"] != FIELD_SUMMARY_SCHEMA:
        raise AllPlanetScanV2FieldSummaryValidationError("Stale field summary schema.")
    if summary["field_summary_version"] != FIELD_SUMMARY_VERSION:
        raise AllPlanetScanV2FieldSummaryValidationError("Stale field summary version.")
    for body in BODIES:
        _require_body_fields(enriched_row, body)
    _validate_groups(summary, enriched_row, kind="rashi")
    _validate_groups(summary, enriched_row, kind="nakshatra")
    _validate_groups(summary, enriched_row, kind="pada")
    pairs = _parse_json_array(summary["within_1_degree_pairs_json"], label="within_1_degree_pairs")
    seen_pairs: set[tuple[str, str]] = set()
    unique_bodies: set[str] = set()
    from all_planet_scan_v2_proximity import PROXIMITY_EPSILON_DEG, circular_distance_deg

    for pair in pairs:
        body_a = pair.get("body_a")
        body_b = pair.get("body_b")
        if not isinstance(body_a, str) or not isinstance(body_b, str):
            raise AllPlanetScanV2FieldSummaryValidationError("Within-one-degree pair bodies must be strings.")
        if body_a == body_b:
            raise AllPlanetScanV2FieldSummaryValidationError("Within-one-degree pair contains a self-pair.")
        if _body_index(body_a) >= _body_index(body_b):
            raise AllPlanetScanV2FieldSummaryValidationError("Within-one-degree pair is not canonical.")
        key = (body_a, body_b)
        if key in seen_pairs:
            raise AllPlanetScanV2FieldSummaryValidationError("Duplicate within-one-degree pair.")
        seen_pairs.add(key)
        unique_bodies.update(key)
        separation = float(pair.get("separation_deg", -1))
        expected = circular_distance_deg(
            float(enriched_row[f"{body_a}_sidereal_longitude"]),
            float(enriched_row[f"{body_b}_sidereal_longitude"]),
        )
        if not (0.0 <= separation <= 1.0 + PROXIMITY_EPSILON_DEG):
            raise AllPlanetScanV2FieldSummaryValidationError("Within-one-degree separation is out of range.")
        if abs(separation - expected) > 1e-9:
            raise AllPlanetScanV2FieldSummaryValidationError("Within-one-degree separation mismatch.")
    if int(summary["within_1_degree_pair_count"]) != len(pairs):
        raise AllPlanetScanV2FieldSummaryValidationError("within_1_degree_pair_count mismatch.")
    if int(summary["within_1_degree_unique_body_count"]) != len(unique_bodies):
        raise AllPlanetScanV2FieldSummaryValidationError("within_1_degree_unique_body_count mismatch.")
    if int(summary["within_1_degree_non_lunar_force_count"]) != nodal_deduplicated_force_count(unique_bodies, exclude_moon=True):
        raise AllPlanetScanV2FieldSummaryValidationError("within_1_degree_non_lunar_force_count mismatch.")


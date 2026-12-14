from __future__ import annotations

import csv
from hashlib import sha256
import json
from pathlib import Path

from all_planet_scan_v2 import SCANNER_VERSION, SCHEMA_VERSION
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION
from all_planet_scan_v2_daily_fingerprint import DAILY_FINGERPRINT_SCHEMA, DAILY_FINGERPRINT_VERSION
from all_planet_scan_v2_daily_force_split import DAILY_FORCE_SPLIT_SCHEMA, DAILY_FORCE_SPLIT_VERSION
from all_planet_scan_v2_daily_slow_geometry import DAILY_SLOW_GEOMETRY_SCHEMA, DAILY_SLOW_GEOMETRY_VERSION
from all_planet_scan_v2_daily_storm_gate import DAILY_STORM_GATE_SCHEMA, DAILY_STORM_GATE_VERSION


DAILY_LAYER_MATRIX_SCHEMA = "APS_DAILY_LAYER_MATRIX_V0_1"
DAILY_LAYER_MATRIX_VERSION = "0.1.0"

FORBIDDEN_LAYER_MATRIX_COLUMN_FRAGMENTS = [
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

FINGERPRINT_COPY_FIELDS = [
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

FORCE_SPLIT_COPY_FIELDS = [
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
    "slow_applying_minus_separating",
    "fast_to_slow_applying_minus_separating",
    "non_lunar_fast_to_slow_applying_minus_separating",
    "moon_to_slow_applying_minus_separating",
    "mars_to_slow_applying_minus_separating",
    "slow_field_loading",
    "slow_field_releasing",
    "fast_to_slow_loading",
    "fast_to_slow_releasing",
    "fresh_mars_ignition_present",
    "mars_shock_separating",
    "moon_trigger_present",
    "only_moon_trigger_present",
]

SLOW_GEOMETRY_COPY_FIELDS = [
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

STORM_GATE_COPY_FIELDS = [
    "daily_state",
    "structural_anchor_present",
    "outer_or_node_present",
    "compression_present",
    "activation_present",
    "applying_dominance",
    "separating_dominance",
    "mixed_phase_balance",
    "quiet_day",
    "applying_minus_separating",
    "activation_source_count",
    "compression_source_count",
]

MATRIX_ONLY_FIELDS = [
    "slow_container_present",
    "rare_slow_container_present",
    "fast_trigger_present",
    "non_lunar_fast_trigger_present",
    "mars_layer_status",
    "moon_layer_status",
    "matrix_evidence_class",
    "layer_summary_json",
]

LAYER_MATRIX_COLUMNS = [
    "layer_matrix_schema",
    "layer_matrix_version",
    "date_utc",
    "source_schema_version",
    "source_scanner_version",
    "source_export_schema_version",
    "scan_start_utc",
    "scan_end_utc",
    "source_daily_fingerprint_schema",
    "source_daily_fingerprint_version",
    "source_force_split_schema",
    "source_force_split_version",
    "source_slow_geometry_schema",
    "source_slow_geometry_version",
    "source_storm_gate_schema",
    "source_storm_gate_version",
    *FINGERPRINT_COPY_FIELDS,
    *FORCE_SPLIT_COPY_FIELDS,
    *SLOW_GEOMETRY_COPY_FIELDS,
    *STORM_GATE_COPY_FIELDS,
    *MATRIX_ONLY_FIELDS,
]

ALLOWED_MARS_STATUS = {"NONE", "FRESH_IGNITION", "SEPARATING_SHOCK", "MIXED_MARS_FIELD"}
ALLOWED_MOON_STATUS = {"NONE", "MOON_TRIGGER", "ONLY_MOON_TRIGGER"}
ALLOWED_MATRIX_CLASSES = {
    "QUIET",
    "NOISY_FAST_ONLY",
    "SLOW_BACKGROUND_ONLY",
    "RARE_SLOW_CONTAINER",
    "FAST_TRIGGER_ON_SLOW_FIELD",
    "FRESH_MARS_ON_SLOW_FIELD",
    "MOON_RELEASE_ON_SLOW_FIELD",
    "MARS_SHOCK_RELEASING",
    "MIXED_LAYER_CONFLICT",
}


class AllPlanetScanV2DailyLayerMatrixError(ValueError):
    """Raised when daily layer-matrix generation cannot proceed."""


class AllPlanetScanV2DailyLayerMatrixValidationError(AllPlanetScanV2DailyLayerMatrixError):
    """Raised when a daily layer-matrix sidecar fails validation."""


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=LAYER_MATRIX_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return sha256(path.read_bytes()).hexdigest()


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _int(row: dict[str, str], column: str) -> int:
    try:
        return int(row[column])
    except (KeyError, TypeError, ValueError) as exc:
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"Invalid integer value for {column}.") from exc


def _date_map(source_name: str, rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    if not rows:
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"{source_name} sidecar has no rows.")
    dates = [row.get("date_utc", "") for row in rows]
    if "" in dates:
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"{source_name} sidecar has missing date_utc values.")
    if dates != sorted(dates):
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"{source_name} sidecar rows are not sorted by date_utc.")
    if len(dates) != len(set(dates)):
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"{source_name} sidecar has duplicate date_utc values.")
    return {row["date_utc"]: row for row in rows}


def _require_columns(source_name: str, rows: list[dict[str, str]], required: list[str]) -> None:
    available = set(rows[0]) if rows else set()
    missing = [column for column in required if column not in available]
    if missing:
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"{source_name} missing required columns: {missing}")


def _require_uniform(source_name: str, rows: list[dict[str, str]], column: str, expected: str | None = None) -> str:
    values = {row.get(column, "") for row in rows}
    if len(values) != 1:
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"{source_name} has mixed {column} metadata.")
    value = next(iter(values))
    if value == "":
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"{source_name} missing {column} metadata.")
    if expected is not None and value != expected:
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"{source_name} has stale {column}: {value}")
    return value


def _validate_date_sets(
    fingerprint: dict[str, dict[str, str]],
    force: dict[str, dict[str, str]],
    slow: dict[str, dict[str, str]],
    storm: dict[str, dict[str, str]],
) -> list[str]:
    reference = set(fingerprint)
    for name, mapping in [("force split", force), ("slow geometry", slow), ("storm gate", storm)]:
        dates = set(mapping)
        missing = sorted(reference - dates)
        extra = sorted(dates - reference)
        if missing or extra:
            raise AllPlanetScanV2DailyLayerMatrixValidationError(
                f"{name} date_utc mismatch: missing={missing}, extra={extra}"
            )
    return sorted(reference)


def _validate_sources(
    fingerprint_rows: list[dict[str, str]],
    force_split_rows: list[dict[str, str]],
    slow_geometry_rows: list[dict[str, str]],
    storm_gate_rows: list[dict[str, str]],
) -> tuple[dict[str, str], list[str]]:
    _require_columns(
        "daily fingerprint",
        fingerprint_rows,
        [
            "daily_fingerprint_schema",
            "daily_fingerprint_version",
            "date_utc",
            "source_schema_version",
            "source_scanner_version",
            "source_export_schema_version",
            "scan_start_utc",
            "scan_end_utc",
            *FINGERPRINT_COPY_FIELDS,
        ],
    )
    _require_columns(
        "force split",
        force_split_rows,
        [
            "force_split_schema",
            "force_split_version",
            "date_utc",
            "source_schema_version",
            "source_scanner_version",
            "source_export_schema_version",
            "scan_start_utc",
            "scan_end_utc",
            *FORCE_SPLIT_COPY_FIELDS,
        ],
    )
    _require_columns(
        "slow geometry",
        slow_geometry_rows,
        [
            "slow_geometry_schema",
            "slow_geometry_version",
            "date_utc",
            "source_schema_version",
            "source_scanner_version",
            "source_export_schema_version",
            "scan_start_utc",
            "scan_end_utc",
            *SLOW_GEOMETRY_COPY_FIELDS,
        ],
    )
    _require_columns(
        "storm gate",
        storm_gate_rows,
        [
            "storm_gate_schema",
            "storm_gate_version",
            "date_utc",
            "source_schema_version",
            "source_scanner_version",
            "source_export_schema_version",
            "source_daily_fingerprint_schema",
            "source_daily_fingerprint_version",
            "scan_start_utc",
            "scan_end_utc",
            *STORM_GATE_COPY_FIELDS,
        ],
    )
    metadata = {
        "source_schema_version": _require_uniform("daily fingerprint", fingerprint_rows, "source_schema_version", SCHEMA_VERSION),
        "source_scanner_version": _require_uniform("daily fingerprint", fingerprint_rows, "source_scanner_version", SCANNER_VERSION),
        "source_export_schema_version": _require_uniform("daily fingerprint", fingerprint_rows, "source_export_schema_version", EXPORT_SCHEMA_VERSION),
        "scan_start_utc": _require_uniform("daily fingerprint", fingerprint_rows, "scan_start_utc"),
        "scan_end_utc": _require_uniform("daily fingerprint", fingerprint_rows, "scan_end_utc"),
        "source_daily_fingerprint_schema": _require_uniform("daily fingerprint", fingerprint_rows, "daily_fingerprint_schema", DAILY_FINGERPRINT_SCHEMA),
        "source_daily_fingerprint_version": _require_uniform("daily fingerprint", fingerprint_rows, "daily_fingerprint_version", DAILY_FINGERPRINT_VERSION),
        "source_force_split_schema": _require_uniform("force split", force_split_rows, "force_split_schema", DAILY_FORCE_SPLIT_SCHEMA),
        "source_force_split_version": _require_uniform("force split", force_split_rows, "force_split_version", DAILY_FORCE_SPLIT_VERSION),
        "source_slow_geometry_schema": _require_uniform("slow geometry", slow_geometry_rows, "slow_geometry_schema", DAILY_SLOW_GEOMETRY_SCHEMA),
        "source_slow_geometry_version": _require_uniform("slow geometry", slow_geometry_rows, "slow_geometry_version", DAILY_SLOW_GEOMETRY_VERSION),
        "source_storm_gate_schema": _require_uniform("storm gate", storm_gate_rows, "storm_gate_schema", DAILY_STORM_GATE_SCHEMA),
        "source_storm_gate_version": _require_uniform("storm gate", storm_gate_rows, "storm_gate_version", DAILY_STORM_GATE_VERSION),
    }
    for source_name, rows in [
        ("force split", force_split_rows),
        ("slow geometry", slow_geometry_rows),
        ("storm gate", storm_gate_rows),
    ]:
        for column in ["source_schema_version", "source_scanner_version", "source_export_schema_version", "scan_start_utc", "scan_end_utc"]:
            value = _require_uniform(source_name, rows, column)
            if value != metadata[column]:
                raise AllPlanetScanV2DailyLayerMatrixValidationError(f"{source_name} metadata mismatch for {column}: {value}")

    dates = _validate_date_sets(
        _date_map("daily fingerprint", fingerprint_rows),
        _date_map("force split", force_split_rows),
        _date_map("slow geometry", slow_geometry_rows),
        _date_map("storm gate", storm_gate_rows),
    )
    return metadata, dates


def _mars_status(row: dict[str, str]) -> str:
    fresh = _truth(row["fresh_mars_ignition_present"])
    shock = _truth(row["mars_shock_separating"])
    if fresh and not shock:
        return "FRESH_IGNITION"
    if shock and not fresh:
        return "SEPARATING_SHOCK"
    if fresh and shock:
        return "MIXED_MARS_FIELD"
    return "NONE"


def _moon_status(row: dict[str, str]) -> str:
    if _truth(row["only_moon_trigger_present"]):
        return "ONLY_MOON_TRIGGER"
    if _truth(row["moon_trigger_present"]):
        return "MOON_TRIGGER"
    return "NONE"


def _matrix_fields(row: dict[str, str]) -> dict[str, str]:
    slow_container = (
        _truth(row["outer_triangle_active_3deg"])
        or _int(row, "slow_pair_count_within_2deg") > 0
        or _int(row, "slow_context_count") > 0
        or _int(row, "structural_anchor_event_count") > 0
    )
    rare_slow_container = (
        _truth(row["outer_triangle_active_1_5deg"])
        or row["outer_triangle_tightness_band"] in {"EXTREME_1D", "PEAK_0_5D"}
        or _int(row, "slow_pair_count_within_0_5deg") >= 2
    )
    fast_trigger = (
        _int(row, "fast_to_slow_event_count") > 0
        or _int(row, "fast_to_slow_context_count") > 0
        or _truth(row["moon_trigger_present"])
        or _truth(row["fresh_mars_ignition_present"])
    )
    non_lunar_fast_trigger = (
        _int(row, "non_lunar_fast_to_slow_event_count") > 0
        or _int(row, "non_lunar_fast_to_slow_context_count") > 0
        or _truth(row["fresh_mars_ignition_present"])
    )
    mars_status = _mars_status(row)
    moon_status = _moon_status(row)
    fresh = _truth(row["fresh_mars_ignition_present"])
    shock = _truth(row["mars_shock_separating"])
    if _truth(row["quiet_day"]) or _int(row, "event_count") == 0:
        evidence_class = "QUIET"
    elif rare_slow_container and fresh:
        evidence_class = "FRESH_MARS_ON_SLOW_FIELD"
    elif rare_slow_container and shock and not fresh:
        evidence_class = "MARS_SHOCK_RELEASING"
    elif slow_container and _truth(row["moon_trigger_present"]) and not non_lunar_fast_trigger:
        evidence_class = "MOON_RELEASE_ON_SLOW_FIELD"
    elif slow_container and non_lunar_fast_trigger:
        evidence_class = "FAST_TRIGGER_ON_SLOW_FIELD"
    elif rare_slow_container:
        evidence_class = "RARE_SLOW_CONTAINER"
    elif slow_container:
        evidence_class = "SLOW_BACKGROUND_ONLY"
    elif _int(row, "event_count") > 0 and not slow_container and fast_trigger:
        evidence_class = "NOISY_FAST_ONLY"
    else:
        evidence_class = "MIXED_LAYER_CONFLICT"

    summary = {
        "slow": {
            "slow_container_present": slow_container,
            "rare_slow_container_present": rare_slow_container,
            "outer_triangle_tightness_band": row["outer_triangle_tightness_band"],
            "outer_triangle_max_orb": "" if row["outer_triangle_max_orb"] == "" else float(row["outer_triangle_max_orb"]),
            "outer_triangle_all_applying": _truth(row["outer_triangle_all_applying"]),
        },
        "fast": {
            "fast_trigger_present": fast_trigger,
            "non_lunar_fast_trigger_present": non_lunar_fast_trigger,
            "fresh_mars_ignition_present": fresh,
            "mars_shock_separating": shock,
            "moon_trigger_present": _truth(row["moon_trigger_present"]),
            "only_moon_trigger_present": _truth(row["only_moon_trigger_present"]),
        },
        "matrix": {
            "mars_layer_status": mars_status,
            "moon_layer_status": moon_status,
            "matrix_evidence_class": evidence_class,
            "daily_state": row["daily_state"],
        },
    }
    return {
        "slow_container_present": str(slow_container).lower(),
        "rare_slow_container_present": str(rare_slow_container).lower(),
        "fast_trigger_present": str(fast_trigger).lower(),
        "non_lunar_fast_trigger_present": str(non_lunar_fast_trigger).lower(),
        "mars_layer_status": mars_status,
        "moon_layer_status": moon_status,
        "matrix_evidence_class": evidence_class,
        "layer_summary_json": json.dumps(summary, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
    }


def build_daily_layer_matrix(
    fingerprint_rows: list[dict[str, str]],
    force_split_rows: list[dict[str, str]],
    slow_geometry_rows: list[dict[str, str]],
    storm_gate_rows: list[dict[str, str]],
) -> list[dict[str, str]]:
    metadata, dates = _validate_sources(fingerprint_rows, force_split_rows, slow_geometry_rows, storm_gate_rows)
    fingerprint = _date_map("daily fingerprint", fingerprint_rows)
    force = _date_map("force split", force_split_rows)
    slow = _date_map("slow geometry", slow_geometry_rows)
    storm = _date_map("storm gate", storm_gate_rows)
    output: list[dict[str, str]] = []
    for day in dates:
        row: dict[str, str] = {
            "layer_matrix_schema": DAILY_LAYER_MATRIX_SCHEMA,
            "layer_matrix_version": DAILY_LAYER_MATRIX_VERSION,
            "date_utc": day,
            **metadata,
        }
        for field in FINGERPRINT_COPY_FIELDS:
            row[field] = fingerprint[day][field]
        for field in FORCE_SPLIT_COPY_FIELDS:
            row[field] = force[day][field]
        for field in SLOW_GEOMETRY_COPY_FIELDS:
            row[field] = slow[day][field]
        for field in STORM_GATE_COPY_FIELDS:
            row[field] = storm[day][field]
        row.update(_matrix_fields(row))
        output.append({column: row.get(column, "") for column in LAYER_MATRIX_COLUMNS})
    validate_daily_layer_matrix_rows(output)
    return output


def validate_daily_layer_matrix_rows(rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2DailyLayerMatrixValidationError("Daily layer matrix has no rows.")
    offenders = [
        column
        for column in LAYER_MATRIX_COLUMNS
        for fragment in FORBIDDEN_LAYER_MATRIX_COLUMN_FRAGMENTS
        if fragment.lower() in column.lower()
    ]
    if offenders:
        raise AllPlanetScanV2DailyLayerMatrixValidationError(f"Daily layer matrix contains forbidden columns: {offenders}")
    dates = [row["date_utc"] for row in rows]
    if dates != sorted(dates) or len(dates) != len(set(dates)):
        raise AllPlanetScanV2DailyLayerMatrixValidationError("Daily layer matrix dates are incomplete or unordered.")
    for row in rows:
        if row["layer_matrix_schema"] != DAILY_LAYER_MATRIX_SCHEMA:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Stale layer matrix schema.")
        if row["layer_matrix_version"] != DAILY_LAYER_MATRIX_VERSION:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Stale layer matrix version.")
        if row["source_schema_version"] != SCHEMA_VERSION or row["source_scanner_version"] != SCANNER_VERSION:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Stale raw scanner metadata.")
        if row["source_export_schema_version"] != EXPORT_SCHEMA_VERSION:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Stale enriched export metadata.")
        if row["source_daily_fingerprint_schema"] != DAILY_FINGERPRINT_SCHEMA or row["source_daily_fingerprint_version"] != DAILY_FINGERPRINT_VERSION:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Stale daily fingerprint metadata.")
        if row["source_force_split_schema"] != DAILY_FORCE_SPLIT_SCHEMA or row["source_force_split_version"] != DAILY_FORCE_SPLIT_VERSION:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Stale force split metadata.")
        if row["source_slow_geometry_schema"] != DAILY_SLOW_GEOMETRY_SCHEMA or row["source_slow_geometry_version"] != DAILY_SLOW_GEOMETRY_VERSION:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Stale slow geometry metadata.")
        if row["source_storm_gate_schema"] != DAILY_STORM_GATE_SCHEMA or row["source_storm_gate_version"] != DAILY_STORM_GATE_VERSION:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Stale storm gate metadata.")
        for column in [
            "slow_container_present",
            "rare_slow_container_present",
            "fast_trigger_present",
            "non_lunar_fast_trigger_present",
        ]:
            if row[column] not in {"true", "false"}:
                raise AllPlanetScanV2DailyLayerMatrixValidationError(f"Invalid boolean value in {column}.")
        if row["mars_layer_status"] not in ALLOWED_MARS_STATUS:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Invalid mars_layer_status.")
        if row["moon_layer_status"] not in ALLOWED_MOON_STATUS:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Invalid moon_layer_status.")
        if row["matrix_evidence_class"] not in ALLOWED_MATRIX_CLASSES:
            raise AllPlanetScanV2DailyLayerMatrixValidationError("Invalid matrix_evidence_class.")
        expected = _matrix_fields(row)
        for column in MATRIX_ONLY_FIELDS:
            if row[column] != expected[column]:
                raise AllPlanetScanV2DailyLayerMatrixValidationError(f"Layer matrix derived-field mismatch for {column}.")
        json.loads(row["layer_summary_json"])


def build_daily_layer_matrix_export(
    daily_fingerprint_csv_path: Path | str,
    daily_force_split_csv_path: Path | str,
    daily_slow_geometry_csv_path: Path | str,
    daily_storm_gate_csv_path: Path | str,
    output_path: Path | str,
) -> dict[str, object]:
    fingerprint_fields, fingerprint_rows = _csv_rows(Path(daily_fingerprint_csv_path))
    force_fields, force_rows = _csv_rows(Path(daily_force_split_csv_path))
    slow_fields, slow_rows = _csv_rows(Path(daily_slow_geometry_csv_path))
    storm_fields, storm_rows = _csv_rows(Path(daily_storm_gate_csv_path))
    _ = (fingerprint_fields, force_fields, slow_fields, storm_fields)
    matrix_rows = build_daily_layer_matrix(fingerprint_rows, force_rows, slow_rows, storm_rows)
    output = Path(output_path)
    physical_sha = _write_rows(output, matrix_rows)
    validate_daily_layer_matrix_export(
        daily_fingerprint_csv_path,
        daily_force_split_csv_path,
        daily_slow_geometry_csv_path,
        daily_storm_gate_csv_path,
        output,
    )
    return {
        "daily_layer_matrix_csv_path": output,
        "daily_layer_matrix_csv_sha256": physical_sha,
        "daily_layer_matrix_row_count": len(matrix_rows),
        "daily_layer_matrix_semantic_sha256": canonical_daily_layer_matrix_hash(output),
    }


def validate_daily_layer_matrix_export(
    daily_fingerprint_csv_path: Path | str,
    daily_force_split_csv_path: Path | str,
    daily_slow_geometry_csv_path: Path | str,
    daily_storm_gate_csv_path: Path | str,
    daily_layer_matrix_csv_path: Path | str,
) -> dict[str, object]:
    _fingerprint_fields, fingerprint_rows = _csv_rows(Path(daily_fingerprint_csv_path))
    _force_fields, force_rows = _csv_rows(Path(daily_force_split_csv_path))
    _slow_fields, slow_rows = _csv_rows(Path(daily_slow_geometry_csv_path))
    _storm_fields, storm_rows = _csv_rows(Path(daily_storm_gate_csv_path))
    matrix_fields, matrix_rows = _csv_rows(Path(daily_layer_matrix_csv_path))
    if matrix_fields != LAYER_MATRIX_COLUMNS:
        raise AllPlanetScanV2DailyLayerMatrixValidationError("Daily layer matrix columns are not in the expected order.")
    expected_rows = build_daily_layer_matrix(fingerprint_rows, force_rows, slow_rows, storm_rows)
    validate_daily_layer_matrix_rows(matrix_rows)
    if matrix_rows != expected_rows:
        raise AllPlanetScanV2DailyLayerMatrixValidationError("Daily layer matrix content does not match source sidecars.")
    return {
        "daily_layer_matrix_row_count": len(matrix_rows),
        "daily_layer_matrix_csv_sha256": sha256(Path(daily_layer_matrix_csv_path).read_bytes()).hexdigest(),
        "daily_layer_matrix_semantic_sha256": canonical_daily_layer_matrix_hash(daily_layer_matrix_csv_path),
    }


def canonical_daily_layer_matrix_hash(path: Path | str) -> str:
    fieldnames, rows = _csv_rows(Path(path))
    payload = {"fieldnames": fieldnames, "rows": rows}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

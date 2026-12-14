from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from all_planet_scan_v2 import SCANNER_VERSION, SCHEMA_VERSION
from all_planet_scan_v2_vedic import EXPORT_SCHEMA_VERSION


ANALYSIS_PACKAGE_MANIFEST_SCHEMA = "APS_ANALYSIS_PACKAGE_MANIFEST_V0_1"
ANALYSIS_PACKAGE_MANIFEST_VERSION = "0.1.0"

FIXED_ZIP_TIMESTAMP = (1980, 1, 1, 0, 0, 0)


@dataclass(frozen=True)
class AnalysisPackageResult:
    zip_path: Path
    zip_sha256: str
    manifest_path: Path
    included_files: list[dict[str, object]]
    warnings: list[str]
    missing_optional_files: list[str]
    manifest: dict[str, object]


class AllPlanetScanV2AnalysisPackageError(ValueError):
    """Raised when the All Planet Scan v2 analysis package cannot be built."""


REQUIRED_ARTIFACTS = [
    (
        "enriched_csv_path",
        "enriched_event_csv",
        "export_schema_version",
        "scanner_version",
        True,
    ),
    ("daily_fingerprint_csv_path", "daily_fingerprint", "daily_fingerprint_schema", "daily_fingerprint_version", True),
    ("daily_force_split_csv_path", "daily_force_split", "force_split_schema", "force_split_version", True),
    ("daily_slow_geometry_csv_path", "daily_slow_geometry", "slow_geometry_schema", "slow_geometry_version", True),
    ("daily_storm_gate_csv_path", "daily_storm_gate", "storm_gate_schema", "storm_gate_version", True),
    ("daily_layer_matrix_csv_path", "daily_layer_matrix", "layer_matrix_schema", "layer_matrix_version", True),
    ("daily_sequence_anchor_csv_path", "daily_sequence_anchor", "sequence_anchor_schema", "sequence_anchor_version", True),
    ("daily_receiver_hits_csv_path", "daily_receiver_hits", "receiver_hits_schema", "receiver_hits_version", True),
    ("daily_receiver_matrix_csv_path", "daily_receiver_matrix", "receiver_matrix_schema", "receiver_matrix_version", True),
    ("market_actuals_csv_path", "market_actuals", "market_actuals_schema", "market_actuals_version", False),
    (
        "receiver_matrix_actuals_csv_path",
        "receiver_matrix_actuals",
        "receiver_matrix_actuals_schema",
        "receiver_matrix_actuals_version",
        False,
    ),
    ("natal_chart_registry_csv_path", "natal_chart_registry", "natal_chart_registry_schema", "natal_chart_registry_version", True),
]


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _sha256(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def _csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _csv_row_count(path: Path) -> int:
    _, rows = _csv_rows(path)
    return len(rows)


def _csv_schema_version(path: Path, schema_column: str, version_column: str) -> tuple[str, str]:
    _, rows = _csv_rows(path)
    if not rows:
        return "", ""
    schemas = {row.get(schema_column, "") for row in rows}
    versions = {row.get(version_column, "") for row in rows}
    schema = next(iter(schemas)) if len(schemas) == 1 else "MIXED"
    version = next(iter(versions)) if len(versions) == 1 else "MIXED"
    return schema, version


def _artifact_entry(path: Path, artifact_type: str, schema_column: str, version_column: str, required: bool) -> dict[str, object]:
    schema, version = _csv_schema_version(path, schema_column, version_column)
    return {
        "filename": path.name,
        "artifact_type": artifact_type,
        "schema": schema,
        "version": version,
        "sha256": _sha256(path),
        "row_count": _csv_row_count(path),
        "required": required,
    }


def _market_actuals_summary(package_result: dict[str, object]) -> tuple[dict[str, object], list[str]]:
    warnings: list[str] = []
    path_value = package_result.get("market_actuals_csv_path")
    if not path_value:
        warning = str(package_result.get("market_actuals_warning", "") or "Market actuals sidecar not generated.")
        warnings.append(warning)
        return (
            {
                "source_market_file_path": str(package_result.get("source_market_file_path", "")),
                "source_market_file_sha256": "",
                "source_market_min_date": "",
                "source_market_max_date": "",
                "scan_dates_after_source_max_date": 0,
                "actuals_unavailable_date_count": 0,
            },
            warnings,
        )
    path = Path(path_value)
    _, rows = _csv_rows(path)
    after_source_max = 0
    unavailable = 0
    source_path = str(package_result.get("source_market_file_path", ""))
    source_sha = str(package_result.get("source_market_file_sha256", ""))
    source_min = str(package_result.get("source_market_min_date", ""))
    source_max = str(package_result.get("source_market_max_date", ""))
    for row in rows:
        flags = json.loads(row.get("data_quality_flags_json", "[]") or "[]")
        if "ACTUALS_AFTER_SOURCE_MAX_DATE" in flags:
            after_source_max += 1
        if any(flag in flags for flag in ["ACTUALS_AFTER_SOURCE_MAX_DATE", "ACTUALS_BEFORE_SOURCE_MIN_DATE", "MISSING_OHLCV"]):
            unavailable += 1
    if after_source_max:
        warnings.append(f"Market actuals coverage gap: {after_source_max} scan date(s) after source max date {source_max}.")
    return (
        {
            "source_market_file_path": source_path,
            "source_market_file_sha256": source_sha,
            "source_market_min_date": source_min,
            "source_market_max_date": source_max,
            "scan_dates_after_source_max_date": after_source_max,
            "actuals_unavailable_date_count": unavailable,
        },
        warnings,
    )


def _readme_text() -> str:
    return (
        "All Planet Scan v2 analysis package\\n"
        "\\n"
        "This ZIP contains the generated enriched event CSV and internal audit sidecars for rule analysis.\\n"
        "Market actuals are audit targets only; they do not alter astronomical, receiver, or sequence evidence.\\n"
        "No forecast, scoring, direction, buy/sell, probability, or prediction fields are produced by this package.\\n"
    )


def _write_json(path: Path, payload: dict[str, object]) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def _zip_write_bytes(zip_file: ZipFile, filename: str, data: bytes) -> None:
    info = ZipInfo(filename)
    info.date_time = FIXED_ZIP_TIMESTAMP
    info.compress_type = ZIP_DEFLATED
    info.external_attr = 0o644 << 16
    zip_file.writestr(info, data)


def build_analysis_package_zip(
    package_result: dict[str, object],
    natal_registry_path: Path | str | None,
    output_zip_path: Path | str,
) -> AnalysisPackageResult:
    run_folder = Path(package_result["run_dir"])
    output = Path(output_zip_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    manifest_path = output.with_name("analysis_package_manifest.json")

    included_files: list[dict[str, object]] = []
    artifact_paths: list[Path] = []
    missing_optional: list[str] = []
    warnings: list[str] = []

    for result_key, artifact_type, schema_column, version_column, required in REQUIRED_ARTIFACTS:
        value = package_result.get(result_key)
        if result_key == "natal_chart_registry_csv_path" and natal_registry_path is not None:
            value = natal_registry_path
        if not value:
            if required:
                raise AllPlanetScanV2AnalysisPackageError(f"Required analysis package artifact missing from result: {result_key}")
            missing_optional.append(result_key)
            continue
        path = Path(value)
        if not path.exists():
            if required:
                raise AllPlanetScanV2AnalysisPackageError(f"Required analysis package artifact does not exist: {path}")
            missing_optional.append(path.name)
            continue
        if path.name != str(path.name) or path.name in {"", ".", ".."}:
            raise AllPlanetScanV2AnalysisPackageError(f"Invalid package artifact filename: {path}")
        artifact_paths.append(path)
        included_files.append(_artifact_entry(path, artifact_type, schema_column, version_column, required))

    market_summary, market_warnings = _market_actuals_summary(package_result)
    warnings.extend(market_warnings)
    warning = str(package_result.get("market_actuals_warning", "") or "")
    if warning:
        warnings.append(warning)
    warnings = sorted(set(warnings))

    manifest = {
        "package_manifest_schema": ANALYSIS_PACKAGE_MANIFEST_SCHEMA,
        "package_manifest_version": ANALYSIS_PACKAGE_MANIFEST_VERSION,
        "generated_at_utc": _utc_now(),
        "scan_start_utc": str(package_result["acceptance_metadata"].scan_start_utc),
        "scan_end_utc": str(package_result["acceptance_metadata"].scan_end_utc),
        "run_folder": str(run_folder),
        "scanner_version": SCANNER_VERSION,
        "schema_version": SCHEMA_VERSION,
        "export_schema_version": EXPORT_SCHEMA_VERSION,
        "included_files": included_files,
        "missing_optional_files": missing_optional,
        "warnings": warnings,
        "market_actuals": market_summary,
        "app_download": {
            "download_button_count": 1,
            "download_filename": output.name,
            "download_mime": "application/zip",
        },
    }

    _write_json(manifest_path, manifest)
    readme_path = output.with_name("README_analysis_package.txt")
    readme_path.write_text(_readme_text(), encoding="utf-8")

    with ZipFile(output, "w") as zip_file:
        for path in sorted(artifact_paths, key=lambda item: item.name):
            _zip_write_bytes(zip_file, path.name, path.read_bytes())
        _zip_write_bytes(zip_file, "README_analysis_package.txt", readme_path.read_bytes())
        _zip_write_bytes(zip_file, "analysis_package_manifest.json", manifest_path.read_bytes())

    return AnalysisPackageResult(
        zip_path=output,
        zip_sha256=_sha256(output),
        manifest_path=manifest_path,
        included_files=included_files,
        warnings=warnings,
        missing_optional_files=missing_optional,
        manifest=manifest,
    )


def canonical_analysis_package_manifest_hash(manifest_path: Path | str) -> str:
    payload = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    payload.pop("generated_at_utc", None)
    payload.pop("run_folder", None)
    for item in payload.get("included_files", []):
        if isinstance(item, dict):
            item.pop("sha256", None)
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def validate_analysis_package_zip(zip_path: Path | str) -> dict[str, object]:
    path = Path(zip_path)
    if not path.exists():
        raise AllPlanetScanV2AnalysisPackageError(f"Analysis package ZIP not found: {path}")
    with ZipFile(path, "r") as zip_file:
        names = zip_file.namelist()
        if any(Path(name).name != name for name in names):
            raise AllPlanetScanV2AnalysisPackageError("Analysis package ZIP contains nested or absolute paths.")
        if "analysis_package_manifest.json" not in names:
            raise AllPlanetScanV2AnalysisPackageError("Analysis package ZIP is missing analysis_package_manifest.json.")
        manifest = json.loads(zip_file.read("analysis_package_manifest.json").decode("utf-8"))
    if manifest.get("package_manifest_schema") != ANALYSIS_PACKAGE_MANIFEST_SCHEMA:
        raise AllPlanetScanV2AnalysisPackageError("Stale analysis package manifest schema.")
    if manifest.get("package_manifest_version") != ANALYSIS_PACKAGE_MANIFEST_VERSION:
        raise AllPlanetScanV2AnalysisPackageError("Stale analysis package manifest version.")
    return {
        "zip_path": path,
        "zip_sha256": _sha256(path),
        "manifest": manifest,
        "zip_entries": names,
    }

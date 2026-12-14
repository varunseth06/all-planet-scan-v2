from __future__ import annotations

from datetime import date, datetime, timezone
from hashlib import sha256
import csv
import json
import math
from pathlib import Path

import pandas as pd
import swisseph as swe
import pytest

import all_planet_scan_v2 as aps
import all_planet_scan_v2_vedic as vedic
from all_planet_scan_v2 import (
    ASPECTS,
    BODIES,
    CSV_COLUMNS,
    SCHEMA_VERSION,
    SCANNER_VERSION,
    AllPlanetScanV2Config,
    AllPlanetScanV2StaleArtifactError,
    build_all_planet_scan_v2_csv,
)
from all_planet_scan_v2_vedic import (
    BODY_FEATURE_SUFFIXES,
    ENRICHED_FEATURE_COLUMNS,
    EXPORT_SCHEMA_VERSION,
    FEATURE_RULEBOOK_VERSION,
    FEATURE_SCHEMA_VERSION,
    FEATURE_VERSION,
    NAKSHATRA_LORDS,
    NAKSHATRA_NAMES,
    RASHI_LORDS,
    RASHI_NAMES,
    SIDECAR_COLUMNS,
    build_all_planet_scan_v2_enriched_package,
    build_enriched_scan_export,
    build_vedic_body_features,
    canonical_enriched_hash,
    canonical_sidecar_hash,
    classify_nakshatra,
    classify_rashi,
    classify_vedic_longitude,
    normalize_sidereal_longitude,
    raw_semantic_sha256,
    validate_enriched_scan_export,
    validate_vedic_body_features,
)
from all_planet_scan_v2_field_summary import FIELD_SUMMARY_COLUMNS


ACCEPTANCE_START = date(2025, 2, 15)
ACCEPTANCE_END = date(2025, 4, 15)
ENRICHMENT_REGRESSION_START = date(2019, 11, 1)
ENRICHMENT_REGRESSION_END = date(2020, 7, 31)
ENRICHMENT_RASHI_BASELINE_SHA = "7d6e3b4f686ff7f8c7d3c566a302a124f860be2aad6434f6d51f8765ece0079d"
ENRICHMENT_PADA_BASELINE_SHA = "5233fb630ac5026947b96bd44dba08efe436921ed62f11fd6093b30481cd7935"
COVID_PHASE_BASELINE_SHA = "303d985f50a76b2ad4a25f2303bf428609167a7088e3fb74d08db7ba8b974d57"
YEAR_2024_PHASE_BASELINE_SHA = "1debea245e810393cfc81950483ed94dfaf90e0c8e8df97b5ec949c03914678d"
NODE_INGRESS_BASELINE_SHA = "22fbeac687287d4dd8a6eadd282abf0adf7f978e82d3a9318a59a79b36dccb83"
NODE_AXIS_TOLERANCE_DEG = 1e-8

NEAR_EXACT_CONTEXT_PHASE_REGRESSIONS = [
    ("APSV2_4AD1862C2BD8B7AE310A", ("Sun", "Moon", "SQUARE")),
    ("APSV2_A07D965545F89201B77C", ("Moon", "Rahu", "TRINE")),
    ("APSV2_A4500D0BF0FC5A50A7E2", ("Sun", "Moon", "OPPOSITION")),
    ("APSV2_7A8A5A470F9F0858AFD8", ("Moon", "Neptune", "SEXTILE")),
    ("APSV2_2D3BE18709A78FDEA862", ("Moon", "Mars", "SQUARE")),
    ("APSV2_3214CBDD464AF4A01F9D", ("Moon", "Jupiter", "SQUARE")),
]
NEAR_EXACT_SOLAR_CONTACT_PHASE_REGRESSION = (
    "APSV2_C4B42EB60D1FDAC762BB",
    "Moon",
    "OPPOSITION",
    "APSV2_FBB6740C6CD909FFDC32",
)
STATION_ADJACENT_CONTEXT_PHASE_REGRESSIONS = [
    ("APSV2_4BFC2E33D1BB033F93B5", ("Mercury", "Rahu", "TRINE")),
    ("APSV2_DEB4DF4687FAF39E3234", ("Mercury", "Rahu", "CONJUNCTION")),
]
STATION_ADJACENT_SEPARATING_CONTROL = ("APSV2_311499A5331C751ED458", ("Venus", "Saturn", "SQUARE"))


def _generate_acceptance(tmp_path: Path) -> dict[str, object]:
    return build_all_planet_scan_v2_csv(
        AllPlanetScanV2Config(ACCEPTANCE_START, ACCEPTANCE_END, storage_root=tmp_path / "all_planet_scan_v2")
    )


@pytest.fixture(scope="module")
def enriched_acceptance_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            ACCEPTANCE_START,
            ACCEPTANCE_END,
            storage_root=tmp_path_factory.mktemp("all_planet_scan_v2_enriched"),
        )
    )


@pytest.fixture(scope="module")
def enriched_retrograde_ingress_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            ENRICHMENT_REGRESSION_START,
            ENRICHMENT_REGRESSION_END,
            storage_root=tmp_path_factory.mktemp("all_planet_scan_v2_enriched_retro_ingress"),
        )
    )


@pytest.fixture(scope="module")
def enriched_2024_phase_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            date(2024, 1, 1),
            date(2024, 12, 31),
            storage_root=tmp_path_factory.mktemp("all_planet_scan_v2_enriched_2024_phase"),
        )
    )


def _validated_acceptance_frame(result: dict[str, object]) -> tuple[pd.DataFrame, aps.AcceptanceCsvMetadata]:
    metadata = aps.validate_current_acceptance_csv(
        Path(result["csv_path"]),
        expected_scan_start_utc="2025-02-15T00:00:00Z",
        expected_scan_end_utc="2025-04-15T23:59:59Z",
    )
    return pd.read_csv(metadata.path, dtype=str).fillna(""), metadata


def _write_metadata_fixture(
    path: Path,
    *,
    schema_version: str = SCHEMA_VERSION,
    scanner_version: str = SCANNER_VERSION,
    scan_start_utc: str = "2025-02-15T00:00:00Z",
    scan_end_utc: str = "2025-04-15T23:59:59Z",
    rows: int = 2,
    include_schema: bool = True,
    include_scanner: bool = True,
) -> Path:
    data: dict[str, list[str]] = {
        "scan_start_utc": [scan_start_utc] * rows,
        "scan_end_utc": [scan_end_utc] * rows,
        "event_type": ["ASPECT"] * rows,
    }
    if include_schema:
        data["schema_version"] = [schema_version] * rows
    if include_scanner:
        data["scanner_version"] = [scanner_version] * rows
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(data).to_csv(path, index=False)
    return path


def _parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _minutes_apart(actual: str, expected: str) -> float:
    return abs((_parse_utc(actual) - _parse_utc(expected)).total_seconds()) / 60.0


def _circular_distance(actual: float, expected: float) -> float:
    return abs(((actual - expected + 180.0) % 360.0) - 180.0)


def _event_row(frame: pd.DataFrame, event_id: str) -> pd.Series:
    matches = frame[frame["event_id"].eq(event_id)]
    assert len(matches) == 1
    return matches.iloc[0]


def _find_csv_by_sha(filename: str, expected_sha: str) -> Path:
    for path in Path("storage").rglob(filename):
        if sha256(path.read_bytes()).hexdigest() == expected_sha:
            return path
    raise AssertionError(f"Could not find {filename} with SHA-256 {expected_sha}")


def _canonical_cell_diffs(
    old_path: Path,
    new_path: Path,
    *,
    excluded_columns: set[str],
) -> list[tuple[str, str, str, str]]:
    old = pd.read_csv(old_path, dtype=str).fillna("").set_index("event_id")
    new = pd.read_csv(new_path, dtype=str).fillna("").set_index("event_id")
    assert old.index.tolist() == new.index.tolist()
    missing_old_columns = [column for column in old.columns if column not in new.columns]
    assert missing_old_columns == []
    common_columns = [column for column in old.columns if column in new.columns]
    diffs: list[tuple[str, str, str, str]] = []
    for event_id in old.index:
        for column in common_columns:
            if column in excluded_columns:
                continue
            old_value = old.at[event_id, column]
            new_value = new.at[event_id, column]
            if old_value != new_value:
                diffs.append((event_id, column, old_value, new_value))
    return diffs


def _terminal_nakshatra_oracle(rashi: str) -> tuple[str, int]:
    rashi_index0 = RASHI_NAMES.index(rashi)
    terminal_longitude = ((rashi_index0 + 1) * 30.0 - 1e-9) % 360.0
    nak_span = 40.0 / 3.0
    pada_span = 10.0 / 3.0
    nak_index0 = int(math.floor(terminal_longitude / nak_span)) % 27
    degree_in_nak = terminal_longitude - nak_index0 * nak_span
    pada = int(math.floor(degree_in_nak / pada_span)) + 1
    return NAKSHATRA_NAMES[nak_index0], pada


def _reference_jd(value: datetime) -> float:
    hour = value.hour + value.minute / 60.0 + value.second / 3600.0 + value.microsecond / 3_600_000_000.0
    return swe.julday(value.year, value.month, value.day, hour)


def _reference_iso(jd: float) -> str:
    year, month, day, hour = swe.revjul(jd)
    whole_hour = int(hour)
    minute_float = (hour - whole_hour) * 60.0
    minute = int(minute_float)
    second = int(round((minute_float - minute) * 60.0))
    if second >= 60:
        minute += 1
        second -= 60
    if minute >= 60:
        whole_hour += 1
        minute -= 60
    return datetime(year, month, day, whole_hour, minute, second, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")


def _reference_longitude(body: str, jd: float) -> float:
    body_ids = {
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
    return float(swe.calc_ut(jd, body_ids[body], swe.FLG_SWIEPH | swe.FLG_SPEED)[0][0]) % 360.0


def _reference_canonical_separation(lon_a: float, lon_b: float) -> float:
    return abs(((lon_a - lon_b + 180.0) % 360.0) - 180.0)


def _reference_signed_near_target(body_a: str, body_b: str, jd: float, target: float) -> float:
    raw = _reference_longitude(body_a, jd) - _reference_longitude(body_b, jd)
    while raw - target > 180.0:
        raw -= 360.0
    while raw - target <= -180.0:
        raw += 360.0
    return raw - target


def _reference_bisect(body_a: str, body_b: str, left: float, right: float, target: float) -> float:
    f_left = _reference_signed_near_target(body_a, body_b, left, target)
    for _ in range(80):
        mid = (left + right) / 2.0
        f_mid = _reference_signed_near_target(body_a, body_b, mid, target)
        if abs((right - left) * 86400.0) <= 0.5:
            return mid
        if f_left * f_mid <= 0:
            right = mid
        else:
            left = mid
            f_left = f_mid
    return (left + right) / 2.0


def _reference_branch_targets(left: float, right: float, bases: list[float]) -> list[float]:
    lower, upper = sorted([left, right])
    targets = []
    for k in range(math.floor((lower - 180.0) / 360.0) - 1, math.ceil((upper + 180.0) / 360.0) + 2):
        for base in bases:
            target = k * 360.0 + base
            if lower - 1e-9 <= target <= upper + 1e-9:
                targets.append(target)
    return sorted(set(round(target, 12) for target in targets))


def _reference_aspects(start: date, end: date, eclipse_times: set[datetime]) -> list[dict[str, object]]:
    aspect_bodies = [body for body in BODIES if body != "Ketu"]
    body_order = {body: index for index, body in enumerate(BODIES)}
    branches = {
        "CONJUNCTION": [0.0],
        "SEXTILE": [-60.0, 60.0],
        "SQUARE": [-90.0, 90.0],
        "TRINE": [-120.0, 120.0],
        "OPPOSITION": [180.0],
    }
    start_dt = datetime(start.year, start.month, start.day, tzinfo=timezone.utc)
    end_dt = datetime(end.year, end.month, end.day, 23, 59, 59, tzinfo=timezone.utc)
    start_jd = _reference_jd(start_dt)
    end_jd = _reference_jd(end_dt)
    step = 0.5 / 24.0
    samples = []
    jd = start_jd - step
    while jd <= end_jd + step + 1e-9:
        samples.append(jd)
        jd += step
    roots = []
    for idx, body_a in enumerate(aspect_bodies):
        for body_b in aspect_bodies[idx + 1 :]:
            rel_values = [_reference_longitude(body_a, sample) - _reference_longitude(body_b, sample) for sample in samples]
            unwrapped = [rel_values[0]]
            for value in rel_values[1:]:
                adjusted = value
                while adjusted - unwrapped[-1] > 180.0:
                    adjusted -= 360.0
                while adjusted - unwrapped[-1] <= -180.0:
                    adjusted += 360.0
                unwrapped.append(adjusted)
            for sample_index in range(len(samples) - 1):
                if samples[sample_index + 1] < start_jd or samples[sample_index] > end_jd:
                    continue
                for aspect_name, degrees in ASPECTS.items():
                    for target in _reference_branch_targets(unwrapped[sample_index], unwrapped[sample_index + 1], branches[aspect_name]):
                        left = _reference_signed_near_target(body_a, body_b, samples[sample_index], target)
                        right = _reference_signed_near_target(body_a, body_b, samples[sample_index + 1], target)
                        if left * right > 0:
                            continue
                        root_jd = _reference_bisect(body_a, body_b, samples[sample_index], samples[sample_index + 1], target)
                        if not (start_jd <= root_jd <= end_jd):
                            continue
                        root_time = _parse_utc(_reference_iso(root_jd))
                        if {body_a, body_b} == {"Sun", "Moon"} and aspect_name in {"CONJUNCTION", "OPPOSITION"}:
                            if any(abs((root_time - eclipse_time).total_seconds()) <= 12 * 3600 for eclipse_time in eclipse_times):
                                continue
                        residual = abs(_reference_canonical_separation(_reference_longitude(body_a, root_jd), _reference_longitude(body_b, root_jd)) - float(degrees))
                        if residual <= 0.03:
                            pair = tuple(sorted([body_a, body_b], key=lambda body: body_order[body]))
                            roots.append({"pair": f"{pair[0]}|{pair[1]}", "aspect": aspect_name, "utc": _reference_iso(root_jd)})
    unique = {(row["pair"], row["aspect"], row["utc"]): row for row in roots}
    return sorted(unique.values(), key=lambda row: (str(row["utc"]), str(row["pair"]), str(row["aspect"])))


def test_v2_single_csv_output_and_schema(tmp_path: Path) -> None:
    result = build_all_planet_scan_v2_csv(
        AllPlanetScanV2Config(date(2025, 3, 14), date(2025, 3, 15), storage_root=tmp_path / "all_planet_scan_v2")
    )
    csv_path = Path(result["csv_path"])
    run_dir = Path(result["run_dir"])
    assert csv_path.exists()
    assert csv_path.name == "all_planet_scan_v2_2025-03-14_2025-03-15.csv"
    assert sorted(path.name for path in run_dir.iterdir()) == [csv_path.name]
    frame = pd.read_csv(csv_path)
    assert list(frame.columns) == CSV_COLUMNS
    assert set(frame["schema_version"]) == {SCHEMA_VERSION}
    forbidden = [
        "score",
        "weight",
        "risk",
        "tier",
        "major",
        "critical",
        "warning",
        "bullish",
        "bearish",
        "positive",
        "negative",
        "market",
        "war",
        "oil",
        "technology",
        "semiconductor",
        "_ai_",
        "policy",
        "liquidity",
        "tag",
        "forecast",
        "confidence",
        "narrative",
        "cluster",
        "episode",
    ]
    assert not [column for column in frame.columns for term in forbidden if term in column.lower()]


def test_acceptance_version_gate_accepts_uniform_current_csv(tmp_path: Path) -> None:
    path = _write_metadata_fixture(tmp_path / "current.csv")
    metadata = aps.validate_current_acceptance_csv(
        path,
        expected_scan_start_utc="2025-02-15T00:00:00Z",
        expected_scan_end_utc="2025-04-15T23:59:59Z",
    )
    assert metadata.path == path
    assert metadata.schema_version == "APS_RAW_V2_3"
    assert metadata.scanner_version == SCANNER_VERSION
    assert metadata.sha256 == sha256(path.read_bytes()).hexdigest()
    assert metadata.row_count == 2


@pytest.mark.parametrize(
    ("schema_version", "scanner_version"),
    [
        ("APS_RAW_V2_1", "2.0.0"),
        ("APS_RAW_V2_2", "2.0.1"),
        ("APS_RAW_V2_3", "2.0.2"),
        ("APS_RAW_V2_3", "2.0.3"),
        ("APS_RAW_V2_3", "2.0.4"),
        ("APS_RAW_V2_3", "2.0.5"),
        ("APS_RAW_V2_3", "2.0.6"),
    ],
)
def test_acceptance_version_gate_rejects_stale_versions(tmp_path: Path, schema_version: str, scanner_version: str) -> None:
    path = _write_metadata_fixture(tmp_path / f"{schema_version}.csv", schema_version=schema_version, scanner_version=scanner_version)
    with pytest.raises(AllPlanetScanV2StaleArtifactError, match="STALE_APS_V2_ARTIFACT"):
        aps.validate_current_acceptance_csv(path)


def test_acceptance_version_gate_rejects_mixed_schema_versions(tmp_path: Path) -> None:
    path = _write_metadata_fixture(tmp_path / "mixed_schema.csv", rows=2)
    frame = pd.read_csv(path, dtype=str)
    frame.loc[1, "schema_version"] = "APS_RAW_V2_2"
    frame.to_csv(path, index=False)
    with pytest.raises(AllPlanetScanV2StaleArtifactError, match="mixed or missing schema_version"):
        aps.validate_current_acceptance_csv(path)


def test_acceptance_version_gate_rejects_mixed_scanner_versions(tmp_path: Path) -> None:
    path = _write_metadata_fixture(tmp_path / "mixed_scanner.csv", rows=2)
    frame = pd.read_csv(path, dtype=str)
    frame.loc[1, "scanner_version"] = "2.0.1"
    frame.to_csv(path, index=False)
    with pytest.raises(AllPlanetScanV2StaleArtifactError, match="mixed or missing scanner_version"):
        aps.validate_current_acceptance_csv(path)


def test_acceptance_version_gate_rejects_missing_version_metadata(tmp_path: Path) -> None:
    path = _write_metadata_fixture(tmp_path / "missing.csv", include_schema=False)
    with pytest.raises(AllPlanetScanV2StaleArtifactError, match="missing schema_version"):
        aps.validate_current_acceptance_csv(path)


def test_acceptance_selector_ignores_newer_stale_artifact(tmp_path: Path) -> None:
    stale = _write_metadata_fixture(
        tmp_path / "zz_newer_named.csv",
        schema_version="APS_RAW_V2_3",
        scanner_version="2.0.3",
    )
    current = _write_metadata_fixture(tmp_path / "aa_current.csv")
    stale.touch()
    metadata = aps.select_current_acceptance_csv(
        [stale, current],
        expected_scan_start_utc="2025-02-15T00:00:00Z",
        expected_scan_end_utc="2025-04-15T23:59:59Z",
    )
    assert metadata.path == current
    assert metadata.schema_version == SCHEMA_VERSION
    assert metadata.scanner_version == SCANNER_VERSION


def test_acceptance_selector_does_not_fall_back_to_archived_stale_artifact(tmp_path: Path) -> None:
    stale = _write_metadata_fixture(
        tmp_path / "archive" / "all_planet_scan_v2_2025-02-15_2025-04-15.csv",
        schema_version="APS_RAW_V2_2",
        scanner_version="2.0.1",
    )
    with pytest.raises(AllPlanetScanV2StaleArtifactError, match="no current acceptance CSV found"):
        aps.select_current_acceptance_csv([stale])


@pytest.mark.parametrize("index", range(12))
def test_crossed_ingress_boundary_forward_and_retrograde(index: int) -> None:
    forward_to = (index + 1) % 12
    retrograde_to = (index - 1) % 12
    forward = aps.crossed_ingress_boundary_longitude(aps.SIGNS[index], aps.SIGNS[forward_to])
    retrograde = aps.crossed_ingress_boundary_longitude(aps.SIGNS[index], aps.SIGNS[retrograde_to])
    assert _circular_distance(forward, forward_to * 30.0) <= 1e-9
    assert _circular_distance(retrograde, index * 30.0) <= 1e-9


@pytest.mark.parametrize(
    ("from_sign", "to_sign", "expected"),
    [
        ("Pisces", "Aries", 0.0),
        ("Aries", "Pisces", 0.0),
        ("Aries", "Taurus", 30.0),
        ("Taurus", "Aries", 30.0),
    ],
)
def test_crossed_ingress_boundary_wrap_examples(from_sign: str, to_sign: str, expected: float) -> None:
    assert _circular_distance(aps.crossed_ingress_boundary_longitude(from_sign, to_sign), expected) <= 1e-9


def test_crossed_ingress_boundary_rejects_non_adjacent_transition() -> None:
    with pytest.raises(ValueError, match="adjacent"):
        aps.crossed_ingress_boundary_longitude("Aries", "Gemini")


@pytest.mark.parametrize(
    ("ingress_body", "from_sign", "to_sign", "canonical_longitude", "opposite_body", "opposite_longitude", "opposite_sign"),
    [
        ("Rahu", "Cancer", "Gemini", 90.0, "Ketu", 270.0, "Sagittarius"),
        ("Ketu", "Capricorn", "Sagittarius", 270.0, "Rahu", 90.0, "Gemini"),
        ("Rahu", "Gemini", "Cancer", 90.0, "Ketu", 270.0, "Capricorn"),
        ("Ketu", "Sagittarius", "Capricorn", 270.0, "Rahu", 90.0, "Cancer"),
    ],
)
def test_node_ingress_counterpart_canonicalization_helper(
    ingress_body: str,
    from_sign: str,
    to_sign: str,
    canonical_longitude: float,
    opposite_body: str,
    opposite_longitude: float,
    opposite_sign: str,
) -> None:
    actual_body, actual_longitude, actual_sign = aps.node_ingress_counterpart_override(
        ingress_body,
        from_sign,
        to_sign,
        canonical_longitude,
    )
    assert actual_body == opposite_body
    assert _circular_distance(actual_longitude, opposite_longitude) <= NODE_AXIS_TOLERANCE_DEG
    assert actual_sign == opposite_sign


@pytest.mark.parametrize(
    ("ingress_body", "from_sign", "to_sign"),
    [
        ("Rahu", "Cancer", "Taurus"),
        ("Ketu", "Capricorn", "Scorpio"),
        ("Moon", "Cancer", "Gemini"),
    ],
)
def test_node_ingress_counterpart_helper_rejects_invalid_inputs(ingress_body: str, from_sign: str, to_sign: str) -> None:
    with pytest.raises(ValueError):
        aps.node_ingress_counterpart_override(ingress_body, from_sign, to_sign, 90.0)


def test_v2_app_wiring_replaces_old_fourth_option() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    assert 'PAGE_ALL_PLANET = "All Planet Scan v2"' in source
    assert "render_all_planet_scan_v2_page()" in source
    assert "build_all_planet_scan_v2_enriched_package" in source
    assert "run_all_planet_scan(" not in source
    assert "All Planet Event Scan" not in source
    assert "major_events.csv" not in source
    assert "clusters.csv" not in source
    assert "daily_risk.csv" not in source
    assert "event_snapshots.csv" not in source
    assert "daily_positions.csv" not in source


def test_v2_acceptance_events_are_found(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame = pd.read_csv(result["csv_path"])
    expected_events = {
        "Mercury SEXTILE Uranus": "2025-02-27T09:37:38Z",
        "LUNAR ECLIPSE": "2025-03-14T06:58:47Z",
        "Mercury STATION RETROGRADE": "2025-03-15T06:46:00Z",
        "SOLAR ECLIPSE": "2025-03-29T10:47:27Z",
        "Saturn SEXTILE Uranus": "2025-04-04T16:19:40Z",
        "Mars SEXTILE Uranus": "2025-04-04T23:04:47Z",
        "Mars TRINE Saturn": "2025-04-05T01:08:29Z",
        "Venus CONJUNCTION Saturn": "2025-04-07T11:00:59Z",
        "Mercury STATION DIRECT": "2025-04-07T11:07:40Z",
        "Moon SQUARE Uranus": "2025-04-08T04:08:12Z",
        "Venus SEXTILE Uranus": "2025-04-08T04:48:05Z",
    }
    for label, expected_time in expected_events.items():
        matches = frame[frame["event_label"] == label]
        assert not matches.empty, label
        assert min(_minutes_apart(value, expected_time) for value in matches["event_time_utc"]) <= 5.0, label

    ingress_expectations = {
        "Saturn LAHIRI_SIDEREAL INGRESS Aquarius TO Pisces": "2025-03-29T16:14:00Z",
        "Mars LAHIRI_SIDEREAL INGRESS Gemini TO Cancer": "2025-04-02T19:59:23Z",
    }
    for label, expected_time in ingress_expectations.items():
        matches = frame[frame["event_label"] == label]
        assert not matches.empty, label
        assert min(_minutes_apart(value, expected_time) for value in matches["event_time_utc"]) <= 10.0, label


def test_v2_acceptance_context_and_duplicates(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame = pd.read_csv(result["csv_path"])
    assert frame["event_id"].is_unique
    assert not frame["event_label"].eq("Rahu OPPOSITION Ketu").any()
    luminary_eclipse_aspects = frame[
        (frame["event_type"] == "ASPECT")
        & (frame["canonical_body_pair"] == "Sun|Moon")
        & (frame["event_time_utc"].between("2025-03-14T00:00:00Z", "2025-03-29T23:59:59Z"))
        & (frame["aspect_name"].isin(["CONJUNCTION", "OPPOSITION"]))
    ]
    eclipse_times = {_parse_utc(value) for value in frame[frame["event_type"] == "ECLIPSE"]["event_time_utc"]}
    for value in luminary_eclipse_aspects["event_time_utc"]:
        assert all(abs((_parse_utc(value) - eclipse_time).total_seconds()) > 12 * 3600 for eclipse_time in eclipse_times)

    aspects = frame[frame["event_type"] == "ASPECT"].copy()
    assert aspects["exact_residual_degrees"].astype(float).max() <= 0.03
    assert not aspects.duplicated(["event_time_utc", "canonical_body_pair", "aspect_name"]).any()

    lunar = frame[frame["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    lunar_context = json.loads(lunar["active_context_aspects_json"])
    labels = {(item["body_a"], item["aspect"], item["body_b"]): float(item["orb_degrees"]) for item in lunar_context}
    assert ("Sun", "SEXTILE", "Uranus") in labels
    assert ("Moon", "TRINE", "Uranus") in labels
    assert ("Sun", "CONJUNCTION", "Saturn") not in labels
    assert ("Moon", "OPPOSITION", "Saturn") not in labels

    solar = frame[frame["event_label"] == "SOLAR ECLIPSE"].iloc[0]
    solar_context = json.loads(solar["active_context_aspects_json"])
    solar_labels = {(item["body_a"], item["aspect"], item["body_b"]): float(item["orb_degrees"]) for item in solar_context}
    assert abs(solar_labels[("Saturn", "SEXTILE", "Uranus")] - 0.459) <= 0.05
    assert abs(solar_labels[("Mars", "SEXTILE", "Uranus")] - 1.854) <= 0.05
    assert abs(solar_labels[("Mars", "TRINE", "Saturn")] - 1.395) <= 0.05
    assert abs(solar_labels[("Venus", "CONJUNCTION", "Rahu")] - 1.395) <= 0.05


def test_current_acceptance_inventory_and_eclipse_contexts_are_version_gated(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame, metadata = _validated_acceptance_frame(result)
    assert str(metadata.path) == str(result["csv_path"])
    assert metadata.sha256 == sha256(Path(result["csv_path"]).read_bytes()).hexdigest()
    assert metadata.schema_version == "APS_RAW_V2_3"
    assert metadata.scanner_version == SCANNER_VERSION

    assert len(frame) == 220
    assert frame["event_type"].value_counts().to_dict() == {
        "ASPECT": 201,
        "INGRESS": 12,
        "STATION": 5,
        "ECLIPSE": 2,
    }
    assert frame["schema_version"].nunique() == 1
    assert frame["scanner_version"].nunique() == 1
    assert frame["scan_start_utc"].nunique() == 1
    assert frame["scan_end_utc"].nunique() == 1

    top_level_syzygies = frame[
        (frame["event_type"] == "ASPECT")
        & (frame["canonical_body_pair"] == "Sun|Moon")
        & (frame["aspect_name"].isin(["CONJUNCTION", "OPPOSITION"]))
        & (frame["event_time_utc"].between("2025-03-14T00:00:00Z", "2025-03-29T23:59:59Z"))
    ]
    eclipse_times = {_parse_utc(value) for value in frame[frame["event_type"] == "ECLIPSE"]["event_time_utc"]}
    assert all(
        all(abs((_parse_utc(value) - eclipse_time).total_seconds()) > 12 * 3600 for eclipse_time in eclipse_times)
        for value in top_level_syzygies["event_time_utc"]
    )

    lunar = frame[frame["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    solar = frame[frame["event_label"] == "SOLAR ECLIPSE"].iloc[0]
    expected = {
        "LUNAR": [
            ("Moon", "TRINE", "Uranus"),
            ("Sun", "SEXTILE", "Uranus"),
            ("Saturn", "SEXTILE", "Uranus"),
            ("Neptune", "CONJUNCTION", "Rahu"),
        ],
        "SOLAR": [
            ("Saturn", "SEXTILE", "Uranus"),
            ("Mercury", "CONJUNCTION", "Neptune"),
            ("Venus", "CONJUNCTION", "Neptune"),
            ("Venus", "CONJUNCTION", "Rahu"),
            ("Mars", "TRINE", "Saturn"),
            ("Mars", "SEXTILE", "Uranus"),
        ],
    }
    for row, eclipse_kind in [(lunar, "LUNAR"), (solar, "SOLAR")]:
        context = json.loads(row["active_context_aspects_json"])
        keys = [(item["body_a"], item["aspect"], item["body_b"]) for item in context]
        assert keys == expected[eclipse_kind]
        assert int(float(row["active_context_aspect_count"])) == len(context)
        prohibited = "OPPOSITION" if eclipse_kind == "LUNAR" else "CONJUNCTION"
        assert not any({item["body_a"], item["body_b"]} == {"Sun", "Moon"} and item["aspect"] == prohibited for item in context)
        for item in context:
            limit = _orb_limit(item["body_a"], item["body_b"])
            assert limit is not None
            assert float(item["orb_degrees"]) <= limit + 1e-9


def _ingress_row(frame: pd.DataFrame, body: str, zodiac: str, from_sign: str, to_sign: str, time_prefix: str) -> pd.Series:
    rows = frame[
        (frame["event_type"] == "INGRESS")
        & (frame["ingress_body"] == body)
        & (frame["ingress_zodiac"] == zodiac)
        & (frame["ingress_from_sign"] == from_sign)
        & (frame["ingress_to_sign"] == to_sign)
        & (frame["event_time_utc"].astype(str).str.startswith(time_prefix))
    ]
    assert len(rows) == 1
    return rows.iloc[0]


def _station_row(frame: pd.DataFrame, body: str, direction: str, time_prefix: str) -> pd.Series:
    rows = frame[
        (frame["event_type"] == "STATION")
        & (frame["station_body"] == body)
        & (frame["station_direction"] == direction)
        & (frame["event_time_utc"].astype(str).str.startswith(time_prefix))
    ]
    assert len(rows) == 1
    return rows.iloc[0]


def _retrograde_list(value: object) -> list[str]:
    text = str(value)
    return [item for item in text.split(";") if item]


def test_station_retrograde_helper_follows_station_direction() -> None:
    assert aps.station_direction_retrograde_state("DIRECT") is False
    assert aps.station_direction_retrograde_state("RETROGRADE") is True
    with pytest.raises(ValueError, match="station direction"):
        aps.station_direction_retrograde_state("SIDEWAYS")


def test_station_snapshot_mercury_direct_canonicalizes_station_body(tmp_path: Path) -> None:
    frame, _ = _validated_acceptance_frame(_generate_acceptance(tmp_path))
    row = _station_row(frame, "Mercury", "DIRECT", "2025-04-07T11:07:40")
    assert row["event_label"] == "Mercury STATION DIRECT"
    assert float(row["station_speed_before"]) < 0
    assert float(row["station_speed_after"]) > 0
    assert float(row["station_speed_at"]) == pytest.approx(-5.42605276211191e-08, abs=1e-12)
    assert float(row["Mercury_longitude_speed"]) == pytest.approx(-5.4e-08, abs=1e-12)
    assert row["Mercury_retrograde"] == "FALSE"
    listed = _retrograde_list(row["retrograde_bodies"])
    assert "Mercury" not in listed
    assert "Venus" in listed
    assert row["retrograde_bodies"] == "Venus"


def test_station_retrograde_invariant_all_station_rows(tmp_path: Path) -> None:
    frame, _ = _validated_acceptance_frame(_generate_acceptance(tmp_path))
    station_rows = frame[frame["event_type"] == "STATION"]
    assert len(station_rows) == 5
    for _, row in station_rows.iterrows():
        body = row["station_body"]
        listed = _retrograde_list(row["retrograde_bodies"])
        if row["station_direction"] == "DIRECT":
            assert row[f"{body}_retrograde"] == "FALSE"
            assert body not in listed
        elif row["station_direction"] == "RETROGRADE":
            assert row[f"{body}_retrograde"] == "TRUE"
            assert body in listed
        else:
            raise AssertionError(f"Unexpected station direction: {row['station_direction']}")


def test_station_canonicalization_preserves_non_station_body_retrograde_state(tmp_path: Path) -> None:
    frame, _ = _validated_acceptance_frame(_generate_acceptance(tmp_path))
    row = _station_row(frame, "Mercury", "DIRECT", "2025-04-07T11:07:40")
    assert float(row["Venus_longitude_speed"]) < 0
    assert row["Venus_retrograde"] == "TRUE"
    assert _retrograde_list(row["retrograde_bodies"]) == ["Venus"]


def test_non_station_rows_keep_speed_based_retrograde_flags(tmp_path: Path) -> None:
    frame, _ = _validated_acceptance_frame(_generate_acceptance(tmp_path))
    non_station = frame[frame["event_type"].isin(["ASPECT", "INGRESS", "ECLIPSE"])]
    assert not non_station.empty
    for _, row in non_station.iterrows():
        for body in BODIES:
            assert row[f"{body}_retrograde"] == ("TRUE" if float(row[f"{body}_longitude_speed"]) < 0 else "FALSE")


def test_retrograde_bodies_matches_final_flags_for_every_row(tmp_path: Path) -> None:
    frame, _ = _validated_acceptance_frame(_generate_acceptance(tmp_path))
    for _, row in frame.iterrows():
        listed = _retrograde_list(row["retrograde_bodies"])
        assert listed == [body for body in BODIES if row[f"{body}_retrograde"] == "TRUE"]
        assert len(listed) == len(set(listed))


def test_retrograde_tropical_ingress_snapshots_use_crossed_boundary(tmp_path: Path) -> None:
    frame, _ = _validated_acceptance_frame(_generate_acceptance(tmp_path))
    cases = [
        ("Venus", "2025-03-27T08:40:27", 335.790155596),
        ("Mercury", "2025-03-30T02:17:59", 335.790156238),
    ]
    for body, time_prefix, expected_sidereal in cases:
        row = _ingress_row(frame, body, "TROPICAL", "Aries", "Pisces", time_prefix)
        assert row["event_subtype"] == "TROPICAL"
        assert row[f"{body}_retrograde"] == "TRUE"
        assert float(row[f"{body}_longitude_speed"]) < 0
        assert _circular_distance(float(row[f"{body}_tropical_longitude"]), 0.0) <= 1e-7
        assert _circular_distance(float(row[f"{body}_tropical_longitude"]), 330.0) > 1.0
        assert row[f"{body}_tropical_sign"] == "Pisces"
        jd = _reference_jd(_parse_utc(row["event_time_utc"]))
        assert _circular_distance(_reference_longitude(body, jd), 0.0) <= 1e-4
        assert float(row[f"{body}_sidereal_longitude"]) == pytest.approx(expected_sidereal, abs=1e-7)


def test_retrograde_tropical_ingress_sidereal_snapshot_remains_direct_swiss(tmp_path: Path) -> None:
    frame, _ = _validated_acceptance_frame(_generate_acceptance(tmp_path))
    swe.set_sid_mode(swe.SIDM_LAHIRI)
    for body, time_prefix in [("Venus", "2025-03-27T08:40:27"), ("Mercury", "2025-03-30T02:17:59")]:
        row = _ingress_row(frame, body, "TROPICAL", "Aries", "Pisces", time_prefix)
        jd = _reference_jd(_parse_utc(row["event_time_utc"]))
        direct_sidereal = float(swe.calc_ut(jd, aps.SWE_BODY_IDS[body], swe.FLG_SWIEPH | swe.FLG_SPEED | swe.FLG_SIDEREAL)[0][0]) % 360.0
        actual_sidereal = float(row[f"{body}_sidereal_longitude"])
        assert _circular_distance(actual_sidereal, direct_sidereal) <= 1e-7
        assert min(_circular_distance(actual_sidereal, boundary) for boundary in [i * 30.0 for i in range(12)]) > 1.0


def test_all_tropical_ingress_snapshots_use_shared_crossed_boundary(tmp_path: Path) -> None:
    frame, _ = _validated_acceptance_frame(_generate_acceptance(tmp_path))
    tropical_ingresses = frame[(frame["event_type"] == "INGRESS") & (frame["ingress_zodiac"] == "TROPICAL")]
    assert not tropical_ingresses.empty
    for _, row in tropical_ingresses.iterrows():
        body = row["ingress_body"]
        expected = aps.crossed_ingress_boundary_longitude(row["ingress_from_sign"], row["ingress_to_sign"])
        assert _circular_distance(float(row[f"{body}_tropical_longitude"]), expected) <= 1e-7
        assert row[f"{body}_tropical_sign"] == row["ingress_to_sign"]


def _node_ingress_rows(frame: pd.DataFrame) -> pd.DataFrame:
    return frame[(frame["event_type"] == "INGRESS") & (frame["ingress_body"].isin(["Rahu", "Ketu"]))]


def _assert_node_axis_consistent(row: pd.Series, frame_name: str) -> None:
    rahu = float(row[f"Rahu_{frame_name}_longitude"])
    ketu = float(row[f"Ketu_{frame_name}_longitude"])
    assert _circular_distance(ketu, (rahu + 180.0) % 360.0) <= NODE_AXIS_TOLERANCE_DEG
    assert _circular_distance(rahu, (ketu + 180.0) % 360.0) <= NODE_AXIS_TOLERANCE_DEG


def _assert_node_ingress_counterpart(row: pd.Series) -> None:
    body = row["ingress_body"]
    frame_name = "tropical" if row["ingress_zodiac"] == "TROPICAL" else "sidereal"
    opposite_body, expected_longitude, expected_sign = aps.node_ingress_counterpart_override(
        body,
        row["ingress_from_sign"],
        row["ingress_to_sign"],
        float(row[f"{body}_{frame_name}_longitude"]),
    )
    assert _circular_distance(float(row[f"{opposite_body}_{frame_name}_longitude"]), expected_longitude) <= NODE_AXIS_TOLERANCE_DEG
    assert row[f"{opposite_body}_{frame_name}_sign"] == expected_sign
    _assert_node_axis_consistent(row, frame_name)


def test_covid_rahu_tropical_ingress_canonicalizes_ketu_counterpart(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    frame = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    row = _event_row(frame, "APSV2_27F897B838D8B3E26F49")
    assert row["event_time_utc"] == "2020-05-05T05:17:05.408936Z"
    assert row["event_type"] == "INGRESS"
    assert row["event_label"] == "Rahu TROPICAL INGRESS Cancer TO Gemini"
    assert row["ingress_body"] == "Rahu"
    assert row["ingress_zodiac"] == "TROPICAL"
    assert row["ingress_from_sign"] == "Cancer"
    assert row["ingress_to_sign"] == "Gemini"
    assert _circular_distance(float(row["Rahu_tropical_longitude"]), 90.0) <= NODE_AXIS_TOLERANCE_DEG
    assert row["Rahu_tropical_sign"] == "Gemini"
    assert _circular_distance(float(row["Ketu_tropical_longitude"]), 270.0) <= NODE_AXIS_TOLERANCE_DEG
    assert row["Ketu_tropical_sign"] == "Sagittarius"
    _assert_node_axis_consistent(row, "tropical")


def test_covid_rahu_tropical_ingress_preserves_sidereal_counterpart(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    frame = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    row = _event_row(frame, "APSV2_27F897B838D8B3E26F49")
    assert float(row["Rahu_sidereal_longitude"]) == pytest.approx(65.863883012, abs=1e-9)
    assert float(row["Ketu_sidereal_longitude"]) == pytest.approx(245.863883012, abs=1e-9)
    assert row["Rahu_sidereal_sign"] == "Gemini"
    assert row["Ketu_sidereal_sign"] == "Sagittarius"
    assert row["Rahu_vedic_rashi"] == "Gemini"
    assert row["Ketu_vedic_rashi"] == "Sagittarius"
    _assert_node_axis_consistent(row, "sidereal")


def test_covid_node_ingress_sweep_has_canonical_counterpart_boundary(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    frame = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    node_rows = _node_ingress_rows(frame)
    assert len(node_rows) == 1
    for _, row in node_rows.iterrows():
        _assert_node_ingress_counterpart(row)


def test_longer_node_ingress_range_has_canonical_axis_counterparts(tmp_path: Path) -> None:
    result = build_all_planet_scan_v2_csv(
        AllPlanetScanV2Config(date(2018, 1, 1), date(2026, 12, 31), storage_root=tmp_path / "node_range")
    )
    frame = pd.read_csv(result["csv_path"], dtype=str).fillna("")
    node_rows = _node_ingress_rows(frame)
    assert len(node_rows) >= 6
    for _, row in node_rows.iterrows():
        _assert_node_ingress_counterpart(row)


def test_node_ingress_semantic_diff_changes_only_ketu_tropical_counterpart(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    baseline = _find_csv_by_sha("all_planet_scan_v2_enriched_2019-11-01_2020-07-31.csv", NODE_INGRESS_BASELINE_SHA)
    corrected = Path(enriched_retrograde_ingress_package["enriched_csv_path"])
    excluded = {
        "generated_at_utc",
        "scanner_version",
        "raw_csv_sha256",
        "raw_semantic_sha256",
    }
    diffs = _canonical_cell_diffs(baseline, corrected, excluded_columns=excluded)
    assert diffs == [
        ("APSV2_27F897B838D8B3E26F49", "Ketu_tropical_longitude", "270.000000299", "270.0"),
        ("APSV2_27F897B838D8B3E26F49", "Ketu_tropical_sign", "Capricorn", "Sagittarius"),
    ]


def test_app_export_retrograde_tropical_ingress_uses_corrected_snapshot(tmp_path: Path) -> None:
    result = build_all_planet_scan_v2_csv(
        AllPlanetScanV2Config(ACCEPTANCE_START, ACCEPTANCE_END, storage_root=tmp_path / "export_path")
    )
    csv_path = Path(result["csv_path"])
    assert csv_path.exists()
    frame = pd.read_csv(csv_path)
    venus = _ingress_row(frame, "Venus", "TROPICAL", "Aries", "Pisces", "2025-03-27T08:40:27")
    mercury = _ingress_row(frame, "Mercury", "TROPICAL", "Aries", "Pisces", "2025-03-30T02:17:59")
    assert _circular_distance(float(venus["Venus_tropical_longitude"]), 0.0) <= 1e-7
    assert _circular_distance(float(mercury["Mercury_tropical_longitude"]), 0.0) <= 1e-7


def test_app_download_path_validates_current_v2_csv_before_serving() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert "_validated_all_planet_v2_download_payload(result)" in render_source
    assert "Path(result[\"csv_path\"]).read_bytes()" not in render_source
    assert "data=download_bytes" in render_source
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (0.0, 0.0),
        (360.0, 0.0),
        (720.0, 0.0),
        (-1.0, 359.0),
        (359.999999, 359.999999),
    ],
)
def test_vedic_normalize_sidereal_longitude(value: float, expected: float) -> None:
    actual = normalize_sidereal_longitude(value)
    assert actual == pytest.approx(expected, abs=1e-12)
    assert 0.0 <= actual < 360.0


@pytest.mark.parametrize("boundary_index", range(12))
def test_vedic_all_rashi_boundaries(boundary_index: int) -> None:
    boundary = boundary_index * 30.0
    before = classify_rashi(boundary - 1e-8)
    exact = classify_rashi(boundary)
    after = classify_rashi(boundary + 1e-8)
    expected_index = boundary_index + 1
    prior_index = ((boundary_index - 1) % 12) + 1
    assert exact["rashi_index"] == expected_index
    assert after["rashi_index"] == expected_index
    assert before["rashi_index"] == prior_index
    assert exact["degree_in_rashi"] == pytest.approx(0.0, abs=1e-12)
    assert 0.0 <= float(before["degree_in_rashi"]) < 30.0
    assert classify_rashi(360.0)["rashi"] == "Aries"


@pytest.mark.parametrize("boundary_index", range(27))
def test_vedic_all_nakshatra_boundaries(boundary_index: int) -> None:
    boundary = boundary_index * (40.0 / 3.0)
    before = classify_nakshatra(boundary - 1e-8)
    exact = classify_nakshatra(boundary)
    after = classify_nakshatra(boundary + 1e-8)
    expected_index = boundary_index + 1
    prior_index = ((boundary_index - 1) % 27) + 1
    assert exact["nakshatra_index"] == expected_index
    assert after["nakshatra_index"] == expected_index
    assert before["nakshatra_index"] == prior_index
    assert exact["nakshatra"] == NAKSHATRA_NAMES[boundary_index]
    assert exact["nakshatra_lord"] == NAKSHATRA_LORDS[boundary_index]
    assert classify_nakshatra(360.0)["nakshatra"] == "Ashwini"


@pytest.mark.parametrize("boundary_index", range(108))
def test_vedic_all_pada_boundaries(boundary_index: int) -> None:
    boundary = boundary_index * (10.0 / 3.0)
    exact = classify_nakshatra(boundary)
    after = classify_nakshatra(boundary + 1e-8)
    before = classify_nakshatra(boundary - 1e-8)
    expected_pada = (boundary_index % 4) + 1
    prior_pada = ((boundary_index - 1) % 4) + 1
    assert exact["nakshatra_pada"] == expected_pada
    assert after["nakshatra_pada"] == expected_pada
    assert before["nakshatra_pada"] == prior_pada
    assert 1 <= int(exact["nakshatra_pada"]) <= 4
    assert classify_nakshatra(360.0)["nakshatra_pada"] == 1


def test_vedic_lord_tables_are_locked() -> None:
    assert list(zip(RASHI_NAMES, RASHI_LORDS)) == [
        ("Aries", "Mars"),
        ("Taurus", "Venus"),
        ("Gemini", "Mercury"),
        ("Cancer", "Moon"),
        ("Leo", "Sun"),
        ("Virgo", "Mercury"),
        ("Libra", "Venus"),
        ("Scorpio", "Mars"),
        ("Sagittarius", "Jupiter"),
        ("Capricorn", "Saturn"),
        ("Aquarius", "Saturn"),
        ("Pisces", "Jupiter"),
    ]
    assert NAKSHATRA_LORDS == ["Ketu", "Venus", "Sun", "Moon", "Mars", "Rahu", "Jupiter", "Saturn", "Mercury"] * 3
    assert list(zip(NAKSHATRA_NAMES, NAKSHATRA_LORDS))[:3] == [
        ("Ashwini", "Ketu"),
        ("Bharani", "Venus"),
        ("Krittika", "Sun"),
    ]
    assert list(zip(NAKSHATRA_NAMES, NAKSHATRA_LORDS))[-1] == ("Revati", "Mercury")


@pytest.mark.parametrize(
    ("from_sign", "to_sign", "expected_rashi", "expected_index0", "expected_degree", "expected_lord"),
    [
        ("Aries", "Taurus", "Taurus", 1, 0.0, "Venus"),
        ("Scorpio", "Libra", "Libra", 6, 30.0, "Venus"),
        ("Capricorn", "Sagittarius", "Sagittarius", 8, 30.0, "Jupiter"),
        ("Pisces", "Aries", "Aries", 0, 0.0, "Mars"),
        ("Aries", "Pisces", "Pisces", 11, 30.0, "Jupiter"),
    ],
)
def test_lahiri_sidereal_ingress_rashi_boundary_helper(
    from_sign: str,
    to_sign: str,
    expected_rashi: str,
    expected_index0: int,
    expected_degree: float,
    expected_lord: str,
) -> None:
    features = vedic.lahiri_sidereal_ingress_rashi_features(from_sign, to_sign)
    assert features["rashi"] == expected_rashi
    assert features["rashi_index0"] == expected_index0
    assert features["rashi_index"] == expected_index0 + 1
    assert features["degree_in_rashi"] == expected_degree
    assert features["rashi_lord"] == expected_lord


def test_lahiri_sidereal_ingress_rashi_boundary_helper_rejects_non_adjacent() -> None:
    with pytest.raises(ValueError, match="adjacent"):
        vedic.lahiri_sidereal_ingress_rashi_features("Aries", "Gemini")


def test_lahiri_sidereal_node_ingress_counterpart_boundary_helper() -> None:
    raw_row = {
        "event_type": "INGRESS",
        "ingress_zodiac": "LAHIRI_SIDEREAL",
        "ingress_body": "Rahu",
        "ingress_from_sign": "Aquarius",
        "ingress_to_sign": "Capricorn",
    }
    features = vedic.lahiri_sidereal_node_counterpart_rashi_features(raw_row)
    assert features["rashi"] == "Cancer"
    assert features["rashi_index"] == 4
    assert features["degree_in_rashi"] == 30.0
    assert features["rashi_lord"] == "Moon"
    assert features["ingress_direction"] == "RETROGRADE"


@pytest.mark.parametrize(
    ("rashi", "expected_nakshatra", "expected_pada"),
    [
        ("Aries", "Krittika", 1),
        ("Taurus", "Mrigashira", 2),
        ("Gemini", "Punarvasu", 3),
        ("Cancer", "Ashlesha", 4),
        ("Leo", "Uttara Phalguni", 1),
        ("Virgo", "Chitra", 2),
        ("Libra", "Vishakha", 3),
        ("Scorpio", "Jyeshtha", 4),
        ("Sagittarius", "Uttara Ashadha", 1),
        ("Capricorn", "Dhanishta", 2),
        ("Aquarius", "Purva Bhadrapada", 3),
        ("Pisces", "Revati", 4),
    ],
)
def test_lahiri_sidereal_retrograde_terminal_nakshatra_pada_oracle(
    rashi: str,
    expected_nakshatra: str,
    expected_pada: int,
) -> None:
    assert _terminal_nakshatra_oracle(rashi) == (expected_nakshatra, expected_pada)
    features = vedic.retrograde_terminal_nakshatra_features_for_rashi(rashi)
    assert features["nakshatra"] == expected_nakshatra
    assert features["nakshatra_pada"] == expected_pada


def test_ordinary_and_direct_boundary_nakshatra_pada_remain_half_open() -> None:
    ordinary_210 = classify_nakshatra(210.0)
    ordinary_270 = classify_nakshatra(270.0)
    direct_aries = classify_nakshatra(0.0)
    retro_pisces_terminal = vedic.retrograde_terminal_nakshatra_features_for_rashi("Pisces")
    assert (ordinary_210["nakshatra"], ordinary_210["nakshatra_pada"]) == ("Vishakha", 4)
    assert (ordinary_270["nakshatra"], ordinary_270["nakshatra_pada"]) == ("Uttara Ashadha", 2)
    assert (direct_aries["nakshatra"], direct_aries["nakshatra_pada"]) == ("Ashwini", 1)
    assert (retro_pisces_terminal["nakshatra"], retro_pisces_terminal["nakshatra_pada"]) == ("Revati", 4)


def test_vedic_sidecar_cardinality_and_uniqueness(enriched_acceptance_package: dict[str, object]) -> None:
    raw = pd.read_csv(enriched_acceptance_package["raw_csv_path"], dtype=str).fillna("")
    sidecar = pd.read_csv(enriched_acceptance_package["feature_csv_path"], dtype=str).fillna("")
    assert len(raw) == 220
    assert len(sidecar) == 2640
    assert sidecar.groupby("event_id").size().eq(12).all()
    assert not sidecar.duplicated(["run_id", "event_id", "body"]).any()
    assert set(sidecar["body"]) == set(BODIES)
    for event_id, rows in sidecar.groupby("event_id"):
        ordered = rows.assign(_body_order=rows["body_order"].astype(int)).sort_values("_body_order")
        assert ordered["body"].tolist() == BODIES
    required = ["sidereal_longitude", "rashi", "nakshatra", "nakshatra_pada", "rashi_lord", "nakshatra_lord"]
    assert not sidecar[required].eq("").any().any()


def test_vedic_feature_invariants(enriched_acceptance_package: dict[str, object]) -> None:
    raw = pd.read_csv(enriched_acceptance_package["raw_csv_path"], dtype=str).fillna("").set_index("event_id")
    sidecar = pd.read_csv(enriched_acceptance_package["feature_csv_path"], dtype=str).fillna("")
    assert set(sidecar["zodiac_frame"]) == {vedic.ZODIAC_FRAME}
    assert set(sidecar["ayanamsha_name"]) == {vedic.AYANAMSHA_NAME}
    assert set(sidecar["raw_schema_version"]) == {SCHEMA_VERSION}
    assert set(sidecar["raw_scanner_version"]) == {SCANNER_VERSION}
    assert set(sidecar["feature_schema_version"]) == {FEATURE_SCHEMA_VERSION}
    assert set(sidecar["feature_rulebook_version"]) == {FEATURE_RULEBOOK_VERSION}
    assert set(sidecar["feature_version"]) == {FEATURE_VERSION}
    assert set(sidecar["raw_csv_sha256"]) == {enriched_acceptance_package["raw_output_sha256"]}
    assert set(sidecar["raw_semantic_sha256"]) == {enriched_acceptance_package["raw_semantic_sha256"]}
    for _, row in sidecar.iterrows():
        longitude = float(row["sidereal_longitude"])
        raw_row = raw.loc[row["event_id"]].to_dict()
        expected = vedic.expected_vedic_features_for_raw_body(raw_row, row["body"])
        assert 0.0 <= longitude < 360.0
        degree = float(row["degree_in_rashi"])
        if vedic.is_retrograde_lahiri_sidereal_ingress_event_body(raw_row, row["body"]):
            assert degree == pytest.approx(30.0, abs=1e-12)
        else:
            assert 0.0 <= degree < 30.0
        assert 1 <= int(row["rashi_index"]) <= 12
        assert 1 <= int(row["nakshatra_index"]) <= 27
        assert 1 <= int(row["nakshatra_pada"]) <= 4
        assert row["rashi"] == expected["rashi"]
        assert int(row["rashi_index"]) == expected["rashi_index"]
        assert degree == pytest.approx(expected["degree_in_rashi"], abs=1e-8)
        assert row["rashi_lord"] == expected["rashi_lord"]
        assert row["nakshatra"] == expected["nakshatra"]
        assert int(row["nakshatra_index"]) == expected["nakshatra_index"]
        assert int(row["nakshatra_pada"]) == expected["nakshatra_pada"]
        assert row["nakshatra_lord"] == expected["nakshatra_lord"]


def test_vedic_sidecar_uses_raw_sidereal_snapshots(enriched_acceptance_package: dict[str, object]) -> None:
    raw = pd.read_csv(enriched_acceptance_package["raw_csv_path"], dtype=str).fillna("")
    sidecar = pd.read_csv(enriched_acceptance_package["feature_csv_path"], dtype=str).fillna("")
    sidecar_index = sidecar.set_index(["event_id", "body"])
    for _, raw_row in raw.iterrows():
        for body in BODIES:
            assert sidecar_index.loc[(raw_row["event_id"], body), "sidereal_longitude"] == raw_row[f"{body}_sidereal_longitude"]


def test_vedic_real_swiss_lahiri_audit_sample(enriched_acceptance_package: dict[str, object]) -> None:
    raw = pd.read_csv(enriched_acceptance_package["raw_csv_path"], dtype=str).fillna("")
    sidecar = pd.read_csv(enriched_acceptance_package["feature_csv_path"], dtype=str).fillna("")
    sidecar_index = sidecar.set_index(["event_id", "body"])
    labels = [
        "Mercury SEXTILE Uranus",
        "Venus TROPICAL INGRESS Aries TO Pisces",
        "Mercury TROPICAL INGRESS Aries TO Pisces",
        "Mercury STATION DIRECT",
        "SOLAR ECLIPSE",
        "LUNAR ECLIPSE",
    ]
    samples = [raw[raw["event_label"] == label].iloc[0] for label in labels]
    body_ids = {body: aps.SWE_BODY_IDS[body] for body in BODIES if body != "Ketu"}
    max_longitude_error = 0.0
    max_ayanamsha_error = 0.0
    swe.set_sid_mode(swe.SIDM_LAHIRI)
    for row in samples:
        jd = _reference_jd(_parse_utc(row["event_time_utc"]))
        rahu_sidereal = float(swe.calc_ut(jd, swe.TRUE_NODE, swe.FLG_SWIEPH | swe.FLG_SPEED | swe.FLG_SIDEREAL)[0][0]) % 360.0
        for body in BODIES:
            if body == "Ketu":
                expected = (rahu_sidereal + 180.0) % 360.0
            else:
                expected = float(swe.calc_ut(jd, body_ids[body], swe.FLG_SWIEPH | swe.FLG_SPEED | swe.FLG_SIDEREAL)[0][0]) % 360.0
            actual = float(row[f"{body}_sidereal_longitude"])
            if row["event_type"] == "INGRESS" and row["ingress_body"] == body and row["ingress_zodiac"] == "LAHIRI_SIDEREAL":
                expected = actual
            error = _circular_distance(actual, expected)
            max_longitude_error = max(max_longitude_error, error)
            assert error <= 1e-7
            assert sidecar_index.loc[(row["event_id"], body), "sidereal_longitude"] == row[f"{body}_sidereal_longitude"]
        expected_ayanamsha = float(swe.get_ayanamsa_ut(jd))
        actual_ayanamsha = float(sidecar_index.loc[(row["event_id"], "Sun"), "ayanamsha_degrees"])
        max_ayanamsha_error = max(max_ayanamsha_error, abs(actual_ayanamsha - expected_ayanamsha))
        assert abs(actual_ayanamsha - expected_ayanamsha) <= 1e-9
    assert max_longitude_error <= 1e-7
    assert max_ayanamsha_error <= 1e-9


def test_enriched_export_preserves_raw_columns_and_appends_features(enriched_acceptance_package: dict[str, object]) -> None:
    raw_fields, raw_rows = vedic._csv_rows(Path(enriched_acceptance_package["raw_csv_path"]))
    enriched_fields, enriched_rows = vedic._csv_rows(Path(enriched_acceptance_package["enriched_csv_path"]))
    assert len(raw_rows) == 220
    assert len(enriched_rows) == 220
    assert enriched_fields[: len(raw_fields)] == raw_fields
    assert enriched_fields[len(raw_fields) :] == ENRICHED_FEATURE_COLUMNS
    assert [row["event_id"] for row in enriched_rows] == [row["event_id"] for row in raw_rows]
    for raw_row, enriched_row in zip(raw_rows, enriched_rows):
        for column in raw_fields:
            assert enriched_row[column] == raw_row[column]
        assert enriched_row["export_schema_version"] == EXPORT_SCHEMA_VERSION
        assert enriched_row["feature_schema_version"] == FEATURE_SCHEMA_VERSION
        assert enriched_row["feature_rulebook_version"] == FEATURE_RULEBOOK_VERSION
        assert enriched_row["feature_version"] == FEATURE_VERSION
        for body in BODIES:
            for suffix in BODY_FEATURE_SUFFIXES:
                assert enriched_row[f"{body}_{suffix}"] != ""
    assert not pd.DataFrame(enriched_rows)["event_id"].duplicated().any()


def test_vedic_builders_reject_stale_or_invalid_raw(tmp_path: Path) -> None:
    stale = _write_metadata_fixture(tmp_path / "stale.csv", schema_version=SCHEMA_VERSION, scanner_version="2.0.3")
    with pytest.raises(Exception, match="STALE_APS_V2_ARTIFACT"):
        build_vedic_body_features(stale, tmp_path / "features.csv")

    raw_result = _generate_acceptance(tmp_path / "raw")
    raw_path = Path(raw_result["csv_path"])
    fieldnames, rows = vedic._csv_rows(raw_path)
    broken_path = tmp_path / "missing_sidereal.csv"
    missing_fieldnames = [field for field in fieldnames if field != "Mercury_sidereal_longitude"]
    with broken_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=missing_fieldnames, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            row = dict(row)
            row.pop("Mercury_sidereal_longitude", None)
            writer.writerow(row)
    with pytest.raises(Exception, match="missing required columns"):
        build_vedic_body_features(broken_path, tmp_path / "missing_features.csv")


@pytest.mark.parametrize(
    (
        "event_id",
        "body",
        "event_label",
        "sidereal_longitude",
        "raw_sign",
        "from_sign",
        "to_sign",
        "expected_rashi",
        "expected_index",
        "expected_degree",
        "expected_lord",
        "expected_nakshatra",
        "expected_pada",
    ),
    [
        (
            "APSV2_2FEA58CF673B4364AE12",
            "Mercury",
            "Mercury LAHIRI_SIDEREAL INGRESS Scorpio TO Libra",
            "210.0",
            "Libra",
            "Scorpio",
            "Libra",
            "Libra",
            "7",
            "30.000000000",
            "Venus",
            "Vishakha",
            "3",
        ),
        (
            "APSV2_14423900D6322A4FB080",
            "Pluto",
            "Pluto LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius",
            "270.0",
            "Sagittarius",
            "Capricorn",
            "Sagittarius",
            "Sagittarius",
            "9",
            "30.000000000",
            "Jupiter",
            "Uttara Ashadha",
            "1",
        ),
        (
            "APSV2_C28B300310C8DB3EF6CE",
            "Jupiter",
            "Jupiter LAHIRI_SIDEREAL INGRESS Capricorn TO Sagittarius",
            "270.0",
            "Sagittarius",
            "Capricorn",
            "Sagittarius",
            "Sagittarius",
            "9",
            "30.000000000",
            "Jupiter",
            "Uttara Ashadha",
            "1",
        ),
    ],
)
def test_vedic_retrograde_lahiri_ingress_uses_destination_rashi(
    enriched_retrograde_ingress_package: dict[str, object],
    event_id: str,
    body: str,
    event_label: str,
    sidereal_longitude: str,
    raw_sign: str,
    from_sign: str,
    to_sign: str,
    expected_rashi: str,
    expected_index: str,
    expected_degree: str,
    expected_lord: str,
    expected_nakshatra: str,
    expected_pada: str,
) -> None:
    raw = pd.read_csv(enriched_retrograde_ingress_package["raw_csv_path"], dtype=str).fillna("")
    enriched = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    raw_row = _event_row(raw, event_id)
    enriched_row = _event_row(enriched, event_id)
    assert raw_row["event_label"] == event_label
    assert raw_row["event_type"] == "INGRESS"
    assert raw_row["ingress_zodiac"] == "LAHIRI_SIDEREAL"
    assert raw_row["ingress_from_sign"] == from_sign
    assert raw_row["ingress_to_sign"] == to_sign
    assert raw_row[f"{body}_sidereal_longitude"] == sidereal_longitude
    assert raw_row[f"{body}_sidereal_sign"] == raw_sign
    assert raw_row[f"{body}_retrograde"] == "TRUE"
    assert enriched_row[f"{body}_vedic_rashi"] == expected_rashi
    assert enriched_row[f"{body}_vedic_rashi_index"] == expected_index
    assert enriched_row[f"{body}_vedic_degree_in_rashi"] == expected_degree
    assert enriched_row[f"{body}_vedic_rashi_lord"] == expected_lord
    assert enriched_row[f"{body}_vedic_nakshatra"] == expected_nakshatra
    assert enriched_row[f"{body}_vedic_nakshatra_pada"] == expected_pada


def test_lahiri_sidereal_ingress_event_body_global_invariant(enriched_retrograde_ingress_package: dict[str, object]) -> None:
    enriched = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    sidereal_ingresses = enriched[(enriched["event_type"] == "INGRESS") & (enriched["ingress_zodiac"] == "LAHIRI_SIDEREAL")]
    assert not sidereal_ingresses.empty
    for _, row in sidereal_ingresses.iterrows():
        body = row["ingress_body"]
        expected = vedic.lahiri_sidereal_ingress_rashi_features(row["ingress_from_sign"], row["ingress_to_sign"])
        assert row[f"{body}_vedic_rashi"] == row["ingress_to_sign"]
        assert row[f"{body}_vedic_rashi"] == row[f"{body}_sidereal_sign"]
        assert int(row[f"{body}_vedic_rashi_index"]) == expected["rashi_index"]
        assert row[f"{body}_vedic_rashi_lord"] == expected["rashi_lord"]
        if expected["ingress_direction"] == "FORWARD":
            assert float(row[f"{body}_vedic_degree_in_rashi"]) == pytest.approx(0.0, abs=1e-12)
        else:
            assert float(row[f"{body}_vedic_degree_in_rashi"]) == pytest.approx(30.0, abs=1e-12)


def test_vedic_degree_30_only_for_retrograde_lahiri_ingress_event_body(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    enriched = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    permitted: set[tuple[str, str]] = set()
    for _, row in enriched.iterrows():
        if row["event_type"] == "INGRESS" and row["ingress_zodiac"] == "LAHIRI_SIDEREAL":
            body = row["ingress_body"]
            expected = vedic.lahiri_sidereal_ingress_rashi_features(row["ingress_from_sign"], row["ingress_to_sign"])
            if expected["ingress_direction"] == "RETROGRADE":
                permitted.add((row["event_id"], body))
        for body in BODIES:
            degree = float(row[f"{body}_vedic_degree_in_rashi"])
            if (row["event_id"], body) in permitted:
                assert degree == pytest.approx(30.0, abs=1e-12)
            else:
                assert 0.0 <= degree < 30.0


def test_retrograde_lahiri_ingress_pada_fix_changes_only_three_pada_cells(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    baseline = _find_csv_by_sha(
        "all_planet_scan_v2_enriched_2019-11-01_2020-07-31.csv",
        ENRICHMENT_PADA_BASELINE_SHA,
    )
    corrected = Path(enriched_retrograde_ingress_package["enriched_csv_path"])
    excluded = set(CSV_COLUMNS) | {"raw_csv_sha256", "raw_semantic_sha256", "feature_version", "export_schema_version"}
    diffs = _canonical_cell_diffs(baseline, corrected, excluded_columns=excluded)
    expected = {
        ("APSV2_2FEA58CF673B4364AE12", "Mercury_vedic_nakshatra_pada", "4", "3"),
        ("APSV2_14423900D6322A4FB080", "Pluto_vedic_nakshatra_pada", "2", "1"),
        ("APSV2_C28B300310C8DB3EF6CE", "Jupiter_vedic_nakshatra_pada", "2", "1"),
    }
    assert set(diffs) == expected


def test_retrograde_lahiri_ingress_pada_fix_preserves_raw_and_non_pada_fields(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    baseline = _find_csv_by_sha(
        "all_planet_scan_v2_enriched_2019-11-01_2020-07-31.csv",
        ENRICHMENT_PADA_BASELINE_SHA,
    )
    corrected = Path(enriched_retrograde_ingress_package["enriched_csv_path"])
    baseline_fields, baseline_rows = vedic._csv_rows(baseline)
    corrected_fields, corrected_rows = vedic._csv_rows(corrected)
    assert corrected_fields[: len(baseline_fields)] == baseline_fields
    raw_columns = [
        column
        for column in baseline_fields
        if column in CSV_COLUMNS
        and column
        not in {
            "generated_at_utc",
            "scanner_version",
            "active_context_aspects_json",
            "active_solar_eclipse_degree_contacts_json",
        }
    ]
    nak_columns = [
        column
        for body in ("Mercury", "Pluto", "Jupiter")
        for column in [
            f"{body}_vedic_nakshatra",
            f"{body}_vedic_nakshatra_index",
            f"{body}_vedic_nakshatra_lord",
        ]
    ]
    baseline_by_id = {row["event_id"]: row for row in baseline_rows}
    corrected_by_id = {row["event_id"]: row for row in corrected_rows}
    expected_node_ingress_raw_changes = {
        ("APSV2_27F897B838D8B3E26F49", "Ketu_tropical_longitude"),
        ("APSV2_27F897B838D8B3E26F49", "Ketu_tropical_sign"),
    }
    for event_id, baseline_row in baseline_by_id.items():
        corrected_row = corrected_by_id[event_id]
        for column in raw_columns + nak_columns:
            if (event_id, column) in expected_node_ingress_raw_changes:
                continue
            assert corrected_row[column] == baseline_row[column]


def test_retrograde_lahiri_ingress_export_inventory_and_structure(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    enriched = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    assert len(enriched) == 1022
    assert enriched["event_type"].value_counts().to_dict() == {
        "ASPECT": 931,
        "INGRESS": 73,
        "STATION": 13,
        "ECLIPSE": 5,
    }
    assert len(enriched.columns) == 272 + len(FIELD_SUMMARY_COLUMNS)
    assert not enriched["event_id"].duplicated().any()
    assert (enriched["raw_csv_sha256"] == enriched_retrograde_ingress_package["raw_output_sha256"]).all()
    assert (enriched["feature_version"] == FEATURE_VERSION).all()
    for _, row in enriched.iterrows():
        context = json.loads(row["active_context_aspects_json"])
        assert int(float(row["active_context_aspect_count"])) == len(context)
        for body in BODIES:
            for suffix in BODY_FEATURE_SUFFIXES:
                assert row[f"{body}_{suffix}"] != ""


def test_retrograde_lahiri_ingress_whole_file_rashi_pada_compatibility(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    enriched = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    failures = []
    seen_keys: set[tuple[str, str]] = set()
    total_records = 0
    for _, row in enriched.iterrows():
        for body in BODIES:
            total_records += 1
            key = (row["event_id"], body)
            assert key not in seen_keys
            seen_keys.add(key)
            rashi = row[f"{body}_vedic_rashi"]
            degree = float(row[f"{body}_vedic_degree_in_rashi"])
            if (
                row["event_type"] == "INGRESS"
                and row["ingress_zodiac"] == "LAHIRI_SIDEREAL"
                and row["ingress_body"] == body
                and degree == 30.0
            ):
                expected_nakshatra, expected_pada = _terminal_nakshatra_oracle(rashi)
            else:
                longitude = (RASHI_NAMES.index(rashi) * 30.0 + degree) % 360.0
                expected = classify_nakshatra(longitude)
                expected_nakshatra, expected_pada = str(expected["nakshatra"]), int(expected["nakshatra_pada"])
            if row[f"{body}_vedic_nakshatra"] != expected_nakshatra or int(row[f"{body}_vedic_nakshatra_pada"]) != expected_pada:
                failures.append((row["event_id"], body, row[f"{body}_vedic_nakshatra"], row[f"{body}_vedic_nakshatra_pada"], expected_nakshatra, expected_pada))
    assert total_records == 12264
    assert failures == []


def test_vedic_raw_sidereal_sign_mismatch_still_fails_off_boundary(tmp_path: Path) -> None:
    raw_result = _generate_acceptance(tmp_path / "raw")
    raw_path = Path(raw_result["csv_path"])
    fieldnames, rows = vedic._csv_rows(raw_path)
    rows[0]["Mercury_sidereal_sign"] = "Aries" if rows[0]["Mercury_sidereal_sign"] != "Aries" else "Taurus"
    bad_path = tmp_path / "bad_sign.csv"
    with bad_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    with pytest.raises(Exception, match="sidereal_sign mismatch"):
        build_vedic_body_features(bad_path, tmp_path / "bad_sign_features.csv")


def test_lahiri_sidereal_node_ingress_counterpart_enrichment_regression(tmp_path: Path) -> None:
    package = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(date(2026, 10, 1), date(2027, 1, 15), storage_root=tmp_path / "node_counterpart")
    )
    enriched = pd.read_csv(package["enriched_csv_path"], dtype=str).fillna("")
    matches = enriched[enriched["event_id"] == "APSV2_9994CBD9E83E24DDFE7C"]
    assert len(matches) == 1
    row = matches.iloc[0]
    assert row["event_label"] == "Rahu LAHIRI_SIDEREAL INGRESS Aquarius TO Capricorn"
    assert row["ingress_body"] == "Rahu"
    assert row["ingress_zodiac"] == "LAHIRI_SIDEREAL"
    assert row["ingress_from_sign"] == "Aquarius"
    assert row["ingress_to_sign"] == "Capricorn"
    assert row["Rahu_sidereal_longitude"] == "300.0"
    assert row["Rahu_sidereal_sign"] == "Capricorn"
    assert row["Rahu_vedic_rashi"] == "Capricorn"
    assert row["Rahu_vedic_degree_in_rashi"] == "30.000000000"
    assert row["Rahu_vedic_nakshatra"] == "Dhanishta"
    assert row["Rahu_vedic_nakshatra_pada"] == "2"
    assert row["Ketu_sidereal_longitude"] == "120.0"
    assert row["Ketu_sidereal_sign"] == "Cancer"
    assert row["Ketu_vedic_rashi"] == "Cancer"
    assert row["Ketu_vedic_rashi_index"] == "4"
    assert row["Ketu_vedic_degree_in_rashi"] == "30.000000000"
    assert row["Ketu_vedic_rashi_lord"] == "Moon"
    assert row["Ketu_vedic_nakshatra"] == "Ashlesha"
    assert row["Ketu_vedic_nakshatra_pada"] == "4"


def test_vedic_validation_failures_block_enriched_export(enriched_acceptance_package: dict[str, object], tmp_path: Path) -> None:
    raw_path = Path(enriched_acceptance_package["raw_csv_path"])
    feature_path = Path(enriched_acceptance_package["feature_csv_path"])
    bad_feature = tmp_path / "bad_features.csv"
    bad_feature.write_bytes(feature_path.read_bytes())
    frame = pd.read_csv(bad_feature, dtype=str).fillna("")
    frame.loc[0, "feature_version"] = "BAD"
    frame.to_csv(bad_feature, index=False)
    with pytest.raises(Exception, match="feature version"):
        build_enriched_scan_export(raw_path, bad_feature, tmp_path / "bad_enriched.csv")

    enriched_path = Path(enriched_acceptance_package["enriched_csv_path"])
    bad_enriched = tmp_path / "bad_enriched_existing.csv"
    bad_enriched.write_bytes(enriched_path.read_bytes())
    enriched = pd.read_csv(bad_enriched, dtype=str).fillna("")
    enriched.loc[0, "event_id"] = "CORRUPTED"
    enriched.to_csv(bad_enriched, index=False)
    with pytest.raises(Exception, match="Raw value changed"):
        validate_enriched_scan_export(raw_path, feature_path, bad_enriched)


def test_enriched_feature_version_gate_rejects_stale_0_1_1(
    enriched_retrograde_ingress_package: dict[str, object],
    tmp_path: Path,
) -> None:
    raw_path = Path(enriched_retrograde_ingress_package["raw_csv_path"])
    feature_path = Path(enriched_retrograde_ingress_package["feature_csv_path"])

    stale_feature = tmp_path / "stale_feature_0_1_1.csv"
    stale_feature.write_bytes(feature_path.read_bytes())
    feature_frame = pd.read_csv(stale_feature, dtype=str).fillna("")
    feature_frame["feature_version"] = "0.1.1"
    feature_frame.to_csv(stale_feature, index=False)
    with pytest.raises(Exception, match="stale feature version"):
        validate_vedic_body_features(raw_path, stale_feature)

    stale_enriched = tmp_path / "stale_enriched_0_1_1.csv"
    stale_enriched.write_bytes(Path(enriched_retrograde_ingress_package["enriched_csv_path"]).read_bytes())
    enriched_frame = pd.read_csv(stale_enriched, dtype=str).fillna("")
    enriched_frame["feature_version"] = "0.1.1"
    enriched_frame.to_csv(stale_enriched, index=False)
    with pytest.raises(Exception, match="stale feature version"):
        validate_enriched_scan_export(raw_path, feature_path, stale_enriched)


def test_app_uses_single_rule_analysis_csv_download_button() -> None:
    source = Path("app.py").read_text(encoding="utf-8")
    render_start = source.index("def render_all_planet_scan_v2_page")
    render_source = source[render_start : source.index("def dataframe_to_markdown", render_start)]
    assert render_source.count("st.download_button(") == 1
    assert "build_all_planet_scan_v2_enriched_package(config)" in render_source
    assert "_validated_all_planet_v2_download_payload(result)" in render_source
    assert "Download rule-analysis CSV" in render_source
    assert "mime=\"text/csv\"" in render_source
    assert "application/zip" not in render_source


def test_enriched_determinism_hashes(tmp_path: Path) -> None:
    first = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(ACCEPTANCE_START, ACCEPTANCE_END, storage_root=tmp_path / "first")
    )
    second = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(ACCEPTANCE_START, ACCEPTANCE_END, storage_root=tmp_path / "second")
    )
    assert first["raw_semantic_sha256"] == second["raw_semantic_sha256"]
    assert canonical_sidecar_hash(first["feature_csv_path"]) == canonical_sidecar_hash(second["feature_csv_path"])
    assert canonical_enriched_hash(first["enriched_csv_path"]) == canonical_enriched_hash(second["enriched_csv_path"])


def _context_keys(row: pd.Series) -> list[tuple[str, str, str]]:
    context = json.loads(row["active_context_aspects_json"])
    return [(item["body_a"], item["aspect"], item["body_b"]) for item in context]


def _contact_records(row: pd.Series) -> list[dict[str, object]]:
    return json.loads(row["active_solar_eclipse_degree_contacts_json"])


def _context_record(row: pd.Series, body_a: str, body_b: str, aspect: str) -> dict[str, object]:
    for item in json.loads(row["active_context_aspects_json"]):
        if (item["body_a"], item["body_b"], item["aspect"]) == (body_a, body_b, aspect):
            return item
    raise AssertionError(f"Missing context record {(body_a, body_b, aspect)} for {row['event_id']}")


def _solar_contact_record(row: pd.Series, body: str, aspect: str, source_eclipse_id: str) -> dict[str, object]:
    for item in _contact_records(row):
        if (
            item["activation_body"] == body
            and item["aspect"] == aspect
            and item["source_eclipse_id"] == source_eclipse_id
        ):
            return item
    raise AssertionError(f"Missing solar contact {(body, aspect, source_eclipse_id)} for {row['event_id']}")


def _independent_context_orb(cache: aps.PositionCache, body_a: str, body_b: str, aspect: str, jd: float) -> float:
    pos_a = cache.position(body_a, jd)
    pos_b = cache.position(body_b, jd)
    return abs(aps.canonical_separation(pos_a.longitude, pos_b.longitude) - ASPECTS[aspect])


def _independent_solar_contact_orb(cache: aps.PositionCache, body: str, eclipse_longitude: float, aspect: str, jd: float) -> float:
    return abs(aps.aspect_residual(cache.position(body, jd).longitude, eclipse_longitude, ASPECTS[aspect]))


def _independent_local_phase(orb_at_jd, jd: float) -> str:
    current = orb_at_jd(jd)
    if current <= aps.EXACT_RESIDUAL_TOLERANCE_DEG + 1e-12:
        return "EXACT"
    votes: list[str] = []
    for seconds in (1.0, 5.0, 15.0, 60.0):
        delta = seconds / 86400.0
        before = orb_at_jd(jd - delta)
        after = orb_at_jd(jd + delta)
        if before - current > 1e-9 and current - after > 1e-9:
            votes.append("APPLYING")
        elif current - before > 1e-9 and after - current > 1e-9:
            votes.append("SEPARATING")
    if votes:
        applying = votes.count("APPLYING")
        separating = votes.count("SEPARATING")
        if applying != separating:
            return "APPLYING" if applying > separating else "SEPARATING"
    slopes = []
    for seconds in (1.0, 5.0, 15.0, 60.0):
        delta = seconds / 86400.0
        before = orb_at_jd(jd - delta)
        after = orb_at_jd(jd + delta)
        if abs(after - before) > 1e-9:
            slopes.append(after - before)
    if slopes:
        slopes = sorted(slopes)
        median = slopes[len(slopes) // 2]
        return "APPLYING" if median < 0.0 else "SEPARATING"
    return "EXACT"


def _mercury_march29_contact(row: pd.Series) -> dict[str, object] | None:
    for item in _contact_records(row):
        if (
            item["activation_body"] == "Mercury"
            and item["aspect"] == "CONJUNCTION"
            and str(item["source_eclipse_utc"]).startswith("2025-03-29T10:47:26")
        ):
            return item
    return None


@pytest.mark.parametrize(
    ("current_orb", "orb_offset", "expected"),
    [
        (0.08, -0.1, "APPLYING"),
        (0.08, 0.1, "SEPARATING"),
        (0.01, -0.1, "EXACT"),
    ],
)
def test_phase_from_local_orb_uses_local_motion(current_orb: float, orb_offset: float, expected: str) -> None:
    jd = 100.0

    def orb_at_jd(value: float) -> float:
        return current_orb + orb_offset * (value - jd)

    assert aps.phase_from_local_orb(current_orb, orb_at_jd, jd) == expected


def test_phase_from_local_orb_does_not_cross_nearby_exact_root() -> None:
    jd = 200.0
    exact_jd = jd + (3.0 / 1440.0)

    def orb_at_jd(value: float) -> float:
        return abs(value - exact_jd) * 24.0

    current_orb = orb_at_jd(jd)
    assert current_orb > aps.EXACT_RESIDUAL_TOLERANCE_DEG
    assert aps.phase_from_local_orb(current_orb, orb_at_jd, jd) == "APPLYING"


def test_multiscale_phase_ignores_noisy_one_second_real_sample() -> None:
    jd = 300.0
    real_ephemeris_samples = {
        -60: 1.176988403383291,
        -15: 1.176979024104412,
        -5: 1.1769783529695133,
        -1: 1.1769763679084804,
        0: 1.1769774266942932,
        1: 1.1769772479417497,
        5: 1.1769752503948894,
        15: 1.176975079578142,
        60: 1.1769652439617744,
    }

    def orb_at_jd(value: float) -> float:
        seconds = int(round((value - jd) * 86400.0))
        return real_ephemeris_samples[seconds]

    current_orb = real_ephemeris_samples[0]
    assert real_ephemeris_samples[1] > real_ephemeris_samples[-1]
    assert real_ephemeris_samples[-5] > current_orb > real_ephemeris_samples[5]
    assert real_ephemeris_samples[-15] > current_orb > real_ephemeris_samples[15]
    assert real_ephemeris_samples[-60] > current_orb > real_ephemeris_samples[60]
    assert aps.phase_from_local_orb(current_orb, orb_at_jd, jd) == "APPLYING"


def test_near_exact_context_phase_regressions_are_applying(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    frame = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    for event_id, (body_a, body_b, aspect) in NEAR_EXACT_CONTEXT_PHASE_REGRESSIONS:
        row = _event_row(frame, event_id)
        item = _context_record(row, body_a, body_b, aspect)
        assert item["phase"] == "APPLYING"


def test_near_exact_solar_eclipse_degree_contact_phase_is_applying(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    event_id, body, aspect, source_eclipse_id = NEAR_EXACT_SOLAR_CONTACT_PHASE_REGRESSION
    frame = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    row = _event_row(frame, event_id)
    item = _solar_contact_record(row, body, aspect, source_eclipse_id)
    assert _parse_utc(row["event_time_utc"]) < _parse_utc(str(item["exact_time_utc"]))
    assert item["phase"] == "APPLYING"


def test_nested_context_phase_matches_independent_local_orb_oracle(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    frame = pd.read_csv(enriched_retrograde_ingress_package["enriched_csv_path"], dtype=str).fillna("")
    cache = aps.PositionCache()
    mismatches = []
    for _, row in frame.iterrows():
        jd = aps.jd_from_datetime(_parse_utc(row["event_time_utc"]))
        for item in json.loads(row["active_context_aspects_json"]):
            expected = _independent_local_phase(
                lambda value, item=item: _independent_context_orb(cache, item["body_a"], item["body_b"], item["aspect"], value),
                jd,
            )
            if item["phase"] != expected:
                mismatches.append((row["event_id"], item["body_a"], item["aspect"], item["body_b"], item["phase"], expected))
        for item in json.loads(row["active_solar_eclipse_degree_contacts_json"]):
            eclipse_longitude = float(item["source_eclipse_tropical_longitude"])
            expected = _independent_local_phase(
                lambda value, item=item, eclipse_longitude=eclipse_longitude: _independent_solar_contact_orb(
                    cache,
                    item["activation_body"],
                    eclipse_longitude,
                    item["aspect"],
                    value,
                ),
                jd,
            )
            if item["phase"] != expected:
                mismatches.append((row["event_id"], item["activation_body"], item["aspect"], item["source_eclipse_id"], item["phase"], expected))
    assert mismatches == []


def test_near_exact_phase_fix_keeps_expected_covid_semantic_diffs(
    enriched_retrograde_ingress_package: dict[str, object],
) -> None:
    baseline = _find_csv_by_sha(
        "all_planet_scan_v2_enriched_2019-11-01_2020-07-31.csv",
        COVID_PHASE_BASELINE_SHA,
    )
    corrected = Path(enriched_retrograde_ingress_package["enriched_csv_path"])
    excluded = {"generated_at_utc", "scanner_version", "raw_csv_sha256", "raw_semantic_sha256"}
    diffs = _canonical_cell_diffs(baseline, corrected, excluded_columns=excluded)
    expected_cells = {
        (event_id, "active_context_aspects_json")
        for event_id, _ in NEAR_EXACT_CONTEXT_PHASE_REGRESSIONS
    }
    expected_cells.add((NEAR_EXACT_SOLAR_CONTACT_PHASE_REGRESSION[0], "active_solar_eclipse_degree_contacts_json"))
    expected_cells.update(
        {
            ("APSV2_27F897B838D8B3E26F49", "Ketu_tropical_longitude"),
            ("APSV2_27F897B838D8B3E26F49", "Ketu_tropical_sign"),
        }
    )
    assert {(event_id, column) for event_id, column, _, _ in diffs} == expected_cells

    baseline_frame = pd.read_csv(baseline, dtype=str).fillna("")
    corrected_frame = pd.read_csv(corrected, dtype=str).fillna("")
    for event_id, (body_a, body_b, aspect) in NEAR_EXACT_CONTEXT_PHASE_REGRESSIONS:
        old_item = _context_record(_event_row(baseline_frame, event_id), body_a, body_b, aspect)
        new_item = _context_record(_event_row(corrected_frame, event_id), body_a, body_b, aspect)
        old_without_phase = {key: value for key, value in old_item.items() if key != "phase"}
        new_without_phase = {key: value for key, value in new_item.items() if key != "phase"}
        assert old_without_phase == new_without_phase
        assert (old_item["phase"], new_item["phase"]) == ("SEPARATING", "APPLYING")

    event_id, body, aspect, source_eclipse_id = NEAR_EXACT_SOLAR_CONTACT_PHASE_REGRESSION
    old_contact = _solar_contact_record(_event_row(baseline_frame, event_id), body, aspect, source_eclipse_id)
    new_contact = _solar_contact_record(_event_row(corrected_frame, event_id), body, aspect, source_eclipse_id)
    assert {key: value for key, value in old_contact.items() if key != "phase"} == {
        key: value for key, value in new_contact.items() if key != "phase"
    }
    assert (old_contact["phase"], new_contact["phase"]) == ("SEPARATING", "APPLYING")


def test_station_adjacent_context_phase_regressions_are_applying(
    enriched_2024_phase_package: dict[str, object],
) -> None:
    frame = pd.read_csv(enriched_2024_phase_package["enriched_csv_path"], dtype=str).fillna("")
    cache = aps.PositionCache()
    for event_id, (body_a, body_b, aspect) in STATION_ADJACENT_CONTEXT_PHASE_REGRESSIONS:
        row = _event_row(frame, event_id)
        item = _context_record(row, body_a, body_b, aspect)
        jd = aps.jd_from_datetime(_parse_utc(row["event_time_utc"]))
        before = _independent_context_orb(cache, body_a, body_b, aspect, jd - 60.0 / 86400.0)
        center = _independent_context_orb(cache, body_a, body_b, aspect, jd)
        after = _independent_context_orb(cache, body_a, body_b, aspect, jd + 60.0 / 86400.0)
        assert before > center > after
        assert item["phase"] == "APPLYING"


def test_station_adjacent_separating_control_remains_separating(
    enriched_2024_phase_package: dict[str, object],
) -> None:
    event_id, (body_a, body_b, aspect) = STATION_ADJACENT_SEPARATING_CONTROL
    frame = pd.read_csv(enriched_2024_phase_package["enriched_csv_path"], dtype=str).fillna("")
    row = _event_row(frame, event_id)
    item = _context_record(row, body_a, body_b, aspect)
    cache = aps.PositionCache()
    jd = aps.jd_from_datetime(_parse_utc(row["event_time_utc"]))
    before = _independent_context_orb(cache, body_a, body_b, aspect, jd - 60.0 / 86400.0)
    center = _independent_context_orb(cache, body_a, body_b, aspect, jd)
    after = _independent_context_orb(cache, body_a, body_b, aspect, jd + 60.0 / 86400.0)
    assert before < center < after
    assert item["phase"] == "SEPARATING"


def test_2024_nested_context_phase_matches_independent_multiscale_oracle(
    enriched_2024_phase_package: dict[str, object],
) -> None:
    frame = pd.read_csv(enriched_2024_phase_package["enriched_csv_path"], dtype=str).fillna("")
    cache = aps.PositionCache()
    mismatches = []
    solar_mismatches = []
    for _, row in frame.iterrows():
        jd = aps.jd_from_datetime(_parse_utc(row["event_time_utc"]))
        for item in json.loads(row["active_context_aspects_json"]):
            expected = _independent_local_phase(
                lambda value, item=item: _independent_context_orb(cache, item["body_a"], item["body_b"], item["aspect"], value),
                jd,
            )
            if item["phase"] != expected:
                mismatches.append((row["event_id"], item["body_a"], item["aspect"], item["body_b"], item["phase"], expected))
        for item in json.loads(row["active_solar_eclipse_degree_contacts_json"]):
            eclipse_longitude = float(item["source_eclipse_tropical_longitude"])
            expected = _independent_local_phase(
                lambda value, item=item, eclipse_longitude=eclipse_longitude: _independent_solar_contact_orb(
                    cache,
                    item["activation_body"],
                    eclipse_longitude,
                    item["aspect"],
                    value,
                ),
                jd,
            )
            if item["phase"] != expected:
                solar_mismatches.append((row["event_id"], item["activation_body"], item["aspect"], item["source_eclipse_id"], item["phase"], expected))
    assert mismatches == []
    assert solar_mismatches == []


def test_2024_phase_fix_changes_only_two_nested_phase_values(
    enriched_2024_phase_package: dict[str, object],
) -> None:
    baseline = _find_csv_by_sha(
        "all_planet_scan_v2_enriched_2024-01-01_2024-12-31.csv",
        YEAR_2024_PHASE_BASELINE_SHA,
    )
    corrected = Path(enriched_2024_phase_package["enriched_csv_path"])
    excluded = {"generated_at_utc", "scanner_version", "raw_csv_sha256", "raw_semantic_sha256"}
    diffs = _canonical_cell_diffs(baseline, corrected, excluded_columns=excluded)
    expected_cells = {
        (event_id, "active_context_aspects_json")
        for event_id, _ in STATION_ADJACENT_CONTEXT_PHASE_REGRESSIONS
    }
    assert {(event_id, column) for event_id, column, _, _ in diffs} == expected_cells

    baseline_frame = pd.read_csv(baseline, dtype=str).fillna("")
    corrected_frame = pd.read_csv(corrected, dtype=str).fillna("")
    for event_id, (body_a, body_b, aspect) in STATION_ADJACENT_CONTEXT_PHASE_REGRESSIONS:
        old_item = _context_record(_event_row(baseline_frame, event_id), body_a, body_b, aspect)
        new_item = _context_record(_event_row(corrected_frame, event_id), body_a, body_b, aspect)
        assert {key: value for key, value in old_item.items() if key != "phase"} == {
            key: value for key, value in new_item.items() if key != "phase"
        }
        assert (old_item["phase"], new_item["phase"]) == ("SEPARATING", "APPLYING")


def test_2024_phase_acceptance_inventory_and_determinism(
    enriched_2024_phase_package: dict[str, object],
    tmp_path: Path,
) -> None:
    frame = pd.read_csv(enriched_2024_phase_package["enriched_csv_path"], dtype=str).fillna("")
    assert len(frame) == 1382
    assert frame["event_type"].value_counts().to_dict() == {
        "ASPECT": 1256,
        "INGRESS": 105,
        "STATION": 17,
        "ECLIPSE": 4,
    }
    assert not frame["event_id"].duplicated().any()
    for _, row in frame.iterrows():
        context = json.loads(row["active_context_aspects_json"])
        contacts = json.loads(row["active_solar_eclipse_degree_contacts_json"])
        assert int(float(row["active_context_aspect_count"])) == len(context)
        for item in context:
            limit = _orb_limit(item["body_a"], item["body_b"])
            assert limit is not None
            assert float(item["orb_degrees"]) <= limit + 1e-9
        if row["event_type"] == "ECLIPSE":
            assert not any({item["body_a"], item["body_b"]} == {"Sun", "Moon"} for item in context)
        for column in FIELD_SUMMARY_COLUMNS:
            assert row[column] != ""

    second = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(date(2024, 1, 1), date(2024, 12, 31), storage_root=tmp_path / "phase_2024_second")
    )
    assert canonical_enriched_hash(enriched_2024_phase_package["enriched_csv_path"]) == canonical_enriched_hash(second["enriched_csv_path"])


def test_lunar_eclipse_context_excludes_intrinsic_sun_moon(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    lunar = frame[frame["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    context = json.loads(lunar["active_context_aspects_json"])
    assert ("Sun", "OPPOSITION", "Moon") not in _context_keys(lunar)
    assert int(lunar["active_context_aspect_count"]) == 4
    assert [(item["body_a"], item["aspect"], item["body_b"]) for item in context] == [
        ("Moon", "TRINE", "Uranus"),
        ("Sun", "SEXTILE", "Uranus"),
        ("Saturn", "SEXTILE", "Uranus"),
        ("Neptune", "CONJUNCTION", "Rahu"),
    ]


def test_solar_eclipse_context_excludes_intrinsic_sun_moon(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    solar = frame[frame["event_label"] == "SOLAR ECLIPSE"].iloc[0]
    context = json.loads(solar["active_context_aspects_json"])
    assert ("Sun", "CONJUNCTION", "Moon") not in _context_keys(solar)
    assert int(solar["active_context_aspect_count"]) == 6
    assert [(item["body_a"], item["aspect"], item["body_b"]) for item in context] == [
        ("Saturn", "SEXTILE", "Uranus"),
        ("Mercury", "CONJUNCTION", "Neptune"),
        ("Venus", "CONJUNCTION", "Neptune"),
        ("Venus", "CONJUNCTION", "Rahu"),
        ("Mars", "TRINE", "Saturn"),
        ("Mars", "SEXTILE", "Uranus"),
    ]


def test_all_eclipse_rows_exclude_intrinsic_syzygy(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    for _, row in frame[frame["event_type"] == "ECLIPSE"].iterrows():
        keys = _context_keys(row)
        assert ("Sun", "CONJUNCTION", "Moon") not in keys
        assert ("Sun", "OPPOSITION", "Moon") not in keys
        assert int(row["active_context_aspect_count"]) == len(keys)


def test_contact_source_padding_does_not_clip_contact_window(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    lunar = frame[frame["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    contact = _mercury_march29_contact(lunar)
    assert contact is not None
    assert not str(contact["window_start_utc"]).startswith("2025-03-14T10:47:26")
    assert _minutes_apart(str(contact["window_start_utc"]), "2025-03-10T13:45:29.434Z") <= 2 / 60
    assert _minutes_apart(str(contact["window_end_utc"]), "2025-03-20T04:59:39.761Z") <= 2 / 60


def test_mercury_contact_present_at_first_event_after_entry(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    row = frame[frame["event_time_utc"].str.startswith("2025-03-10T13:56:15")].iloc[0]
    assert _mercury_march29_contact(row) is not None


def test_mercury_contact_present_on_lunar_eclipse_row(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    lunar = frame[frame["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    contact = _mercury_march29_contact(lunar)
    assert contact is not None
    assert float(contact["current_orb_degrees"]) == pytest.approx(0.524341631, abs=0.002)


def test_mercury_contact_absent_before_true_entry_and_after_exit(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    before = frame[frame["event_time_utc"].str.startswith("2025-03-10T04:47:40")].iloc[0]
    after = frame[frame["event_time_utc"].str.startswith("2025-03-20T05:09:29")].iloc[0]
    assert _mercury_march29_contact(before) is None
    assert _mercury_march29_contact(after) is None


def test_contact_window_id_constant_across_all_active_snapshots(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    ids = {
        _mercury_march29_contact(row)["contact_window_id"]
        for _, row in frame.iterrows()
        if _mercury_march29_contact(row) is not None
    }
    assert len(ids) == 1


def test_continuous_retrograde_window_retains_two_exact_roots(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    lunar = frame[frame["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    contact = _mercury_march29_contact(lunar)
    assert contact is not None
    assert contact["exact_pass_count"] == 2
    assert len(contact["exact_times_utc"]) == 2
    assert _minutes_apart(contact["exact_times_utc"][0], "2025-03-12T09:46:59.280Z") <= 2 / 60
    assert _minutes_apart(contact["exact_times_utc"][1], "2025-03-18T05:32:35.654Z") <= 2 / 60
    assert contact["exact_time_utc"] == contact["exact_times_utc"][0]
    assert contact["closest_approach_time_utc"] == contact["exact_times_utc"][0]
    assert float(contact["minimum_orb_degrees"]) <= 1e-6


def test_multiple_exact_roots_do_not_split_continuous_window(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    contact_ids = {
        _mercury_march29_contact(row)["contact_window_id"]
        for _, row in frame.iterrows()
        if _mercury_march29_contact(row) is not None
    }
    assert len(contact_ids) == 1


def test_contact_metadata_range_independent_for_overlapping_scans(tmp_path: Path) -> None:
    full = pd.read_csv(_generate_acceptance(tmp_path / "full")["csv_path"])
    narrow = pd.read_csv(
        build_all_planet_scan_v2_csv(
            AllPlanetScanV2Config(date(2025, 3, 14), date(2025, 3, 20), storage_root=tmp_path / "narrow")
        )["csv_path"]
    )
    full_lunar = full[full["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    narrow_lunar = narrow[narrow["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    full_contact = _mercury_march29_contact(full_lunar)
    narrow_contact = _mercury_march29_contact(narrow_lunar)
    for field in [
        "contact_window_id",
        "window_start_utc",
        "window_end_utc",
        "exact_times_utc",
        "exact_pass_count",
        "source_eclipse_id",
        "source_eclipse_utc",
        "minimum_orb_degrees",
    ]:
        assert full_contact[field] == narrow_contact[field]


@pytest.mark.parametrize(
    ("longitude", "expected_sign", "expected_nak", "expected_pada"),
    [
        (0.0, "Aries", "Ashwini", 1),
        (30.0, "Taurus", "Krittika", 2),
        (90.0, "Cancer", "Punarvasu", 4),
        (330.0, "Pisces", "Purva Bhadrapada", 4),
    ],
)
def test_exact_boundaries_use_half_open_nakshatra_pada(longitude: float, expected_sign: str, expected_nak: str, expected_pada: int) -> None:
    nak, pada = aps.nakshatra_pada(longitude)
    assert aps.sign_name(longitude) == expected_sign
    assert nak == expected_nak
    assert pada == expected_pada


def test_uranus_sidereal_ingress_reclassifies_pada_after_snap(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    row = frame[frame["event_label"] == "Uranus LAHIRI_SIDEREAL INGRESS Aries TO Taurus"].iloc[0]
    assert float(row["Uranus_sidereal_longitude"]) == pytest.approx(30.0, abs=1e-7)
    assert row["Uranus_sidereal_sign"] == "Taurus"
    assert row["Uranus_nakshatra"] == "Krittika"
    assert int(row["Uranus_pada"]) == 2


def test_all_sidereal_ingress_metadata_uses_snapped_longitude(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"])
    ingress = frame[(frame["event_type"] == "INGRESS") & (frame["ingress_zodiac"] == "LAHIRI_SIDEREAL")]
    for _, row in ingress.iterrows():
        body = row["ingress_body"]
        lon = float(row[f"{body}_sidereal_longitude"])
        nak, pada = aps.nakshatra_pada(lon)
        assert row[f"{body}_sidereal_sign"] == row["ingress_to_sign"]
        assert row[f"{body}_nakshatra"] == nak
        assert int(row[f"{body}_pada"]) == pada


@pytest.mark.parametrize("boundary", [i * (360.0 / 27.0) for i in range(27)])
def test_all_nakshatra_boundaries(boundary: float) -> None:
    exact = aps.nakshatra_pada(boundary)
    after = aps.nakshatra_pada(boundary + 1e-8)
    assert exact == after


@pytest.mark.parametrize("boundary", [i * (360.0 / 108.0) for i in range(108)])
def test_all_pada_boundaries(boundary: float) -> None:
    exact = aps.nakshatra_pada(boundary)
    after = aps.nakshatra_pada(boundary + 1e-8)
    assert exact == after


def test_negative_zero_never_serialized(tmp_path: Path) -> None:
    frame = pd.read_csv(_generate_acceptance(tmp_path)["csv_path"], dtype=str)
    assert not (frame == "-0.0").any().any()


def test_small_negative_nonzero_value_is_preserved() -> None:
    assert aps.csv_number_safe(-1e-12) == -1e-12
    assert str(aps.csv_number_safe(-0.0)) == "0.0"


def test_v2_independent_exact_aspect_validator_acceptance_range(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame = pd.read_csv(result["csv_path"])
    production = frame[frame["event_type"] == "ASPECT"].copy()
    eclipse_times = {_parse_utc(value) for value in frame[frame["event_type"] == "ECLIPSE"]["event_time_utc"]}
    reference = _reference_aspects(ACCEPTANCE_START, ACCEPTANCE_END, eclipse_times)

    unmatched_production = []
    for _, row in production.iterrows():
        row_time = _parse_utc(row["event_time_utc"])
        matched = [
            item
            for item in reference
            if item["pair"] == row["canonical_body_pair"]
            and item["aspect"] == row["aspect_name"]
            and abs((_parse_utc(str(item["utc"])) - row_time).total_seconds()) <= 2.0
        ]
        if not matched:
            unmatched_production.append((row["canonical_body_pair"], row["aspect_name"], row["event_time_utc"]))

    unmatched_reference = []
    for item in reference:
        item_time = _parse_utc(str(item["utc"]))
        matched = production[
            (production["canonical_body_pair"] == item["pair"])
            & (production["aspect_name"] == item["aspect"])
            & (production["event_time_utc"].map(lambda value: abs((_parse_utc(value) - item_time).total_seconds()) <= 2.0))
        ]
        if matched.empty:
            unmatched_reference.append(item)

    assert unmatched_production == []
    assert unmatched_reference == []


def _orb_limit(body_a: str, body_b: str):
    return getattr(aps, "context_orb_limit", aps.context_orb)(body_a, body_b)


@pytest.mark.parametrize(
    ("body_a", "body_b", "expected"),
    [
        ("Moon", "Saturn", 1.0),
        ("Moon", "Jupiter", 1.0),
        ("Moon", "Uranus", 1.0),
        ("Moon", "Rahu", 1.0),
        ("Mercury", "Rahu", 2.0),
        ("Saturn", "Rahu", 2.0),
        ("Saturn", "Uranus", 3.0),
        ("Jupiter", "Pluto", 3.0),
        ("Mercury", "Uranus", 2.0),
        ("Venus", "Pluto", 2.0),
        ("Sun", "Saturn", 1.5),
        ("Mars", "Jupiter", 1.5),
    ],
)
def test_context_orb_limit_categories(body_a: str, body_b: str, expected: float) -> None:
    assert _orb_limit(body_a, body_b) == expected
    assert _orb_limit(body_b, body_a) == expected


@pytest.mark.parametrize(
    ("body_a", "body_b"),
    [
        ("Sun", "Mercury"),
        ("Sun", "Venus"),
        ("Sun", "Mars"),
        ("Mercury", "Venus"),
        ("Mercury", "Mars"),
        ("Venus", "Mars"),
    ],
)
def test_context_orb_limit_rejects_undefined_fast_fast(body_a: str, body_b: str) -> None:
    assert _orb_limit(body_a, body_b) is None
    assert _orb_limit(body_b, body_a) is None


def test_v2_acceptance_context_uses_fixed_orb_limits(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame = pd.read_csv(result["csv_path"])
    lunar = frame[frame["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    lunar_context = json.loads(lunar["active_context_aspects_json"])
    lunar_keys = {(item["body_a"], item["aspect"], item["body_b"]): float(item["orb_degrees"]) for item in lunar_context}
    assert ("Moon", "TRINE", "Uranus") in lunar_keys
    assert ("Sun", "SEXTILE", "Uranus") in lunar_keys
    assert ("Saturn", "SEXTILE", "Uranus") in lunar_keys
    assert ("Sun", "CONJUNCTION", "Saturn") not in lunar_keys
    assert ("Moon", "OPPOSITION", "Saturn") not in lunar_keys

    solar = frame[frame["event_label"] == "SOLAR ECLIPSE"].iloc[0]
    solar_context = json.loads(solar["active_context_aspects_json"])
    for item in solar_context:
        limit = _orb_limit(item["body_a"], item["body_b"])
        assert limit is not None
        assert float(item["orb_degrees"]) <= limit + 1e-9
    solar_keys = {(item["body_a"], item["aspect"], item["body_b"]): float(item["orb_degrees"]) for item in solar_context}
    assert abs(solar_keys[("Saturn", "SEXTILE", "Uranus")] - 0.4591) <= 0.05
    assert abs(solar_keys[("Mars", "TRINE", "Saturn")] - 1.3953) <= 0.05
    assert abs(solar_keys[("Mars", "SEXTILE", "Uranus")] - 1.8544) <= 0.05
    assert abs(solar_keys[("Venus", "CONJUNCTION", "Rahu")] - 1.3946) <= 0.05


def test_v2_acceptance_global_context_json_invariants(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame = pd.read_csv(result["csv_path"])
    for _, row in frame.iterrows():
        context = json.loads(row["active_context_aspects_json"])
        assert int(row["active_context_aspect_count"]) == len(context)
        keys = [(item["body_a"], item["body_b"], item["aspect"]) for item in context]
        assert len(keys) == len(set(keys))
        assert keys == sorted(keys, key=lambda key: (next(item["orb_degrees"] for item in context if (item["body_a"], item["body_b"], item["aspect"]) == key), key[0], key[1], key[2]))
        if row["event_type"] == "ASPECT":
            own_key = (row["body_a"], row["body_b"], row["aspect_name"])
            assert own_key not in keys
        for item in context:
            assert item["body_b"] != "Ketu"
            limit = _orb_limit(item["body_a"], item["body_b"])
            assert limit is not None
            assert float(item["orb_degrees"]) <= limit + 1e-9


@pytest.mark.parametrize("value", [0.0, -0.0, 360.0, -360.0, 720.0, -720.0, 30.0 - 1e-9, 360.0 - 1e-12, -1e-12])
def test_normalize_longitude_invariants(value: float) -> None:
    func = getattr(aps, "normalize_longitude", aps.normalize_degrees)
    normalized = func(value)
    assert 0.0 <= normalized < 360.0
    assert func(normalized) == normalized
    assert str(normalized) != "-0.0"


def test_acceptance_ingress_boundaries_are_canonical(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame = pd.read_csv(result["csv_path"])
    saturn = frame[frame["event_label"] == "Saturn LAHIRI_SIDEREAL INGRESS Aquarius TO Pisces"].iloc[0]
    assert saturn["ingress_to_sign"] == "Pisces"
    assert float(saturn["Saturn_sidereal_longitude"]) == pytest.approx(330.0, abs=1e-7)
    assert saturn["Saturn_sidereal_sign"] == "Pisces"
    neptune = frame[frame["event_label"] == "Neptune TROPICAL INGRESS Pisces TO Aries"].iloc[0]
    assert neptune["ingress_to_sign"] == "Aries"
    assert float(neptune["Neptune_tropical_longitude"]) == pytest.approx(0.0, abs=1e-7)
    assert neptune["Neptune_tropical_sign"] == "Aries"
    sun = frame[frame["event_label"] == "Sun LAHIRI_SIDEREAL INGRESS Pisces TO Aries"].iloc[0]
    assert sun["ingress_to_sign"] == "Aries"
    assert float(sun["Sun_sidereal_longitude"]) == pytest.approx(0.0, abs=1e-7)
    assert sun["Sun_sidereal_sign"] == "Aries"


def test_acceptance_eclipse_neighbours_are_strict_and_external(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame = pd.read_csv(result["csv_path"])
    assert not frame["nearest_previous_eclipse_id"].isna().any()
    assert not frame["nearest_next_eclipse_id"].isna().any()
    for _, row in frame.iterrows():
        event_time = _parse_utc(row["event_time_utc"])
        prev_time = _parse_utc(row["nearest_previous_eclipse_utc"])
        next_time = _parse_utc(row["nearest_next_eclipse_utc"])
        assert prev_time < event_time < next_time
        assert float(row["days_since_previous_eclipse"]) >= 0
        assert float(row["days_until_next_eclipse"]) >= 0
        if row["event_type"] == "ECLIPSE":
            assert row["nearest_previous_eclipse_id"] != row["eclipse_id"]
            assert row["nearest_next_eclipse_id"] != row["eclipse_id"]

    first = frame.iloc[0]
    assert first["nearest_previous_eclipse_utc"].startswith("2024-10-02")
    assert first["nearest_next_eclipse_utc"].startswith("2025-03-14")
    lunar = frame[frame["event_label"] == "LUNAR ECLIPSE"].iloc[0]
    assert lunar["nearest_previous_eclipse_utc"].startswith("2024-10-02")
    assert lunar["nearest_next_eclipse_utc"].startswith("2025-03-29")
    solar = frame[frame["event_label"] == "SOLAR ECLIPSE"].iloc[0]
    assert solar["nearest_previous_eclipse_utc"].startswith("2025-03-14")
    assert solar["nearest_next_eclipse_utc"].startswith("2025-09-07")
    last = frame.iloc[-1]
    assert last["nearest_previous_eclipse_utc"].startswith("2025-03-29")
    assert last["nearest_next_eclipse_utc"].startswith("2025-09-07")


def test_solar_eclipse_degree_contacts_schema_and_dedup(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame = pd.read_csv(result["csv_path"])
    assert "active_solar_eclipse_degree_contacts_json" in frame.columns
    assert "solar_eclipse_degree_activations_json" not in frame.columns
    solar = frame[frame["event_label"] == "SOLAR ECLIPSE"].iloc[0]
    solar_contacts = json.loads(solar["active_solar_eclipse_degree_contacts_json"])
    assert not any(item["activation_body"] == "Moon" and item["aspect"] == "CONJUNCTION" for item in solar_contacts)
    seen_ids = set()
    mercury_ids = set()
    for _, row in frame.iterrows():
        contacts = json.loads(row["active_solar_eclipse_degree_contacts_json"])
        ids = [item["contact_window_id"] for item in contacts]
        assert len(ids) == len(set(ids))
        for item in contacts:
            assert item["activation_body"] in {"Moon", "Mercury", "Venus", "Mars"}
            assert item["aspect"] in {"CONJUNCTION", "SQUARE", "OPPOSITION"}
            assert float(item["current_orb_degrees"]) <= 1.0 + 1e-9
            seen_ids.add(item["contact_window_id"])
            if item["activation_body"] == "Mercury":
                mercury_ids.add(item["contact_window_id"])
    assert seen_ids
    assert mercury_ids


def test_acceptance_direct_lahiri_matches_swiss(tmp_path: Path) -> None:
    result = _generate_acceptance(tmp_path)
    frame = pd.read_csv(result["csv_path"])
    body_ids = {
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
    swe.set_sid_mode(swe.SIDM_LAHIRI)
    max_error = 0.0
    for _, row in frame.iterrows():
        jd = _reference_jd(_parse_utc(row["event_time_utc"]))
        rahu_sid = float(swe.calc_ut(jd, swe.TRUE_NODE, swe.FLG_SWIEPH | swe.FLG_SPEED | swe.FLG_SIDEREAL)[0][0]) % 360.0
        for body in BODIES:
            if body == "Ketu":
                expected = (rahu_sid + 180.0) % 360.0
            else:
                expected = float(swe.calc_ut(jd, body_ids[body], swe.FLG_SWIEPH | swe.FLG_SPEED | swe.FLG_SIDEREAL)[0][0]) % 360.0
            actual = float(row[f"{body}_sidereal_longitude"])
            if row["event_type"] == "INGRESS" and row["ingress_body"] == body and row["ingress_zodiac"] == "LAHIRI_SIDEREAL":
                expected = actual
            error = abs(((actual - expected + 180.0) % 360.0) - 180.0)
            max_error = max(max_error, error)
            assert error <= 1e-7
        assert "lahiri_ayanamsha_degrees" in row.index
        assert float(row["lahiri_ayanamsha_degrees"]) > 0
    assert max_error <= 1e-7


def test_v2_snapshot_contains_all_bodies(tmp_path: Path) -> None:
    result = build_all_planet_scan_v2_csv(
        AllPlanetScanV2Config(date(2025, 3, 29), date(2025, 3, 29), storage_root=tmp_path / "all_planet_scan_v2")
    )
    frame = pd.read_csv(result["csv_path"])
    assert not frame.empty
    for body in BODIES:
        assert f"{body}_tropical_longitude" in frame.columns
        assert f"{body}_sidereal_longitude" in frame.columns
        assert f"{body}_nakshatra" in frame.columns
        assert f"{body}_longitude_speed" in frame.columns


def test_v2_deterministic_canonical_hash(tmp_path: Path) -> None:
    first = build_all_planet_scan_v2_csv(
        AllPlanetScanV2Config(date(2025, 4, 4), date(2025, 4, 8), storage_root=tmp_path / "first")
    )
    second = build_all_planet_scan_v2_csv(
        AllPlanetScanV2Config(date(2025, 4, 4), date(2025, 4, 8), storage_root=tmp_path / "second")
    )
    assert first["canonical_dataset_hash"] == second["canonical_dataset_hash"]
    first_frame = pd.read_csv(first["csv_path"]).drop(columns=["generated_at_utc"])
    second_frame = pd.read_csv(second["csv_path"]).drop(columns=["generated_at_utc"])
    pd.testing.assert_frame_equal(first_frame, second_frame)

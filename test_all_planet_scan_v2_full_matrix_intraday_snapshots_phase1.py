from __future__ import annotations

import csv
import json
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package
from all_planet_scan_v2_full_matrix_actuals import (
    INTRADAY_FAST_BODIES,
    TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL,
    TARGET_SOXX_12PM_CHART_ID,
)
from all_planet_scan_v2_receiver_matrix_actuals import RECEIVER_MATRIX_ACTUALS_COLUMNS


PHASE1_START = date(2026, 5, 15)
PHASE1_END = date(2026, 5, 20)


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


@pytest.fixture(scope="module")
def phase1_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            PHASE1_START,
            PHASE1_END,
            storage_root=tmp_path_factory.mktemp("full_matrix_intraday_phase1"),
        )
    )


@pytest.fixture(scope="module")
def strict_rows(phase1_package: dict[str, object]) -> tuple[list[str], list[dict[str, str]]]:
    return _read_rows(Path(str(phase1_package["full_matrix_target_soxx_12pm_csv_path"])))


def _expected_candidate_utc(trading_date: str) -> str:
    local_dt = datetime.fromisoformat(f"{trading_date}T12:00:00").replace(tzinfo=ZoneInfo("America/New_York"))
    return local_dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _snapshot(row: dict[str, str], column: str) -> dict[str, object]:
    return json.loads(row[column])


def test_strict_export_keeps_one_row_per_trading_date(strict_rows: tuple[list[str], list[dict[str, str]]]) -> None:
    _, rows = strict_rows
    trading_dates = [row["trading_date"] for row in rows]
    assert trading_dates == ["2026-05-15", "2026-05-18", "2026-05-19", "2026-05-20"]
    assert len(trading_dates) == len(set(trading_dates))
    for row in rows:
        assert row["chart_id"] == TARGET_SOXX_12PM_CHART_ID
        assert row["candidate_time_label"] == TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL
        assert row["primary_working_candidate"] == "TRUE"
        assert row["is_trading_day"] == "true"


def test_candidate_datetime_uses_trading_date_and_natal_timestamp_is_separate(
    strict_rows: tuple[list[str], list[dict[str, str]]]
) -> None:
    _, rows = strict_rows
    row = next(item for item in rows if item["trading_date"] == "2026-05-20")
    assert row["candidate_datetime_et"] == "2026-05-20T12:00:00[America/New_York]"
    assert row["candidate_datetime_utc"] == _expected_candidate_utc("2026-05-20")
    assert row["natal_chart_datetime_et"] == "2001-07-10T12:00:00[America/New_York]"
    assert row["natal_chart_datetime_utc"] == "2001-07-10T16:00:00Z"
    assert row["natal_chart_timezone"] == "America/New_York"


def test_snapshot_json_columns_exist_and_have_required_fast_body_fields(
    strict_rows: tuple[list[str], list[dict[str, str]]]
) -> None:
    fields, rows = strict_rows
    snapshot_columns = [
        "snapshot_0930_open_et_json",
        "snapshot_1200_et_json",
        "snapshot_1600_close_et_json",
    ]
    for column in snapshot_columns:
        assert column in fields
    required_body_fields = {
        "sidereal_longitude",
        "sidereal_sign",
        "degree_in_sign",
        "nakshatra",
        "nakshatra_pada",
        "navamsa_sign",
        "speed",
        "retrograde",
    }
    for row in rows:
        assert row["intraday_snapshots_available"] == "true"
        for column in snapshot_columns:
            payload = _snapshot(row, column)
            for body in INTRADAY_FAST_BODIES:
                assert body in payload
                assert required_body_fields <= set(payload[body])


def test_snapshot_times_are_on_the_correct_trading_date(strict_rows: tuple[list[str], list[dict[str, str]]]) -> None:
    _, rows = strict_rows
    rows_by_date = {row["trading_date"]: row for row in rows}
    for trading_date in ["2026-05-15", "2026-05-18", "2026-05-20"]:
        row = rows_by_date[trading_date]
        assert _snapshot(row, "snapshot_0930_open_et_json")["snapshot_time_et"] == f"{trading_date}T09:30:00[America/New_York]"
        assert _snapshot(row, "snapshot_1200_et_json")["snapshot_time_et"] == f"{trading_date}T12:00:00[America/New_York]"
        assert _snapshot(row, "snapshot_1600_close_et_json")["snapshot_time_et"] == f"{trading_date}T16:00:00[America/New_York]"


def test_noon_snapshot_matches_main_fast_body_columns(strict_rows: tuple[list[str], list[dict[str, str]]]) -> None:
    _, rows = strict_rows
    for row in rows:
        noon = _snapshot(row, "snapshot_1200_et_json")
        assert row["snapshot_1200_consistency_pass"] == "TRUE"
        assert json.loads(row["snapshot_1200_consistency_warnings_json"]) == []
        for body in INTRADAY_FAST_BODIES:
            body_snapshot = noon[body]
            assert abs(float(row[f"{body}_sidereal_longitude"]) - float(body_snapshot["sidereal_longitude"])) <= 0.0001
            assert row[f"{body}_sidereal_sign"] == body_snapshot["sidereal_sign"]
            assert abs(float(row[f"{body}_degree_in_sign"]) - float(body_snapshot["degree_in_sign"])) <= 0.0001
            assert row[f"{body}_nakshatra"] == body_snapshot["nakshatra"]
            assert row[f"{body}_nakshatra_pada"] == str(body_snapshot["nakshatra_pada"])
            assert row[f"{body}_navamsa_sign"] == body_snapshot["navamsa_sign"]
            assert abs(float(row[f"{body}_speed"]) - float(body_snapshot["speed"])) <= 0.000001
            assert (row[f"{body}_retrograde"].lower() == "true") == bool(body_snapshot["retrograde"])


def test_snapshots_are_not_copied_placeholders(strict_rows: tuple[list[str], list[dict[str, str]]]) -> None:
    _, rows = strict_rows
    for row in rows:
        open_snapshot = _snapshot(row, "snapshot_0930_open_et_json")
        close_snapshot = _snapshot(row, "snapshot_1600_close_et_json")
        assert any(
            open_snapshot[body]["sidereal_longitude"] != close_snapshot[body]["sidereal_longitude"]
            for body in INTRADAY_FAST_BODIES
        )


def test_moon_change_flags_match_snapshot_comparisons(strict_rows: tuple[list[str], list[dict[str, str]]]) -> None:
    _, rows = strict_rows
    comparisons = [
        ("open_to_close", "snapshot_0930_open_et_json", "snapshot_1600_close_et_json"),
        ("open_to_noon", "snapshot_0930_open_et_json", "snapshot_1200_et_json"),
        ("noon_to_close", "snapshot_1200_et_json", "snapshot_1600_close_et_json"),
    ]
    for row in rows:
        for suffix, first_column, second_column in comparisons:
            first = _snapshot(row, first_column)
            second = _snapshot(row, second_column)
            assert row[f"moon_changed_sign_{suffix}"] == str(first["Moon"]["sidereal_sign"] != second["Moon"]["sidereal_sign"]).lower()
            assert row[f"moon_changed_nakshatra_{suffix}"] == str(first["Moon"]["nakshatra"] != second["Moon"]["nakshatra"]).lower()
            assert row[f"moon_changed_pada_{suffix}"] == str(first["Moon"]["nakshatra_pada"] != second["Moon"]["nakshatra_pada"]).lower()


def test_intraday_change_count_matches_open_to_close_snapshot_comparisons(
    strict_rows: tuple[list[str], list[dict[str, str]]]
) -> None:
    _, rows = strict_rows
    for row in rows:
        open_snapshot = _snapshot(row, "snapshot_0930_open_et_json")
        close_snapshot = _snapshot(row, "snapshot_1600_close_et_json")
        expected = 0
        for body in INTRADAY_FAST_BODIES:
            expected += int(open_snapshot[body]["sidereal_sign"] != close_snapshot[body]["sidereal_sign"])
            expected += int(open_snapshot[body]["nakshatra"] != close_snapshot[body]["nakshatra"])
            expected += int(open_snapshot[body]["nakshatra_pada"] != close_snapshot[body]["nakshatra_pada"])
        assert row["intraday_fast_snapshot_change_count"] == str(expected)


def test_existing_receiver_matrix_actuals_export_does_not_gain_snapshot_columns(phase1_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(phase1_package["receiver_matrix_actuals_csv_path"])))
    assert rows
    assert fields == RECEIVER_MATRIX_ACTUALS_COLUMNS
    assert "snapshot_1200_et_json" not in fields

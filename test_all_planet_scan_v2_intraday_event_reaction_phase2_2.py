from __future__ import annotations

from collections import Counter
from datetime import date, datetime, time, timedelta
import json
from pathlib import Path

import pandas as pd
import pytest

from all_planet_scan_v2_intraday_event_reaction import (
    ET,
    audit_reaction_path_coverage,
    load_soxx_intraday_ohlcv_csv,
)
from test_all_planet_scan_v2_intraday_event_reaction_phase2 import (
    FIXTURES_ROOT,
    JULY_PRICE,
    july_phase2_result,
    july_rows,
)


PHASE2_1_OUTPUT = (
    FIXTURES_ROOT
    / "analysis/soxx_jul13_17_2026_intraday_event_reaction_phase2_1"
    / "all_planet_scan_v2_intraday_event_reaction_TARGET_SOXX_2026-07-13_2026-07-17.csv"
)
KNOWN_GAP_ID = "GAP_20260715_0605_0610"
KNOWN_GAP_START = datetime(2026, 7, 15, 6, 5, tzinfo=ET)
KNOWN_GAP_END = datetime(2026, 7, 15, 6, 10, tzinfo=ET)
HORIZON_MINUTES = {"5m": 5, "15m": 15, "30m": 30, "60m": 60}
REACTION_RETURN_COLUMNS = (
    "return_event_to_5m_pct",
    "return_event_to_15m_pct",
    "return_event_to_30m_pct",
    "return_event_to_60m_pct",
    "return_event_to_close_pct",
    "return_event_to_next_open_pct",
)


def _ceil_to_five_minutes(value: datetime) -> datetime:
    midnight = datetime.combine(value.date(), time(0, 0), ET)
    elapsed = (value - midnight).total_seconds() / 60.0
    bucket = int(-(-elapsed // 5)) * 5
    return midnight + timedelta(minutes=bucket)


def _reference_expected_bar_starts(
    path_start: datetime,
    path_end: datetime,
) -> set[datetime]:
    expected: set[datetime] = set()
    cursor = _ceil_to_five_minutes(path_start)
    while cursor < path_end:
        expected.add(cursor)
        cursor += timedelta(minutes=5)
    return expected


def _reference_gap_impact(
    rows: pd.DataFrame,
    actual_bar_starts: set[datetime],
) -> tuple[dict[str, int], dict[str, list[dict[str, str]]]]:
    counts: dict[str, int] = {}
    affected: dict[str, list[dict[str, str]]] = {}
    for horizon, minutes in {**HORIZON_MINUTES, "to_close": None}.items():
        matches: list[dict[str, str]] = []
        for _, row in rows.iterrows():
            path_start = datetime.fromisoformat(row["event_cluster_start_et"]).astimezone(ET)
            if horizon == "to_close":
                path_end = datetime.combine(
                    date.fromisoformat(row["target_trading_date"]), time(16, 0), ET
                )
                if path_start >= path_end:
                    continue
            else:
                assert minutes is not None
                path_end = path_start + timedelta(minutes=minutes)
            expected = _reference_expected_bar_starts(path_start, path_end)
            missing = expected - actual_bar_starts
            gap_missing = {
                stamp
                for stamp in missing
                if KNOWN_GAP_START <= stamp < KNOWN_GAP_END
            }
            overlaps = KNOWN_GAP_START < path_end and KNOWN_GAP_END > path_start
            if gap_missing and overlaps:
                matches.append(
                    {
                        "event_cluster_id": row["event_cluster_id"],
                        "path_start_et": path_start.isoformat(),
                        "path_end_et": path_end.isoformat(),
                    }
                )
        counts[horizon] = len(matches)
        affected[horizon] = matches
    return counts, affected


def _production_gap_counts(rows: pd.DataFrame) -> dict[str, int]:
    result: dict[str, int] = {}
    for horizon in (*HORIZON_MINUTES, "to_close"):
        column = f"reaction_path_gap_ids_{horizon}_json"
        result[horizon] = sum(
            KNOWN_GAP_ID in json.loads(value) for value in rows[column]
        )
    return result


def _path_summary(result: dict[str, object]) -> dict[str, object]:
    return json.loads(
        Path(result["path_coverage_summary_path"]).read_text(encoding="utf-8")
    )


def test_yahoo_fixture_uses_bar_start_timestamp_semantics(
    july_rows: pd.DataFrame,
) -> None:
    assert set(july_rows["bar_timestamp_semantics"]) == {"BAR_START"}
    assert set(july_rows["source_supported_market_phases_json"]) == {
        '["AFTER_HOURS","PREMARKET","REGULAR_SESSION"]'
    }
    assert july_rows["price_before_event_bar_start_et"].ne("").all()
    assert july_rows["price_before_event_bar_end_et"].ne("").all()


def test_known_july_gap_has_exact_deterministic_provenance(
    july_phase2_result: dict[str, object],
) -> None:
    validation = pd.read_csv(
        july_phase2_result["price_validation_path"],
        dtype=str,
        keep_default_na=False,
    )
    july15 = validation[validation["trading_date"] == "2026-07-15"].iloc[0]
    gaps = json.loads(july15["input_interval_gaps_json"])
    assert len(gaps) == 1
    assert gaps[0] == {
        "detection_method": "EXPECTED_TIMESTAMP_SET_DIFFERENCE",
        "expected_bar_count": 1,
        "gap_end_et": "2026-07-15T06:10:00-04:00",
        "gap_id": KNOWN_GAP_ID,
        "gap_start_et": "2026-07-15T06:05:00-04:00",
        "market_phase": "PREMARKET",
        "missing_bar_count": 1,
        "observed_bar_count": 0,
        "regular_or_extended_hours": "EXTENDED_HOURS",
        "source_supported_phase": True,
        "trading_date": "2026-07-15",
    }


def test_independent_timestamp_oracle_matches_frozen_gap_impact(
    july_rows: pd.DataFrame,
) -> None:
    price, _ = load_soxx_intraday_ohlcv_csv(JULY_PRICE)
    actual = {
        value.to_pydatetime().replace(microsecond=0)
        for value in price["timestamp_et"]
    }
    expected_counts, affected = _reference_gap_impact(july_rows, actual)
    frozen = {"5m": 0, "15m": 0, "30m": 0, "60m": 1, "to_close": 12}
    assert expected_counts == frozen, json.dumps(affected, indent=2, sort_keys=True)
    assert _production_gap_counts(july_rows) == frozen


def test_named_gap_never_leaks_to_another_date(
    july_rows: pd.DataFrame,
) -> None:
    other_dates = july_rows[
        july_rows["target_trading_date"].isin(
            ["2026-07-13", "2026-07-14", "2026-07-16", "2026-07-17"]
        )
    ]
    for horizon in (*HORIZON_MINUTES, "to_close"):
        assert all(
            KNOWN_GAP_ID not in json.loads(value)
            for value in other_dates[f"reaction_path_gap_ids_{horizon}_json"]
        )


def test_july_15_crossing_path_keeps_endpoint_but_nulls_path_statistics(
    july_rows: pd.DataFrame,
) -> None:
    crossing = july_rows[
        july_rows["event_cluster_start_et"] == "2026-07-15T05:34:00-04:00"
    ].iloc[0]
    assert crossing["reaction_path_status_60m"] == "INCOMPLETE"
    assert json.loads(crossing["reaction_path_reason_codes_60m_json"]) == [
        "KNOWN_SOURCE_GAP"
    ]
    assert json.loads(crossing["reaction_path_gap_ids_60m_json"]) == [KNOWN_GAP_ID]
    assert crossing["return_event_to_60m_pct"] != ""
    assert crossing["MFE_60m_pct"] == ""
    assert crossing["MAE_60m_pct"] == ""


def test_complete_real_paths_before_and_after_gap_remain_complete() -> None:
    price, metadata = load_soxx_intraday_ohlcv_csv(JULY_PRICE)
    actual = {
        value.to_pydatetime().replace(microsecond=0)
        for value in price["timestamp_et"]
    }
    common = {
        "event_cluster_id": "TEST_REAL_PATH",
        "reaction_horizon": "15m",
        "bar_interval_minutes": 5,
        "bar_timestamp_semantics": "BAR_START",
        "actual_bar_timestamps": actual,
        "expected_market_schedule": {"2026-07-15"},
        "source_supported_market_phases": {
            "PREMARKET",
            "REGULAR_SESSION",
            "AFTER_HOURS",
        },
        "source_coverage_start_et": datetime.fromisoformat(
            str(metadata["first_available_bar_et"])
        ),
        "source_coverage_end_et": datetime.fromisoformat(
            str(metadata["last_available_bar_et"])
        )
        + timedelta(minutes=5),
        "known_source_gaps": [
            {
                "gap_id": KNOWN_GAP_ID,
                "gap_start_et": KNOWN_GAP_START.isoformat(),
                "gap_end_et": KNOWN_GAP_END.isoformat(),
            }
        ],
        "session_status": "COMPLETE_SESSION",
        "endpoint_available": True,
        "endpoint_return_available": True,
    }
    before = audit_reaction_path_coverage(
        path_start_et=datetime(2026, 7, 15, 4, 30, tzinfo=ET),
        path_end_et=datetime(2026, 7, 15, 4, 45, tzinfo=ET),
        **common,
    )
    after = audit_reaction_path_coverage(
        path_start_et=datetime(2026, 7, 15, 6, 15, tzinfo=ET),
        path_end_et=datetime(2026, 7, 15, 6, 30, tzinfo=ET),
        **common,
    )
    assert before["status"] == after["status"] == "COMPLETE"


def test_partial_cutoff_weekend_and_unsupported_hours_are_not_source_gaps(
    july_rows: pd.DataFrame,
) -> None:
    july17 = july_rows[july_rows["target_trading_date"] == "2026-07-17"]
    reason_codes = Counter()
    for value in july17["reaction_path_coverage_json"]:
        for item in json.loads(value):
            reason_codes.update(item["reason_codes"])
            assert KNOWN_GAP_ID not in item["gap_ids"]
    assert reason_codes["PARTIAL_SESSION_CUTOFF"] > 0
    assert reason_codes["SOURCE_COVERAGE_ENDED"] > 0

    monday = july_rows[july_rows["target_trading_date"] == "2026-07-13"]
    monday_reasons = {
        reason
        for value in monday["reaction_path_coverage_json"]
        for item in json.loads(value)
        for reason in item["reason_codes"]
    }
    assert "MARKET_CLOSED_INTERVAL" in monday_reasons
    assert "UNSUPPORTED_SOURCE_PHASE" in monday_reasons


def test_path_summary_counts_rows_and_windows_independently(
    july_phase2_result: dict[str, object],
    july_rows: pd.DataFrame,
) -> None:
    summary = _path_summary(july_phase2_result)
    audit = pd.read_csv(
        july_phase2_result["path_coverage_audit_path"],
        dtype=str,
        keep_default_na=False,
    )
    assert int(summary["total_event_rows"]) == len(july_rows) == 146
    assert int(summary["total_horizon_windows"]) == len(audit) == 146 * 6
    assert int(summary["unique_rows_with_any_incomplete_path"]) <= len(july_rows)
    assert int(summary["horizon_windows_by_gap_id"][KNOWN_GAP_ID]) == 13
    assert int(summary["unique_rows_by_gap_id"][KNOWN_GAP_ID]) == 12


def test_reaction_returns_are_numerically_unchanged_from_phase2_1(
    july_rows: pd.DataFrame,
) -> None:
    baseline = pd.read_csv(PHASE2_1_OUTPUT, dtype=str, keep_default_na=False)
    merged = baseline[["event_cluster_id", *REACTION_RETURN_COLUMNS]].merge(
        july_rows[["event_cluster_id", *REACTION_RETURN_COLUMNS]],
        on="event_cluster_id",
        suffixes=("_before", "_after"),
        validate="one_to_one",
    )
    assert len(merged) == len(baseline) == len(july_rows) == 146
    for column in REACTION_RETURN_COLUMNS:
        assert (
            merged[f"{column}_before"] == merged[f"{column}_after"]
        ).all(), column


def test_certified_phase2_1_counts_and_price_provenance_remain(
    july_phase2_result: dict[str, object],
    july_rows: pd.DataFrame,
) -> None:
    engine_summary = json.loads(
        Path(july_phase2_result["intraday_engine_summary_path"]).read_text(
            encoding="utf-8"
        )
    )
    assert len(july_rows) == 146
    assert set(july_rows["event_tn_candidate_search_count"]) == {"168"}
    assert engine_summary["tt_exact_event_count"] == 25
    assert engine_summary["tn_exact_event_count"] == 37
    assert july_rows["price_before_event_actual"].ne("").all()
    assert july_rows["price_before_event_timestamp_et"].ne("").all()
    assert july_rows["price_before_event_source"].ne("").all()


def test_daily_conditional_branch_is_explicit_and_july17_transitions(
    july_phase2_result: dict[str, object],
) -> None:
    summary = pd.read_csv(
        july_phase2_result["daily_opening_branch_summary_path"],
        dtype=str,
        keep_default_na=False,
    ).set_index("trading_date")
    assert summary["conditional_event_branch"].ne("").all()
    assert summary["first_qualifying_event_status"].ne("").all()
    assert summary["conditional_event_branch_evidence_status"].ne("").all()
    july17 = summary.loc["2026-07-17"]
    assert july17["opening_branch"] == "GAP_DOWN_CONTINUATION_CANDIDATE"
    assert july17["final_bar_fight_type"] == "GAP_DOWN_REVERSAL"
    assert july17["branch_transition_detected"] == "true"
    assert july17["branch_transition_from"] == "GAP_DOWN_CONTINUATION_CANDIDATE"
    assert july17["branch_transition_to"] == "GAP_DOWN_REVERSAL"


def test_opening_branches_remain_frozen(
    july_phase2_result: dict[str, object],
) -> None:
    summary = pd.read_csv(
        july_phase2_result["daily_opening_branch_summary_path"],
        dtype=str,
        keep_default_na=False,
    ).set_index("trading_date")
    assert summary["opening_branch"].to_dict() == {
        "2026-07-13": "GAP_DOWN_CONTINUATION_CANDIDATE",
        "2026-07-14": "GAP_UP_FADE_CANDIDATE",
        "2026-07-15": "NO_GAP_BEAR_CONTROL",
        "2026-07-16": "GAP_DOWN_CONTINUATION_CANDIDATE",
        "2026-07-17": "GAP_DOWN_CONTINUATION_CANDIDATE",
    }


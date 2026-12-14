from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json

import pandas as pd
import pytest

from all_planet_scan_v2_intraday_event_reaction import (
    ET,
    EXACT_RESIDUAL_TOLERANCE_DEG,
    NULL_MINIMUM_FOR_DIRECTIONAL_CLAIM,
    _completed_close_at,
    load_soxx_intraday_ohlcv_csv,
    solve_circular_aspect_exact_roots,
)
from test_all_planet_scan_v2_intraday_event_reaction_phase2 import (
    JULY_PRICE,
    july_phase2_result,
    july_rows,
)


def _linear_relative(
    start: datetime,
    end: datetime,
    left: float,
    right: float,
):
    def value_at(moment: datetime) -> float:
        progress = (moment - start).total_seconds() / (end - start).total_seconds()
        return (left + (right - left) * progress) % 360.0

    return value_at


@pytest.mark.parametrize(
    ("left", "right", "target"),
    (
        (359.0, 361.0, 0.0),
        (179.0, 181.0, 180.0),
        (181.0, 179.0, 180.0),
        (59.0, 61.0, 60.0),
        (301.0, 299.0, 60.0),
    ),
)
def test_signed_unwrapped_solver_handles_circular_exactness(
    left: float,
    right: float,
    target: float,
) -> None:
    start = datetime(2026, 7, 13, tzinfo=timezone.utc)
    end = start + timedelta(minutes=10)
    roots = solve_circular_aspect_exact_roots(
        start,
        end,
        _linear_relative(start, end, left, right),
        target,
    )
    assert len(roots) == 1
    assert roots[0]["exact_solver_status"] == "EXACT_ROOT_VERIFIED"
    assert float(roots[0]["exact_residual_deg"]) <= EXACT_RESIDUAL_TOLERANCE_DEG


def test_station_near_miss_does_not_create_false_exactness() -> None:
    start = datetime(2026, 7, 13, tzinfo=timezone.utc)
    end = start + timedelta(minutes=10)

    def near_miss(moment: datetime) -> float:
        offset = (moment - (start + timedelta(minutes=5))).total_seconds() / 300.0
        return 0.2 + offset * offset

    assert solve_circular_aspect_exact_roots(start, end, near_miss, 0.0) == []


def test_retrograde_style_multiple_passes_remain_distinct() -> None:
    start = datetime(2026, 7, 13, tzinfo=timezone.utc)
    middle = start + timedelta(minutes=10)
    end = middle + timedelta(minutes=10)
    first = solve_circular_aspect_exact_roots(
        start, middle, _linear_relative(start, middle, 1.0, -1.0), 0.0
    )
    second = solve_circular_aspect_exact_roots(
        middle, end, _linear_relative(middle, end, -1.0, 1.0), 0.0
    )
    assert len(first) == len(second) == 1
    assert first[0]["datetime"] != second[0]["datetime"]


def test_frozen_july_exactness_cases_are_explicitly_resolved(
    july_phase2_result: dict[str, object],
) -> None:
    audit = pd.read_csv(
        july_phase2_result["exact_event_solver_audit_path"],
        dtype=str,
        keep_default_na=False,
    )
    assert len(audit) == 11
    assert set(audit["event_status"]) == {"EXACT_EVENT_EMITTED"}
    assert audit["aspect_pass_id"].is_unique
    for _, row in audit.iterrows():
        entry = datetime.fromisoformat(row["entry_time_et"])
        exact = datetime.fromisoformat(row["exact_time_et"])
        exit_time = datetime.fromisoformat(row["exit_time_et"])
        assert entry < exact < exit_time
        assert float(row["minimum_residual_deg"]) <= EXACT_RESIDUAL_TOLERANCE_DEG


def test_price_before_event_is_the_displayed_reaction_denominator(
    july_rows: pd.DataFrame,
) -> None:
    price, metadata = load_soxx_intraday_ohlcv_csv(JULY_PRICE)
    granularity = int(metadata["price_granularity_minutes"])
    assert (july_rows["price_before_event"] == july_rows["price_before_event_actual"]).all()
    sample = july_rows[
        july_rows["return_event_to_30m_pct"].ne("")
        & july_rows["price_before_event_actual"].ne("")
    ].head(20)
    assert len(sample) > 0
    for _, row in sample.iterrows():
        event_dt = datetime.fromisoformat(row["event_cluster_start_et"]).astimezone(ET)
        endpoint = _completed_close_at(
            price, event_dt + timedelta(minutes=30), granularity
        )
        assert endpoint is not None
        expected = (endpoint / float(row["price_before_event_actual"]) - 1.0) * 100.0
        assert float(row["return_event_to_30m_pct"]) == pytest.approx(
            expected, abs=1e-9
        )


def test_extended_hours_price_provenance_is_populated(
    july_rows: pd.DataFrame,
) -> None:
    premarket = july_rows[july_rows["price_before_event_source"] == "PREMARKET_BAR"]
    after_hours = july_rows[
        july_rows["price_before_event_source"] == "AFTER_HOURS_BAR"
    ]
    assert len(premarket) > 0
    assert len(after_hours) > 0
    assert premarket["price_before_event_actual"].ne("").all()
    assert after_hours["price_before_event_actual"].ne("").all()
    assert premarket["price_before_event_timestamp_et"].ne("").all()
    assert after_hours["price_before_event_timestamp_et"].ne("").all()


def test_july_15_missing_bar_and_incomplete_paths_are_surfaced(
    july_phase2_result: dict[str, object],
    july_rows: pd.DataFrame,
) -> None:
    validation = pd.read_csv(
        july_phase2_result["price_validation_path"],
        dtype=str,
        keep_default_na=False,
    )
    july15 = validation[validation["trading_date"] == "2026-07-15"].iloc[0]
    assert july15["input_interval_gap_count"] == "1"
    gaps = json.loads(july15["input_interval_gaps_json"])
    assert len(gaps) == 1
    assert gaps[0]["gap_id"] == "GAP_20260715_0605_0610"
    assert gaps[0]["gap_start_et"] == "2026-07-15T06:05:00-04:00"
    assert gaps[0]["gap_end_et"] == "2026-07-15T06:10:00-04:00"
    assert gaps[0]["market_phase"] == "PREMARKET"
    assert gaps[0]["source_supported_phase"] is True
    assert gaps[0]["missing_bar_count"] == 1
    crossing = july_rows[
        july_rows["event_cluster_start_et"].eq("2026-07-15T05:34:00-04:00")
    ].iloc[0]
    assert crossing["reaction_path_complete_60m"] == "false"
    assert crossing["reaction_path_status"] == "INCOMPLETE_INTERNAL_BARS"
    assert crossing["MFE_60m_pct"] == ""
    assert crossing["MAE_60m_pct"] == ""


def test_underpowered_nulls_cannot_receive_excess_confidence(
    july_rows: pd.DataFrame,
) -> None:
    under_ten = july_rows[
        pd.to_numeric(july_rows["null_sample_obtained"], errors="coerce").fillna(0)
        < 10
    ]
    assert set(under_ten["first_punch_confidence"]) == {"NONE"}
    under_directional = july_rows[
        pd.to_numeric(july_rows["null_sample_obtained"], errors="coerce").fillna(0)
        < NULL_MINIMUM_FOR_DIRECTIONAL_CLAIM
    ]
    assert set(under_directional["first_punch_confidence"]) <= {"NONE", "LOW"}


def test_opening_branch_summary_uses_frozen_market_mapping(
    july_phase2_result: dict[str, object],
) -> None:
    summary = pd.read_csv(
        july_phase2_result["daily_opening_branch_summary_path"],
        dtype=str,
        keep_default_na=False,
    ).set_index("trading_date")
    assert summary.loc["2026-07-13", "opening_branch"] == (
        "GAP_DOWN_CONTINUATION_CANDIDATE"
    )
    assert summary.loc["2026-07-14", "opening_branch"] == "GAP_UP_FADE_CANDIDATE"
    assert summary.loc["2026-07-15", "opening_branch"] == "NO_GAP_BEAR_CONTROL"
    assert summary.loc["2026-07-16", "opening_branch"] == (
        "GAP_DOWN_CONTINUATION_CANDIDATE"
    )
    assert summary.loc["2026-07-17", "opening_branch"] == (
        "GAP_DOWN_CONTINUATION_CANDIDATE"
    )
    assert {
        datetime.fromisoformat(value).strftime("%H:%M")
        for value in summary["opening_control_checkpoint_et"]
    } == {"09:45"}


def test_opening_and_conditional_fields_have_when_known_provenance(
    july_rows: pd.DataFrame,
) -> None:
    allowed_conditional = {
        "BULL_CONTINUATION",
        "FAILED_RALLY_BEAR_FLIP",
        "BEAR_CONTINUATION",
        "CAPITULATION_BULL_REVERSAL",
        "FAILED_BULL_PUNCH",
        "FAILED_BEAR_PUNCH",
        "NO_CONFIRMED_EVENT_EDGE",
    }
    assert set(july_rows["conditional_event_branch"]) <= allowed_conditional
    for encoded in july_rows["when_known_json"]:
        tags = json.loads(encoded)
        assert tags["premarket_label"] == "PRE_OPEN"
        assert tags["official_gap_label"] == "AT_OPEN_0930"
        assert tags["opening_branch"] == "AT_0945_OR_EQUIVALENT"
        assert tags["conditional_event_branch"] == "PLUS_60M"


def test_same_five_minute_bar_ambiguity_has_no_confidence(
    july_rows: pd.DataFrame,
) -> None:
    ambiguous = july_rows[july_rows["same_bar_control_flip_ambiguity"] == "true"]
    assert (ambiguous["first_punch_confidence"] == "NONE").all()

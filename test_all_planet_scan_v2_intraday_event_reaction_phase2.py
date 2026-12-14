from __future__ import annotations

from datetime import date, datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path

import pandas as pd
import pytest

from all_planet_scan_v2 import BODIES
from all_planet_scan_v2_intraday_event_reaction import (
    INTRADAY_EVENT_REACTION_SCHEMA,
    INTRADAY_EVENT_REACTION_VERSION,
    TARGET_CHART_ID,
    build_intraday_event_reaction_export,
    load_soxx_intraday_ohlcv_csv,
)


PROJECT_ROOT = Path(__file__).resolve().parent
FIXTURES_ROOT = Path(os.environ.get("APS_FIXTURES_ROOT", PROJECT_ROOT))
JULY_FULL_MATRIX = (
    FIXTURES_ROOT
    / "storage/all_planet_scan_v2/APSV2_711781FAF695444E9FF63B9B07813B6F"
    / "all_planet_scan_v2_full_matrix_TARGET_SOXX_12PM_2026-07-10_2026-07-31.csv"
)
JULY_RULE_ANALYSIS = (
    FIXTURES_ROOT
    / "storage/all_planet_scan_v2/APSV2_711781FAF695444E9FF63B9B07813B6F"
    / "all_planet_scan_v2_receiver_matrix_actuals_2026-07-10_2026-07-31.csv"
)
JULY_PRICE = (
    FIXTURES_ROOT
    / "analysis/soxx_jul13_17_2026_bar_control/inputs"
    / "SOXX_5m_extended_2026-07-10_2026-07-17.csv"
)


def _sha(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


@pytest.fixture(scope="session")
def july_phase2_result(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    assert JULY_FULL_MATRIX.exists(), "Supplied July strict full-matrix fixture is missing."
    assert JULY_RULE_ANALYSIS.exists(), "Supplied July rule-analysis fixture is missing."
    assert JULY_PRICE.exists(), "Supplied real July intraday fixture is missing."
    root = tmp_path_factory.mktemp("aps_intraday_phase2")
    full_hash_before = _sha(JULY_FULL_MATRIX)
    rule_hash_before = _sha(JULY_RULE_ANALYSIS)
    progress_events: list[dict[str, object]] = []
    result = build_intraday_event_reaction_export(
        full_matrix_csv_path=JULY_FULL_MATRIX,
        intraday_price_csv_path=JULY_PRICE,
        output_csv_path=root
        / "all_planet_scan_v2_intraday_event_reaction_TARGET_SOXX_2026-07-13_2026-07-17.csv",
        internal_audit_dir=root / "audit",
        scan_start_date=date(2026, 7, 13),
        scan_end_date=date(2026, 7, 17),
        progress_callback=progress_events.append,
    )
    result["_test_progress_events"] = progress_events
    assert _sha(JULY_FULL_MATRIX) == full_hash_before
    assert _sha(JULY_RULE_ANALYSIS) == rule_hash_before
    return result


@pytest.fixture(scope="session")
def july_rows(july_phase2_result: dict[str, object]) -> pd.DataFrame:
    return pd.read_csv(
        july_phase2_result["intraday_event_reaction_csv_path"],
        dtype=str,
        keep_default_na=False,
    )


def test_schema_and_real_price_loader() -> None:
    assert INTRADAY_EVENT_REACTION_SCHEMA == "APS_INTRADAY_EVENT_REACTION_V0_1"
    assert INTRADAY_EVENT_REACTION_VERSION == "1.0.0"
    frame, metadata = load_soxx_intraday_ohlcv_csv(JULY_PRICE)
    assert metadata["price_granularity_minutes"] == 5
    assert metadata["price_timezone_normalized"] == "America/New_York"
    assert not frame["timestamp_et"].duplicated().any()
    assert (frame["high"] >= frame[["open", "close"]].max(axis=1)).all()
    assert (frame["low"] <= frame[["open", "close"]].min(axis=1)).all()


def test_one_row_per_unique_event_cluster(july_rows: pd.DataFrame) -> None:
    assert len(july_rows) > 0
    assert july_rows["event_cluster_id"].is_unique
    assert set(july_rows["target_trading_date"]) == {
        "2026-07-13",
        "2026-07-14",
        "2026-07-15",
        "2026-07-16",
        "2026-07-17",
    }
    assert set(july_rows["chart_id"]) == {TARGET_CHART_ID}


def test_every_cluster_has_complete_event_time_receiver_matrix(
    july_rows: pd.DataFrame,
) -> None:
    assert set(july_rows["event_tn_candidate_search_count"]) == {"168"}
    required = {
        "event_all_active_tn_hits_json",
        "event_top_receiver_body",
        "event_top_receiver_target",
        "event_top_receiver_category",
        "event_top_receiver_orb",
        "event_receiver_hit_count",
    }
    assert required <= set(july_rows.columns)
    for _, row in july_rows.iterrows():
        hits = json.loads(row["event_all_active_tn_hits_json"])
        assert isinstance(hits, list)
        assert int(row["event_receiver_hit_count"]) == len(hits)


def test_event_time_state_is_not_noon_copy(july_rows: pd.DataFrame) -> None:
    assert "receiver_matrix_class" not in july_rows.columns
    assert "sequence_stage" not in july_rows.columns
    assert {
        "event_receiver_matrix_class",
        "event_sequence_stage",
        "daily_1200_receiver_matrix_class",
        "daily_1200_sequence_stage",
    } <= set(july_rows.columns)
    provenance = [
        json.loads(value) for value in july_rows["event_field_provenance_json"]
    ]
    assert all(
        value["event_receiver_matrix_class"] == "EVENT_TIME_RECOMPUTED"
        and value["event_sequence_stage"] == "EVENT_TIME_RECOMPUTED"
        and value["daily_1200_receiver_matrix_class"] == "DAILY_1200_CONTEXT"
        for value in provenance
    )
    assert (
        july_rows["event_receiver_matrix_class"]
        != july_rows["daily_1200_receiver_matrix_class"]
    ).any()


def test_all_classical_and_outer_bodies_are_recomputed(
    july_rows: pd.DataFrame,
) -> None:
    for payload in july_rows["event_all_graha_state_json"]:
        state = json.loads(payload)
        assert set(state) == set(BODIES)
        assert {
            body for body, details in state.items() if details["classical_or_outer_overlay"] == "OUTER_OVERLAY"
        } == {"Uranus", "Neptune", "Pluto"}
    assert set(july_rows["tt_node_axis_coverage_status"]) == {
        "TT_NODE_AXIS_DEDUPED_VIA_RAHU"
    }


def test_event_sequence_and_receiver_class_have_no_price_lookahead(
    july_rows: pd.DataFrame,
) -> None:
    assert set(july_rows["event_sequence_stage"]) <= {
        "LOADING",
        "ACTIVATED",
        "RELEASING",
        "INACTIVE",
        "UNKNOWN_UNSUPPORTED",
    }
    for value in july_rows["when_known_json"]:
        tags = json.loads(value)
        assert tags["event_receiver_matrix_class"] == "EVENT_TIME"
        assert tags["event_sequence_stage"] == "EVENT_TIME"
        assert tags["controller_before_event"] == "PRE_EVENT"
        assert tags["return_event_to_60m_pct"] == "PLUS_60M"


def test_price_validation_and_partial_session_nulls(
    july_phase2_result: dict[str, object],
    july_rows: pd.DataFrame,
) -> None:
    validation = pd.read_csv(
        july_phase2_result["price_validation_path"],
        dtype=str,
        keep_default_na=False,
    )
    complete = validation[validation["trading_date"].isin(
        ["2026-07-13", "2026-07-14", "2026-07-15", "2026-07-16"]
    )]
    assert set(complete["session_status"]) == {"COMPLETE_SESSION"}
    july17 = validation[validation["trading_date"] == "2026-07-17"].iloc[0]
    assert july17["session_status"] == "PARTIAL_SESSION"
    partial_rows = july_rows[july_rows["target_trading_date"] == "2026-07-17"]
    late_partial = partial_rows[
        partial_rows["reaction_availability_reason"] == "INCOMPLETE_FUTURE_ROOM"
    ]
    assert len(late_partial) > 0
    assert (late_partial["return_event_to_close_pct"] == "").all()


def test_controller_before_uses_only_completed_bars(july_rows: pd.DataFrame) -> None:
    price, metadata = load_soxx_intraday_ohlcv_csv(JULY_PRICE)
    granularity = int(metadata["price_granularity_minutes"])
    regular = july_rows[
        july_rows["market_phase"].isin(
            [
                "OPEN_0930_1000",
                "FIRST_HOUR_1000_1030",
                "MIDDAY_1030_1400",
                "POWER_HOUR_1400_1530",
                "CLOSE_1530_1600",
            ]
        )
        & july_rows["price_before_event"].ne("")
    ]
    assert len(regular) > 0
    row = regular.iloc[0]
    event_dt = datetime.fromisoformat(row["event_cluster_start_et"])
    eligible = price[
        price["timestamp_et"] + pd.Timedelta(minutes=granularity) <= event_dt
    ]
    assert len(eligible) > 0
    assert float(row["price_before_event"]) == pytest.approx(
        float(eligible.iloc[-1]["close"]), abs=1e-9
    )
    assert (
        eligible.iloc[-1]["timestamp_et"].to_pydatetime()
        + timedelta(minutes=granularity)
        <= event_dt
    )


def test_cash_open_null_matching_is_explicit(july_rows: pd.DataFrame) -> None:
    crossing = july_rows[july_rows["crosses_cash_open"] == "true"]
    if crossing.empty:
        pytest.skip("No supplied July cluster crosses the 09:30 boundary.")
    assert set(crossing["crosses_cash_open"]) == {"true"}
    assert all(
        abs(float(value)) <= 60 for value in crossing["minutes_to_cash_open"]
    )
    assert all(
        json.loads(value) == sorted(json.loads(value))
        for value in crossing["null_matching_warnings"]
    )
    underpowered_candidates = crossing[
        crossing["null_matching_warnings"].str.contains("NULL_TEST_UNDERPOWERED")
        & (
            crossing["first_bull_punch_candidate"].eq("true")
            | crossing["first_bear_punch_candidate"].eq("true")
        )
    ]
    assert set(underpowered_candidates["first_punch_confidence"]) <= {
        "LOW",
        "NONE",
    }


def test_receiver_persistence_is_not_direction_label(
    july_rows: pd.DataFrame,
) -> None:
    allowed = {
        "CONTINUOUS_EVENT_TIME_PERSISTENCE",
        "CHECKPOINT_ONLY_PERSISTENCE",
        "CATEGORY_PERSISTENCE",
        "RECEIVER_HANDOFF",
        "PARTIAL_SESSION_UNVERIFIED",
        "NO_PERSISTENCE",
    }
    assert set(july_rows["receiver_persistence_class"]) <= allowed
    assert not any(
        "PERSISTENCE" in value and value in {"BULL", "BEAR"}
        for value in july_rows["receiver_persistence_class"]
    )


def test_internal_audits_and_coverage_verdict(
    july_phase2_result: dict[str, object],
) -> None:
    assert july_phase2_result["intraday_coverage_verdict"] == (
        "PRICE_PATH_COVERAGE_PARTIAL"
    )
    assert (
        july_phase2_result["intraday_complete_event_time_tn_matrix_count"]
        == july_phase2_result["intraday_event_reaction_row_count"]
    )
    for key in (
        "event_coverage_audit_path",
        "event_field_provenance_path",
        "price_validation_path",
        "receiver_checkpoint_audit_path",
        "event_time_receiver_matrix_audit_path",
        "null_test_audit_path",
        "exact_event_solver_audit_path",
        "daily_opening_branch_summary_path",
        "path_coverage_audit_path",
        "path_coverage_summary_path",
        "intraday_engine_summary_path",
    ):
        assert Path(july_phase2_result[key]).exists()


def test_coverage_audit_is_complete_for_every_date_and_body(
    july_phase2_result: dict[str, object],
) -> None:
    coverage = pd.read_csv(
        july_phase2_result["event_coverage_audit_path"],
        dtype=str,
        keep_default_na=False,
    )
    required = {
        "trading_date",
        "body",
        "classical_or_outer_overlay",
        "sign_boundary_search_performed",
        "nakshatra_boundary_search_performed",
        "pada_boundary_search_performed",
        "navamsa_boundary_search_performed",
        "station_search_performed",
        "combustion_search_performed",
        "tt_pair_search_count",
        "tn_target_search_count",
        "coverage_start_et",
        "coverage_end_et",
        "coverage_complete",
        "coverage_warning",
    }
    assert required <= set(coverage.columns)
    assert len(coverage) == 5 * len(BODIES)
    assert set(coverage["coverage_complete"]) == {"true"}
    assert set(coverage["body"]) == set(BODIES)


def test_field_provenance_distinguishes_event_checkpoint_and_noon_context(
    july_phase2_result: dict[str, object],
) -> None:
    provenance = pd.read_csv(
        july_phase2_result["event_field_provenance_path"],
        dtype=str,
        keep_default_na=False,
    ).set_index("field_name")["source"].to_dict()
    for field in (
        "event_all_graha_state_json",
        "event_all_active_tn_hits_json",
        "event_top_receiver_body",
        "event_top_receiver_target",
        "event_top_receiver_category",
        "event_top_receiver_orb",
        "event_receiver_hit_count",
        "event_receiver_matrix_class",
        "event_sequence_stage",
        "event_outer_triangle_phase",
        "event_outer_triangle_orb",
        "event_detail_depth_score_total",
    ):
        assert provenance[field] == "EVENT_TIME_RECOMPUTED"
    assert provenance["daily_receiver_checkpoint_timeline_json"] == (
        "CHECKPOINT_RECOMPUTED"
    )
    assert provenance["daily_1200_receiver_matrix_class"] == "DAILY_1200_CONTEXT"
    assert provenance["controller_before_event"] == "DERIVED_FROM_PRICE_PRE_EVENT"
    assert provenance["returns_after_event"] == "DERIVED_FROM_PRICE_POST_EVENT"


def test_receiver_checkpoint_timeline_has_six_complete_matrices(
    july_rows: pd.DataFrame,
) -> None:
    expected_times = {"09:30", "10:30", "12:00", "14:00", "15:30", "16:00"}
    one_per_day = july_rows.groupby("target_trading_date", sort=True).head(1)
    for _, row in one_per_day.iterrows():
        checkpoints = json.loads(row["daily_receiver_checkpoint_timeline_json"])
        assert len(checkpoints) == 6
        assert {
            datetime.fromisoformat(item["checkpoint_time_et"]).strftime("%H:%M")
            for item in checkpoints
        } == expected_times
        for item in checkpoints:
            assert item["event_tn_candidate_search_count"] == 168
            assert isinstance(json.loads(item["all_hits_le_0p50_json"]), list)
            assert isinstance(json.loads(item["all_hits_le_1p00_json"]), list)


def test_july_first_punch_chronology_guardrails(july_rows: pd.DataFrame) -> None:
    july15 = july_rows[july_rows["target_trading_date"] == "2026-07-15"]
    july17 = july_rows[july_rows["target_trading_date"] == "2026-07-17"]
    assert set(july15["first_bear_punch_status"]) == {"NONE"}
    assert set(july17["first_bull_punch_status"]) == {"NONE"}


def test_every_row_carries_both_input_hashes(july_rows: pd.DataFrame) -> None:
    assert set(july_rows["full_matrix_input_sha256"]) == {_sha(JULY_FULL_MATRIX)}
    assert set(july_rows["intraday_price_sha256"]) == {_sha(JULY_PRICE)}


def test_progress_reports_all_five_engine_phases(
    july_phase2_result: dict[str, object],
) -> None:
    events = july_phase2_result["_test_progress_events"]
    assert isinstance(events, list)
    assert {event["phase_name"] for event in events} == {
        "Event discovery",
        "Event-time receiver recalculation",
        "Price reaction calculation",
        "Matched null tests",
        "CSV generation",
    }
    assert all(event["phase_total"] == 5 for event in events)
    assert events[-1]["phase_name"] == "CSV generation"
    assert events[-1]["progress"] == pytest.approx(1.0)


def test_existing_daily_exports_are_not_modified(
    july_phase2_result: dict[str, object],
) -> None:
    assert JULY_FULL_MATRIX.exists()
    assert JULY_RULE_ANALYSIS.exists()
    assert Path(july_phase2_result["intraday_event_reaction_csv_path"]).name == (
        "all_planet_scan_v2_intraday_event_reaction_TARGET_SOXX_2026-07-13_2026-07-17.csv"
    )


def test_app_has_three_modes_but_exactly_one_download_button() -> None:
    source = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")
    start = source.index("def render_all_planet_scan_v2_page")
    render = source[start : source.index("def dataframe_to_markdown", start)]
    assert render.count("st.download_button(") == 1
    assert "Rule-analysis CSV" in render
    assert "Full matrix SOXX 12:00 CSV" in render
    assert "Intraday event-reaction CSV" in render
    assert "Upload SOXX intraday OHLCV CSV" in render
    assert "Download intraday event-reaction CSV" in render
    assert "application/zip" not in render

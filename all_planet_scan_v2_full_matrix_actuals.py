from __future__ import annotations

import csv
from bisect import bisect_left
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from statistics import mean
from zoneinfo import ZoneInfo

import swisseph as swe

from all_planet_scan_v2_daily_receiver_hits import CHART_ID_ORDER
from all_planet_scan_v2 import PositionCache, jd_from_datetime, panchanga, snapshot_columns
from all_planet_scan_v2_receiver_matrix_actuals import (
    RECEIVER_MATRIX_ACTUALS_COLUMNS,
    RECEIVER_MATRIX_ACTUALS_SCHEMA,
    RECEIVER_MATRIX_ACTUALS_VERSION,
)


FULL_MATRIX_ACTUALS_EXPORT_VERSION = "APS_FULL_MATRIX_ACTUALS_V0_1"
FULL_MATRIX_ACTUALS_VERSION = "0.1.0"
FULL_MATRIX_SCHEMA_VERSION = "0.1.0"
TARGET_SOXX_12PM_CHART_ID = "SOXX_ETF_2001_07_10_12_00_ET"
TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL = "12:00:00"
FULL_MATRIX_TARGET_UNAVAILABLE_MESSAGE = "Full matrix export could not be generated because enriched All Planet Scan v2 detail data was not available."

ET_ZONE = ZoneInfo("America/New_York")
INTRADAY_SNAPSHOT_ENGINE_VERSION = "APS_INTRADAY_FAST_SNAPSHOT_V0_1"
INTRADAY_FAST_BODIES = ["Sun", "Moon", "Mercury", "Venus", "Mars"]

BODY_ORDER = [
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
FAST_BODIES = {"Sun", "Moon", "Mercury", "Venus", "Mars"}
SLOW_BODIES = {"Jupiter", "Saturn", "Uranus", "Neptune", "Pluto", "Rahu", "Ketu"}
NODE_BODIES = {"Rahu", "Ketu"}
OUTER_BODIES = {"Uranus", "Neptune", "Pluto"}
CORE_GRAHAS = ["Sun", "Moon", "Mercury", "Venus", "Mars", "Jupiter", "Saturn", "Rahu", "Ketu"]
FAST_BRIDGE_BODIES = ["Sun", "Mercury", "Venus", "Mars"]

RASHI_NAMES = [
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
RASHI_LORDS = [
    "Mars",
    "Venus",
    "Mercury",
    "Moon",
    "Sun",
    "Mercury",
    "Venus",
    "Mars",
    "Jupiter",
    "Saturn",
    "Saturn",
    "Jupiter",
]
NAKSHATRA_NAMES = [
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
NAKSHATRA_LORDS = [
    "Ketu",
    "Venus",
    "Sun",
    "Moon",
    "Mars",
    "Rahu",
    "Jupiter",
    "Saturn",
    "Mercury",
] * 3

ASPECT_TARGETS = {
    "CONJUNCTION": 0.0,
    "SEXTILE": 60.0,
    "SQUARE": 90.0,
    "TRINE": 120.0,
    "OPPOSITION": 180.0,
}

EXALTATION_SIGNS = {
    "Sun": "Aries",
    "Moon": "Taurus",
    "Mercury": "Virgo",
    "Venus": "Pisces",
    "Mars": "Capricorn",
    "Jupiter": "Cancer",
    "Saturn": "Libra",
    "Rahu": "Taurus",
    "Ketu": "Scorpio",
}
DEBILITATION_SIGNS = {
    "Sun": "Libra",
    "Moon": "Scorpio",
    "Mercury": "Pisces",
    "Venus": "Virgo",
    "Mars": "Cancer",
    "Jupiter": "Capricorn",
    "Saturn": "Aries",
    "Rahu": "Scorpio",
    "Ketu": "Taurus",
}
OWN_SIGNS = {
    "Sun": {"Leo"},
    "Moon": {"Cancer"},
    "Mercury": {"Gemini", "Virgo"},
    "Venus": {"Taurus", "Libra"},
    "Mars": {"Aries", "Scorpio"},
    "Jupiter": {"Sagittarius", "Pisces"},
    "Saturn": {"Capricorn", "Aquarius"},
    "Rahu": set(),
    "Ketu": set(),
}

COMBUSTION_THRESHOLD_VERSION = "APS_COMBUSTION_THRESHOLDS_V0_1"
COMBUSTION_THRESHOLD_CONFIG = {
    "Mercury": {"deep_combust_max_deg": 3.0, "combust_max_deg": 8.0, "under_sun_beams_max_deg": 12.0},
    "Venus": {"deep_combust_max_deg": 4.0, "combust_max_deg": 10.0, "under_sun_beams_max_deg": 12.0},
    "Mars": {"deep_combust_max_deg": 4.0, "combust_max_deg": 17.0, "under_sun_beams_max_deg": 20.0},
    "Jupiter": {"deep_combust_max_deg": 5.0, "combust_max_deg": 11.0, "under_sun_beams_max_deg": 15.0},
    "Saturn": {"deep_combust_max_deg": 5.0, "combust_max_deg": 15.0, "under_sun_beams_max_deg": 18.0},
}
COMBUSTION_APPLICABLE_BODIES = set(COMBUSTION_THRESHOLD_CONFIG)

DIGNITY_SCORE_MAP = {
    "EXALTED": 2.0,
    "MOOLATRIKONA": 1.5,
    "OWN_SIGN": 1.25,
    "FRIEND_SIGN": 0.75,
    "NEUTRAL": 0.0,
    "ENEMY_SIGN": -0.75,
    "DEBILITATED": -2.0,
}

TITHI_READABLE_NAMES = {
    1: "Shukla Pratipada",
    2: "Shukla Dwitiya",
    3: "Shukla Tritiya",
    4: "Shukla Chaturthi",
    5: "Shukla Panchami",
    6: "Shukla Shashthi",
    7: "Shukla Saptami",
    8: "Shukla Ashtami",
    9: "Shukla Navami",
    10: "Shukla Dashami",
    11: "Shukla Ekadashi",
    12: "Shukla Dwadashi",
    13: "Shukla Trayodashi",
    14: "Shukla Chaturdashi",
    15: "Purnima",
    16: "Krishna Pratipada",
    17: "Krishna Dwitiya",
    18: "Krishna Tritiya",
    19: "Krishna Chaturthi",
    20: "Krishna Panchami",
    21: "Krishna Shashthi",
    22: "Krishna Saptami",
    23: "Krishna Ashtami",
    24: "Krishna Navami",
    25: "Krishna Dashami",
    26: "Krishna Ekadashi",
    27: "Krishna Dwadashi",
    28: "Krishna Trayodashi",
    29: "Krishna Chaturdashi",
    30: "Amavasya",
}
NITYA_YOGA_READABLE_NAMES = {
    1: "Vishkambha",
    2: "Priti",
    3: "Ayushman",
    4: "Saubhagya",
    5: "Shobhana",
    6: "Atiganda",
    7: "Sukarma",
    8: "Dhriti",
    9: "Shula",
    10: "Ganda",
    11: "Vriddhi",
    12: "Dhruva",
    13: "Vyaghata",
    14: "Harshana",
    15: "Vajra",
    16: "Siddhi",
    17: "Vyatipata",
    18: "Variyana",
    19: "Parigha",
    20: "Shiva",
    21: "Siddha",
    22: "Sadhya",
    23: "Shubha",
    24: "Shukla",
    25: "Brahma",
    26: "Indra",
    27: "Vaidhriti",
}
MOVABLE_KARANAS = ["Bava", "Balava", "Kaulava", "Taitila", "Garaja", "Vanija", "Vishti"]

PROVENANCE_COLUMNS = [
    "export_version",
    "full_matrix_actuals_version",
    "scanner_version",
    "registry_version",
    "source_start_date",
    "source_end_date",
    "actuals_source_file",
    "actuals_source_max_date",
    "date_utc",
    "date_et",
    "trading_date",
    "is_trading_day",
    "actuals_available",
    "actuals_unavailable_reason",
    "chart_id",
    "ticker",
    "candidate_time_label",
    "candidate_datetime_utc",
    "candidate_datetime_et",
    "natal_chart_datetime_utc",
    "natal_chart_datetime_et",
    "natal_chart_timezone",
    "primary_working_candidate",
    "timezone",
    "ayanamsha_name",
    "ayanamsha_value",
    "ephemeris_source",
    "ephemeris_version",
    "export_warnings_json",
    "row_id",
    "row_hash",
]

AVAILABILITY_COLUMNS = [
    "dignity_available",
    "combustion_threshold_version",
    "combustion_thresholds_json",
    "station_detail_available",
    "eclipse_detail_available",
    "nakshatra_ingress_available",
    "nakshatra_ingress_timing_available",
    "receiver_exact_timing_available",
    "intraday_snapshots_available",
    "intraday_snapshot_engine_version",
    "intraday_snapshot_warnings_json",
    "graha_yuddha_available",
    "dispositor_condition_available",
]

MARKET_DERIVED_COLUMNS = [
    "adj_close",
    "prev_close",
    "prev_adj_close",
    "open_to_close_return_pct",
    "true_range_pct",
    "high_to_close_fade_pct",
    "low_to_close_recovery_pct",
    "close_location_in_range",
    "abs_close_to_close_return_pct",
    "direction",
    "magnitude",
    "gap_label",
    "session_label",
]

PRIOR_COLUMNS = [
    "prior_1d_return_pct",
    "prior_2d_return_sum_pct",
    "prior_3d_return_sum_pct",
    "prior_5d_return_sum_pct",
    "prior_10d_return_sum_pct",
    "prior_20d_return_sum_pct",
    "prior_3d_regime",
    "prior_lookback_count_3d",
    "prior_lookback_count_5d",
    "prior_lookback_count_10d",
    "prior_lookback_count_20d",
    "prior_3d_avg_abs_move_pct",
    "prior_5d_avg_abs_move_pct",
    "prior_10d_avg_abs_move_pct",
    "prior_20d_avg_abs_move_pct",
    "prior_5d_max_abs_move_pct",
    "prior_10d_max_abs_move_pct",
    "prior_5d_big_move_count_gt3",
    "prior_10d_big_move_count_gt3",
    "prior_5d_extreme_count_gt5",
    "prior_10d_extreme_count_gt5",
    "prior_volatility_bucket",
    "prior10_sum_pct",
    "trend_state",
]

FORWARD_COLUMNS = [
    "next_1d_return_pct",
    "next_2d_return_sum_pct",
    "next_3d_return_sum_pct",
    "next_5d_return_sum_pct",
    "next_10d_return_sum_pct",
    "next_20d_return_sum_pct",
    "next_1d_direction",
    "next_3d_direction",
    "next_5d_direction",
    "next_10d_direction",
    "next_20d_direction",
    "next_5d_max_abs_move_pct",
    "next_10d_max_abs_move_pct",
    "next_20d_max_abs_move_pct",
    "next_5d_has_gt3_move",
    "next_10d_has_gt3_move",
    "next_20d_has_gt3_move",
    "next_5d_has_gt5_move",
    "next_10d_has_gt5_move",
    "next_20d_has_gt5_move",
    "forward_room_count_1d",
    "forward_room_count_2d",
    "forward_room_count_3d",
    "forward_room_count_5d",
    "forward_room_count_10d",
    "forward_room_count_20d",
]

PANCHANGA_COLUMNS = [
    "vara",
    "weekday_lord",
    "tithi_index",
    "tithi_name",
    "tithi_phase",
    "tithi_pct_complete",
    "tithi_index_computed",
    "tithi_index_existing",
    "tithi_index_mismatch_flag",
    "tithi_name_readable",
    "karana_name",
    "karana_name_readable",
    "nitya_yoga_name",
    "nitya_yoga_name_readable",
    "moon_nakshatra",
    "moon_nakshatra_pada",
    "moon_nakshatra_lord",
    "moon_sign",
    "moon_phase_angle",
    "moon_phase_name",
    "paksha",
    "amavasya_purnima_proximity",
    "eclipse_season_flag",
    "days_to_nearest_eclipse",
    "days_since_nearest_eclipse",
    "nearest_eclipse_type",
    "nearest_eclipse_node",
    "moon_rahu_distance_deg",
    "moon_ketu_distance_deg",
    "sun_rahu_distance_deg",
    "sun_ketu_distance_deg",
    "moon_nearest_node",
    "sun_nearest_node",
    "moon_node_distance_deg",
    "sun_node_distance_deg",
    "eclipse_node_available",
    "hard_panchanga_flag",
    "panchanga_risk_score",
    "panchanga_risk_components_json",
]

INTRADAY_SNAPSHOT_COLUMNS = [
    "snapshot_0930_open_et_json",
    "snapshot_1200_et_json",
    "snapshot_1600_close_et_json",
    "snapshot_1200_consistency_pass",
    "snapshot_1200_consistency_warnings_json",
    "moon_changed_sign_open_to_close",
    "moon_changed_nakshatra_open_to_close",
    "moon_changed_pada_open_to_close",
    "moon_changed_sign_open_to_noon",
    "moon_changed_nakshatra_open_to_noon",
    "moon_changed_pada_open_to_noon",
    "moon_changed_sign_noon_to_close",
    "moon_changed_nakshatra_noon_to_close",
    "moon_changed_pada_noon_to_close",
    "mercury_changed_sign_open_to_close",
    "venus_changed_sign_open_to_close",
    "mars_changed_sign_open_to_close",
    "sun_changed_sign_open_to_close",
    "mercury_changed_nakshatra_open_to_close",
    "venus_changed_nakshatra_open_to_close",
    "mars_changed_nakshatra_open_to_close",
    "sun_changed_nakshatra_open_to_close",
    "mercury_changed_pada_open_to_close",
    "venus_changed_pada_open_to_close",
    "mars_changed_pada_open_to_close",
    "sun_changed_pada_open_to_close",
    "intraday_fast_snapshot_change_count",
]

ASPECT_COLUMNS = [
    "transit_to_transit_aspects_json",
    "transit_to_natal_receiver_aspects_json",
    "all_transit_to_natal_receiver_aspects_json",
    "tt_aspect_count_total",
    "tt_tight_aspect_count_0p25",
    "tt_tight_aspect_count_0p50",
    "tt_tight_aspect_count_1p00",
    "tt_tight_aspect_count_2p00",
    "tt_applying_count",
    "tt_separating_count",
    "slow_to_natal_hit_count",
    "fast_to_natal_hit_count",
    "moon_to_natal_hit_count",
    "node_to_natal_hit_count",
    "luminary_hit_count",
    "personal_hit_count",
    "slow_natal_hit_count",
    "tight_natal_hit_count_0p50",
    "tight_natal_hit_count_1p00",
    "applying_natal_hit_count",
    "separating_natal_hit_count",
    "vedic_drishti_available",
    "top_receiver_natal_body",
    "top_receiver_rank",
]

COMPRESSION_COLUMNS = [
    "rashi_stack_max_count",
    "rashi_stack_max_sign",
    "nakshatra_stack_max_count",
    "nakshatra_stack_max_nakshatra",
    "pada_stack_max_count",
    "pada_stack_max_key",
    "navamsa_stack_max_count",
    "navamsa_stack_max_sign",
    "navamsa_stack_counts_json",
    "navamsa_stack_max_bodies_json",
    "navamsa_stack_missing_bodies_json",
    "subdegree_stack_count_0p25",
    "subdegree_stack_count_0p50",
    "subdegree_stack_count_1p00",
    "subdegree_stack_count_2p00",
    "subdegree_stack_count_3p00",
    "tight_aspect_count_0p25",
    "tight_aspect_count_0p50",
    "tight_aspect_count_1p00",
    "tight_aspect_count_2p00",
    "tight_aspect_count_3p00",
    "slow_tight_aspect_count_1p00",
    "fast_to_slow_tight_aspect_count_1p00",
    "moon_node_tight_aspect_count_1p00",
    "mars_tight_aspect_count_1p00",
    "mars_to_slow_tight_aspect_count_1p00",
    "mercury_tight_aspect_count_1p00",
    "venus_tight_aspect_count_1p00",
    "sun_tight_aspect_count_1p00",
    "node_tight_aspect_count_1p00",
    "angle_tight_aspect_count_1p00",
    "min_pairwise_planet_distance_deg",
    "min_slow_pair_distance_deg",
    "min_mars_to_slow_orb_deg",
    "min_fast_to_slow_orb_deg",
    "min_moon_to_node_orb_deg",
    "min_node_to_luminary_orb_deg",
    "pada_compression_json",
    "nakshatra_compression_json",
    "subdegree_stack_json",
]

FAST_BRIDGE_COLUMNS = [
    field
    for body in FAST_BRIDGE_BODIES
    for prefix in [body.lower()]
    for field in [
        f"{prefix}_applying_bridge_present",
        f"{prefix}_applying_bridge_count",
        f"{prefix}_applying_bridge_min_orb",
        f"{prefix}_applying_targets_json",
        f"{prefix}_separating_bridge_present",
        f"{prefix}_separating_bridge_count",
        f"{prefix}_separating_bridge_min_orb",
        f"{prefix}_separating_targets_json",
    ]
]

BRIDGE_COLUMNS = [
    *FAST_BRIDGE_COLUMNS,
    "mars_applying_bridge_present",
    "mars_applying_bridge_count",
    "mars_applying_bridge_min_orb",
    "mars_applying_bridge_targets_json",
    "mars_separating_bridge_present",
    "mars_separating_bridge_count",
    "mars_separating_bridge_min_orb",
    "mars_separating_bridge_targets_json",
    "moon_applying_trigger_count",
    "moon_applying_trigger_min_orb",
    "moon_applying_targets_json",
    "node_applying_trigger_count",
    "node_applying_trigger_min_orb",
    "node_applying_targets_json",
    "slow_graha_applying_count",
    "slow_graha_separating_count",
    "slow_graha_exact_count_1p00",
]

PROXIMITY_COLUMNS = [
    "any_station_within_1d",
    "any_station_within_3d",
    "any_station_within_5d",
    "station_body_nearest",
    "station_days_abs_nearest",
    "station_direction_nearest",
    "nearest_station_body",
    "nearest_station_direction",
    "signed_days_from_nearest_station",
    "abs_days_from_nearest_station",
    "mercury_signed_days_from_station",
    "venus_signed_days_from_station",
    "mars_signed_days_from_station",
    "jupiter_signed_days_from_station",
    "saturn_signed_days_from_station",
    "mercury_station_within_3d",
    "venus_station_within_3d",
    "mars_station_within_5d",
    "jupiter_station_within_7d",
    "saturn_station_within_7d",
    "rahu_ketu_station_or_node_flag",
    "eclipse_within_3d",
    "eclipse_within_7d",
    "eclipse_within_14d",
    "nearest_eclipse_node_distance_deg",
    "signed_days_from_nearest_eclipse",
    "abs_days_from_nearest_eclipse",
    "eclipse_node_distance_deg",
    "any_ingress_within_1d",
    "any_ingress_within_3d",
    "ingress_body_nearest",
    "ingress_days_abs_nearest",
    "ingress_from_sign",
    "ingress_to_sign",
    "nearest_ingress_body",
    "signed_days_from_nearest_ingress",
    "nakshatra_ingress_within_1d",
    "nakshatra_ingress_body_nearest",
    "nakshatra_ingress_days_abs_nearest",
    "nearest_nakshatra_ingress_body",
    "signed_days_from_nearest_nakshatra_ingress",
]

OUTER_TRIANGLE_COLUMNS = [
    "outer_triangle_present",
    "outer_triangle_min_orb",
    "outer_triangle_avg_orb",
    "outer_triangle_phase",
    "outer_triangle_signed_days_from_exact",
    "outer_triangle_days_to_exact",
    "outer_triangle_days_since_exact",
    "outer_triangle_leg1_bodies",
    "outer_triangle_leg1_orb",
    "outer_triangle_leg2_bodies",
    "outer_triangle_leg2_orb",
    "outer_triangle_leg3_bodies",
    "outer_triangle_leg3_orb",
    "outer_triangle_detail_json",
]

DEPTH_COLUMNS = [
    "detail_depth_score_total",
    "detail_depth_score_version",
    "sign_dignity_score",
    "sign_dignity_score_available",
    "sign_dignity_score_components_json",
    "pada_compression_score",
    "nakshatra_compression_score",
    "subdegree_stack_score",
    "tight_aspect_score",
    "fast_to_slow_bridge_score",
    "mars_bridge_score",
    "moon_node_score",
    "eclipse_lag_score",
    "station_lag_score",
    "ingress_lag_score",
    "eclipse_proximity_score",
    "station_proximity_score",
    "ingress_proximity_score",
    "outer_triangle_exactness_score",
    "panchanga_risk_score_component",
    "prior_volatility_score",
    "natal_receiver_specificity_score",
    "receiver_specificity_score",
    "detail_depth_ge_3",
    "detail_depth_ge_4",
    "detail_depth_ge_5",
    "detail_depth_ge_6",
    "detail_depth_ge_7",
]

BODY_DETAIL_FIELDS = [
    "sidereal_longitude",
    "sidereal_sign",
    "degree_in_sign",
    "nakshatra",
    "nakshatra_index",
    "nakshatra_pada",
    "nakshatra_lord",
    "rashi_lord",
    "navamsa_sign",
    "navamsa_lord",
    "speed",
    "speed_abs",
    "retrograde",
    "station_state",
    "days_to_station",
    "days_since_station",
    "combustion_applicable",
    "combustion_state",
    "distance_from_sun_deg",
    "dignity",
    "house",
    "house_degree",
]
BODY_DETAIL_COLUMNS = [f"{body}_{field}" for body in BODY_ORDER for field in BODY_DETAIL_FIELDS]

DISPOSITOR_FIELDS = [
    "rashi_lord_condition_score",
    "nakshatra_lord_condition_score",
    "navamsa_lord_condition_score",
    "dispositor_combustion_state",
    "dispositor_retrograde",
    "dispositor_station_state",
    "dispositor_node_contact_flag",
    "dispositor_dignity",
]
DISPOSITOR_COLUMNS = [f"{body}_{field}" for body in CORE_GRAHAS for field in DISPOSITOR_FIELDS]

ANGLE_COLUMNS = [
    "asc_sidereal_longitude",
    "asc_sign",
    "asc_degree_in_sign",
    "asc_nakshatra",
    "asc_pada",
    "mc_sidereal_longitude",
    "mc_sign",
    "mc_degree_in_sign",
    "mc_nakshatra",
    "mc_pada",
]

DASHA_COLUMNS = [
    "dasha_available",
    "mahadasha_lord",
    "antardasha_lord",
    "pratyantardasha_lord",
    "days_since_mahadasha_start",
    "days_until_mahadasha_end",
    "days_since_antardasha_start",
    "days_until_antardasha_end",
    "days_since_pratyantardasha_start",
    "days_until_pratyantardasha_end",
    "dasha_boundary_within_3d",
    "dasha_boundary_within_7d",
    "dasha_boundary_type_nearest",
]

GRAHA_YUDDHA_COLUMNS = [
    "graha_yuddha_present",
    "graha_yuddha_pairs_json",
    "graha_yuddha_winner",
    "graha_yuddha_loser",
    "graha_yuddha_min_longitude_sep_deg",
    "graha_yuddha_min_latitude_sep_deg",
    *[f"{body}_graha_yuddha_state" for body in CORE_GRAHAS],
]

LAYER_TAG_COLUMNS = [
    "slow_field_flags_json",
    "fast_trigger_flags_json",
    "natal_receiver_exposure_json",
    "market_benchmark_flags_json",
    "slow_field_score",
    "fast_trigger_score",
    "natal_receiver_score",
    "volatility_depth_score",
    "timing_lag_score",
]

RULE_COLUMNS = [
    "registry_version_used",
    "preopen_rule_ids_fired",
    "atopen_rule_ids_fired",
    "posthoc_rule_ids_fired",
    "volatility_candidate_ids_fired",
]

EVENT_AGG_COLUMNS = [
    "enriched_event_count",
    "enriched_event_ids_json",
    "enriched_event_labels_json",
]

RECEIVER_TOP_COLUMNS = [
    f"receiver_{index:02d}_{field}"
    for index in range(1, 21)
    for field in [
        "transit_body",
        "natal_body",
        "aspect",
        "orb",
        "applying",
        "separating",
        "exact_eta_hours",
        "days_to_exact",
        "category",
        "natal_point_type",
        "transit_speed_tier",
        "weight",
    ]
]


class AllPlanetScanV2FullMatrixActualsError(ValueError):
    """Raised when full matrix actuals export generation cannot proceed."""


class AllPlanetScanV2FullMatrixActualsValidationError(AllPlanetScanV2FullMatrixActualsError):
    """Raised when a full matrix actuals export fails validation."""


def _compact_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _schema_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2)


def _csv_rows(path: Path | str) -> tuple[list[str], list[dict[str, str]]]:
    with Path(path).open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _write_rows(path: Path, columns: list[str], rows: list[dict[str, str]]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows({column: row.get(column, "") for column in columns} for row in rows)
    return sha256(path.read_bytes()).hexdigest()


def _truth(value: str) -> bool:
    return str(value).strip().lower() in {"true", "1", "yes", "y", "t", "TRUE".lower()}


def _bool(value: bool) -> str:
    return "true" if value else "false"


def _float(value: str | None) -> float | None:
    if value in {None, ""}:
        return None
    return float(str(value))


def _format_float(value: float | None, places: int = 10) -> str:
    if value is None:
        return ""
    text = f"{value:.{places}f}".rstrip("0").rstrip(".")
    return "0" if text == "-0" else text


def _pct(current: float | None, base: float | None) -> str:
    if current is None or base in {None, 0}:
        return ""
    return _format_float((current / base - 1.0) * 100.0)


def _sum_pct(values: list[float]) -> str:
    return _format_float(sum(values)) if values else ""


def _direction(value: float | None) -> str:
    if value is None:
        return ""
    if value > 1.0:
        return "UP"
    if value < -1.0:
        return "DOWN"
    return "SIDEWAYS"


def _magnitude(value: float | None) -> str:
    if value is None:
        return ""
    absolute = abs(value)
    if absolute > 5.0:
        return "EXTREME"
    if 3.0 <= absolute <= 5.0:
        return "HIGH"
    if 1.0 < absolute < 3.0:
        return "MODERATE"
    return "SMALL"


def _gap_label(value: float | None) -> str:
    if value is None:
        return ""
    if value >= 1.5:
        return "GAP_UP"
    if value <= -1.5:
        return "GAP_DOWN"
    return "NO_BIG_GAP"


def _session_label(value: float | None) -> str:
    if value is None:
        return ""
    if value >= 0.75:
        return "UP_SESSION"
    if value <= -0.75:
        return "DOWN_SESSION"
    return "SIDEWAYS_SESSION"


def _prior_regime(value: float | None, count: int) -> str:
    if value is None or count == 0:
        return "UNKNOWN"
    if value <= -5.0:
        return "PRIOR_SELLOFF"
    if value <= -2.0:
        return "PRIOR_DOWN"
    if value < 2.0:
        return "PRIOR_FLAT"
    if value < 5.0:
        return "PRIOR_UP"
    return "PRIOR_BURST"


def _volatility_bucket(value: float | None) -> str:
    if value is None:
        return "UNKNOWN"
    if value >= 4.0:
        return "VERY_VOLATILE"
    if value >= 2.5:
        return "VOLATILE"
    if value > 1.0:
        return "NORMAL"
    return "QUIET"


def _trend_state(value: float | None) -> str:
    if value is None:
        return "NO_TREND"
    if value >= 4.0:
        return "UPTREND"
    if value <= -4.0:
        return "DOWNTREND"
    return "NO_TREND"


def _require_columns(source: str, rows: list[dict[str, str]], columns: list[str]) -> None:
    if not rows:
        raise AllPlanetScanV2FullMatrixActualsValidationError(f"{source} has no rows.")
    missing = [column for column in columns if column not in rows[0]]
    if missing:
        raise AllPlanetScanV2FullMatrixActualsValidationError(f"{source} missing required columns: {missing}")


def _sort_chart(chart_id: str) -> int:
    return CHART_ID_ORDER.index(chart_id) if chart_id in CHART_ID_ORDER else len(CHART_ID_ORDER)


def _date_from_event_time(value: str) -> str:
    return value.split("T", 1)[0]


def _read_keyed(rows: list[dict[str, str]], keys: tuple[str, ...], source: str) -> dict[tuple[str, ...], dict[str, str]]:
    out: dict[tuple[str, ...], dict[str, str]] = {}
    for row in rows:
        key = tuple(row.get(part, "") for part in keys)
        if "" in key:
            raise AllPlanetScanV2FullMatrixActualsValidationError(f"{source} has blank key values for {keys}.")
        if key in out:
            raise AllPlanetScanV2FullMatrixActualsValidationError(f"{source} has duplicate key: {key}")
        out[key] = row
    return out


def _group_enriched_by_date(enriched_rows: list[dict[str, str]]) -> dict[str, list[dict[str, str]]]:
    by_date: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in enriched_rows:
        event_time = row.get("event_time_utc", "")
        if event_time:
            by_date[_date_from_event_time(event_time)].append(row)
    for rows in by_date.values():
        rows.sort(key=lambda row: (row.get("event_time_utc", ""), row.get("event_id", "")))
    return by_date


def _daily_snapshot_primary(day: str, cache: PositionCache, metadata_template: dict[str, str]) -> dict[str, str]:
    jd = jd_from_datetime(datetime.fromisoformat(f"{day}T12:00:00+00:00").astimezone(timezone.utc))
    snapshot = {key: str(value) for key, value in snapshot_columns(cache, jd).items()}
    snapshot.update({key: str(value) for key, value in panchanga(cache, jd).items()})
    snapshot["scanner_version"] = metadata_template.get("scanner_version", "")
    snapshot["schema_version"] = metadata_template.get("schema_version", "")
    snapshot["export_schema_version"] = metadata_template.get("export_schema_version", "")
    snapshot["vedic_ayanamsha_name"] = metadata_template.get("vedic_ayanamsha_name", "LAHIRI")
    snapshot["vedic_ayanamsha_degrees"] = metadata_template.get("vedic_ayanamsha_degrees", metadata_template.get("lahiri_ayanamsha_degrees", ""))
    for body in BODY_ORDER:
        longitude = _float(snapshot.get(f"{body}_sidereal_longitude", ""))
        classified = _longitude_classification(longitude)
        snapshot[f"{body}_vedic_rashi"] = classified["sign"]
        snapshot[f"{body}_vedic_degree_in_rashi"] = classified["degree_in_sign"]
        snapshot[f"{body}_vedic_rashi_lord"] = classified["rashi_lord"]
        snapshot[f"{body}_vedic_nakshatra"] = classified["nakshatra"]
        snapshot[f"{body}_vedic_nakshatra_index"] = classified["nakshatra_index"]
        snapshot[f"{body}_vedic_nakshatra_pada"] = classified["nakshatra_pada"]
        snapshot[f"{body}_vedic_nakshatra_lord"] = classified["nakshatra_lord"]
    return snapshot


def _local_datetime(day: str, time_label: str, timezone_name: str = "America/New_York") -> datetime:
    hour, minute, second = [int(part) for part in time_label.split(":")]
    return datetime(
        date.fromisoformat(day).year,
        date.fromisoformat(day).month,
        date.fromisoformat(day).day,
        hour,
        minute,
        second,
        tzinfo=ZoneInfo(timezone_name),
    )


def _utc_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _local_iso_bracket(value: datetime, timezone_name: str) -> str:
    return f"{value.replace(tzinfo=None).isoformat()}[{timezone_name}]"


def _candidate_datetime_fields(day: str, time_label: str, timezone_name: str) -> dict[str, str]:
    if not day or not time_label or not timezone_name:
        return {"candidate_datetime_utc": "", "candidate_datetime_et": ""}
    local_dt = _local_datetime(day, time_label, timezone_name)
    return {
        "candidate_datetime_utc": _utc_iso(local_dt),
        "candidate_datetime_et": _local_iso_bracket(local_dt, timezone_name),
    }


def _snapshot_row_at_et(day: str, time_label: str, cache: PositionCache, metadata_template: dict[str, str]) -> dict[str, str]:
    local_dt = _local_datetime(day, time_label, "America/New_York")
    jd = jd_from_datetime(local_dt.astimezone(timezone.utc))
    snapshot = {key: str(value) for key, value in snapshot_columns(cache, jd).items()}
    snapshot.update({key: str(value) for key, value in panchanga(cache, jd).items()})
    ayanamsha = _format_float(float(swe.get_ayanamsa_ut(jd)), 9)
    snapshot["scanner_version"] = metadata_template.get("scanner_version", "")
    snapshot["schema_version"] = metadata_template.get("schema_version", "")
    snapshot["export_schema_version"] = metadata_template.get("export_schema_version", "")
    snapshot["vedic_ayanamsha_name"] = metadata_template.get("vedic_ayanamsha_name", "LAHIRI")
    snapshot["vedic_ayanamsha_degrees"] = ayanamsha
    snapshot["lahiri_ayanamsha_degrees"] = ayanamsha
    snapshot["snapshot_time_et"] = _local_iso_bracket(local_dt, "America/New_York")
    snapshot["snapshot_time_utc"] = _utc_iso(local_dt)
    for body in BODY_ORDER:
        longitude = _float(snapshot.get(f"{body}_sidereal_longitude", ""))
        classified = _longitude_classification(longitude)
        snapshot[f"{body}_vedic_rashi"] = classified["sign"]
        snapshot[f"{body}_vedic_degree_in_rashi"] = classified["degree_in_sign"]
        snapshot[f"{body}_vedic_rashi_lord"] = classified["rashi_lord"]
        snapshot[f"{body}_vedic_nakshatra"] = classified["nakshatra"]
        snapshot[f"{body}_vedic_nakshatra_index"] = classified["nakshatra_index"]
        snapshot[f"{body}_vedic_nakshatra_pada"] = classified["nakshatra_pada"]
        snapshot[f"{body}_vedic_nakshatra_lord"] = classified["nakshatra_lord"]
        snapshot[f"{body}_vedic_navamsa_rashi"] = classified["navamsa_sign"]
        snapshot[f"{body}_vedic_navamsa_lord"] = classified["navamsa_lord"]
    return snapshot


def _intraday_body_snapshot(snapshot: dict[str, str], body: str, sun_longitude: float | None) -> dict[str, object]:
    longitude = _float(snapshot.get(f"{body}_sidereal_longitude", ""))
    classified = _longitude_classification(longitude)
    speed = _float(snapshot.get(f"{body}_longitude_speed", ""))
    distance_from_sun = (
        _circular_distance(longitude, sun_longitude)
        if longitude is not None and sun_longitude is not None and body != "Sun"
        else None
    )
    return {
        "combustion_state": _combustion_state_for(body, distance_from_sun) if body in COMBUSTION_APPLICABLE_BODIES else None,
        "degree_in_sign": _float(classified["degree_in_sign"]),
        "distance_from_sun_deg": None if distance_from_sun is None else float(_format_float(distance_from_sun, 9)),
        "nakshatra": classified["nakshatra"],
        "nakshatra_index": int(classified["nakshatra_index"]) if classified["nakshatra_index"] else None,
        "nakshatra_pada": int(classified["nakshatra_pada"]) if classified["nakshatra_pada"] else None,
        "navamsa_sign": classified["navamsa_sign"],
        "retrograde": _truth(snapshot.get(f"{body}_retrograde", "")),
        "sidereal_longitude": None if longitude is None else float(_format_float(longitude, 9)),
        "sidereal_sign": classified["sign"],
        "speed": None if speed is None else float(_format_float(speed, 9)),
    }


def _intraday_snapshot_payload(day: str, time_label: str, cache: PositionCache, metadata_template: dict[str, str]) -> tuple[dict[str, object], dict[str, str]]:
    snapshot = _snapshot_row_at_et(day, time_label, cache, metadata_template)
    panchanga_fields = _panchanga_fields(day, snapshot)
    node_fields = _node_distance_fields(snapshot)
    sun_longitude = _float(snapshot.get("Sun_sidereal_longitude", ""))
    payload: dict[str, object] = {
        "ayanamsha_name": snapshot.get("vedic_ayanamsha_name", "LAHIRI"),
        "ayanamsha_value": _float(snapshot.get("vedic_ayanamsha_degrees", "")),
        "moon_node_distance_deg": _float(node_fields.get("moon_node_distance_deg", "")),
        "moon_phase_angle": _float(panchanga_fields.get("moon_phase_angle", "")),
        "moon_phase_name": panchanga_fields.get("moon_phase_name", ""),
        "paksha": panchanga_fields.get("paksha", ""),
        "snapshot_time_et": snapshot["snapshot_time_et"],
        "snapshot_time_utc": snapshot["snapshot_time_utc"],
        "sun_node_distance_deg": _float(node_fields.get("sun_node_distance_deg", "")),
        "timezone": "America/New_York",
        "tithi_index": int(panchanga_fields["tithi_index_computed"]) if panchanga_fields.get("tithi_index_computed") else None,
        "tithi_name": panchanga_fields.get("tithi_name", ""),
        "tithi_pct_complete": _float(panchanga_fields.get("tithi_pct_complete", "")),
    }
    for body in INTRADAY_FAST_BODIES:
        payload[body] = _intraday_body_snapshot(snapshot, body, sun_longitude)
    return payload, snapshot


def _snapshot_changed(first: dict[str, object], second: dict[str, object], body: str, field: str) -> bool:
    left = first.get(body, {})
    right = second.get(body, {})
    if not isinstance(left, dict) or not isinstance(right, dict):
        return False
    return left.get(field) != right.get(field)


def _intraday_snapshot_change_fields(open_payload: dict[str, object], noon_payload: dict[str, object], close_payload: dict[str, object]) -> dict[str, str]:
    fields: dict[str, str] = {}
    intervals = [
        ("open_to_close", open_payload, close_payload),
        ("open_to_noon", open_payload, noon_payload),
        ("noon_to_close", noon_payload, close_payload),
    ]
    for suffix, first, second in intervals:
        for field_name, payload_field in [("sign", "sidereal_sign"), ("nakshatra", "nakshatra"), ("pada", "nakshatra_pada")]:
            fields[f"moon_changed_{field_name}_{suffix}"] = _bool(_snapshot_changed(first, second, "Moon", payload_field))
    for body in ["Mercury", "Venus", "Mars", "Sun"]:
        prefix = body.lower()
        fields[f"{prefix}_changed_sign_open_to_close"] = _bool(_snapshot_changed(open_payload, close_payload, body, "sidereal_sign"))
        fields[f"{prefix}_changed_nakshatra_open_to_close"] = _bool(_snapshot_changed(open_payload, close_payload, body, "nakshatra"))
        fields[f"{prefix}_changed_pada_open_to_close"] = _bool(_snapshot_changed(open_payload, close_payload, body, "nakshatra_pada"))
    change_count = 0
    for body in INTRADAY_FAST_BODIES:
        for payload_field in ["sidereal_sign", "nakshatra", "nakshatra_pada"]:
            change_count += int(_snapshot_changed(open_payload, close_payload, body, payload_field))
    fields["intraday_fast_snapshot_change_count"] = str(change_count)
    return fields


def _snapshot_1200_consistency_fields(row: dict[str, str], noon_payload: dict[str, object]) -> dict[str, str]:
    warnings: list[dict[str, object]] = []
    comparisons = [
        ("sidereal_longitude", "sidereal_longitude", 0.0001),
        ("sidereal_sign", "sidereal_sign", None),
        ("degree_in_sign", "degree_in_sign", 0.0001),
        ("nakshatra", "nakshatra", None),
        ("nakshatra_pada", "nakshatra_pada", None),
        ("navamsa_sign", "navamsa_sign", None),
        ("speed", "speed", 0.000001),
        ("retrograde", "retrograde", None),
    ]
    for body in INTRADAY_FAST_BODIES:
        body_payload = noon_payload.get(body, {})
        if not isinstance(body_payload, dict):
            warnings.append({"body": body, "field": "snapshot_body", "main": "", "snapshot": ""})
            continue
        for row_suffix, snapshot_key, tolerance in comparisons:
            row_value = row.get(f"{body}_{row_suffix}", "")
            snapshot_value = body_payload.get(snapshot_key)
            if tolerance is not None:
                row_float = _float(row_value)
                snap_float = float(snapshot_value) if snapshot_value is not None else None
                mismatch = row_float is None or snap_float is None or abs(row_float - snap_float) > tolerance
            elif row_suffix == "retrograde":
                mismatch = _truth(row_value) != bool(snapshot_value)
            elif row_suffix == "nakshatra_pada":
                mismatch = str(row_value) != str(snapshot_value)
            else:
                mismatch = str(row_value) != str(snapshot_value)
            if mismatch:
                warnings.append({"body": body, "field": row_suffix, "main": row_value, "snapshot": snapshot_value})
    return {
        "snapshot_1200_consistency_pass": "TRUE" if not warnings else "FALSE",
        "snapshot_1200_consistency_warnings_json": _compact_json(sorted(warnings, key=lambda item: (str(item["body"]), str(item["field"])))),
    }


def _intraday_snapshot_fields(day: str, cache: PositionCache, metadata_template: dict[str, str], row: dict[str, str]) -> dict[str, str]:
    fields = {column: "" for column in INTRADAY_SNAPSHOT_COLUMNS}
    try:
        open_payload, _ = _intraday_snapshot_payload(day, "09:30:00", cache, metadata_template)
        noon_payload, _ = _intraday_snapshot_payload(day, "12:00:00", cache, metadata_template)
        close_payload, _ = _intraday_snapshot_payload(day, "16:00:00", cache, metadata_template)
    except Exception as exc:
        fields.update(
            {
                "intraday_snapshots_available": "false",
                "intraday_snapshot_engine_version": INTRADAY_SNAPSHOT_ENGINE_VERSION,
                "intraday_snapshot_warnings_json": _compact_json([f"INTRADAY_SNAPSHOTS_UNAVAILABLE:{type(exc).__name__}"]),
                "snapshot_1200_consistency_pass": "FALSE",
                "snapshot_1200_consistency_warnings_json": _compact_json(["INTRADAY_SNAPSHOTS_UNAVAILABLE"]),
            }
        )
        return fields
    fields.update(
        {
            "intraday_snapshots_available": "true",
            "intraday_snapshot_engine_version": INTRADAY_SNAPSHOT_ENGINE_VERSION,
            "intraday_snapshot_warnings_json": "[]",
            "snapshot_0930_open_et_json": _compact_json(open_payload),
            "snapshot_1200_et_json": _compact_json(noon_payload),
            "snapshot_1600_close_et_json": _compact_json(close_payload),
        }
    )
    fields.update(_intraday_snapshot_change_fields(open_payload, noon_payload, close_payload))
    fields.update(_snapshot_1200_consistency_fields(row, noon_payload))
    return fields


def _body_category(body: str) -> str:
    if body == "Moon":
        return "moon"
    if body in NODE_BODIES:
        return "node"
    if body in OUTER_BODIES:
        return "outer"
    if body in SLOW_BODIES:
        return "slow"
    if body in FAST_BODIES:
        return "fast"
    return "other"


def _speed_tier(body: str) -> str:
    if body == "Moon":
        return "MOON_TO_NATAL"
    if body in NODE_BODIES:
        return "NODE_TO_NATAL"
    if body in OUTER_BODIES:
        return "OUTER_OVERLAY"
    if body in {"Jupiter", "Saturn"}:
        return "SLOW_TO_NATAL"
    if body in FAST_BODIES:
        return "FAST_TO_NATAL"
    return "OTHER"


def _natal_point_type(point: str) -> str:
    if point in {"ASC", "MC"}:
        return "ANGLE"
    if point in {"Sun", "Moon"}:
        return "LUMINARY"
    if point in {"Mercury", "Venus", "Mars"}:
        return "PERSONAL"
    if point in {"Jupiter", "Saturn"}:
        return "SLOW"
    if point in NODE_BODIES:
        return "NODE"
    if point in OUTER_BODIES:
        return "OUTER"
    return "OTHER"


def _longitude_classification(longitude: float | None) -> dict[str, str]:
    if longitude is None:
        return {
            "sign": "",
            "degree_in_sign": "",
            "nakshatra": "",
            "nakshatra_index": "",
            "nakshatra_pada": "",
            "nakshatra_lord": "",
            "rashi_lord": "",
            "navamsa_sign": "",
            "navamsa_lord": "",
        }
    normalized = longitude % 360.0
    sign_index = int(normalized // 30.0)
    degree_in_sign = normalized - sign_index * 30.0
    nak_span = 360.0 / 27.0
    pada_span = nak_span / 4.0
    nak_index = min(26, int(normalized // nak_span))
    pada = min(4, int((normalized - nak_index * nak_span) // pada_span) + 1)
    navamsa_index = int(degree_in_sign // (30.0 / 9.0))
    if sign_index in {0, 3, 6, 9}:  # movable signs
        navamsa_sign_index = (sign_index + navamsa_index) % 12
    elif sign_index in {1, 4, 7, 10}:  # fixed signs
        navamsa_sign_index = (sign_index + 8 + navamsa_index) % 12
    else:  # dual signs
        navamsa_sign_index = (sign_index + 4 + navamsa_index) % 12
    return {
        "sign": RASHI_NAMES[sign_index],
        "degree_in_sign": _format_float(degree_in_sign, 9),
        "nakshatra": NAKSHATRA_NAMES[nak_index],
        "nakshatra_index": str(nak_index + 1),
        "nakshatra_pada": str(pada),
        "nakshatra_lord": NAKSHATRA_LORDS[nak_index],
        "rashi_lord": RASHI_LORDS[sign_index],
        "navamsa_sign": RASHI_NAMES[navamsa_sign_index],
        "navamsa_lord": RASHI_LORDS[navamsa_sign_index],
    }


def _navamsa_sign_for_body(primary: dict[str, str], body: str) -> str:
    longitude = _float(primary.get(f"{body}_sidereal_longitude", ""))
    classified = _longitude_classification(longitude)
    return (
        primary.get(f"{body}_vedic_navamsa_rashi", "")
        or primary.get(f"{body}_navamsa_sign", "")
        or classified["navamsa_sign"]
    )


def _navamsa_lord_for_body(primary: dict[str, str], body: str) -> str:
    longitude = _float(primary.get(f"{body}_sidereal_longitude", ""))
    classified = _longitude_classification(longitude)
    return primary.get(f"{body}_vedic_navamsa_lord", "") or classified["navamsa_lord"]


def _dignity_for(body: str, sidereal_sign: str) -> str:
    if not sidereal_sign:
        return ""
    if sidereal_sign == EXALTATION_SIGNS.get(body):
        return "EXALTED"
    if sidereal_sign == DEBILITATION_SIGNS.get(body):
        return "DEBILITATED"
    if sidereal_sign in OWN_SIGNS.get(body, set()):
        return "OWN_SIGN"
    return "NEUTRAL"


def _combustion_state_for(body: str, distance_from_sun_deg: float | None) -> str:
    if body not in COMBUSTION_APPLICABLE_BODIES:
        return "NOT_APPLICABLE"
    if distance_from_sun_deg is None:
        return ""
    thresholds = COMBUSTION_THRESHOLD_CONFIG[body]
    if distance_from_sun_deg <= thresholds["deep_combust_max_deg"]:
        return "DEEP_COMBUST"
    if distance_from_sun_deg <= thresholds["combust_max_deg"]:
        return "COMBUST"
    if distance_from_sun_deg <= thresholds["under_sun_beams_max_deg"]:
        return "UNDER_SUN_BEAMS"
    return "CLEAR"


def _station_state_from_signed(direction: str, signed_days: str) -> str:
    if signed_days == "":
        return ""
    direction_label = direction or "STATION"
    signed = int(signed_days)
    if signed < 0:
        return f"PRE_{direction_label}"
    if signed > 0:
        return f"POST_{direction_label}"
    return direction_label


def _extract_label_index(value: str) -> int | None:
    if not value:
        return None
    digits = "".join(char if char.isdigit() else " " for char in str(value)).split()
    if not digits:
        return None
    return int(digits[-1])


def _tithi_readable(index: int | None, fallback: str) -> str:
    if index is None:
        return fallback
    return TITHI_READABLE_NAMES.get(index, fallback)


def _karana_readable(value: str) -> str:
    index = _extract_label_index(value)
    if index is None:
        return value
    if index == 1:
        return "Kimstughna"
    if 2 <= index <= 56:
        return MOVABLE_KARANAS[(index - 2) % len(MOVABLE_KARANAS)]
    fixed = {57: "Shakuni", 58: "Chatushpada", 59: "Naga", 60: "Kimstughna"}
    return fixed.get(index, value)


def _nitya_yoga_readable(value: str) -> str:
    index = _extract_label_index(value)
    if index is None:
        return value
    return NITYA_YOGA_READABLE_NAMES.get(index, value)


def _moon_phase_name_from_angle(angle_degrees: float | str | None) -> str:
    angle = _float(None if angle_degrees is None else str(angle_degrees))
    if angle is None:
        return ""
    normalized = angle % 360.0
    if normalized < 22.5 or normalized >= 337.5:
        return "New Moon"
    if normalized < 67.5:
        return "Waxing Crescent"
    if normalized < 112.5:
        return "First Quarter"
    if normalized < 157.5:
        return "Waxing Gibbous"
    if normalized < 202.5:
        return "Full Moon"
    if normalized < 247.5:
        return "Waning Gibbous"
    if normalized < 292.5:
        return "Last Quarter"
    return "Waning Crescent"


def _circular_distance(a: float, b: float) -> float:
    diff = abs((a - b) % 360.0)
    return min(diff, 360.0 - diff)


def _pairwise_body_distances(row: dict[str, str]) -> list[dict[str, object]]:
    values: list[tuple[str, float]] = []
    for body in BODY_ORDER:
        longitude = _float(row.get(f"{body}_sidereal_longitude", ""))
        if longitude is not None:
            values.append((body, longitude))
    distances: list[dict[str, object]] = []
    for index, (body_a, long_a) in enumerate(values):
        for body_b, long_b in values[index + 1 :]:
            distances.append({"body1": body_a, "body2": body_b, "distance": _circular_distance(long_a, long_b)})
    distances.sort(key=lambda item: (float(item["distance"]), str(item["body1"]), str(item["body2"])))
    return distances


def _stack_json(counter: Counter[str], label: str) -> str:
    records = [{label: key, "count": count} for key, count in sorted(counter.items()) if key]
    records.sort(key=lambda item: (-int(item["count"]), str(item[label])))
    return _compact_json(records)


def _parse_json_list(value: str) -> list[dict[str, object]]:
    if not value:
        return []
    parsed = json.loads(value)
    if not isinstance(parsed, list):
        return []
    return [item for item in parsed if isinstance(item, dict)]


def _transit_to_transit_aspects(events: list[dict[str, str]]) -> list[dict[str, object]]:
    records: list[dict[str, object]] = []
    for event in events:
        if event.get("event_type") == "ASPECT" and event.get("body_a") and event.get("body_b"):
            orb = abs(float(event.get("exact_residual_degrees") or 0.0))
            aspect = event.get("aspect_name", "")
            records.append(
                {
                    "body1": event["body_a"],
                    "body2": event["body_b"],
                    "aspect": aspect,
                    "aspect_system": "GEOMETRIC",
                    "orb_deg": round(orb, 9),
                    "applying": True,
                    "separating": False,
                    "orb_change_per_day": _float(event.get("relative_speed_degrees_per_day", "")),
                    "exact_eta_hours": 0.0,
                    "days_to_exact": 0.0,
                    "days_since_exact": 0.0,
                    "strength_score": round(1.0 / (1.0 + orb), 9),
                    "category": "|".join(sorted({_body_category(event["body_a"]), _body_category(event["body_b"])})),
                    "body1_speed_tier": _speed_tier(event["body_a"]),
                    "body2_speed_tier": _speed_tier(event["body_b"]),
                }
            )
        for context in _parse_json_list(event.get("active_context_aspects_json", "")):
            body_a = str(context.get("body_a", ""))
            body_b = str(context.get("body_b", ""))
            orb = float(context.get("orb_degrees", 0.0) or 0.0)
            phase = str(context.get("phase", ""))
            records.append(
                {
                    "body1": body_a,
                    "body2": body_b,
                    "aspect": str(context.get("aspect", "")),
                    "aspect_system": "GEOMETRIC",
                    "orb_deg": round(orb, 9),
                    "applying": phase == "APPLYING",
                    "separating": phase == "SEPARATING",
                    "orb_change_per_day": None,
                    "exact_eta_hours": None,
                    "days_to_exact": None,
                    "days_since_exact": None,
                    "strength_score": round(1.0 / (1.0 + orb), 9),
                    "category": "|".join(sorted({_body_category(body_a), _body_category(body_b)})),
                    "body1_speed_tier": _speed_tier(body_a),
                    "body2_speed_tier": _speed_tier(body_b),
                }
            )
    unique: dict[str, dict[str, object]] = {}
    for record in records:
        key = _compact_json(record)
        unique[key] = record
    out = list(unique.values())
    out.sort(key=lambda item: (str(item["body1"]), str(item["body2"]), str(item["aspect"]), float(item["orb_deg"])))
    return out


def _receiver_aspects(receiver_hits_json: str) -> list[dict[str, object]]:
    records: list[dict[str, object]] = []
    for index, hit in enumerate(_parse_json_list(receiver_hits_json), start=1):
        phase = str(hit.get("phase", ""))
        orb = float(hit.get("orb_degrees", 0.0) or 0.0)
        records.append(
            {
                "transit_body": str(hit.get("transit_body", "")),
                "natal_body_or_point": str(hit.get("receiver_point", "")),
                "aspect": str(hit.get("aspect", "")),
                "aspect_system": "NATAL_RECEIVER",
                "orb_deg": round(orb, 9),
                "applying": phase == "APPLYING",
                "separating": phase == "SEPARATING",
                "exact_eta_hours": None,
                "days_to_exact": None,
                "receiver_category": str(hit.get("receiver_category", "")),
                "natal_point_type": _natal_point_type(str(hit.get("receiver_point", ""))),
                "transit_speed_tier": _speed_tier(str(hit.get("transit_body", ""))),
                "receiver_weight": round(1.0 / (1.0 + orb), 9),
                "rank": index,
            }
        )
    records.sort(key=lambda item: (float(item["orb_deg"]), int(item["rank"]), str(item["transit_body"]), str(item["natal_body_or_point"])))
    for index, record in enumerate(records, start=1):
        record["rank"] = index
    return records


def _aspect_summary_fields(aspects: list[dict[str, object]], receiver_aspects: list[dict[str, object]]) -> dict[str, str]:
    def tt_count(threshold: float) -> str:
        return str(sum(1 for item in aspects if float(item.get("orb_deg", 999.0) or 999.0) <= threshold))

    def natal_count(threshold: float) -> str:
        return str(sum(1 for item in receiver_aspects if float(item.get("orb_deg", 999.0) or 999.0) <= threshold))

    return {
        "tt_aspect_count_total": str(len(aspects)),
        "tt_tight_aspect_count_0p25": tt_count(0.25),
        "tt_tight_aspect_count_0p50": tt_count(0.50),
        "tt_tight_aspect_count_1p00": tt_count(1.00),
        "tt_tight_aspect_count_2p00": tt_count(2.00),
        "tt_applying_count": str(sum(1 for item in aspects if bool(item.get("applying")))),
        "tt_separating_count": str(sum(1 for item in aspects if bool(item.get("separating")))),
        "slow_to_natal_hit_count": str(sum(1 for item in receiver_aspects if item.get("transit_speed_tier") == "SLOW_TO_NATAL")),
        "fast_to_natal_hit_count": str(sum(1 for item in receiver_aspects if item.get("transit_speed_tier") == "FAST_TO_NATAL")),
        "moon_to_natal_hit_count": str(sum(1 for item in receiver_aspects if item.get("transit_speed_tier") == "MOON_TO_NATAL")),
        "node_to_natal_hit_count": str(sum(1 for item in receiver_aspects if item.get("transit_speed_tier") == "NODE_TO_NATAL")),
        "luminary_hit_count": str(sum(1 for item in receiver_aspects if item.get("natal_point_type") == "LUMINARY")),
        "personal_hit_count": str(sum(1 for item in receiver_aspects if item.get("natal_point_type") == "PERSONAL")),
        "slow_natal_hit_count": str(sum(1 for item in receiver_aspects if item.get("natal_point_type") == "SLOW")),
        "tight_natal_hit_count_0p50": natal_count(0.50),
        "tight_natal_hit_count_1p00": natal_count(1.00),
        "applying_natal_hit_count": str(sum(1 for item in receiver_aspects if bool(item.get("applying")))),
        "separating_natal_hit_count": str(sum(1 for item in receiver_aspects if bool(item.get("separating")))),
    }


def _body_detail_fields(primary: dict[str, str], proximity: dict[str, str]) -> dict[str, str]:
    fields = {column: "" for column in BODY_DETAIL_COLUMNS}
    sun_longitude = _float(primary.get("Sun_sidereal_longitude", ""))
    for body in BODY_ORDER:
        longitude = _float(primary.get(f"{body}_sidereal_longitude", ""))
        classified = _longitude_classification(longitude)
        speed = _float(primary.get(f"{body}_longitude_speed", primary.get(f"{body}_speed", "")))
        station_signed = proximity.get(f"{body.lower()}_signed_days_from_station", "")
        station_direction = proximity.get(f"{body.lower()}_nearest_station_direction", "")
        sidereal_sign = primary.get(f"{body}_sidereal_sign", classified["sign"])
        navamsa_sign = _navamsa_sign_for_body(primary, body)
        navamsa_lord = _navamsa_lord_for_body(primary, body)
        distance_from_sun = (
            _circular_distance(longitude, sun_longitude)
            if longitude is not None and sun_longitude is not None and body != "Sun"
            else None
        )
        fields.update(
            {
                f"{body}_sidereal_longitude": primary.get(f"{body}_sidereal_longitude", _format_float(longitude, 9)),
                f"{body}_sidereal_sign": sidereal_sign,
                f"{body}_degree_in_sign": primary.get(f"{body}_vedic_degree_in_rashi", classified["degree_in_sign"]),
                f"{body}_nakshatra": primary.get(f"{body}_nakshatra", primary.get(f"{body}_vedic_nakshatra", classified["nakshatra"])),
                f"{body}_nakshatra_index": primary.get(f"{body}_vedic_nakshatra_index", classified["nakshatra_index"]),
                f"{body}_nakshatra_pada": primary.get(f"{body}_pada", primary.get(f"{body}_vedic_nakshatra_pada", classified["nakshatra_pada"])),
                f"{body}_nakshatra_lord": primary.get(f"{body}_vedic_nakshatra_lord", classified["nakshatra_lord"]),
                f"{body}_rashi_lord": primary.get(f"{body}_vedic_rashi_lord", classified["rashi_lord"]),
                f"{body}_navamsa_sign": navamsa_sign,
                f"{body}_navamsa_lord": navamsa_lord,
                f"{body}_speed": _format_float(speed, 12) if speed is not None else "",
                f"{body}_speed_abs": _format_float(abs(speed), 12) if speed is not None else "",
                f"{body}_retrograde": primary.get(f"{body}_retrograde", ""),
                f"{body}_station_state": _station_state_from_signed(station_direction, station_signed),
                f"{body}_days_to_station": str(abs(int(station_signed))) if station_signed.startswith("-") or station_signed == "0" else "",
                f"{body}_days_since_station": station_signed if station_signed and not station_signed.startswith("-") else "",
                f"{body}_combustion_applicable": _bool(body in COMBUSTION_APPLICABLE_BODIES),
                f"{body}_combustion_state": _combustion_state_for(body, distance_from_sun),
                f"{body}_distance_from_sun_deg": _format_float(distance_from_sun, 9),
                f"{body}_dignity": _dignity_for(body, sidereal_sign),
                f"{body}_house": "",
                f"{body}_house_degree": "",
            }
        )
    return fields


def _angle_fields(receiver_aspects: list[dict[str, object]], receiver_hits_json: str) -> dict[str, str]:
    fields = {column: "" for column in ANGLE_COLUMNS}
    for hit in _parse_json_list(receiver_hits_json):
        point = str(hit.get("receiver_point", ""))
        if point not in {"ASC", "MC"}:
            continue
        longitude = _float(hit.get("natal_sidereal_lahiri_longitude", ""))
        classified = _longitude_classification(longitude)
        prefix = "asc" if point == "ASC" else "mc"
        if not fields[f"{prefix}_sidereal_longitude"]:
            fields[f"{prefix}_sidereal_longitude"] = _format_float(longitude, 9) if longitude is not None else ""
            fields[f"{prefix}_sign"] = classified["sign"]
            fields[f"{prefix}_degree_in_sign"] = classified["degree_in_sign"]
            fields[f"{prefix}_nakshatra"] = classified["nakshatra"]
            fields[f"{prefix}_pada"] = classified["nakshatra_pada"]
    return fields


def _dispositor_fields() -> dict[str, str]:
    return {column: "" for column in DISPOSITOR_COLUMNS}


def _graha_yuddha_fields() -> dict[str, str]:
    fields = {column: "" for column in GRAHA_YUDDHA_COLUMNS}
    fields["graha_yuddha_present"] = "false"
    fields["graha_yuddha_pairs_json"] = "[]"
    for body in CORE_GRAHAS:
        fields[f"{body}_graha_yuddha_state"] = "NONE"
    return fields


def _availability_fields() -> dict[str, str]:
    return {
        "dignity_available": "true",
        "combustion_threshold_version": COMBUSTION_THRESHOLD_VERSION,
        "combustion_thresholds_json": _compact_json(COMBUSTION_THRESHOLD_CONFIG),
        "station_detail_available": "true",
        "eclipse_detail_available": "true",
        "nakshatra_ingress_available": "false",
        "nakshatra_ingress_timing_available": "false",
        "receiver_exact_timing_available": "false",
        "intraday_snapshots_available": "true",
        "intraday_snapshot_engine_version": INTRADAY_SNAPSHOT_ENGINE_VERSION,
        "intraday_snapshot_warnings_json": "[]",
        "graha_yuddha_available": "false",
        "vedic_drishti_available": "false",
        "dasha_available": "false",
        "dispositor_condition_available": "false",
    }


def _export_warnings_json(extra_codes: list[str] | None = None) -> str:
    codes = {
        "DASHA_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "DISPOSITOR_CONDITION_SCORES_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "GRAHA_YUDDHA_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "NAKSHATRA_INGRESS_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "RECEIVER_EXACT_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        "VEDIC_DRISHTI_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
    }
    codes.update(code for code in (extra_codes or []) if code)
    return _compact_json(sorted(codes))


def _validate_enriched_detail_available(enriched_rows: list[dict[str, str]]) -> None:
    if not enriched_rows:
        raise AllPlanetScanV2FullMatrixActualsValidationError(FULL_MATRIX_TARGET_UNAVAILABLE_MESSAGE)
    required = [f"{body}_sidereal_longitude" for body in CORE_GRAHAS]
    required.extend(f"{body}_sidereal_sign" for body in CORE_GRAHAS)
    required.extend(f"{body}_nakshatra" for body in CORE_GRAHAS)
    required.extend(f"{body}_pada" for body in CORE_GRAHAS)
    missing = [column for column in required if column not in enriched_rows[0]]
    if missing:
        raise AllPlanetScanV2FullMatrixActualsValidationError(FULL_MATRIX_TARGET_UNAVAILABLE_MESSAGE)
    populated = 0
    total = 0
    for row in enriched_rows:
        for column in required:
            total += 1
            if row.get(column, "") != "":
                populated += 1
    if total == 0 or populated / total < 0.95:
        raise AllPlanetScanV2FullMatrixActualsValidationError(FULL_MATRIX_TARGET_UNAVAILABLE_MESSAGE)


def _event_agg(events: list[dict[str, str]]) -> dict[str, str]:
    return {
        "enriched_event_count": str(len(events)),
        "enriched_event_ids_json": _compact_json([event.get("event_id", "") for event in events]),
        "enriched_event_labels_json": _compact_json(
            [{"event_id": event.get("event_id", ""), "event_time_utc": event.get("event_time_utc", ""), "event_label": event.get("event_label", "")} for event in events]
        ),
    }


def _panchanga_fields(day: str, primary: dict[str, str]) -> dict[str, str]:
    weekday_names = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    weekday_lords = ["Moon", "Mars", "Mercury", "Jupiter", "Venus", "Saturn", "Sun"]
    weekday_index = date.fromisoformat(day).weekday()
    tithi_index = primary.get("tithi_number", "")
    paksha = primary.get("paksha", "")
    sun_longitude = _float(primary.get("Sun_sidereal_longitude", ""))
    moon_longitude = _float(primary.get("Moon_sidereal_longitude", ""))
    moon_phase_angle = ""
    tithi_index_computed = ""
    tithi_pct_complete = ""
    if sun_longitude is not None and moon_longitude is not None:
        moon_sun_angle = (moon_longitude - sun_longitude) % 360.0
        moon_phase_angle = _format_float(moon_sun_angle, 9)
        tithi_float = moon_sun_angle / 12.0
        tithi_floor = int(tithi_float)
        tithi_index_computed = str(min(30, tithi_floor + 1))
        tithi_pct_complete = _format_float((tithi_float - tithi_floor) * 100.0, 9)
    elif tithi_index:
        moon_phase_angle = _format_float((float(tithi_index) - 1.0) * 12.0, 6)
    existing_index = _extract_label_index(tithi_index)
    computed_index = int(tithi_index_computed) if tithi_index_computed else None
    mismatch = False
    if existing_index is not None and computed_index is not None:
        difference = abs(existing_index - computed_index)
        mismatch = min(difference, 30 - difference) > 1
    karana_name = primary.get("karana", "")
    yoga_name = primary.get("nitya_yoga", "")
    return {
        "vara": weekday_names[weekday_index],
        "weekday_lord": weekday_lords[weekday_index],
        "tithi_index": tithi_index,
        "tithi_name": f"Tithi {tithi_index}" if tithi_index else "",
        "tithi_phase": paksha,
        "tithi_pct_complete": tithi_pct_complete,
        "tithi_index_computed": tithi_index_computed,
        "tithi_index_existing": "" if existing_index is None else str(existing_index),
        "tithi_index_mismatch_flag": _bool(mismatch),
        "tithi_name_readable": _tithi_readable(existing_index or computed_index, f"Tithi {tithi_index}" if tithi_index else ""),
        "karana_name": karana_name,
        "karana_name_readable": _karana_readable(karana_name),
        "nitya_yoga_name": yoga_name,
        "nitya_yoga_name_readable": _nitya_yoga_readable(yoga_name),
        "moon_nakshatra": primary.get("Moon_nakshatra", ""),
        "moon_nakshatra_pada": primary.get("Moon_pada", ""),
        "moon_nakshatra_lord": primary.get("Moon_vedic_nakshatra_lord", ""),
        "moon_sign": primary.get("Moon_sidereal_sign", ""),
        "moon_phase_angle": moon_phase_angle,
        "moon_phase_name": _moon_phase_name_from_angle(moon_phase_angle),
        "paksha": paksha,
        "amavasya_purnima_proximity": "true" if tithi_index in {"1", "15", "30"} else "false",
        "eclipse_season_flag": "true" if primary.get("days_since_previous_eclipse", "") or primary.get("days_until_next_eclipse", "") else "false",
        "days_to_nearest_eclipse": primary.get("days_until_next_eclipse", ""),
        "days_since_nearest_eclipse": primary.get("days_since_previous_eclipse", ""),
        "nearest_eclipse_type": primary.get("eclipse_type", ""),
        "nearest_eclipse_node": "",
        "moon_node_distance_deg": "",
        "sun_node_distance_deg": primary.get("eclipse_node_distance_degrees", ""),
        "hard_panchanga_flag": "true" if primary.get("eclipse_id", "") else "false",
        "panchanga_risk_score": "1" if primary.get("eclipse_id", "") else "0",
        "panchanga_risk_components_json": _compact_json(
            {
                "amavasya_purnima_proximity": tithi_index in {"1", "15", "30"},
                "eclipse_event_present": bool(primary.get("eclipse_id", "")),
                "eclipse_season_flag": bool(primary.get("days_since_previous_eclipse", "") or primary.get("days_until_next_eclipse", "")),
                "tithi_index_mismatch": mismatch,
            }
        ),
    }


def _node_distance_fields(row: dict[str, str]) -> dict[str, str]:
    sun = _float(row.get("Sun_sidereal_longitude", ""))
    moon = _float(row.get("Moon_sidereal_longitude", ""))
    rahu = _float(row.get("Rahu_sidereal_longitude", ""))
    ketu = _float(row.get("Ketu_sidereal_longitude", ""))
    if None in {sun, moon, rahu, ketu}:
        return {
            "moon_rahu_distance_deg": "",
            "moon_ketu_distance_deg": "",
            "sun_rahu_distance_deg": "",
            "sun_ketu_distance_deg": "",
            "moon_nearest_node": "",
            "sun_nearest_node": "",
            "moon_node_distance_deg": "",
            "sun_node_distance_deg": "",
            "nearest_eclipse_node": "",
            "eclipse_node_distance_deg": "",
            "nearest_eclipse_node_distance_deg": "",
            "eclipse_node_available": "false",
        }

    moon_rahu = _circular_distance(moon, rahu)
    moon_ketu = _circular_distance(moon, ketu)
    sun_rahu = _circular_distance(sun, rahu)
    sun_ketu = _circular_distance(sun, ketu)
    moon_nearest = "RAHU" if moon_rahu <= moon_ketu else "KETU"
    sun_nearest = "RAHU" if sun_rahu <= sun_ketu else "KETU"
    moon_node_distance = min(moon_rahu, moon_ketu)
    sun_node_distance = min(sun_rahu, sun_ketu)
    eclipse_type = row.get("nearest_eclipse_type", "").upper()
    if "SOLAR" in eclipse_type:
        eclipse_node = sun_nearest
        eclipse_distance = sun_node_distance
    elif "LUNAR" in eclipse_type:
        eclipse_node = moon_nearest
        eclipse_distance = moon_node_distance
    elif sun_node_distance <= moon_node_distance:
        eclipse_node = sun_nearest
        eclipse_distance = sun_node_distance
    else:
        eclipse_node = moon_nearest
        eclipse_distance = moon_node_distance

    return {
        "moon_rahu_distance_deg": _format_float(moon_rahu, 9),
        "moon_ketu_distance_deg": _format_float(moon_ketu, 9),
        "sun_rahu_distance_deg": _format_float(sun_rahu, 9),
        "sun_ketu_distance_deg": _format_float(sun_ketu, 9),
        "moon_nearest_node": moon_nearest,
        "sun_nearest_node": sun_nearest,
        "moon_node_distance_deg": _format_float(moon_node_distance, 9),
        "sun_node_distance_deg": _format_float(sun_node_distance, 9),
        "nearest_eclipse_node": eclipse_node,
        "eclipse_node_distance_deg": _format_float(eclipse_distance, 9),
        "nearest_eclipse_node_distance_deg": _format_float(eclipse_distance, 9),
        "eclipse_node_available": "true",
    }


def _typed_event_index(events: list[dict[str, str]], event_type: str) -> list[tuple[date, str, dict[str, str]]]:
    typed = [
        (date.fromisoformat(_date_from_event_time(event["event_time_utc"])), event["event_time_utc"], event)
        for event in events
        if event.get("event_type") == event_type and event.get("event_time_utc")
    ]
    typed.sort(key=lambda item: (item[0], item[1]))
    return typed


def _nearest_indexed_event(day: str, indexed_events: list[tuple[date, str, dict[str, str]]]) -> dict[str, str] | None:
    if not indexed_events:
        return None
    target = date.fromisoformat(day)
    dates = [item[0] for item in indexed_events]
    position = bisect_left(dates, target)
    candidates = []
    if position < len(indexed_events):
        candidates.append(indexed_events[position])
    if position > 0:
        candidates.append(indexed_events[position - 1])
    if not candidates:
        return None
    candidates.sort(key=lambda item: (abs((item[0] - target).days), item[1]))
    return candidates[0][2]


def _eclipse_type_from_event(event: dict[str, str] | None) -> str:
    if event is None:
        return ""
    explicit = event.get("eclipse_type", "") or event.get("eclipse_kind", "") or event.get("eclipse_subtype", "")
    if explicit:
        return explicit
    text = " ".join(
        [
            event.get("event_label", ""),
            event.get("event_description", ""),
            event.get("event_type_detail", ""),
        ]
    ).upper()
    if "SOLAR" in text:
        return "SOLAR"
    if "LUNAR" in text:
        return "LUNAR"
    return "ECLIPSE"


def _proximity_fields_for_nearest(
    day: str,
    primary: dict[str, str],
    station: dict[str, str] | None,
    ingress: dict[str, str] | None,
    eclipse: dict[str, str] | None,
) -> dict[str, str]:
    target = date.fromisoformat(day)
    def event_days(event: dict[str, str] | None) -> int | None:
        if event is None:
            return None
        return abs((date.fromisoformat(_date_from_event_time(event["event_time_utc"])) - target).days)

    def signed_event_days(event: dict[str, str] | None) -> int | None:
        if event is None:
            return None
        event_date = date.fromisoformat(_date_from_event_time(event["event_time_utc"]))
        return (target - event_date).days

    station_days = event_days(station)
    ingress_days = event_days(ingress)
    eclipse_days = event_days(eclipse)
    station_signed = signed_event_days(station)
    ingress_signed = signed_event_days(ingress)
    eclipse_signed = signed_event_days(eclipse)
    station_body = station.get("station_body", "") if station else ""
    ingress_body = ingress.get("ingress_body", "") if ingress else ""
    eclipse_type = _eclipse_type_from_event(eclipse)
    fields = {
        "any_station_within_1d": _bool(station_days is not None and station_days <= 1),
        "any_station_within_3d": _bool(station_days is not None and station_days <= 3),
        "any_station_within_5d": _bool(station_days is not None and station_days <= 5),
        "station_body_nearest": station_body,
        "station_days_abs_nearest": "" if station_days is None else str(station_days),
        "station_direction_nearest": station.get("station_direction", "") if station else "",
        "nearest_station_body": station_body,
        "nearest_station_direction": station.get("station_direction", "") if station else "",
        "signed_days_from_nearest_station": "" if station_signed is None else str(station_signed),
        "abs_days_from_nearest_station": "" if station_days is None else str(station_days),
        "mercury_station_within_3d": _bool(station_body == "Mercury" and station_days is not None and station_days <= 3),
        "venus_station_within_3d": _bool(station_body == "Venus" and station_days is not None and station_days <= 3),
        "mars_station_within_5d": _bool(station_body == "Mars" and station_days is not None and station_days <= 5),
        "jupiter_station_within_7d": _bool(station_body == "Jupiter" and station_days is not None and station_days <= 7),
        "saturn_station_within_7d": _bool(station_body == "Saturn" and station_days is not None and station_days <= 7),
        "rahu_ketu_station_or_node_flag": _bool(station_body in NODE_BODIES),
        "eclipse_within_3d": _bool(eclipse_days is not None and eclipse_days <= 3),
        "eclipse_within_7d": _bool(eclipse_days is not None and eclipse_days <= 7),
        "eclipse_within_14d": _bool(eclipse_days is not None and eclipse_days <= 14),
        "nearest_eclipse_type": eclipse_type,
        "nearest_eclipse_node_distance_deg": primary.get("eclipse_node_distance_degrees", ""),
        "signed_days_from_nearest_eclipse": "" if eclipse_signed is None else str(eclipse_signed),
        "abs_days_from_nearest_eclipse": "" if eclipse_days is None else str(eclipse_days),
        "eclipse_node_distance_deg": primary.get("eclipse_node_distance_degrees", ""),
        "any_ingress_within_1d": _bool(ingress_days is not None and ingress_days <= 1),
        "any_ingress_within_3d": _bool(ingress_days is not None and ingress_days <= 3),
        "ingress_body_nearest": ingress_body,
        "ingress_days_abs_nearest": "" if ingress_days is None else str(ingress_days),
        "ingress_from_sign": ingress.get("ingress_from_sign", "") if ingress else "",
        "ingress_to_sign": ingress.get("ingress_to_sign", "") if ingress else "",
        "nearest_ingress_body": ingress_body,
        "signed_days_from_nearest_ingress": "" if ingress_signed is None else str(ingress_signed),
        "nakshatra_ingress_within_1d": _bool(ingress is not None and ingress.get("ingress_zodiac") == "NAKSHATRA" and ingress_days is not None and ingress_days <= 1),
        "nakshatra_ingress_body_nearest": ingress_body if ingress and ingress.get("ingress_zodiac") == "NAKSHATRA" else "",
        "nakshatra_ingress_days_abs_nearest": "" if not ingress or ingress.get("ingress_zodiac") != "NAKSHATRA" or ingress_days is None else str(ingress_days),
        "nearest_nakshatra_ingress_body": ingress_body if ingress and ingress.get("ingress_zodiac") == "NAKSHATRA" else "",
        "signed_days_from_nearest_nakshatra_ingress": ""
        if not ingress or ingress.get("ingress_zodiac") != "NAKSHATRA" or ingress_signed is None
        else str(ingress_signed),
    }
    for body in ["Mercury", "Venus", "Mars", "Jupiter", "Saturn"]:
        fields[f"{body.lower()}_signed_days_from_station"] = str(station_signed) if station_body == body and station_signed is not None else ""
    return fields


def _precompute_proximity_fields(
    days: list[str],
    all_events: list[dict[str, str]],
    enriched_by_date: dict[str, list[dict[str, str]]],
) -> dict[str, dict[str, str]]:
    station_index = _typed_event_index(all_events, "STATION")
    ingress_index = _typed_event_index(all_events, "INGRESS")
    eclipse_index = _typed_event_index(all_events, "ECLIPSE")
    station_by_body: dict[str, list[tuple[date, str, dict[str, str]]]] = defaultdict(list)
    for item in station_index:
        body = item[2].get("station_body", "")
        if body:
            station_by_body[body].append(item)
    out: dict[str, dict[str, str]] = {}
    for day in days:
        primary = enriched_by_date.get(day, [{}])[0] if enriched_by_date.get(day) else {}
        fields = _proximity_fields_for_nearest(
            day,
            primary,
            _nearest_indexed_event(day, station_index),
            _nearest_indexed_event(day, ingress_index),
            _nearest_indexed_event(day, eclipse_index),
        )
        target = date.fromisoformat(day)
        for body, threshold in [("Mercury", 3), ("Venus", 3), ("Mars", 5), ("Jupiter", 7), ("Saturn", 7)]:
            body_station = _nearest_indexed_event(day, station_by_body.get(body, []))
            if body_station is None:
                signed = None
                abs_days = None
                direction = ""
            else:
                event_date = date.fromisoformat(_date_from_event_time(body_station["event_time_utc"]))
                signed = (target - event_date).days
                abs_days = abs(signed)
                direction = body_station.get("station_direction", "")
            prefix = body.lower()
            fields[f"{prefix}_signed_days_from_station"] = "" if signed is None else str(signed)
            fields[f"{prefix}_nearest_station_direction"] = direction
            fields[f"{prefix}_station_within_{threshold}d"] = _bool(abs_days is not None and abs_days <= threshold)
        out[day] = fields
    return out


def _compression_fields(primary: dict[str, str], aspects: list[dict[str, object]]) -> dict[str, str]:
    signs = Counter(primary.get(f"{body}_sidereal_sign", "") for body in BODY_ORDER if primary.get(f"{body}_sidereal_sign", ""))
    nakshatras = Counter(primary.get(f"{body}_nakshatra", "") for body in BODY_ORDER if primary.get(f"{body}_nakshatra", ""))
    padas = Counter(
        f"{primary.get(f'{body}_nakshatra', '')}:{primary.get(f'{body}_pada', '')}"
        for body in BODY_ORDER
        if primary.get(f"{body}_nakshatra", "") and primary.get(f"{body}_pada", "")
    )
    navamsa_by_body = {body: _navamsa_sign_for_body(primary, body) for body in CORE_GRAHAS}
    navamsas = Counter(sign for sign in navamsa_by_body.values() if sign)
    missing_navamsa_bodies = [body for body in CORE_GRAHAS if not navamsa_by_body.get(body, "")]
    distances = _pairwise_body_distances(primary)

    def max_item(counter: Counter[str]) -> tuple[str, int]:
        if not counter:
            return "", 0
        key, count = sorted(counter.items(), key=lambda item: (-item[1], item[0]))[0]
        return key, count

    rashi, rashi_count = max_item(signs)
    nakshatra, nakshatra_count = max_item(nakshatras)
    pada, pada_count = max_item(padas)
    navamsa_stack_max_count = max(navamsas.values()) if navamsas else 0
    navamsa_stack_max_sign = next((sign for sign in RASHI_NAMES if navamsas.get(sign, 0) == navamsa_stack_max_count), "") if navamsas else ""
    navamsa_stack_max_bodies = [body for body in CORE_GRAHAS if navamsa_by_body.get(body, "") == navamsa_stack_max_sign]
    navamsa_stack_counts = [
        {"navamsa_sign": sign, "count": navamsas[sign]}
        for sign in RASHI_NAMES
        if navamsas.get(sign, 0) > 0
    ]
    tight_orbs = [float(item["orb_deg"]) for item in aspects]

    def count_distance(threshold: float) -> str:
        return str(sum(1 for item in distances if float(item["distance"]) <= threshold))

    def count_aspect(threshold: float) -> str:
        return str(sum(1 for orb in tight_orbs if orb <= threshold))

    def min_pair(predicate) -> str:
        matches = [float(item["distance"]) for item in distances if predicate(str(item["body1"]), str(item["body2"]))]
        return _format_float(min(matches), 9) if matches else ""

    aspect_1d = [item for item in aspects if float(item["orb_deg"]) <= 1.0]
    return {
        "rashi_stack_max_count": str(rashi_count),
        "rashi_stack_max_sign": rashi,
        "nakshatra_stack_max_count": str(nakshatra_count),
        "nakshatra_stack_max_nakshatra": nakshatra,
        "pada_stack_max_count": str(pada_count),
        "pada_stack_max_key": pada,
        "navamsa_stack_max_count": str(navamsa_stack_max_count),
        "navamsa_stack_max_sign": navamsa_stack_max_sign,
        "navamsa_stack_counts_json": _compact_json(navamsa_stack_counts),
        "navamsa_stack_max_bodies_json": _compact_json(navamsa_stack_max_bodies),
        "navamsa_stack_missing_bodies_json": _compact_json(missing_navamsa_bodies),
        "subdegree_stack_count_0p25": count_distance(0.25),
        "subdegree_stack_count_0p50": count_distance(0.50),
        "subdegree_stack_count_1p00": count_distance(1.00),
        "subdegree_stack_count_2p00": count_distance(2.00),
        "subdegree_stack_count_3p00": count_distance(3.00),
        "tight_aspect_count_0p25": count_aspect(0.25),
        "tight_aspect_count_0p50": count_aspect(0.50),
        "tight_aspect_count_1p00": count_aspect(1.00),
        "tight_aspect_count_2p00": count_aspect(2.00),
        "tight_aspect_count_3p00": count_aspect(3.00),
        "slow_tight_aspect_count_1p00": str(sum(1 for item in aspect_1d if item["body1"] in SLOW_BODIES and item["body2"] in SLOW_BODIES)),
        "fast_to_slow_tight_aspect_count_1p00": str(
            sum(1 for item in aspect_1d if {item["body1"] in FAST_BODIES, item["body2"] in FAST_BODIES} == {True, False})
        ),
        "moon_node_tight_aspect_count_1p00": str(sum(1 for item in aspect_1d if "Moon" in {item["body1"], item["body2"]} and ({item["body1"], item["body2"]} & NODE_BODIES))),
        "mars_tight_aspect_count_1p00": str(sum(1 for item in aspect_1d if "Mars" in {item["body1"], item["body2"]})),
        "mars_to_slow_tight_aspect_count_1p00": str(sum(1 for item in aspect_1d if "Mars" in {item["body1"], item["body2"]} and ({item["body1"], item["body2"]} & SLOW_BODIES))),
        "mercury_tight_aspect_count_1p00": str(sum(1 for item in aspect_1d if "Mercury" in {item["body1"], item["body2"]})),
        "venus_tight_aspect_count_1p00": str(sum(1 for item in aspect_1d if "Venus" in {item["body1"], item["body2"]})),
        "sun_tight_aspect_count_1p00": str(sum(1 for item in aspect_1d if "Sun" in {item["body1"], item["body2"]})),
        "node_tight_aspect_count_1p00": str(sum(1 for item in aspect_1d if {item["body1"], item["body2"]} & NODE_BODIES)),
        "angle_tight_aspect_count_1p00": "0",
        "min_pairwise_planet_distance_deg": _format_float(float(distances[0]["distance"]), 9) if distances else "",
        "min_slow_pair_distance_deg": min_pair(lambda a, b: a in SLOW_BODIES and b in SLOW_BODIES),
        "min_mars_to_slow_orb_deg": min_pair(lambda a, b: "Mars" in {a, b} and bool({a, b} & SLOW_BODIES)),
        "min_fast_to_slow_orb_deg": min_pair(lambda a, b: bool({a, b} & FAST_BODIES) and bool({a, b} & SLOW_BODIES)),
        "min_moon_to_node_orb_deg": min_pair(lambda a, b: "Moon" in {a, b} and bool({a, b} & NODE_BODIES)),
        "min_node_to_luminary_orb_deg": min_pair(lambda a, b: bool({a, b} & NODE_BODIES) and bool({a, b} & {"Sun", "Moon"})),
        "pada_compression_json": _stack_json(padas, "pada_key"),
        "nakshatra_compression_json": _stack_json(nakshatras, "nakshatra"),
        "subdegree_stack_json": _compact_json(distances[:20]),
    }


def _bridge_fields(aspects: list[dict[str, object]]) -> dict[str, str]:
    def records_for(body: str, phase: str | None = None) -> list[dict[str, object]]:
        matches = [item for item in aspects if body in {item["body1"], item["body2"]}]
        if phase == "APPLYING":
            matches = [item for item in matches if bool(item["applying"])]
        if phase == "SEPARATING":
            matches = [item for item in matches if bool(item["separating"])]
        matches.sort(key=lambda item: float(item["orb_deg"]))
        return matches

    fast_records: dict[str, tuple[list[dict[str, object]], list[dict[str, object]]]] = {
        body: (records_for(body, "APPLYING"), records_for(body, "SEPARATING")) for body in FAST_BRIDGE_BODIES
    }
    mars_applying, mars_separating = fast_records["Mars"]
    moon_applying = records_for("Moon", "APPLYING")
    node_applying = [item for item in aspects if bool(item["applying"]) and ({item["body1"], item["body2"]} & NODE_BODIES)]
    slow_applying = [item for item in aspects if bool(item["applying"]) and item["body1"] in SLOW_BODIES and item["body2"] in SLOW_BODIES]
    slow_separating = [item for item in aspects if bool(item["separating"]) and item["body1"] in SLOW_BODIES and item["body2"] in SLOW_BODIES]
    slow_exact = [item for item in aspects if float(item["orb_deg"]) <= 1.0 and not bool(item["applying"]) and not bool(item["separating"])]

    def min_orb(records: list[dict[str, object]]) -> str:
        return _format_float(float(records[0]["orb_deg"]), 9) if records else ""

    out: dict[str, str] = {}
    for body, (applying, separating) in fast_records.items():
        prefix = body.lower()
        out.update(
            {
                f"{prefix}_applying_bridge_present": _bool(bool(applying)),
                f"{prefix}_applying_bridge_count": str(len(applying)),
                f"{prefix}_applying_bridge_min_orb": min_orb(applying),
                f"{prefix}_applying_targets_json": _compact_json(applying),
                f"{prefix}_separating_bridge_present": _bool(bool(separating)),
                f"{prefix}_separating_bridge_count": str(len(separating)),
                f"{prefix}_separating_bridge_min_orb": min_orb(separating),
                f"{prefix}_separating_targets_json": _compact_json(separating),
            }
        )
    out.update(
        {
        "mars_applying_bridge_present": _bool(bool(mars_applying)),
        "mars_applying_bridge_count": str(len(mars_applying)),
        "mars_applying_bridge_min_orb": min_orb(mars_applying),
        "mars_applying_bridge_targets_json": _compact_json(mars_applying),
        "mars_separating_bridge_present": _bool(bool(mars_separating)),
        "mars_separating_bridge_count": str(len(mars_separating)),
        "mars_separating_bridge_min_orb": min_orb(mars_separating),
        "mars_separating_bridge_targets_json": _compact_json(mars_separating),
        "moon_applying_trigger_count": str(len(moon_applying)),
        "moon_applying_trigger_min_orb": min_orb(moon_applying),
        "moon_applying_targets_json": _compact_json(moon_applying),
        "node_applying_trigger_count": str(len(node_applying)),
        "node_applying_trigger_min_orb": min_orb(node_applying),
        "node_applying_targets_json": _compact_json(node_applying),
        "slow_graha_applying_count": str(len(slow_applying)),
        "slow_graha_separating_count": str(len(slow_separating)),
        "slow_graha_exact_count_1p00": str(len(slow_exact)),
        }
    )
    return out


def _outer_triangle_fields(receiver_row: dict[str, str], slow_geometry_row: dict[str, str] | None) -> dict[str, str]:
    if slow_geometry_row is None:
        return {column: "" for column in OUTER_TRIANGLE_COLUMNS}
    orbs = [
        _float(slow_geometry_row.get("uranus_neptune_sextile_orb", "")),
        _float(slow_geometry_row.get("neptune_pluto_sextile_orb", "")),
        _float(slow_geometry_row.get("uranus_pluto_trine_orb", "")),
    ]
    real_orbs = [orb for orb in orbs if orb is not None]
    phases = [
        slow_geometry_row.get("uranus_neptune_sextile_phase", ""),
        slow_geometry_row.get("neptune_pluto_sextile_phase", ""),
        slow_geometry_row.get("uranus_pluto_trine_phase", ""),
    ]
    detail = [
        {"bodies": "Uranus-Neptune", "aspect": "SEXTILE", "orb": orbs[0], "phase": phases[0]},
        {"bodies": "Neptune-Pluto", "aspect": "SEXTILE", "orb": orbs[1], "phase": phases[1]},
        {"bodies": "Uranus-Pluto", "aspect": "TRINE", "orb": orbs[2], "phase": phases[2]},
    ]
    if not real_orbs:
        phase = "NONE"
    elif any(item == "EXACT" for item in phases):
        phase = "EXACT"
    elif all(item == "APPLYING" for item in phases):
        phase = "APPROACHING"
    elif any(item == "SEPARATING" for item in phases):
        phase = "SEPARATING"
    else:
        phase = "NONE"
    return {
        "outer_triangle_present": _bool(receiver_row.get("outer_triangle_tightness_band", "NONE") not in {"", "NONE"}),
        "outer_triangle_min_orb": _format_float(min(real_orbs), 9) if real_orbs else "",
        "outer_triangle_avg_orb": _format_float(mean(real_orbs), 9) if real_orbs else "",
        "outer_triangle_phase": phase,
        "outer_triangle_signed_days_from_exact": "",
        "outer_triangle_days_to_exact": "",
        "outer_triangle_days_since_exact": "",
        "outer_triangle_leg1_bodies": "Uranus-Neptune",
        "outer_triangle_leg1_orb": _format_float(orbs[0], 9) if orbs[0] is not None else "",
        "outer_triangle_leg2_bodies": "Neptune-Pluto",
        "outer_triangle_leg2_orb": _format_float(orbs[1], 9) if orbs[1] is not None else "",
        "outer_triangle_leg3_bodies": "Uranus-Pluto",
        "outer_triangle_leg3_orb": _format_float(orbs[2], 9) if orbs[2] is not None else "",
        "outer_triangle_detail_json": _compact_json(detail),
    }


def _market_series_features(market_rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    by_date = {row["date_utc"]: row for row in market_rows}
    trading_days = [row["date_utc"] for row in market_rows if _truth(row.get("actuals_available", ""))]
    trading_days.sort()
    returns = {day: _float(by_date[day].get("computed_close_to_close_return_pct", "")) for day in trading_days}

    out: dict[str, dict[str, str]] = {}
    for day, row in by_date.items():
        features = {column: "" for column in MARKET_DERIVED_COLUMNS + PRIOR_COLUMNS + FORWARD_COLUMNS}
        if not _truth(row.get("actuals_available", "")):
            out[day] = features
            continue
        index = trading_days.index(day)
        prev_day = trading_days[index - 1] if index > 0 else ""
        open_value = _float(row.get("open", ""))
        high_value = _float(row.get("high", ""))
        low_value = _float(row.get("low", ""))
        close_value = _float(row.get("close", ""))
        prev_close = _float(by_date[prev_day].get("close", "")) if prev_day else None
        computed = _float(row.get("computed_close_to_close_return_pct", ""))
        gap = _float(row.get("gap_pct", ""))
        features["adj_close"] = ""
        features["prev_close"] = _format_float(prev_close, 6)
        features["prev_adj_close"] = ""
        features["open_to_close_return_pct"] = _pct(close_value, open_value)
        features["true_range_pct"] = _pct(max(high_value or 0, prev_close or 0), min(low_value or 0, prev_close or low_value or 0))
        features["high_to_close_fade_pct"] = _pct(high_value, close_value)
        features["low_to_close_recovery_pct"] = _pct(close_value, low_value)
        if high_value is not None and low_value is not None and close_value is not None and high_value != low_value:
            features["close_location_in_range"] = _format_float((close_value - low_value) / (high_value - low_value))
        features["abs_close_to_close_return_pct"] = _format_float(abs(computed), 10) if computed is not None else ""
        features["direction"] = _direction(computed)
        features["magnitude"] = _magnitude(computed)
        features["gap_label"] = _gap_label(gap)
        features["session_label"] = _session_label(_float(features["open_to_close_return_pct"]))

        prior_values = [returns[trading_days[pos]] for pos in range(max(0, index - 20), index) if returns[trading_days[pos]] is not None]
        for lookback in [2, 3, 5, 10, 20]:
            vals = prior_values[-lookback:]
            features[f"prior_{lookback}d_return_sum_pct"] = _sum_pct(vals)
            if lookback in {3, 5, 10, 20}:
                features[f"prior_lookback_count_{lookback}d"] = str(len(vals))
        features["prior_1d_return_pct"] = _format_float(prior_values[-1], 10) if prior_values else ""
        prior_3d_sum = _float(features["prior_3d_return_sum_pct"])
        features["prior_3d_regime"] = _prior_regime(prior_3d_sum, int(features["prior_lookback_count_3d"] or 0))
        for lookback in [3, 5, 10, 20]:
            vals = [abs(value) for value in prior_values[-lookback:]]
            features[f"prior_{lookback}d_avg_abs_move_pct"] = _format_float(mean(vals), 10) if vals else ""
        for lookback in [5, 10]:
            vals = [abs(value) for value in prior_values[-lookback:]]
            features[f"prior_{lookback}d_max_abs_move_pct"] = _format_float(max(vals), 10) if vals else ""
            features[f"prior_{lookback}d_big_move_count_gt3"] = str(sum(1 for value in vals if value > 3.0))
            features[f"prior_{lookback}d_extreme_count_gt5"] = str(sum(1 for value in vals if value > 5.0))
        prior_5_avg = _float(features["prior_5d_avg_abs_move_pct"])
        features["prior_volatility_bucket"] = _volatility_bucket(prior_5_avg)
        features["prior10_sum_pct"] = features["prior_10d_return_sum_pct"]
        features["trend_state"] = _trend_state(_float(features["prior10_sum_pct"]))

        future_values = [returns[trading_days[pos]] for pos in range(index + 1, min(len(trading_days), index + 21)) if returns[trading_days[pos]] is not None]
        for lookahead in [1, 2, 3, 5, 10, 20]:
            vals = future_values[:lookahead]
            features[f"forward_room_count_{lookahead}d"] = str(len(vals))
            if len(vals) >= lookahead:
                total = sum(vals)
                if lookahead == 1:
                    features["next_1d_return_pct"] = _format_float(total, 10)
                    features["next_1d_direction"] = _direction(total)
                else:
                    features[f"next_{lookahead}d_return_sum_pct"] = _format_float(total, 10)
                    features[f"next_{lookahead}d_direction"] = _direction(total)
                if lookahead in {5, 10, 20}:
                    abs_vals = [abs(value) for value in vals]
                    features[f"next_{lookahead}d_max_abs_move_pct"] = _format_float(max(abs_vals), 10)
                    features[f"next_{lookahead}d_has_gt3_move"] = _bool(any(value > 3.0 for value in abs_vals))
                    features[f"next_{lookahead}d_has_gt5_move"] = _bool(any(value > 5.0 for value in abs_vals))
        out[day] = features
    return out


def _depth_scores(row: dict[str, str]) -> dict[str, str]:
    dignity_components: dict[str, dict[str, object]] = {}
    dignity_scores: list[float] = []
    for body in CORE_GRAHAS:
        dignity = row.get(f"{body}_dignity", "")
        score = DIGNITY_SCORE_MAP.get(dignity)
        dignity_components[body] = {"dignity": dignity, "score": score}
        if score is not None:
            dignity_scores.append(score)
    sign_dignity_score = mean(dignity_scores) if dignity_scores else None
    scores = {
        "sign_dignity_score": sign_dignity_score or 0.0,
        "pada_compression_score": min(int(row.get("pada_stack_max_count", "0") or 0), 4) / 2.0,
        "nakshatra_compression_score": min(int(row.get("nakshatra_stack_max_count", "0") or 0), 5) / 2.5,
        "subdegree_stack_score": min(int(row.get("subdegree_stack_count_1p00", "0") or 0), 5) / 2.5,
        "tight_aspect_score": min(int(row.get("tight_aspect_count_1p00", "0") or 0), 8) / 4.0,
        "fast_to_slow_bridge_score": 1.0 if int(row.get("fast_to_slow_tight_aspect_count_1p00", "0") or 0) > 0 else 0.0,
        "mars_bridge_score": 1.0 if _truth(row.get("mars_applying_bridge_present", "")) else 0.0,
        "moon_node_score": min(int(row.get("moon_node_tight_aspect_count_1p00", "0") or 0), 2) / 2.0,
        "eclipse_lag_score": 1.0 if _truth(row.get("eclipse_within_7d", "")) else 0.0,
        "station_lag_score": 1.0 if _truth(row.get("any_station_within_3d", "")) else 0.0,
        "ingress_lag_score": 1.0 if _truth(row.get("any_ingress_within_3d", "")) else 0.0,
        "eclipse_proximity_score": 1.0 if _truth(row.get("eclipse_within_7d", "")) else 0.0,
        "station_proximity_score": 1.0 if _truth(row.get("any_station_within_3d", "")) else 0.0,
        "ingress_proximity_score": 1.0 if _truth(row.get("any_ingress_within_3d", "")) else 0.0,
        "outer_triangle_exactness_score": 1.0 if row.get("outer_triangle_tightness_band", "") in {"EXTREME_1D", "PEAK_0_5D", "PEAK"} else 0.0,
        "panchanga_risk_score_component": _float(row.get("panchanga_risk_score", "")) or 0.0,
        "prior_volatility_score": 1.0 if row.get("prior_volatility_bucket", "") in {"VOLATILE", "VERY_VOLATILE"} else 0.0,
        "natal_receiver_specificity_score": min(int(row.get("receiver_hit_count", "0") or 0), 10) / 5.0,
        "receiver_specificity_score": min(int(row.get("receiver_hit_count", "0") or 0), 10) / 5.0,
    }
    total = sum(scores.values())
    out = {name: _format_float(value, 6) for name, value in scores.items()}
    out["sign_dignity_score_available"] = _bool(sign_dignity_score is not None)
    out["sign_dignity_score_components_json"] = _compact_json(dignity_components)
    out["detail_depth_score_total"] = _format_float(total, 6)
    out["detail_depth_score_version"] = "0.1.0"
    for threshold in [3, 4, 5, 6, 7]:
        out[f"detail_depth_ge_{threshold}"] = _bool(total >= threshold)
    return out


def _dasha_fields() -> dict[str, str]:
    fields = {column: "" for column in DASHA_COLUMNS}
    fields["dasha_available"] = "false"
    fields["dasha_boundary_within_3d"] = "false"
    fields["dasha_boundary_within_7d"] = "false"
    return fields


def _layer_tag_fields(row: dict[str, str]) -> dict[str, str]:
    slow_flags = {
        "outer_triangle_present": _truth(row.get("outer_triangle_present", "")),
        "rare_slow_container_present": _truth(row.get("rare_slow_container_present", "")),
        "slow_container_present": _truth(row.get("slow_container_present", "")),
        "slow_field_loading": _truth(row.get("slow_field_loading", "")),
        "slow_field_releasing": _truth(row.get("slow_field_releasing", "")),
        "outer_triangle_tightness_band": row.get("outer_triangle_tightness_band", ""),
    }
    fast_flags = {
        "fresh_mars_ignition_present": _truth(row.get("fresh_mars_ignition_present", "")),
        "mars_shock_separating": _truth(row.get("mars_shock_separating", "")),
        "moon_trigger_present": _truth(row.get("moon_trigger_present", "")),
        "fast_trigger_present": _truth(row.get("fast_trigger_present", "")),
        "non_lunar_fast_trigger_present": _truth(row.get("non_lunar_fast_trigger_present", "")),
    }
    receiver_flags = {
        "receiver_active": _truth(row.get("receiver_active", "")),
        "receiver_hit_count": int(row.get("receiver_hit_count", "0") or 0),
        "angle_hit_count": int(row.get("angle_hit_count", "0") or 0),
        "node_hit_count": int(row.get("node_hit_count", "0") or 0),
        "top_receiver_category": row.get("top_receiver_category", ""),
    }
    market_flags = {
        "actuals_available": _truth(row.get("actuals_available", "")),
        "direction": row.get("direction", ""),
        "magnitude": row.get("magnitude", ""),
        "gap_label": row.get("gap_label", ""),
        "prior_volatility_bucket": row.get("prior_volatility_bucket", ""),
    }
    slow_score = sum(1 for value in slow_flags.values() if value is True)
    fast_score = sum(1 for value in fast_flags.values() if value is True)
    receiver_score = min(receiver_flags["receiver_hit_count"], 10)
    timing_score = sum(
        1
        for column in ["any_station_within_3d", "eclipse_within_7d", "any_ingress_within_3d"]
        if _truth(row.get(column, ""))
    )
    return {
        "slow_field_flags_json": _compact_json(slow_flags),
        "fast_trigger_flags_json": _compact_json(fast_flags),
        "natal_receiver_exposure_json": _compact_json(receiver_flags),
        "market_benchmark_flags_json": _compact_json(market_flags),
        "slow_field_score": str(slow_score),
        "fast_trigger_score": str(fast_score),
        "natal_receiver_score": str(receiver_score),
        "volatility_depth_score": row.get("detail_depth_score_total", ""),
        "timing_lag_score": str(timing_score),
    }


def _schema_for_columns(columns: list[str]) -> list[dict[str, str]]:
    market_actual_columns = {
        "symbol",
        "is_trading_day",
        "actuals_available",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "vendor_change_pct",
        "computed_close_to_close_return_pct",
        "gap_pct",
        "intraday_range_pct",
        "data_quality_flags_json",
        "actuals_source_file",
        "actuals_source_max_date",
        "trading_date",
        "actuals_unavailable_reason",
    }
    at_open_columns = {"open", "gap_pct", "gap_label"}
    post_close_columns = {
        "high",
        "low",
        "close",
        "volume",
        "vendor_change_pct",
        "computed_close_to_close_return_pct",
        "open_to_close_return_pct",
        "intraday_range_pct",
        "true_range_pct",
        "high_to_close_fade_pct",
        "low_to_close_recovery_pct",
        "close_location_in_range",
        "abs_close_to_close_return_pct",
        "direction",
        "magnitude",
        "session_label",
    }
    future_actual_columns = {
        "next_1d_return_pct",
        "next_2d_return_pct",
        "next_5d_return_pct",
        "max_upside_next_5d_pct",
        "max_drawdown_next_5d_pct",
        "realized_volatility_next_5d_pct",
    }
    registry_columns = {
        "chart_id",
        "ticker",
        "candidate_time_label",
        "candidate_datetime_utc",
        "candidate_datetime_et",
        "natal_chart_datetime_utc",
        "natal_chart_datetime_et",
        "natal_chart_timezone",
        "primary_working_candidate",
        "timezone",
        "registry_version",
        "registry_version_used",
    }
    dignity_columns = {f"{body}_dignity" for body in CORE_GRAHAS}
    station_detail_columns = {
        f"{body}_{suffix}"
        for body in ["Mercury", "Venus", "Mars", "Jupiter", "Saturn"]
        for suffix in ["station_state", "days_to_station", "days_since_station"]
    }
    combustion_columns = {
        f"{body}_{suffix}"
        for body in BODY_ORDER
        for suffix in ["combustion_applicable", "combustion_state", "distance_from_sun_deg"]
    }
    available_flags = {
        "dignity_available",
        "combustion_threshold_version",
        "combustion_thresholds_json",
        "station_detail_available",
        "eclipse_detail_available",
        "sign_dignity_score_available",
        "intraday_snapshots_available",
        "intraday_snapshot_engine_version",
        "intraday_snapshot_warnings_json",
    }
    unavailable_flags = {
        "nakshatra_ingress_available",
        "nakshatra_ingress_timing_available",
        "receiver_exact_timing_available",
        "graha_yuddha_available",
        "dispositor_condition_available",
        "dasha_available",
        "vedic_drishti_available",
    }
    receiver_exact_timing_columns = {
        f"receiver_{index:02d}_{field}"
        for index in range(1, 21)
        for field in ["exact_eta_hours", "days_to_exact"]
    }
    schema = []
    for column in columns:
        when_known = "PRE_OPEN"
        source = "derived_astro"
        if column in PROVENANCE_COLUMNS:
            when_known = "PROVENANCE"
            source = "raw_scan"
        if column in registry_columns:
            when_known = "PROVENANCE"
            source = "registry"
        if column in market_actual_columns:
            source = "market_actuals"
            when_known = "POST_CLOSE" if column not in {"is_trading_day", "actuals_available", "actuals_unavailable_reason", "trading_date"} else "PROVENANCE"
        if column in RECEIVER_MATRIX_ACTUALS_COLUMNS:
            source = "market_actuals" if column in market_actual_columns else "receiver_matrix"
        if column in MARKET_DERIVED_COLUMNS:
            source = "derived_market"
            when_known = "POST_CLOSE"
        if column in at_open_columns:
            source = "derived_market" if column == "gap_label" else source
            when_known = "AT_OPEN"
        if column in post_close_columns:
            source = "derived_market" if column in MARKET_DERIVED_COLUMNS or column in {"direction", "magnitude"} else source
            when_known = "POST_CLOSE"
        if column in PRIOR_COLUMNS:
            source = "derived_market"
            when_known = "PRE_OPEN"
        if column in FORWARD_COLUMNS or column in future_actual_columns:
            source = "derived_market"
            when_known = "FUTURE_LABEL"
        if column.startswith("receiver_") or "receiver" in column or column in {"all_transit_to_natal_receiver_aspects_json", "transit_to_natal_receiver_aspects_json"}:
            source = "natal_receiver_matrix"
        if column in RULE_COLUMNS:
            source = "registry"
        if column in BODY_DETAIL_COLUMNS or column in ANGLE_COLUMNS:
            source = "enriched_scan"
        if column in INTRADAY_SNAPSHOT_COLUMNS:
            source = "derived_astro"
        if column in dignity_columns or column in station_detail_columns or column in combustion_columns:
            source = "derived_astro"
        if column in AVAILABILITY_COLUMNS:
            source = "derived_astro"
        if column in DISPOSITOR_COLUMNS or column in GRAHA_YUDDHA_COLUMNS or column in DASHA_COLUMNS or column == "vedic_drishti_available":
            source = "unavailable_placeholder"
        if column in available_flags:
            source = "derived_astro"
        if column in unavailable_flags or column in receiver_exact_timing_columns:
            source = "unavailable_placeholder"
        if column in LAYER_TAG_COLUMNS:
            source = "derived_astro" if column != "market_benchmark_flags_json" else "derived_market"
        description = f"All Planet Scan v2 full matrix field: {column}"
        if any(column.startswith(f"{body}_") for body in OUTER_BODIES):
            description += " (OUTER_OVERLAY)"
        schema.append(
            {
                "column_name": column,
                "dtype": "string",
                "description": description,
                "when_known": when_known,
                "source": source,
            }
        )
    return schema


def _write_schema(path: Path, columns: list[str], scan_start_utc: str, scan_end_utc: str) -> str:
    payload = {
        "schema": "APS_FULL_MATRIX_ACTUALS_SCHEMA_V0_1",
        "schema_version": FULL_MATRIX_SCHEMA_VERSION,
        "scan_start_utc": scan_start_utc,
        "scan_end_utc": scan_end_utc,
        "outer_triangle_tightness_bands": ["NONE", "WIDE_3D", "TIGHT_2D", "VERY_TIGHT_1_5D", "EXTREME_1D", "PEAK_0_5D", "PEAK"],
        "columns": _schema_for_columns(columns),
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(_schema_json(payload) + "\n", encoding="utf-8")
    return sha256(path.read_bytes()).hexdigest()


def _validate_detail_availability(columns: list[str], rows: list[dict[str, str]], label: str) -> None:
    required_flags = [
        "dignity_available",
        "station_detail_available",
        "eclipse_detail_available",
        "nakshatra_ingress_available",
        "nakshatra_ingress_timing_available",
        "receiver_exact_timing_available",
        "dasha_available",
        "graha_yuddha_available",
        "vedic_drishti_available",
        "dispositor_condition_available",
    ]
    missing_flags = [column for column in required_flags if column not in columns]
    if missing_flags:
        raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} missing availability flags: {missing_flags}")

    dignity_rows = [row for row in rows if _truth(row.get("dignity_available", ""))]
    if dignity_rows:
        for body in CORE_GRAHAS:
            column = f"{body}_dignity"
            if column not in columns:
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} missing dignity column: {column}")
            if all(not row.get(column, "") for row in dignity_rows):
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has entirely blank {column} while dignity_available=true.")
            if any(not row.get(column, "") for row in dignity_rows):
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has blank {column} rows while dignity_available=true.")

    for row in rows:
        warnings = json.loads(row.get("export_warnings_json", "[]") or "[]")
        if not isinstance(warnings, list) or warnings != sorted(set(warnings)):
            raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has non-deterministic export_warnings_json.")
        false_flag_warning_codes = {
            "nakshatra_ingress_available": "NAKSHATRA_INGRESS_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
            "nakshatra_ingress_timing_available": "NAKSHATRA_INGRESS_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
            "receiver_exact_timing_available": "RECEIVER_EXACT_TIMING_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
            "dasha_available": "DASHA_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
            "graha_yuddha_available": "GRAHA_YUDDHA_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
            "vedic_drishti_available": "VEDIC_DRISHTI_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
            "dispositor_condition_available": "DISPOSITOR_CONDITION_SCORES_NOT_AVAILABLE_FROM_CURRENT_SCANNER",
        }
        for flag, code in false_flag_warning_codes.items():
            if row.get(flag) == "false" and code not in warnings:
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has {flag}=false without warning {code}.")

        has_eclipse_distance = bool(row.get("signed_days_from_nearest_eclipse", "") or row.get("abs_days_from_nearest_eclipse", ""))
        if has_eclipse_distance and _truth(row.get("eclipse_detail_available", "")) and not row.get("nearest_eclipse_type", ""):
            raise AllPlanetScanV2FullMatrixActualsValidationError(
                f"{label} has eclipse distance without nearest_eclipse_type on {row.get('date_utc', '')}."
            )
        for body in ["Mercury", "Venus", "Mars", "Jupiter", "Saturn"]:
            distance = row.get(f"{body}_distance_from_sun_deg", "")
            state = row.get(f"{body}_combustion_state", "")
            if distance and not state:
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has blank {body}_combustion_state with populated distance.")
            if state and state not in {"DEEP_COMBUST", "COMBUST", "UNDER_SUN_BEAMS", "CLEAR", "NOT_APPLICABLE"}:
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has invalid {body}_combustion_state: {state}")
        for column in [
            "moon_node_distance_deg",
            "sun_node_distance_deg",
            "moon_rahu_distance_deg",
            "moon_ketu_distance_deg",
            "sun_rahu_distance_deg",
            "sun_ketu_distance_deg",
            "eclipse_node_distance_deg",
        ]:
            value = _float(row.get(column, ""))
            if value is not None and not (0.0 <= value <= 180.0):
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has out-of-range {column}: {value}")
        if _truth(row.get("eclipse_node_available", "")) and row.get("nearest_eclipse_node", "") not in {"RAHU", "KETU"}:
            raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has inferable eclipse node without RAHU/KETU label.")
        tithi_pct = _float(row.get("tithi_pct_complete", ""))
        if tithi_pct is not None and not (0.0 <= tithi_pct < 100.0):
            raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has out-of-range tithi_pct_complete: {tithi_pct}")
        if row.get("moon_phase_angle", "") and not row.get("moon_phase_name", ""):
            raise AllPlanetScanV2FullMatrixActualsValidationError(
                f"{label} has moon_phase_angle without moon_phase_name on {row.get('date_utc', '')}."
            )
        tithi_computed = row.get("tithi_index_computed", "")
        if tithi_computed and not (1 <= int(tithi_computed) <= 30):
            raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has out-of-range tithi_index_computed: {tithi_computed}")
        if row.get("sign_dignity_score_available") == "true":
            score = _float(row.get("sign_dignity_score", ""))
            if score is None or not (-2.0 <= score <= 2.0):
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has invalid sign_dignity_score: {row.get('sign_dignity_score', '')}")
            json.loads(row.get("sign_dignity_score_components_json", "{}") or "{}")
        navamsa_values = {body: row.get(f"{body}_navamsa_sign", "") for body in CORE_GRAHAS}
        populated_navamsas = [value for value in navamsa_values.values() if value]
        if populated_navamsas:
            navamsa_counts = Counter(populated_navamsas)
            expected_count = max(navamsa_counts.values())
            expected_sign = next(sign for sign in RASHI_NAMES if navamsa_counts.get(sign, 0) == expected_count)
            if row.get("navamsa_stack_max_count", "") != str(expected_count):
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has incorrect navamsa_stack_max_count on {row.get('date_utc', '')}.")
            if row.get("navamsa_stack_max_sign", "") != expected_sign:
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"{label} has incorrect navamsa_stack_max_sign on {row.get('date_utc', '')}.")


def _build_columns(receiver_matrix_fields: list[str], receiver_hits_fields: list[str], enriched_fields: list[str]) -> list[str]:
    columns: list[str] = []
    for group in [
        PROVENANCE_COLUMNS,
        AVAILABILITY_COLUMNS,
        RECEIVER_MATRIX_ACTUALS_COLUMNS,
        MARKET_DERIVED_COLUMNS,
        PRIOR_COLUMNS,
        FORWARD_COLUMNS,
        receiver_matrix_fields,
        receiver_hits_fields,
        enriched_fields,
        BODY_DETAIL_COLUMNS,
        DISPOSITOR_COLUMNS,
        ANGLE_COLUMNS,
        EVENT_AGG_COLUMNS,
        PANCHANGA_COLUMNS,
        INTRADAY_SNAPSHOT_COLUMNS,
        ASPECT_COLUMNS,
        RECEIVER_TOP_COLUMNS,
        COMPRESSION_COLUMNS,
        BRIDGE_COLUMNS,
        PROXIMITY_COLUMNS,
        OUTER_TRIANGLE_COLUMNS,
        GRAHA_YUDDHA_COLUMNS,
        DASHA_COLUMNS,
        DEPTH_COLUMNS,
        LAYER_TAG_COLUMNS,
        RULE_COLUMNS,
    ]:
        for column in group:
            if column not in columns:
                columns.append(column)
    return columns


def build_all_planet_scan_v2_full_matrix_actuals(
    *,
    enriched_rows: list[dict[str, str]],
    receiver_matrix_rows: list[dict[str, str]],
    receiver_hits_rows: list[dict[str, str]],
    market_actuals_rows: list[dict[str, str]],
    receiver_matrix_actuals_rows: list[dict[str, str]],
    natal_registry_rows: list[dict[str, str]],
    slow_geometry_rows: list[dict[str, str]] | None = None,
    receiver_matrix_fields: list[str] | None = None,
    receiver_hits_fields: list[str] | None = None,
    enriched_fields: list[str] | None = None,
) -> tuple[list[str], list[dict[str, str]]]:
    _require_columns("enriched scan", enriched_rows, ["schema_version", "scanner_version", "event_time_utc", "event_id", "event_label"])
    _require_columns("receiver matrix", receiver_matrix_rows, ["date_utc", "chart_id", "candidate_time_label", "primary_working_candidate"])
    _require_columns("receiver hits", receiver_hits_rows, ["date_utc", "chart_id", "receiver_hits_json", "natal_utc_datetime", "natal_timezone"])
    _require_columns("market actuals", market_actuals_rows, ["date_utc", "actuals_available", "data_quality_flags_json"])
    _require_columns("receiver matrix actuals", receiver_matrix_actuals_rows, RECEIVER_MATRIX_ACTUALS_COLUMNS)
    _require_columns("natal chart registry", natal_registry_rows, ["chart_id", "event_datetime_utc", "event_date", "event_time_local", "timezone"])

    receiver_matrix_fields = receiver_matrix_fields or list(receiver_matrix_rows[0])
    receiver_hits_fields = receiver_hits_fields or list(receiver_hits_rows[0])
    enriched_fields = enriched_fields or list(enriched_rows[0])
    columns = _build_columns(receiver_matrix_fields, receiver_hits_fields, enriched_fields)

    rma_by_key = _read_keyed(receiver_matrix_actuals_rows, ("date_utc", "chart_id"), "receiver matrix actuals")
    receiver_by_key = _read_keyed(receiver_matrix_rows, ("date_utc", "chart_id"), "receiver matrix")
    hits_by_key = _read_keyed(receiver_hits_rows, ("date_utc", "chart_id"), "receiver hits")
    market_by_date = _read_keyed(market_actuals_rows, ("date_utc",), "market actuals")
    registry_by_chart = _read_keyed(natal_registry_rows, ("chart_id",), "natal chart registry")
    slow_by_date = _read_keyed(slow_geometry_rows or [], ("date_utc",), "slow geometry") if slow_geometry_rows else {}
    enriched_by_date = _group_enriched_by_date(enriched_rows)
    all_events = [event for rows in enriched_by_date.values() for event in rows]
    market_features = _market_series_features(market_actuals_rows)
    receiver_days = sorted({key[0] for key in rma_by_key})
    snapshot_cache = PositionCache()
    metadata_template = enriched_rows[0]
    proximity_by_date = _precompute_proximity_fields(receiver_days, all_events, enriched_by_date)

    receiver_keys = set(receiver_by_key)
    rma_keys = set(rma_by_key)
    if receiver_keys != rma_keys:
        missing = sorted(receiver_keys - rma_keys)[:10]
        extra = sorted(rma_keys - receiver_keys)[:10]
        raise AllPlanetScanV2FullMatrixActualsValidationError(f"receiver matrix actuals key mismatch; missing {missing}, extra {extra}")

    output: list[dict[str, str]] = []
    for key in sorted(rma_by_key, key=lambda item: (item[0], _sort_chart(item[1]))):
        day, chart_id = key
        rma = rma_by_key[key]
        receiver = receiver_by_key[key]
        hit = hits_by_key.get(key, {})
        market = market_by_date.get((day,), {})
        registry = registry_by_chart.get((chart_id,), {})
        events = enriched_by_date.get(day, [])
        primary = _snapshot_row_at_et(day, "12:00:00", snapshot_cache, metadata_template)
        aspects = _transit_to_transit_aspects(events)
        receiver_aspects = _receiver_aspects(hit.get("receiver_hits_json", ""))
        proximity_fields = proximity_by_date.get(day, {column: "" for column in PROXIMITY_COLUMNS})
        candidate_time_label = receiver.get("candidate_time_label", "")
        candidate_timezone = registry.get("timezone", hit.get("natal_timezone", "America/New_York")) or "America/New_York"
        candidate_day = market.get("trading_date", "") or day
        candidate_fields = _candidate_datetime_fields(candidate_day, candidate_time_label, candidate_timezone)
        natal_chart_et = (
            f"{registry.get('event_date', '')}T{registry.get('event_time_local', '')}"
            f"{'[' + registry.get('timezone', '') + ']' if registry.get('timezone') else ''}"
        )

        row: dict[str, str] = {column: "" for column in columns}
        row.update(rma)
        for source in [receiver, hit, primary]:
            for column, value in source.items():
                if column in columns and row.get(column, "") == "":
                    row[column] = value
        row.update(_event_agg(events))
        row.update(_panchanga_fields(day, primary))
        receiver_aspects_json = _compact_json(receiver_aspects)
        row.update(
            {
                "transit_to_transit_aspects_json": _compact_json(aspects),
                "transit_to_natal_receiver_aspects_json": receiver_aspects_json,
                "all_transit_to_natal_receiver_aspects_json": receiver_aspects_json,
            }
        )
        row.update(_aspect_summary_fields(aspects, receiver_aspects))

        for index, item in enumerate(receiver_aspects[:20], start=1):
            prefix = f"receiver_{index:02d}"
            row[f"{prefix}_transit_body"] = str(item["transit_body"])
            row[f"{prefix}_natal_body"] = str(item["natal_body_or_point"])
            row[f"{prefix}_aspect"] = str(item["aspect"])
            row[f"{prefix}_orb"] = _format_float(float(item["orb_deg"]), 9)
            row[f"{prefix}_applying"] = _bool(bool(item["applying"]))
            row[f"{prefix}_separating"] = _bool(bool(item["separating"]))
            row[f"{prefix}_exact_eta_hours"] = ""
            row[f"{prefix}_days_to_exact"] = ""
            row[f"{prefix}_category"] = str(item["receiver_category"])
            row[f"{prefix}_natal_point_type"] = str(item["natal_point_type"])
            row[f"{prefix}_transit_speed_tier"] = str(item["transit_speed_tier"])
            row[f"{prefix}_weight"] = _format_float(float(item["receiver_weight"]), 9)

        row.update(_body_detail_fields(primary, proximity_fields) if primary else {column: "" for column in BODY_DETAIL_COLUMNS})
        row.update(_dispositor_fields())
        row.update(_angle_fields(receiver_aspects, hit.get("receiver_hits_json", "")))
        row.update(_compression_fields(primary, aspects) if primary else {column: "" for column in COMPRESSION_COLUMNS})
        row.update(_bridge_fields(aspects))
        row.update(proximity_fields)
        row.update(_node_distance_fields(row))
        row.update(_outer_triangle_fields(receiver, slow_by_date.get((day,))))
        row.update(_graha_yuddha_fields())
        row.update(market_features.get(day, {}))
        row.update(_dasha_fields())
        row.update(_availability_fields())
        row.update(_intraday_snapshot_fields(day, snapshot_cache, metadata_template, row))

        flags = json.loads(market.get("data_quality_flags_json", "[]")) if market else []
        if _truth(row.get("actuals_available", "")):
            unavailable_reason = ""
        elif not market:
            unavailable_reason = "ACTUALS_JOIN_MISSING"
        elif "ACTUALS_AFTER_SOURCE_MAX_DATE" in flags:
            unavailable_reason = "ACTUALS_AFTER_SOURCE_MAX_DATE"
        elif "NON_TRADING_DATE" in flags:
            unavailable_reason = "NON_TRADING_DAY"
        else:
            unavailable_reason = "ACTUALS_JOIN_MISSING"

        row.update(
            {
                "export_version": FULL_MATRIX_ACTUALS_EXPORT_VERSION,
                "full_matrix_actuals_version": FULL_MATRIX_ACTUALS_VERSION,
                "scanner_version": primary.get("scanner_version", receiver.get("source_scanner_version", "")),
                "registry_version": hit.get("source_registry_version", receiver.get("source_registry_version", "")),
                "source_start_date": day if not receiver.get("scan_start_utc") else receiver["scan_start_utc"].split("T", 1)[0],
                "source_end_date": day if not receiver.get("scan_end_utc") else receiver["scan_end_utc"].split("T", 1)[0],
                "actuals_source_file": market.get("source_market_file_path", ""),
                "actuals_source_max_date": market.get("source_market_max_date", ""),
                "date_utc": day,
                "date_et": day,
                "trading_date": market.get("trading_date", ""),
                "actuals_unavailable_reason": unavailable_reason,
                "chart_id": chart_id,
                "ticker": market.get("symbol", "SOXX"),
                "candidate_time_label": candidate_time_label,
                "candidate_datetime_utc": candidate_fields["candidate_datetime_utc"],
                "candidate_datetime_et": candidate_fields["candidate_datetime_et"],
                "natal_chart_datetime_utc": registry.get("event_datetime_utc", hit.get("natal_utc_datetime", "")),
                "natal_chart_datetime_et": natal_chart_et,
                "natal_chart_timezone": registry.get("timezone", hit.get("natal_timezone", "")),
                "primary_working_candidate": receiver.get("primary_working_candidate", ""),
                "timezone": candidate_timezone,
                "ayanamsha_name": primary.get("vedic_ayanamsha_name", hit.get("ayanamsha_name", "")),
                "ayanamsha_value": primary.get("vedic_ayanamsha_degrees", primary.get("lahiri_ayanamsha_degrees", "")),
                "ephemeris_source": "Swiss Ephemeris",
                "ephemeris_version": primary.get("ephemeris_version", ""),
                "export_warnings_json": _export_warnings_json(["TITHI_INDEX_MISMATCH_REVIEW"] if row.get("tithi_index_mismatch_flag") == "true" else []),
                "vedic_drishti_available": "false",
                "top_receiver_natal_body": row.get("top_receiver_point", ""),
                "top_receiver_rank": "1" if row.get("top_receiver_point", "") else "",
                "registry_version_used": "",
                "preopen_rule_ids_fired": "",
                "atopen_rule_ids_fired": "",
                "posthoc_rule_ids_fired": "",
                "volatility_candidate_ids_fired": "",
            }
        )
        row.update(_depth_scores(row))
        row.update(_layer_tag_fields(row))
        row["row_id"] = sha256(f"{day}|{chart_id}|{row.get('candidate_time_label', '')}|{row.get('primary_working_candidate', '')}".encode("utf-8")).hexdigest()[:24]
        hash_payload = {column: row.get(column, "") for column in columns if column != "row_hash"}
        row["row_hash"] = sha256(_compact_json(hash_payload).encode("utf-8")).hexdigest()
        output.append({column: row.get(column, "") for column in columns})
    validate_full_matrix_actuals_rows(columns, output)
    return columns, output


def validate_full_matrix_actuals_rows(columns: list[str], rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2FullMatrixActualsValidationError("Full matrix actuals rows cannot be empty.")
    _validate_detail_availability(columns, rows, "Full matrix actuals")
    for required in RECEIVER_MATRIX_ACTUALS_COLUMNS:
        if required not in columns:
            raise AllPlanetScanV2FullMatrixActualsValidationError(f"Full matrix actuals missing receiver-matrix-actuals column: {required}")
    keys = [(row["date_utc"], row["chart_id"]) for row in rows]
    if len(keys) != len(set(keys)):
        raise AllPlanetScanV2FullMatrixActualsValidationError("Full matrix actuals has duplicate date/chart rows.")
    if rows != sorted(rows, key=lambda row: (row["date_utc"], _sort_chart(row["chart_id"]))):
        raise AllPlanetScanV2FullMatrixActualsValidationError("Full matrix actuals rows are not sorted.")
    for row in rows:
        if list(row) != columns:
            raise AllPlanetScanV2FullMatrixActualsValidationError("Full matrix actuals columns are not in the expected order.")
        for column in [
            "transit_to_transit_aspects_json",
            "transit_to_natal_receiver_aspects_json",
            "all_transit_to_natal_receiver_aspects_json",
            "snapshot_0930_open_et_json",
            "snapshot_1200_et_json",
            "snapshot_1600_close_et_json",
            "snapshot_1200_consistency_warnings_json",
            "intraday_snapshot_warnings_json",
            "pada_compression_json",
            "nakshatra_compression_json",
            "navamsa_stack_counts_json",
            "navamsa_stack_max_bodies_json",
            "navamsa_stack_missing_bodies_json",
            "subdegree_stack_json",
            "outer_triangle_detail_json",
            "slow_field_flags_json",
            "fast_trigger_flags_json",
            "natal_receiver_exposure_json",
            "market_benchmark_flags_json",
        ]:
            if column in row and row[column]:
                parsed = json.loads(row[column])
                if row[column] != _compact_json(parsed):
                    raise AllPlanetScanV2FullMatrixActualsValidationError(f"{column} is not deterministic compact JSON.")


def _target_is_future_trading_placeholder(row: dict[str, str]) -> bool:
    day_text = row.get("date_utc", "")
    source_max = row.get("actuals_source_max_date", "")
    if not day_text or not source_max or day_text <= source_max:
        return False
    return date.fromisoformat(day_text).weekday() < 5 and row.get("actuals_unavailable_reason") == "ACTUALS_AFTER_SOURCE_MAX_DATE"


def _blank_target_actual_fields(row: dict[str, str]) -> None:
    for column in [
        "open",
        "high",
        "low",
        "close",
        "adj_close",
        "volume",
        "vendor_change_pct",
        "computed_close_to_close_return_pct",
        "abs_close_to_close_return_pct",
        "gap_pct",
        "open_to_close_return_pct",
        "intraday_range_pct",
        "true_range_pct",
        "high_to_close_fade_pct",
        "low_to_close_recovery_pct",
        "close_location_in_range",
        "direction",
        "magnitude",
        "gap_label",
        "session_label",
        "next_1d_return_pct",
        "next_2d_return_pct",
        "next_2d_return_sum_pct",
        "next_3d_return_sum_pct",
        "next_5d_return_pct",
        "next_5d_return_sum_pct",
        "next_10d_return_sum_pct",
        "next_20d_return_sum_pct",
        "next_1d_direction",
        "next_3d_direction",
        "next_5d_direction",
        "next_10d_direction",
        "next_20d_direction",
        "max_upside_next_5d_pct",
        "max_drawdown_next_5d_pct",
        "realized_volatility_next_5d_pct",
        "next_5d_max_abs_move_pct",
        "next_10d_max_abs_move_pct",
        "next_20d_max_abs_move_pct",
        "next_5d_has_gt3_move",
        "next_10d_has_gt3_move",
        "next_20d_has_gt3_move",
        "next_5d_has_gt5_move",
        "next_10d_has_gt5_move",
        "next_20d_has_gt5_move",
        "forward_room_count_1d",
        "forward_room_count_2d",
        "forward_room_count_3d",
        "forward_room_count_5d",
        "forward_room_count_10d",
        "forward_room_count_20d",
    ]:
        if column in row:
            row[column] = ""


def _strict_target_soxx_12pm_rows(columns: list[str], rows: list[dict[str, str]]) -> list[dict[str, str]]:
    target_rows: list[dict[str, str]] = []
    seen_trading_dates: set[str] = set()
    for source_row in rows:
        if source_row.get("chart_id") != TARGET_SOXX_12PM_CHART_ID:
            continue
        if source_row.get("candidate_time_label") != TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL:
            continue
        if source_row.get("primary_working_candidate") != "TRUE":
            continue
        row = dict(source_row)
        future_trading_placeholder = _target_is_future_trading_placeholder(row)
        if future_trading_placeholder:
            row["is_trading_day"] = "true"
            row["trading_date"] = row["date_utc"]
            row["actuals_available"] = "false"
            row["actuals_unavailable_reason"] = "ACTUALS_AFTER_SOURCE_MAX_DATE"
            flags = [flag for flag in json.loads(row.get("data_quality_flags_json", "[]") or "[]") if flag != "NON_TRADING_DATE"]
            if "ACTUALS_AFTER_SOURCE_MAX_DATE" not in flags:
                flags.append("ACTUALS_AFTER_SOURCE_MAX_DATE")
            row["data_quality_flags_json"] = _compact_json(sorted(flags))
            _blank_target_actual_fields(row)
        if not _truth(row.get("is_trading_day", "")):
            continue
        trading_date = row.get("trading_date") or row.get("date_utc", "")
        if not trading_date:
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix row has blank trading_date.")
        if trading_date in seen_trading_dates:
            raise AllPlanetScanV2FullMatrixActualsValidationError(
                f"Strict SOXX 12:00 full matrix has duplicate trading_date: {trading_date}"
            )
        seen_trading_dates.add(trading_date)
        row["trading_date"] = trading_date
        row["row_id"] = sha256(
            f"{row.get('chart_id', '')}|{trading_date}|{row.get('candidate_time_label', '')}|{row.get('primary_working_candidate', '')}".encode(
                "utf-8"
            )
        ).hexdigest()[:24]
        hash_payload = {column: row.get(column, "") for column in columns if column != "row_hash"}
        row["row_hash"] = sha256(_compact_json(hash_payload).encode("utf-8")).hexdigest()
        target_rows.append({column: row.get(column, "") for column in columns})
    target_rows.sort(key=lambda row: row["trading_date"])
    return target_rows


def validate_full_matrix_target_soxx_12pm_rows(columns: list[str], rows: list[dict[str, str]]) -> None:
    if not rows:
        raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix CSV has no trading-day rows.")
    _validate_detail_availability(columns, rows, "Strict SOXX 12:00 full matrix")
    if len(columns) <= 250:
        raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix CSV is not wide enough.")
    for row in rows:
        if row.get("chart_id") != TARGET_SOXX_12PM_CHART_ID:
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix contains another chart_id.")
        if row.get("candidate_time_label") != TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL:
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix contains another candidate time.")
        if row.get("primary_working_candidate") != "TRUE":
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix contains non-primary rows.")
        if row.get("is_trading_day") != "true":
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix contains non-trading rows.")
        trading_date = row.get("trading_date", "")
        expected_candidate = _candidate_datetime_fields(trading_date, TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL, row.get("timezone", "") or "America/New_York")
        if row.get("candidate_datetime_et", "") != expected_candidate["candidate_datetime_et"]:
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix candidate_datetime_et is not based on trading_date.")
        if row.get("candidate_datetime_utc", "") != expected_candidate["candidate_datetime_utc"]:
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix candidate_datetime_utc is not based on trading_date.")
        if not row.get("natal_chart_datetime_et", "") or not row.get("natal_chart_datetime_utc", ""):
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix missing natal chart timestamp provenance.")
        if row.get("intraday_snapshots_available", "") != "true":
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix intraday snapshots are unavailable.")
        if row.get("snapshot_1200_consistency_pass", "") != "TRUE":
            raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix noon snapshot does not match main row fields.")
    trading_dates = [row.get("trading_date", "") for row in rows]
    if len(trading_dates) != len(set(trading_dates)):
        raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix has duplicate trading_date rows.")
    for body in CORE_GRAHAS:
        for suffix in ["sidereal_longitude", "sidereal_sign", "degree_in_sign", "nakshatra", "nakshatra_pada", "speed", "retrograde", "dignity"]:
            column = f"{body}_{suffix}"
            if column not in columns:
                raise AllPlanetScanV2FullMatrixActualsValidationError(f"Strict SOXX 12:00 full matrix missing detail column: {column}")
        populated = sum(1 for row in rows if row.get(f"{body}_sidereal_longitude", ""))
        if populated / len(rows) < 0.95:
            raise AllPlanetScanV2FullMatrixActualsValidationError(FULL_MATRIX_TARGET_UNAVAILABLE_MESSAGE)
    json_columns = [
        "transit_to_transit_aspects_json",
        "all_transit_to_natal_receiver_aspects_json",
        "snapshot_0930_open_et_json",
        "snapshot_1200_et_json",
        "snapshot_1600_close_et_json",
        "snapshot_1200_consistency_warnings_json",
        "intraday_snapshot_warnings_json",
        "pada_compression_json",
        "nakshatra_compression_json",
        "navamsa_stack_counts_json",
        "navamsa_stack_max_bodies_json",
        "navamsa_stack_missing_bodies_json",
        "subdegree_stack_json",
    ]
    for column in json_columns:
        if column not in columns:
            raise AllPlanetScanV2FullMatrixActualsValidationError(f"Strict SOXX 12:00 full matrix missing JSON column: {column}")
        for row in rows:
            if row[column]:
                parsed = json.loads(row[column])
                if row[column] != _compact_json(parsed):
                    raise AllPlanetScanV2FullMatrixActualsValidationError(f"{column} is not deterministic compact JSON.")
    if all(not json.loads(row["transit_to_transit_aspects_json"] or "[]") for row in rows):
        raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix has uniformly empty transit aspects.")
    if all(not json.loads(row["all_transit_to_natal_receiver_aspects_json"] or "[]") for row in rows):
        raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix has uniformly empty natal receiver aspects.")


def build_all_planet_scan_v2_full_matrix_actuals_export(
    *,
    enriched_csv_path: Path | str,
    receiver_matrix_csv_path: Path | str,
    receiver_hits_csv_path: Path | str,
    market_actuals_csv_path: Path | str,
    receiver_matrix_actuals_csv_path: Path | str,
    natal_registry_csv_path: Path | str,
    output_csv_path: Path | str,
    schema_json_path: Path | str | None = None,
    slow_geometry_csv_path: Path | str | None = None,
) -> dict[str, object]:
    enriched_fields, enriched_rows = _csv_rows(enriched_csv_path)
    receiver_matrix_fields, receiver_matrix_rows = _csv_rows(receiver_matrix_csv_path)
    receiver_hits_fields, receiver_hits_rows = _csv_rows(receiver_hits_csv_path)
    _, market_rows = _csv_rows(market_actuals_csv_path)
    _, rma_rows = _csv_rows(receiver_matrix_actuals_csv_path)
    _, registry_rows = _csv_rows(natal_registry_csv_path)
    _, slow_rows = _csv_rows(slow_geometry_csv_path) if slow_geometry_csv_path is not None and Path(slow_geometry_csv_path).exists() else ([], [])
    columns, rows = build_all_planet_scan_v2_full_matrix_actuals(
        enriched_rows=enriched_rows,
        receiver_matrix_rows=receiver_matrix_rows,
        receiver_hits_rows=receiver_hits_rows,
        market_actuals_rows=market_rows,
        receiver_matrix_actuals_rows=rma_rows,
        natal_registry_rows=registry_rows,
        slow_geometry_rows=slow_rows,
        receiver_matrix_fields=receiver_matrix_fields,
        receiver_hits_fields=receiver_hits_fields,
        enriched_fields=enriched_fields,
    )
    output_path = Path(output_csv_path)
    csv_sha = _write_rows(output_path, columns, rows)
    schema_path = Path(schema_json_path) if schema_json_path is not None else output_path.with_suffix(".schema.json")
    scan_start_utc = receiver_matrix_rows[0].get("scan_start_utc", "")
    scan_end_utc = receiver_matrix_rows[0].get("scan_end_utc", "")
    schema_sha = _write_schema(schema_path, columns, scan_start_utc, scan_end_utc)
    return {
        "full_matrix_actuals_csv_path": output_path,
        "full_matrix_actuals_csv_filename": output_path.name,
        "full_matrix_actuals_csv_sha256": csv_sha,
        "full_matrix_actuals_row_count": len(rows),
        "full_matrix_actuals_column_count": len(columns),
        "full_matrix_actuals_schema_path": schema_path,
        "full_matrix_actuals_schema_filename": schema_path.name,
        "full_matrix_actuals_schema_sha256": schema_sha,
    }


def build_all_planet_scan_v2_full_matrix_target_soxx_12pm_export(
    *,
    enriched_csv_path: Path | str,
    receiver_matrix_csv_path: Path | str,
    receiver_hits_csv_path: Path | str,
    market_actuals_csv_path: Path | str,
    receiver_matrix_actuals_csv_path: Path | str,
    natal_registry_csv_path: Path | str,
    output_csv_path: Path | str,
    schema_json_path: Path | str | None = None,
    slow_geometry_csv_path: Path | str | None = None,
) -> dict[str, object]:
    enriched_fields, enriched_rows = _csv_rows(enriched_csv_path)
    _validate_enriched_detail_available(enriched_rows)
    receiver_matrix_fields, receiver_matrix_rows_all = _csv_rows(receiver_matrix_csv_path)
    receiver_hits_fields, receiver_hits_rows_all = _csv_rows(receiver_hits_csv_path)
    _, market_rows_selected = _csv_rows(market_actuals_csv_path)
    _, rma_rows_all = _csv_rows(receiver_matrix_actuals_csv_path)
    _, registry_rows = _csv_rows(natal_registry_csv_path)
    _, slow_rows = _csv_rows(slow_geometry_csv_path) if slow_geometry_csv_path is not None and Path(slow_geometry_csv_path).exists() else ([], [])

    receiver_matrix_rows = [
        row
        for row in receiver_matrix_rows_all
        if row.get("chart_id") == TARGET_SOXX_12PM_CHART_ID
        and row.get("candidate_time_label") == TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL
        and row.get("primary_working_candidate") == "TRUE"
    ]
    receiver_hits_rows = [row for row in receiver_hits_rows_all if row.get("chart_id") == TARGET_SOXX_12PM_CHART_ID]
    rma_rows = [
        row
        for row in rma_rows_all
        if row.get("chart_id") == TARGET_SOXX_12PM_CHART_ID
        and row.get("candidate_time_label") == TARGET_SOXX_12PM_CANDIDATE_TIME_LABEL
        and row.get("primary_working_candidate") == "TRUE"
    ]
    if not receiver_matrix_rows or not receiver_hits_rows or not rma_rows:
        raise AllPlanetScanV2FullMatrixActualsValidationError("Strict SOXX 12:00 full matrix source rows are unavailable.")

    market_rows = market_rows_selected
    if market_rows_selected and market_rows_selected[0].get("source_market_file_path", ""):
        source_path = Path(market_rows_selected[0]["source_market_file_path"])
        if source_path.exists():
            from all_planet_scan_v2_market_actuals import build_market_actuals_audit, load_soxx_historical_csv

            selected_dates = [row["date_utc"] for row in receiver_matrix_rows]
            start = date.fromisoformat(min(selected_dates)) - timedelta(days=45)
            end = date.fromisoformat(max(selected_dates)) + timedelta(days=45)
            market_rows = build_market_actuals_audit(
                f"{start.isoformat()}T00:00:00Z",
                f"{end.isoformat()}T23:59:59Z",
                load_soxx_historical_csv(source_path),
            )

    columns, rows = build_all_planet_scan_v2_full_matrix_actuals(
        enriched_rows=enriched_rows,
        receiver_matrix_rows=receiver_matrix_rows,
        receiver_hits_rows=receiver_hits_rows,
        market_actuals_rows=market_rows,
        receiver_matrix_actuals_rows=rma_rows,
        natal_registry_rows=registry_rows,
        slow_geometry_rows=slow_rows,
        receiver_matrix_fields=receiver_matrix_fields,
        receiver_hits_fields=receiver_hits_fields,
        enriched_fields=enriched_fields,
    )
    target_rows = _strict_target_soxx_12pm_rows(columns, rows)
    validate_full_matrix_target_soxx_12pm_rows(columns, target_rows)
    output_path = Path(output_csv_path)
    csv_sha = _write_rows(output_path, columns, target_rows)
    schema_path = Path(schema_json_path) if schema_json_path is not None else output_path.with_suffix(".schema.json")
    scan_start_utc = receiver_matrix_rows[0].get("scan_start_utc", "")
    scan_end_utc = receiver_matrix_rows[0].get("scan_end_utc", "")
    schema_sha = _write_schema(schema_path, columns, scan_start_utc, scan_end_utc)
    return {
        "full_matrix_target_soxx_12pm_csv_path": output_path,
        "full_matrix_target_soxx_12pm_csv_filename": output_path.name,
        "full_matrix_target_soxx_12pm_csv_sha256": csv_sha,
        "full_matrix_target_soxx_12pm_row_count": len(target_rows),
        "full_matrix_target_soxx_12pm_column_count": len(columns),
        "full_matrix_target_soxx_12pm_schema_path": schema_path,
        "full_matrix_target_soxx_12pm_schema_filename": schema_path.name,
        "full_matrix_target_soxx_12pm_schema_sha256": schema_sha,
    }

from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

import pytest

from all_planet_scan_v2 import AllPlanetScanV2Config
from all_planet_scan_v2_vedic import build_all_planet_scan_v2_enriched_package
from all_planet_scan_v2_market_actuals import (
    AllPlanetScanV2MarketActualsValidationError,
    DEFAULT_SOXX_HISTORICAL_CSV_PATH,
    MARKET_ACTUALS_COLUMNS,
    MARKET_ACTUALS_SCHEMA,
    MARKET_ACTUALS_VERSION,
    build_market_actuals_audit,
    canonical_market_actuals_hash,
    load_soxx_historical_csv,
    validate_market_actuals_export,
)


LIBERATION_START = date(2025, 2, 15)
LIBERATION_END = date(2025, 4, 15)
COVID_START = date(2019, 11, 1)
COVID_END = date(2020, 7, 31)
MARCH_JULY_2026_START = date(2026, 3, 20)
MARCH_JULY_2026_END = date(2026, 7, 15)
JULY_2026_START = date(2026, 6, 25)
JULY_2026_END = date(2026, 7, 26)


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), [dict(row) for row in reader]


def _rows(package: dict[str, object], key: str) -> list[dict[str, str]]:
    _, rows = _read_rows(Path(str(package[key])))
    return rows


def _by_date(rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
    return {row["date_utc"]: row for row in rows}


def _flags(row: dict[str, str]) -> list[str]:
    return json.loads(row["data_quality_flags_json"])


def _truth(value: str) -> bool:
    return str(value).lower() == "true"


def _float(row: dict[str, str], column: str) -> float:
    return float(row[column])


@pytest.fixture(scope="module")
def soxx_rows() -> list[dict[str, str]]:
    return load_soxx_historical_csv(DEFAULT_SOXX_HISTORICAL_CSV_PATH)


@pytest.fixture(scope="module")
def liberation_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path_factory.mktemp("market_actuals_liberation"))
    )


@pytest.fixture(scope="module")
def covid_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(COVID_START, COVID_END, storage_root=tmp_path_factory.mktemp("market_actuals_covid"))
    )


@pytest.fixture(scope="module")
def march_july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(
            MARCH_JULY_2026_START,
            MARCH_JULY_2026_END,
            storage_root=tmp_path_factory.mktemp("market_actuals_march_july_2026"),
        )
    )


@pytest.fixture(scope="module")
def july_2026_package(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    return build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(JULY_2026_START, JULY_2026_END, storage_root=tmp_path_factory.mktemp("market_actuals_july_2026"))
    )


def test_market_actuals_module_versions() -> None:
    assert MARKET_ACTUALS_SCHEMA == "APS_MARKET_ACTUALS_AUDIT_V0_1"
    assert MARKET_ACTUALS_VERSION == "0.1.0"


def test_soxx_historical_loader_real_file(soxx_rows: list[dict[str, str]]) -> None:
    assert Path(DEFAULT_SOXX_HISTORICAL_CSV_PATH).exists()
    assert len(soxx_rows) > 6000
    dates = [row["date"] for row in soxx_rows]
    assert dates == sorted(dates)
    assert len(dates) == len(set(dates))
    assert min(dates) <= "2001-07-13"
    assert max(dates) >= "2026-06-02"
    assert "2016-02-27" not in dates
    assert not [day for day in dates if date.fromisoformat(day).weekday() >= 5]
    by_date = {row["date"]: row for row in soxx_rows}
    assert by_date["2026-06-02"]["volume"] == "5710000"
    assert by_date["2001-07-13"]["volume"] == "603300"
    assert by_date["2025-04-03"]["close"] == "170.36"


def test_soxx_historical_loader_rejects_weekend_bars(tmp_path: Path) -> None:
    source = tmp_path / "soxx_weekend.csv"
    source.write_text(
        "\ufeffDate,Price,Open,High,Low,Vol.,Change %\n"
        "2016-02-26,28.22,28.29,28.33,28.1,921.37K,0.64%\n"
        "2016-02-27,84.75,84.74,84.75,84.74,294.99K,200.32%\n",
        encoding="utf-8",
    )
    with pytest.raises(AllPlanetScanV2MarketActualsValidationError, match="weekend trading bar.*2016-02-27"):
        load_soxx_historical_csv(source)


def test_known_anomaly_rows_are_flagged_if_present(soxx_rows: list[dict[str, str]]) -> None:
    actuals = _by_date(build_market_actuals_audit("2001-07-13T00:00:00Z", "2016-03-01T23:59:59Z", soxx_rows))
    for day in ["2001-07-13", "2016-02-27", "2016-02-29"]:
        if day in actuals and _truth(actuals[day]["actuals_available"]):
            flags = set(_flags(actuals[day]))
            assert "EXTREME_VENDOR_CHANGE" in flags or "EXTREME_COMPUTED_RETURN" in flags


def test_feb_2016_phantom_bar_is_removed_and_returns_recompute(soxx_rows: list[dict[str, str]]) -> None:
    actuals = _by_date(build_market_actuals_audit("2016-02-24T00:00:00Z", "2016-03-01T23:59:59Z", soxx_rows))
    assert _truth(actuals["2016-02-27"]["is_trading_day"]) is False
    assert _truth(actuals["2016-02-27"]["actuals_available"]) is False
    assert actuals["2016-02-27"]["open"] == actuals["2016-02-27"]["close"] == ""
    assert "NON_TRADING_DATE" in _flags(actuals["2016-02-27"])
    assert abs(_float(actuals["2016-02-29"], "computed_close_to_close_return_pct") - (-0.2126151665)) <= 1e-9
    assert abs(_float(actuals["2016-02-29"], "gap_pct") - 0.2126151665) <= 1e-9


def test_liberation_market_actuals_coverage_and_known_returns(liberation_package: dict[str, object]) -> None:
    fields, rows = _read_rows(Path(str(liberation_package["market_actuals_csv_path"])))
    assert fields == MARKET_ACTUALS_COLUMNS
    assert len(rows) == 60
    assert rows[0]["date_utc"] == "2025-02-15"
    assert rows[-1]["date_utc"] == "2025-04-15"
    by_date = _by_date(rows)
    assert _truth(by_date["2025-02-15"]["is_trading_day"]) is False
    assert _truth(by_date["2025-02-15"]["actuals_available"]) is False
    assert by_date["2025-02-15"]["open"] == ""
    assert "NON_TRADING_DATE" in _flags(by_date["2025-02-15"])
    assert _truth(by_date["2025-04-03"]["actuals_available"]) is True
    assert abs(_float(by_date["2025-04-03"], "computed_close_to_close_return_pct") - (-10.09)) <= 0.20
    assert abs(_float(by_date["2025-04-09"], "computed_close_to_close_return_pct") - 18.57) <= 0.30


def test_covid_market_actuals_coverage_and_known_returns(covid_package: dict[str, object]) -> None:
    rows = _rows(covid_package, "market_actuals_csv_path")
    assert len(rows) == 274
    by_date = _by_date(rows)
    assert abs(_float(by_date["2020-03-16"], "computed_close_to_close_return_pct") - (-15.23)) <= 0.30
    assert abs(_float(by_date["2020-03-24"], "computed_close_to_close_return_pct") - 10.82) <= 0.30


def test_july_2026_after_source_max_date_warning(july_2026_package: dict[str, object]) -> None:
    rows = _rows(july_2026_package, "market_actuals_csv_path")
    assert len(rows) == 32
    by_date = _by_date(rows)
    if rows[0]["source_market_max_date"] < "2026-06-25":
        for row in rows:
            assert _truth(row["actuals_available"]) is False
            assert row["open"] == row["high"] == row["low"] == row["close"] == ""
            assert "ACTUALS_AFTER_SOURCE_MAX_DATE" in _flags(row)
    else:
        assert any(_truth(row["actuals_available"]) for row in rows)
    assert by_date["2026-07-26"]["date_utc"] == "2026-07-26"


def test_forward_returns_use_trading_sessions(soxx_rows: list[dict[str, str]]) -> None:
    actuals = _by_date(build_market_actuals_audit("2025-04-03T00:00:00Z", "2025-04-15T23:59:59Z", soxx_rows))
    source = {row["date"]: row for row in soxx_rows}
    # 2025-04-04 is a Friday; next_1d should use Monday 2025-04-07, not the weekend.
    expected_next_1d = (float(source["2025-04-07"]["close"]) / float(source["2025-04-04"]["close"]) - 1.0) * 100.0
    assert abs(_float(actuals["2025-04-04"], "next_1d_return_pct") - expected_next_1d) <= 1e-6
    expected_next_5d = (float(source["2025-04-11"]["close"]) / float(source["2025-04-04"]["close"]) - 1.0) * 100.0
    assert abs(_float(actuals["2025-04-04"], "next_5d_return_pct") - expected_next_5d) <= 1e-6


@pytest.mark.parametrize(
    ("fixture_name", "expected_rows"),
    [
        ("liberation_package", 60),
        ("covid_package", 274),
        ("march_july_2026_package", 118),
        ("july_2026_package", 32),
    ],
)
def test_market_actuals_whole_file_validation(request: pytest.FixtureRequest, fixture_name: str, expected_rows: int) -> None:
    package = request.getfixturevalue(fixture_name)
    result = validate_market_actuals_export(package["market_actuals_csv_path"])
    assert result["market_actuals_row_count"] == expected_rows
    rows = _rows(package, "market_actuals_csv_path")
    assert len({row["date_utc"] for row in rows}) == len(rows)
    for row in rows:
        json.loads(row["data_quality_flags_json"])


def test_market_actuals_determinism(tmp_path: Path) -> None:
    first = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "first")
    )
    second = build_all_planet_scan_v2_enriched_package(
        AllPlanetScanV2Config(LIBERATION_START, LIBERATION_END, storage_root=tmp_path / "second")
    )
    assert canonical_market_actuals_hash(first["market_actuals_csv_path"]) == canonical_market_actuals_hash(second["market_actuals_csv_path"])

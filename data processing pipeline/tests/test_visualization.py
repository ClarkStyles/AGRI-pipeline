import pandas as pd
import pytest

from src.profiling import (coverage_tables, prepare_analytical_data,
                           seasonality_statistics, volatility_statistics)
from src.visualization import create_visualizations, gap_segments


def frame():
    return pd.DataFrame({
        "record_id": [str(i) for i in range(8)],
        "arrival_date": pd.to_datetime([
            "2020-01-01", "2020-01-20", "2020-05-01", "2020-05-30",
            "2020-02-01", "2021-02-01", "2020-01-05", "2020-01-06"]),
        "commodity": ["Potato"] * 4 + ["Onion"] * 2 + ["Tomato"] * 2,
        "district": ["Alpha"] * 4 + ["Beta", "Beta", "Alpha", "Alpha"],
        "market": ["M1", "M1", "M1", "M2", "M2", "M2", "M3", "M3"],
        "variety": ["V"] * 8, "price_unit": ["INR/quintal"] * 8,
        "modal_price": [10., 20., 30., 40., 50., 70., 80., 100.],
        "validation_status": ["Valid", "Valid", "Valid", "Needs Review", "Valid", "Valid", "Invalid", None],
    })


def test_sparse_and_long_gap_segments_keep_only_real_observations():
    data = frame().iloc[:3]
    parts = gap_segments(data, 60)
    assert [len(part) for part in parts] == [2, 1]
    assert sum(len(part) for part in parts) == len(data)
    wide = gap_segments(data, 200)
    assert len(wide) == 1 and len(wide[0]) == 3


def test_status_filter_and_review_policy_are_explicit():
    data = frame()
    excluded, review, invalid, counts = prepare_analytical_data(data)
    assert len(excluded) == 5
    assert len(review) == 1 and len(invalid) == 1
    assert counts["unclassified_observations"] == 1
    included, *_ = prepare_analytical_data(data, "include")
    assert len(included) == 6
    with pytest.raises(ValueError):
        prepare_analytical_data(data, "guess")


def test_coverage_and_aggregates_count_rows_and_dates_without_daily_assumption():
    analytical, *_ = prepare_analytical_data(frame())
    yearly, monthly, missing = coverage_tables(analytical)
    assert yearly.observation_count.sum() == len(analytical)
    assert yearly.unique_observation_dates.sum() == len(analytical)
    assert monthly.market.nunique() == 2
    assert missing.empty
    seasonal = seasonality_statistics(analytical)
    jan = seasonal.loc[seasonal.month.eq(1)].iloc[0]
    assert jan.observation_count == 2
    assert jan.monthly_median == 15
    assert jan.monthly_mean == 15
    _, _, scheduled_missing = coverage_tables(analytical, [{
        "commodity": "Potato", "district": "Alpha", "market": "M1",
        "frequency": "MS", "start_date": "2020-01-01", "end_date": "2020-05-01",
    }])
    assert set(pd.to_datetime(scheduled_missing.expected_date).dt.month) == {2, 3, 4}


def test_multiple_markets_districts_and_commodities_have_separate_volatility():
    analytical, *_ = prepare_analytical_data(frame())
    summary, rolling = volatility_statistics(analytical, window=2, min_periods=2)
    assert set(summary.commodity) == {"Potato", "Onion"}
    assert set(summary.series_level) == {"district", "market"}
    assert summary.loc[summary.series_level.eq("market"), "market"].nunique() == 2
    assert not rolling.empty


def test_charts_generate_for_multiple_commodities_with_gap_configuration(tmp_path):
    analytical, *_ = prepare_analytical_data(frame())
    (tmp_path / "obsolete_seasonality.png").write_bytes(b"old chart")
    create_visualizations(analytical, tmp_path, {"visualization": {
        "max_gap_days": 60,
        "historical_trend": {"group_by": "market"},
        "market_comparison": {"commodity": "Potato", "district": "Alpha", "start_date": "2020-01-01", "end_date": "2020-12-31"},
    }})
    names = {path.name for path in tmp_path.glob("*.png")}
    assert len(names) == 3
    assert sum(name.startswith("historical_price_trend_") for name in names) == 2
    assert sum(name.startswith("market_price_comparison_") for name in names) == 1
    assert any("potato" in name for name in names)
    assert any("onion" in name for name in names)
    assert not (tmp_path / "obsolete_seasonality.png").exists()

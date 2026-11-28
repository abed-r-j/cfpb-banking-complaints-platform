"""Every measure of ``analytics.metrics``, with its edge cases."""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
import pytest

from analytics import metrics

pytestmark = pytest.mark.unit


# ------------------------------------------------------------------ scalars
@pytest.mark.parametrize(
    ("numerator", "denominator", "expected"),
    [
        (1, 4, 0.25),
        (0, 4, 0.0),
        (3, 0, None),
        (3, -1, None),
        (None, 4, None),
        (3, None, None),
        (float("nan"), 4, None),
        (3, float("nan"), None),
        (np.int64(1), np.int64(2), 0.5),
        (pd.NA, 2, None),
    ],
)
def test_safe_ratio_is_undefined_without_a_positive_denominator(numerator, denominator, expected) -> None:
    assert metrics.safe_ratio(numerator, denominator) == expected


def test_complaint_count_sums_the_count_column() -> None:
    frame = pd.DataFrame({"complaints": [3, 2, None], "other": [1, 1, 1]})
    assert metrics.complaint_count(frame) == 5
    assert metrics.complaint_count(frame, "other") == 3
    assert isinstance(metrics.complaint_count(frame), int)


def test_complaint_count_of_empty_or_unknown_column_is_zero() -> None:
    assert metrics.complaint_count(pd.DataFrame()) == 0
    assert metrics.complaint_count(pd.DataFrame({"complaints": []})) == 0
    assert metrics.complaint_count(pd.DataFrame({"x": [1]})) == 0


def test_share_of_total() -> None:
    assert metrics.share_of_total(25, 100) == 0.25
    assert metrics.share_of_total(0, 0) is None
    assert metrics.share_of_total(None, 10) is None


def test_timely_share_excludes_invalid_flags_from_the_denominator() -> None:
    assert metrics.timely_response_share(95, 5) == 0.95
    assert metrics.timely_response_share(0, 5) == 0.0
    assert metrics.timely_response_share(0, 0) is None
    assert metrics.timely_response_share(None, 5) is None
    assert metrics.timely_response_share(5, float("nan")) is None


def test_mean_referral_interval() -> None:
    assert metrics.mean_referral_interval(30, 10) == 3.0
    assert metrics.mean_referral_interval(0, 10) == 0.0
    assert metrics.mean_referral_interval(30, 0) is None
    assert metrics.mean_referral_interval(None, None) is None


def test_complaints_per_100k() -> None:
    assert metrics.complaints_per_100k(50, 1_000_000) == pytest.approx(5.0)
    assert metrics.complaints_per_100k(0, 1_000_000) == 0.0
    assert metrics.complaints_per_100k(50, None) is None
    assert metrics.complaints_per_100k(50, 0) is None


def test_relative_change() -> None:
    assert metrics.relative_change(150, 100) == pytest.approx(0.5)
    assert metrics.relative_change(50, 100) == pytest.approx(-0.5)
    assert metrics.relative_change(50, 0) is None
    assert metrics.relative_change(None, 100) is None
    assert metrics.relative_change(50, None) is None


# ------------------------------------------------------------ concentration
def test_top_n_share() -> None:
    volumes = [50, 30, 10, 10]
    assert metrics.top_n_share(volumes, 1) == pytest.approx(0.5)
    assert metrics.top_n_share(volumes, 2) == pytest.approx(0.8)
    assert metrics.top_n_share(volumes, 10) == pytest.approx(1.0)
    assert metrics.top_n_share(reversed(volumes), 1) == pytest.approx(0.5)


def test_top_n_share_edge_cases() -> None:
    assert metrics.top_n_share([], 5) is None
    assert metrics.top_n_share([0, None, float("nan")], 1) is None
    assert metrics.top_n_share(pd.Series([4, None, 4]), 1) == pytest.approx(0.5)
    with pytest.raises(ValueError, match="at least 1"):
        metrics.top_n_share([1, 2], 0)


def test_hhi_bounds_and_known_values() -> None:
    assert metrics.hhi([100]) == pytest.approx(10_000)
    assert metrics.hhi([1, 1, 1, 1]) == pytest.approx(2_500)
    assert metrics.hhi([50, 30, 20]) == pytest.approx(50**2 + 30**2 + 20**2)
    assert metrics.hhi([5, 5, 0, None]) == pytest.approx(5_000)
    assert metrics.hhi([]) is None
    assert metrics.hhi([0, 0]) is None


def test_concentration_summary() -> None:
    summary = metrics.concentration_summary([50, 30, 10, 10, 0], top=(1, 2))
    assert summary == {
        "units": 4,
        "complaints": 100,
        "top_1_share": pytest.approx(0.5),
        "top_2_share": pytest.approx(0.8),
        "hhi": pytest.approx(3_600),
    }
    empty = metrics.concentration_summary([])
    assert empty["units"] == 0
    assert empty["complaints"] == 0
    assert empty["hhi"] is None
    assert empty["top_5_share"] is None


def test_dissimilarity_index() -> None:
    assert metrics.dissimilarity_index([0.5, 0.5], [0.5, 0.5]) == 0.0
    assert metrics.dissimilarity_index([1.0, 0.0], [0.0, 1.0]) == 1.0
    assert metrics.dissimilarity_index([0.6, 0.4], [0.5, 0.5]) == pytest.approx(0.1)
    assert metrics.dissimilarity_index([0.6, None], [0.5, 0.5]) == pytest.approx(0.3)
    assert metrics.dissimilarity_index([], []) is None
    assert metrics.dissimilarity_index([1.0], [0.5, 0.5]) is None


# ------------------------------------------------------------------- frames
def test_add_share_over_the_whole_frame_and_within_groups() -> None:
    frame = pd.DataFrame({"year": [2020, 2020, 2021], "kind": ["a", "b", "a"], "complaints": [30, 10, 60]})
    overall = metrics.add_share(frame)
    assert overall["share"].tolist() == pytest.approx([0.3, 0.1, 0.6])
    within = metrics.add_share(frame, within="year", name="share_of_year")
    assert within["share_of_year"].tolist() == pytest.approx([0.75, 0.25, 1.0])
    assert "share" not in frame.columns, "the input must not be modified"


def test_add_share_keeps_null_keys_as_their_own_group() -> None:
    frame = pd.DataFrame({"state": ["CA", None, None], "complaints": [10, 6, 2]})
    shares = metrics.add_share(frame, within="state")["share"].tolist()
    assert shares == pytest.approx([1.0, 0.75, 0.25])


def test_add_share_with_zero_totals_nulls_and_empty_frames() -> None:
    zero = metrics.add_share(pd.DataFrame({"g": ["x", "x"], "complaints": [0, 0]}), within="g")
    assert zero["share"].isna().all()
    with_null = metrics.add_share(pd.DataFrame({"complaints": [5, None]}))
    assert with_null["share"].tolist() == pytest.approx([1.0, 0.0])
    empty = metrics.add_share(pd.DataFrame({"g": [], "complaints": []}), within="g")
    assert list(empty.columns) == ["g", "complaints", "share"]
    assert empty.empty


def test_add_timely_share_row_wise() -> None:
    frame = pd.DataFrame({"timely_yes": [9, 0, 0], "timely_no": [1, 4, 0], "timely_invalid": [5, 0, 3]})
    result = metrics.add_timely_share(frame)
    assert result["timely_share"].iloc[0] == pytest.approx(0.9)
    assert result["timely_share"].iloc[1] == 0.0
    assert math.isnan(result["timely_share"].iloc[2])


def test_add_mean_referral_interval_row_wise() -> None:
    frame = pd.DataFrame({"interval_sum_days": [20, 0], "interval_n": [10, 0]})
    result = metrics.add_mean_referral_interval(frame)
    assert result["mean_days_to_referral"].iloc[0] == pytest.approx(2.0)
    assert math.isnan(result["mean_days_to_referral"].iloc[1])


def test_add_per_100k_is_nan_without_population() -> None:
    frame = pd.DataFrame({"complaints": [50, 7, 3], "population": [1_000_000, None, 0]})
    result = metrics.add_per_100k(frame)
    assert result["complaints_per_100k"].iloc[0] == pytest.approx(5.0)
    assert result["complaints_per_100k"].iloc[1:].isna().all()


def test_response_category_shares() -> None:
    frame = pd.DataFrame(
        {
            "year": [2020, 2020, 2020, 2021],
            "company_response_std": [
                "Closed with explanation",
                "In progress",
                "Closed with explanation",
                "In progress",
            ],
            "complaints": [6, 2, 2, 5],
        }
    )
    overall = metrics.response_category_shares(frame).set_index("company_response_std")
    assert overall.loc["Closed with explanation", "complaints"] == 8
    assert overall["share"].sum() == pytest.approx(1.0)
    by_year = metrics.response_category_shares(frame, within="year", name="share_of_year")
    row = by_year[(by_year["year"] == 2020) & (by_year["company_response_std"] == "In progress")].iloc[0]
    assert row["share_of_year"] == pytest.approx(0.2)
    assert by_year.groupby("year")["share_of_year"].sum().tolist() == pytest.approx([1.0, 1.0])
    empty = metrics.response_category_shares(frame.iloc[0:0], within="year")
    assert list(empty.columns) == ["year", "company_response_std", "complaints", "share"]


def test_period_changes_compare_with_the_previous_month_and_year() -> None:
    months = [f"2020-{month:02d}" for month in range(1, 13)] + ["2021-01", "2021-02"]
    frame = pd.DataFrame({"year_month": months[::-1], "complaints": list(range(114, 100, -1))})
    result = metrics.add_period_changes(frame)
    assert result["year_month"].tolist() == months, "sorted by month"
    first, second, january = result.iloc[0], result.iloc[1], result.iloc[12]
    assert math.isnan(first["previous_month"])
    assert math.isnan(first["mom_change"])
    assert second["previous_month"] == 101
    assert second["mom_change"] == pytest.approx(1 / 101)
    assert math.isnan(second["yoy_change"])
    assert january["previous_year"] == 101
    assert january["yoy_change"] == pytest.approx(12 / 101)


def test_period_changes_treat_a_missing_month_as_a_gap() -> None:
    frame = pd.DataFrame({"year_month": ["2020-01", "2020-03"], "complaints": [10, 30]})
    result = metrics.add_period_changes(frame)
    assert result["mom_change"].isna().all(), "February is absent: March is not compared with January"


def test_period_changes_with_zero_base_empty_frame_and_duplicates() -> None:
    zero = metrics.add_period_changes(
        pd.DataFrame({"year_month": ["2020-01", "2020-02"], "complaints": [0, 5]})
    )
    assert math.isnan(zero["mom_change"].iloc[1])
    empty = metrics.add_period_changes(pd.DataFrame({"year_month": [], "complaints": []}))
    assert {"previous_month", "mom_change", "previous_year", "yoy_change"} <= set(empty.columns)
    with pytest.raises(ValueError, match="one row per month"):
        metrics.add_period_changes(pd.DataFrame({"year_month": ["2020-01", "2020-01"], "complaints": [1, 2]}))


def test_concentration_by_group() -> None:
    frame = pd.DataFrame(
        {
            "year": [2020, 2020, 2020, 2021],
            "company": ["A", "A", "B", "A"],
            "complaints": [30, 30, 40, 7],
        }
    )
    result = metrics.concentration_by_group(frame, "year", top=(1,)).set_index("year")
    assert result.loc[2020, "units"] == 2
    assert result.loc[2020, "top_1_share"] == pytest.approx(0.6)
    assert result.loc[2020, "hhi"] == pytest.approx(60**2 + 40**2)
    assert result.loc[2021, "hhi"] == pytest.approx(10_000)
    empty = metrics.concentration_by_group(frame.iloc[0:0], "year", top=(1,))
    assert list(empty.columns) == ["year", "units", "complaints", "top_1_share", "hhi"]


def test_public_api_is_documented_with_formula_denominator_and_caveat() -> None:
    measures = [
        metrics.complaint_count,
        metrics.share_of_total,
        metrics.timely_response_share,
        metrics.mean_referral_interval,
        metrics.complaints_per_100k,
        metrics.relative_change,
        metrics.top_n_share,
        metrics.hhi,
    ]
    for function in measures:
        text = function.__doc__ or ""
        for word in ("Formula:", "Denominator:", "Caveat:"):
            assert word in text, f"{function.__name__} docstring lacks {word}"
    assert set(metrics.__all__) <= set(dir(metrics))
    assert "quality" in metrics.CONCENTRATION_CAVEAT
    assert "not company quality" in (metrics.concentration_summary.__doc__ or "")

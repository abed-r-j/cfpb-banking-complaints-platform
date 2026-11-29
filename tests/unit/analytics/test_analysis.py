"""The five analysis functions, the report and the saved outputs on synthetic frames."""

from __future__ import annotations

import dataclasses
import json
import re
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from analytics import analysis, charts, metrics, report
from analytics.analysis import ERA_CURRENT, ERA_LEGACY, AnalysisInputs, ReconciliationError, derive_periods
from tests.unit.analytics.frames import LATEST_DATE, inputs_from_rows
from tests.unit.database.curated_fixture import POPULATION, make_curated_rows

pytestmark = pytest.mark.unit

ROW_COUNT = 1_500


@pytest.fixture(scope="module")
def rows() -> list[dict[str, Any]]:
    """Synthetic curated rows received up to the latest date of the tests."""
    return [row for row in make_curated_rows(ROW_COUNT) if row["date_received"] <= LATEST_DATE]


@pytest.fixture(scope="module")
def inputs(rows: list[dict[str, Any]]) -> AnalysisInputs:
    return inputs_from_rows(rows)


@pytest.fixture(scope="module")
def result(inputs: AnalysisInputs) -> analysis.AnalysisResult:
    return analysis.analyse(inputs)


# ------------------------------------------------------------------ periods
def test_periods_flag_the_partial_month_and_incomplete_years() -> None:
    months = [f"{year}-{month:02d}" for year in (2015, 2016, 2017) for month in range(1, 13)][2:-1]
    periods = derive_periods(months, date(2017, 11, 20))
    assert (periods.first_month, periods.last_month) == ("2015-03", "2017-11")
    assert periods.partial_month == "2017-11"
    assert periods.last_complete_month == "2017-10"
    assert periods.complete_years == (2016,)
    assert periods.partial_years == (2015, 2017)
    assert periods.last_complete_year == periods.first_complete_year == 2016


def test_a_month_that_ends_on_its_last_day_is_complete() -> None:
    months = [f"2016-{month:02d}" for month in range(1, 13)]
    assert derive_periods(months, date(2016, 12, 31)).partial_month is None
    assert derive_periods(months, date(2016, 12, 31)).complete_years == (2016,)
    assert derive_periods(months, None).partial_month is None
    assert derive_periods(["2016-02"], date(2016, 2, 28)).partial_month == "2016-02", "2016 is a leap year"
    assert derive_periods(["2016-02"], date(2016, 2, 29)).partial_month is None


def test_periods_without_any_complete_year_or_month() -> None:
    periods = derive_periods(["2018-12"], date(2018, 12, 5))
    assert periods.last_complete_month is None
    assert periods.complete_years == ()
    assert periods.last_complete_year is None
    with pytest.raises(ValueError, match="no month"):
        derive_periods([], None)


# ----------------------------------------------------------------------- Q1
def test_q1_monthly_volume_matches_a_recomputation(result, rows) -> None:
    monthly = result.questions["q1"].tables["q1_monthly_volume"].set_index("year_month")
    per_month = Counter(row["year_month"] for row in rows)
    assert monthly["complaints"].to_dict() == dict(per_month)
    assert monthly["complaints"].sum() == len(rows)
    assert monthly.index[monthly["is_partial_month"]].tolist() == ["2018-12"]
    partial = monthly.loc["2018-12"]
    assert pd.isna(partial["mom_change"]), "the partial month is never compared"
    assert pd.isna(partial["yoy_change"])
    row = monthly.loc["2017-06"]
    assert row["previous_year"] == per_month["2016-06"]
    assert row["yoy_change"] == pytest.approx(
        (per_month["2017-06"] - per_month["2016-06"]) / per_month["2016-06"]
    )
    assert row["mom_change"] == pytest.approx(
        (per_month["2017-06"] - per_month["2017-05"]) / per_month["2017-05"]
    )
    window = [per_month[f"2016-{month:02d}"] for month in range(1, 13)]
    assert monthly.loc["2016-12", "trailing_12m_mean"] == pytest.approx(sum(window) / 12)
    assert pd.isna(monthly.loc["2015-11", "trailing_12m_mean"])


def test_q1_sub_product_shares_and_key_numbers(result, rows) -> None:
    question = result.questions["q1"]
    annual = question.tables["q1_annual_by_sub_product"]
    assert annual.groupby("year")["share_of_year"].sum().tolist() == pytest.approx(
        [1.0] * annual["year"].nunique()
    )
    assert annual.loc[annual["year"] == 2018, "is_partial_year"].all()
    assert not annual.loc[annual["year"] == 2016, "is_partial_year"].any()
    split = question.tables["q1_monthly_by_sub_product"]
    assert split.groupby("year_month")["share_of_month"].sum().round(9).eq(1.0).all()
    numbers = question.numbers
    per_year = Counter(row["year"] for row in rows)
    assert numbers["total_complaints"] == len(rows)
    assert numbers["first_complete_year"] == {"year": 2015, "complaints": per_year[2015]}
    assert numbers["last_complete_year"] == {"year": 2017, "complaints": per_year[2017]}
    assert numbers["change_first_to_last_complete_year"] == pytest.approx(
        (per_year[2017] - per_year[2015]) / per_year[2015]
    )
    assert numbers["partial_month"]["year_month"] == "2018-12"
    assert numbers["latest_12_complete_months"]["from"] == "2017-12"
    assert numbers["latest_12_complete_months"]["to"] == "2018-11"
    overall = {row["sub_product_std"]: row["complaints"] for row in numbers["sub_products_overall"]}
    assert overall == dict(Counter(row["sub_product_std"] for row in rows))


def test_q1_windows_are_calendar_months_when_the_selection_has_empty_months() -> None:
    """A filtered selection has months without a row: they count zero, they are not skipped."""
    selected = [f"{year}-{month:02d}" for year in (2015, 2016, 2017) for month in range(1, 13)]
    with_rows = {month: 10 for month in selected if month[5:] not in ("02", "08")}
    with_rows["2017-12"] = 3  # partial latest month
    frame = pd.DataFrame(
        {
            "year_month": list(with_rows),
            "sub_product_std": "Checking account",
            "complaints": list(with_rows.values()),
        }
    )
    periods = derive_periods(selected, date(2017, 12, 10))
    assert periods.complete_years == (2015, 2016), "a year of the period is complete even with empty months"
    question = analysis.analyse_q1(frame, periods, int(frame["complaints"].sum()))
    monthly = question.tables["q1_monthly_volume"].set_index("year_month")

    assert list(monthly.index) == selected, "every calendar month of the period has a row"
    assert monthly.loc["2016-02", "complaints"] == 0 and monthly.loc["2016-08", "complaints"] == 0
    assert monthly["complaints"].sum() == frame["complaints"].sum()
    assert monthly.loc["2016-12", "trailing_12m_mean"] == pytest.approx(100 / 12), "zeros are in the mean"
    window = question.numbers["latest_12_complete_months"]
    assert (window["from"], window["to"]) == ("2016-12", "2017-11"), "twelve calendar months"
    assert window["complaints"] == 100
    assert window["previous_12_months"] == 100 and window["change"] == pytest.approx(0.0)
    assert monthly.loc["2016-03", "previous_month"] == 0 and pd.isna(monthly.loc["2016-03", "mom_change"])
    assert monthly.loc["2017-02", "yoy_change"] != monthly.loc["2017-02", "yoy_change"], "0 on 0 is undefined"
    annual = question.tables["q1_annual_total"].set_index("year")
    assert not annual.loc[2015, "is_partial_year"] and not annual.loc[2016, "is_partial_year"]
    assert annual.loc[2017, "is_partial_year"]
    assert question.numbers["first_complete_year"] == {"year": 2015, "complaints": 100}


def test_q1_computes_no_yearly_change_against_or_from_an_incomplete_year(result, rows) -> None:
    annual = result.questions["q1"].tables["q1_annual_total"].set_index("year")
    per_year = Counter(row["year"] for row in rows)
    partial = annual.index[annual["is_partial_year"]].tolist()
    assert partial == [2018], "the fixture ends inside December 2018"
    assert pd.isna(annual.loc[2018, "change_from_previous_year"])
    assert annual.loc[2017, "change_from_previous_year"] == pytest.approx(
        (per_year[2017] - per_year[2016]) / per_year[2016]
    )
    # A complete year that follows an incomplete one gets no change either.
    months = [f"{year}-{month:02d}" for year in (2012, 2013, 2014) for month in range(1, 13)][2:]
    frame = pd.DataFrame({"year_month": months, "sub_product_std": "Savings account", "complaints": 5})
    question = analysis.analyse_q1(frame, derive_periods(months, None), 5 * len(months))
    changes = question.tables["q1_annual_total"].set_index("year")["change_from_previous_year"]
    assert pd.isna(changes[2012]) and pd.isna(changes[2013]), "2012 has ten months"
    assert changes[2014] == pytest.approx(0.0)
    records = {row["year"]: row["change_from_previous_year"] for row in question.numbers["annual_totals"]}
    assert records == {2012: None, 2013: None, 2014: 0.0}


# ----------------------------------------------------------------------- Q2
def test_q2_issue_mix_overall_by_era_and_by_year(result, rows) -> None:
    question = result.questions["q2"]
    overall = question.tables["q2_issue_group_overall"]
    assert overall.set_index("issue_group_std")["complaints"].to_dict() == dict(
        Counter(row["issue_group_std"] for row in rows)
    )
    assert overall["complaints"].is_monotonic_decreasing
    assert overall["share_of_total"].sum() == pytest.approx(1.0)
    by_era = question.tables["q2_issue_group_by_era"]
    assert by_era.groupby("taxonomy_era")["share_of_era"].sum().tolist() == pytest.approx([1.0, 1.0])
    legacy = [row for row in rows if row["taxonomy_era"] == ERA_LEGACY]
    current = [row for row in rows if row["taxonomy_era"] == ERA_CURRENT]
    group = "Deposits and withdrawals"
    expected = (
        sum(row["issue_group_std"] == group for row in current) / len(current)
        - sum(row["issue_group_std"] == group for row in legacy) / len(legacy)
    ) * 100
    assert question.numbers["share_change_pp_current_minus_legacy"][group] == pytest.approx(expected)
    cell = by_era[(by_era["taxonomy_era"] == ERA_LEGACY) & (by_era["issue_group_std"] == group)].iloc[0]
    assert cell["change_pp_current_minus_legacy"] == pytest.approx(expected)
    by_year = question.tables["q2_issue_group_by_year"]
    assert by_year.groupby("year")["share_of_year"].sum().round(9).eq(1.0).all()
    eras = {row["taxonomy_era"]: row for row in question.numbers["eras"]}
    assert eras[ERA_LEGACY]["complaints"] == len(legacy)
    assert eras[ERA_CURRENT]["first"] == min(row["date_received"] for row in current).isoformat()
    top = question.tables["q2_top_source_issues_by_era"]
    assert top["position_in_era"].max() <= 10
    assert all(check["ok"] for check in question.checks)


def test_q2_detects_an_era_table_that_disagrees_with_the_cube(inputs) -> None:
    broken = inputs.era_issue_group.copy()
    broken.loc[0, "complaints"] += 1
    periods = derive_periods(list(inputs.monthly_sub_product["year_month"]), LATEST_DATE)
    question = analysis.analyse_q2(
        inputs.year_issue_group, broken, inputs.era_source_issue, periods, inputs.vintage.curated_rows
    )
    failed = {check["name"] for check in question.checks if not check["ok"]}
    assert "q2 era cross-tab equals the cube per issue group" in failed
    assert "q2_issue_group_by_era sums to curated rows" in failed


# ----------------------------------------------------------------------- Q3
def test_q3_rates_use_the_population_of_the_latest_complete_year(result, rows) -> None:
    question = result.questions["q3"]
    assert question.numbers["headline_year"] == 2017
    table = question.tables["q3_state_rates_2017"].set_index("state")
    per_state = Counter(row["state"] for row in rows if row["year"] == 2017)
    assert set(table.index) == {state for state in per_state if state is not None}
    for state, entry in table.iterrows():
        assert entry["complaints"] == per_state[state]
        assert entry["complaints_per_100k"] == pytest.approx(per_state[state] * 100_000 / POPULATION[state])
        assert entry["share_of_all_complaints"] == pytest.approx(per_state[state] / sum(per_state.values()))
    assert sorted(table["position_by_rate"]) == [1, 2, 3, 4]
    assert table["complaints_per_100k"].is_monotonic_decreasing
    assert (table["position_shift"] == table["position_by_count"] - table["position_by_rate"]).all()
    assert question.numbers["complaints_state_missing"] == per_state[None]
    with_population = sum(count for state, count in per_state.items() if state is not None)
    assert question.numbers["national_rate_per_100k"] == pytest.approx(
        with_population * 100_000 / sum(POPULATION[state] for state in table.index)
    )
    assert question.numbers["all_years_state_missing"] == sum(1 for row in rows if row["state"] is None)


def test_q3_pooled_rate_is_complaints_over_resident_years(result, rows) -> None:
    question = result.questions["q3"]
    assert question.numbers["pooled_years"] == [2015, 2016, 2017]
    pooled = question.tables["q3_state_rates_pooled"].set_index("state")
    complaints = sum(1 for row in rows if row["state"] == "TX" and row["year"] in (2015, 2016, 2017))
    assert pooled.loc["TX", "complaints"] == complaints
    assert pooled.loc["TX", "resident_years"] == 3 * POPULATION["TX"]
    assert pooled.loc["TX", "complaints_per_100k_per_year"] == pytest.approx(
        complaints * 100_000 / (3 * POPULATION["TX"])
    )
    headline = question.tables["q3_state_rates_2017"]
    assert str(headline["population"].dtype) == str(headline["population_year"].dtype) == "int64"
    assert str(pooled["resident_years"].dtype) == "int64", "whole numbers are saved without an exponent"
    coverage = question.tables["q3_state_coverage_by_year"]
    assert coverage["complaints"].sum() == len(rows)
    assert set(coverage["coverage"]) == {"state missing or invalid", "state with a Census estimate"}


# ----------------------------------------------------------------------- Q4
def test_q4_response_distribution_and_timely_share(result, rows) -> None:
    question = result.questions["q4"]
    overall = question.tables["q4_response_overall"].set_index("company_response_std")
    assert overall["complaints"].to_dict() == dict(Counter(row["company_response_std"] for row in rows))
    assert overall["share_of_total"].sum() == pytest.approx(1.0)
    by_era = question.tables["q4_response_by_era"]
    assert by_era.groupby("taxonomy_era")["share_of_era"].sum().tolist() == pytest.approx([1.0, 1.0])
    yes = sum(1 for row in rows if row["timely_response"] is True)
    no = sum(1 for row in rows if row["timely_response"] is False)
    invalid = sum(1 for row in rows if row["timely_response"] is None)
    assert invalid > 0
    assert question.numbers["timely_overall"] == {
        "timely_yes": yes,
        "timely_no": no,
        "timely_invalid": invalid,
        "timely_share": pytest.approx(yes / (yes + no)),
    }
    timely = question.tables["q4_timely_and_referral_by_year"].set_index("year")
    members = [row for row in rows if row["year"] == 2016]
    valid = [row["days_to_referral"] for row in members if row["referral_interval_flag"] == "ok"]
    assert timely.loc[2016, "mean_days_to_referral"] == pytest.approx(sum(valid) / len(valid))
    assert timely.loc[2016, "timely_excluded_share"] == pytest.approx(
        sum(1 for row in members if row["timely_response"] is None) / len(members)
    )
    assert bool(timely.loc[2018, "is_partial_year"]) is True
    relief = sum(1 for row in rows if row["company_response_std"] == "Closed with monetary relief") / len(
        rows
    )
    assert question.numbers["relief_share_overall"] == pytest.approx(relief)
    assert question.numbers["referral_interval_overall"]["interval_negative"] == sum(
        1 for row in rows if row["referral_interval_flag"] == "negative"
    )
    assert "company" not in " ".join(question.tables["q4_response_by_year"].columns).replace(
        "company_response", ""
    )


# ----------------------------------------------------------------------- Q5
def test_q5_concentration_matches_a_recomputation(result, rows) -> None:
    question = result.questions["q5"]
    per_company = Counter(row["company"] for row in rows)
    largest = max(per_company.values())
    overall = question.numbers["concentration_overall"]
    assert overall["units"] == len(per_company)
    assert overall["complaints"] == len(rows)
    assert overall["top_1_share"] == pytest.approx(largest / len(rows))
    assert overall["top_5_share"] == pytest.approx(1.0), "the fixture has four companies"
    assert overall["hhi"] == pytest.approx(
        sum((count / len(rows) * 100) ** 2 for count in per_company.values())
    )
    top = question.tables["q5_top_companies_by_volume"]
    assert top["complaints"].tolist() == sorted(per_company.values(), reverse=True)
    assert top["cumulative_share"].iloc[-1] == pytest.approx(1.0)
    assert (top["caveat"] == metrics.VOLUME_SHARE_CAVEAT).all()
    by_year = question.tables["q5_concentration_by_year"].set_index("year")
    in_2016 = Counter(row["company"] for row in rows if row["year"] == 2016)
    assert by_year.loc[2016, "top_1_share"] == pytest.approx(max(in_2016.values()) / sum(in_2016.values()))
    curve = question.tables["q5_concentration_curve"]
    assert curve["share_of_complaints"].is_monotonic_increasing
    assert curve["share_of_complaints"].iloc[-1] == pytest.approx(1.0)


def test_q5_issue_mix_by_channel_and_tag(result, rows) -> None:
    question = result.questions["q5"]
    channel_mix = question.tables["q5_issue_mix_by_channel"]
    assert channel_mix["complaints"].sum() == len(rows)
    assert channel_mix.groupby("submitted_via")["share_within_segment"].sum().round(9).eq(1.0).all()
    phone = [row for row in rows if row["submitted_via"] == "Phone"]
    group = "Low funds / overdraft"
    cell = channel_mix[
        (channel_mix["submitted_via"] == "Phone") & (channel_mix["issue_group_std"] == group)
    ].iloc[0]
    share_phone = sum(row["issue_group_std"] == group for row in phone) / len(phone)
    share_all = sum(row["issue_group_std"] == group for row in rows) / len(rows)
    assert cell["share_within_segment"] == pytest.approx(share_phone)
    assert cell["difference_pp"] == pytest.approx((share_phone - share_all) * 100)
    assert bool(cell["small_base"]) is (len(phone) < analysis.SMALL_BASE)
    tags = question.tables["q5_tag_summary"].set_index("segment")
    assert tags.loc["All complaints", "dissimilarity_from_overall_mix"] == pytest.approx(0.0)
    older = [row for row in rows if row["tag_older_american"]]
    assert tags.loc["Older American tag", "complaints"] == len(older)
    expected = (
        sum(
            abs(
                sum(row["issue_group_std"] == name for row in older) / len(older)
                - sum(row["issue_group_std"] == name for row in rows) / len(rows)
            )
            for name in {row["issue_group_std"] for row in rows}
        )
        / 2
    )
    assert tags.loc["Older American tag", "dissimilarity_from_overall_mix"] == pytest.approx(expected)
    both = sum(1 for row in rows if row["tag_older_american"] and row["tag_servicemember"])
    assert both > 0
    assert tags.loc["Older American tag", "complaints"] + tags.loc["Servicemember tag", "complaints"] > len(
        [row for row in rows if row["tag_older_american"] or row["tag_servicemember"]]
    ), "the two tagged groups overlap and must not be added"


# ------------------------------------------------------------ whole analysis
def test_every_reconciliation_check_passes_on_consistent_inputs(result, rows) -> None:
    assert result.reconciled
    assert len(result.checks) >= 15
    assert {check["expected"] for check in result.checks} <= {len(rows), 1}
    assert set(result.questions) == set(analysis.QUESTION_TITLES)
    assert set(analysis.DASHBOARD_QUESTIONS) == {"q1", "q2"}


def test_a_collection_that_lost_rows_fails_reconciliation(inputs) -> None:
    short = dataclasses.replace(inputs, monthly_sub_product=inputs.monthly_sub_product.iloc[1:])
    broken = analysis.analyse(short)
    assert not broken.reconciled
    assert any("q1_monthly_volume" in check["name"] for check in broken.checks if not check["ok"])


def test_jsonable_converts_numpy_dates_and_nan() -> None:
    converted = analysis.jsonable(
        {
            "a": pd.Series([1]).iloc[0],
            "b": float("nan"),
            "c": date(2020, 1, 2),
            "d": [pd.NA, True],
            5: 1.23456789,
        }
    )
    assert converted == {"a": 1, "b": None, "c": "2020-01-02", "d": [None, True], "5": 1.234568}
    json.dumps(converted)


def test_report_states_the_generated_numbers_and_the_limitations(result, rows) -> None:
    files = {"tables": {name: f"tables/{name}.csv" for q in result.questions.values() for name in q.tables}}
    text = report.render_report(result, files | {"figures": {}, "interactive": {}})
    assert f"**{len(rows):,}**" in text
    assert text.count("**What this does not show.**") == 5
    assert text.count("**Answer.**") == 5
    for title in analysis.QUESTION_TITLES.values():
        assert f"## {title}" in text
    assert not re.search(r"\bnan\b", text)
    assert "None" not in text
    assert metrics.VOLUME_SHARE_CAVEAT in text
    assert "not a CFPB crosswalk" in text
    assert "2018-12, is partial" in text
    numbers = result.questions["q1"].numbers
    assert f"{numbers['last_complete_year']['complaints']:,} in 2017" in text
    for word in ("better bank", "worse bank", "worst", "best "):
        assert word not in text.lower()
    # The Q5 answer opens with computed numbers, not with a verdict on size or concentration.
    q5 = result.questions["q5"].numbers
    half, labels = q5["companies_for_half_of_volume"], q5["concentration_overall"]["units"]
    assert f"{half:,} of the {labels:,} company labels" in text
    assert "large institutions" not in text and "is concentrated in" not in text
    assert "no change is computed for it or for the year that follows it" in text


def test_formatters_handle_missing_values() -> None:
    assert report.fmt_int(None) == report.fmt_pct(float("nan")) == report.fmt_pp(None) == "n/a"
    assert report.fmt_int(1234.4) == "1,234"
    assert report.fmt_pct(0.1234) == "12.3%"
    assert report.fmt_change(-0.5) == "-50.0%"
    assert report.fmt_pp(1.26) == "+1.3 pp"
    table = report.markdown_table(
        pd.DataFrame({"a": ["x"], "b": [0.5]}), {"a": str, "b": report.fmt_pct}, {"b": "B"}
    )
    assert table.splitlines() == ["| a | B |", "| --- | ---: |", "| x | 50.0% |"]


def test_run_writes_small_reproducible_outputs(inputs, rows, tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(analysis, "load_inputs", lambda db: inputs)
    summary = analysis.run(None, tmp_path)  # type: ignore[arg-type]
    assert summary["data_vintage"]["curated_rows"] == len(rows)
    assert summary["reconciliation"]["all_passed"] is True
    assert json.loads((tmp_path / analysis.SUMMARY_NAME).read_text(encoding="utf-8")) == summary
    files = summary["files"]
    assert set(files["figures"]) == set(charts.STATIC_FIGURES)
    assert set(files["interactive"]) == set(charts.INTERACTIVE_FIGURES)
    for group in ("tables", "figures", "interactive"):
        for relative in files[group].values():
            path = tmp_path / relative
            assert path.is_file(), relative
            assert 0 < path.stat().st_size < analysis.MAX_OUTPUT_BYTES, relative
    for relative in files["figures"].values():
        assert (tmp_path / relative).read_bytes().startswith(b"\x89PNG")
    for relative in files["interactive"].values():
        html = (tmp_path / relative).read_text(encoding="utf-8")
        assert "cdn.plot.ly" in html, "Plotly is referenced, not embedded"
    report_text = (tmp_path / analysis.REPORT_NAME).read_text(encoding="utf-8")
    for relative in files["figures"].values():
        assert f"({relative})" in report_text
    monthly = pd.read_csv(tmp_path / files["tables"]["q1_monthly_volume"])
    assert monthly["complaints"].sum() == len(rows)
    assert b"\r\n" not in (tmp_path / files["tables"]["q1_monthly_volume"]).read_bytes()
    for name in ("q3_state_rates_2017", "q3_state_rates_pooled"):
        saved = (tmp_path / files["tables"][name]).read_text(encoding="utf-8")
        assert "e+" not in saved, f"{name}: a population is written in full, not as 4e+07"
        assert f",{POPULATION['TX']}," in saved or f",{3 * POPULATION['TX']}," in saved
    assert analysis.oversized_files(tmp_path) == []
    assert analysis.oversized_files(tmp_path, limit=10) != []

    first_tables = {name: (tmp_path / path).read_bytes() for name, path in files["tables"].items()}
    again = analysis.run(None, tmp_path, figures=False)  # type: ignore[arg-type]
    assert again["questions"] == summary["questions"]
    assert {
        name: (tmp_path / path).read_bytes() for name, path in again["files"]["tables"].items()
    } == first_tables


def test_run_refuses_to_write_when_reconciliation_fails(inputs, tmp_path: Path, monkeypatch) -> None:
    short = dataclasses.replace(inputs, company_year=inputs.company_year.iloc[1:])
    monkeypatch.setattr(analysis, "load_inputs", lambda db: short)
    with pytest.raises(ReconciliationError, match="q5 company volumes"):
        analysis.run(None, tmp_path / "out")  # type: ignore[arg-type]
    assert not (tmp_path / "out" / analysis.SUMMARY_NAME).exists()
    assert not (tmp_path / "out" / analysis.TABLES_DIR).exists()

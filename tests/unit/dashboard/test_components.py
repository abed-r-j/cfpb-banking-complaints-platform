"""Pure helpers of ``dashboard.components``: formatting, freshness, rates, look-ups, chart theme."""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.graph_objects as go
import pytest

from analytics import metrics
from analytics.analysis import ERA_CURRENT, ERA_LEGACY
from analytics.charts import GREY, ISSUE_GROUP_COLOURS, RESPONSE_COLOURS, SUB_PRODUCT_COLOURS
from dashboard import components as ui
from dashboard.data_access import MISSING_STATE, Filters

pytestmark = pytest.mark.unit


# -------------------------------------------------------------- formatting
def test_numbers_are_formatted_with_thousands_separators() -> None:
    assert ui.fmt_int(503228) == "503,228"
    assert ui.fmt_int(1234.6) == "1,235"
    assert ui.fmt_pct(0.7906) == "79.1%"
    assert ui.fmt_pct(0.98783, 2) == "98.78%"
    assert ui.fmt_change(0.1409) == "+14.1%"
    assert ui.fmt_change(-0.025) == "-2.5%"
    assert ui.fmt_points(6.31) == "+6.3 pp"
    assert ui.fmt_number(24.249) == "24.2"
    assert ui.fmt_number(12345.67) == "12,345.7"


@pytest.mark.parametrize("formatter", [ui.fmt_int, ui.fmt_pct, ui.fmt_change, ui.fmt_points, ui.fmt_number])
def test_undefined_values_are_never_shown_as_zero(formatter) -> None:
    for undefined in (None, float("nan"), pd.NA):
        assert formatter(undefined) == ui.EM_DASH


def test_month_labels_and_dates() -> None:
    assert ui.month_label("2026-11") == "Nov 2026"
    assert ui.month_label(None) == ui.EM_DASH
    dates = ui.month_to_date(pd.Series(["2017-04", "2026-11"]))
    assert dates.tolist() == [pd.Timestamp("2017-04-01"), pd.Timestamp("2026-11-01")]


def test_describe_filters_names_the_period_and_every_active_filter() -> None:
    assert ui.describe_filters(Filters("2012-03", "2026-11")) == "Mar 2012 to Nov 2026"
    text = ui.describe_filters(
        Filters("2025-01", "2025-12", states=("CA", "TX", "NY", "FL", "GA"), channels=("Web",))
    )
    assert text == "Jan 2025 to Dec 2025 | state: CA, TX, NY and 2 more | channel: Web"
    months = ["2012-03", "2012-04", "2026-11"]
    assert ui.describe_filters(Filters(), months) == "Mar 2012 to Nov 2026"
    assert ui.describe_filters(Filters(month_from="2012-04"), months) == "Apr 2012 to Nov 2026"


def test_a_period_that_covers_the_dataset_needs_no_match_on_the_month() -> None:
    months = ["2012-03", "2012-04", "2026-10", "2026-11"]
    assert ui.open_ended("2012-03", "2026-11", months) == (None, None)
    assert ui.open_ended("2012-04", "2026-11", months) == ("2012-04", None)
    assert ui.open_ended("2012-03", "2026-10", months) == (None, "2026-10")
    assert ui.open_ended("2012-04", "2012-04", months) == ("2012-04", "2012-04")
    assert ui.open_ended("2012-03", "2012-03", []) == ("2012-03", "2012-03")


def test_a_bound_on_the_edge_of_the_dataset_follows_a_new_load() -> None:
    """'Up to the latest month' stays the latest month; a month the user chose is never moved."""
    assert ui.follow_dataset_edge("2026-11", "2026-11", "2026-12") == "2026-12"
    assert ui.follow_dataset_edge("2026-10", "2026-11", "2026-12") == "2026-10", "a deliberate choice"
    assert ui.follow_dataset_edge("2026-11", "2026-11", "2026-11") == "2026-11", "nothing was loaded"
    assert ui.follow_dataset_edge("2026-11", None, "2026-12") == "2026-11", "first run of the session"
    assert ui.follow_dataset_edge("2012-03", "2012-03", "2011-12") == "2011-12", "the start moves too"
    assert ui.follow_dataset_edge(None, "2026-11", "2026-12") is None


def test_incomplete_years_are_starred_on_year_axes() -> None:
    assert ui.year_labels([2012, 2013, 2026], [2013]) == {2012: "2012*", 2013: "2013", 2026: "2026*"}
    assert ui.year_labels([], [2013]) == {}


def test_tile_grid_has_one_tile_for_each_state_and_dc() -> None:
    """The offline map: 51 distinct tiles, exactly the areas that the map shows."""
    positions = ui.state_tile_positions()
    reference = ui.state_reference()
    expected = set(reference.loc[reference["category"].isin(ui.MAP_CATEGORIES), "code"])
    assert set(positions) == expected and len(positions) == 51
    assert len(set(positions.values())) == 51, "no two states share a tile"
    assert len({len(line.split()) for line in ui.STATE_TILE_ROWS}) == 1, "the grid is rectangular"
    assert positions["AK"] == (0, 0) and positions["ME"] == (0, 10)
    assert positions["WA"][1] < positions["NY"][1], "west is on the left"
    assert positions["ND"][0] < positions["TX"][0], "north is at the top"

    matrix = ui.state_tile_matrix({"CA": 27.4, "TX": 31.0, "PR": 5.0})
    row, column = positions["CA"]
    assert matrix[row][column] == 27.4
    assert sum(value is not None for line in matrix for value in line) == 2, "PR has no tile"
    labels = ui.state_tile_matrix({code: code for code in positions}, "")
    assert sorted(code for line in labels for code in line if code) == sorted(expected)


def test_csv_download_has_a_header_and_opens_in_excel() -> None:
    payload = ui.csv_bytes(pd.DataFrame({"state": ["CA"], "complaints": [10781]}))
    assert payload.startswith(b"\xef\xbb\xbf")
    assert payload.decode("utf-8-sig").splitlines() == ["state,complaints", "CA,10781"]


# --------------------------------------------------------------- freshness
def test_freshness_threshold_comes_from_the_quality_thresholds_file() -> None:
    assert ui.freshness_threshold_days() == 7


@pytest.mark.parametrize(
    ("latest", "level", "age"),
    [
        (date(2026, 11, 27), "fresh", 1),
        (date(2026, 11, 21), "fresh", 7),
        (date(2026, 11, 20), "stale", 8),
        (date(2018, 12, 30), "stale", 2890),
        (None, "unknown", None),
    ],
)
def test_freshness_status_warns_only_above_the_threshold(latest, level, age) -> None:
    status = ui.freshness_status(latest, date(2026, 11, 28), 7)
    assert (status.level, status.age_days, status.threshold_days) == (level, age, 7)
    if level == "stale":
        assert status.message.startswith("Stale data") and "threshold: 7 days" in status.message
    if level == "fresh":
        assert "Data through" in status.message and "Stale" not in status.message


# ---------------------------------------------------------- reference data
def test_state_reference_and_filter_labels() -> None:
    reference = ui.state_reference()
    assert {"code", "name", "category"} == set(reference.columns)
    assert set(reference["category"]) >= {"state", "dc", "territory", "military"}
    assert (reference["category"] == "state").sum() == 50
    assert ui.state_option_label("CA") == "CA - California"
    assert ui.state_option_label(MISSING_STATE) == "Missing or invalid state"
    assert ui.state_option_label("ZZ") == "ZZ"


def test_issue_group_lookup_follows_the_taxonomy_mapping() -> None:
    lookup = ui.issue_group_lookup()
    assert lookup(ERA_LEGACY, "Problems caused by my funds being low", None) == "Low funds / overdraft"
    assert lookup(ERA_CURRENT, "Closing an account", "Funds not received from closed account") == (
        "Account opening, closing, or management"
    )
    assert (
        lookup(ERA_CURRENT, "Managing an account", "Deposits and withdrawals") == "Deposits and withdrawals"
    )
    assert (
        lookup(ERA_CURRENT, "Managing an account", "Problem using a debit or ATM card") == "Debit or ATM card"
    )
    assert lookup(ERA_CURRENT, "Managing an account", None) == "Account opening, closing, or management"
    assert lookup(ERA_CURRENT, "Incorrect information on your report", None) == (
        "Credit reporting / other (anomaly)"
    )
    assert lookup(ERA_CURRENT, None, None) == "Unmapped"
    assert lookup(ERA_CURRENT, "An issue nobody mapped", None) == "Unmapped"
    assert lookup("another era", "Closing an account", None) == "Unmapped"


def test_response_measure_names_match_the_company_aggregate() -> None:
    assert ui.response_measure_name("Closed with explanation") == "response_closed_with_explanation"
    assert ui.response_measure_name("Closed with non-monetary relief") == (
        "response_closed_with_non_monetary_relief"
    )
    assert ui.response_measure_name("Closed (legacy, no relief)") == "response_closed_legacy_no_relief"
    assert ui.response_measure_name("Untimely response") == "response_untimely_response"
    assert set(ui.response_measure_labels().values()) == set(RESPONSE_COLOURS)


def test_response_shares_from_measures_reports_count_and_share() -> None:
    totals = pd.Series(
        {
            "complaints": 10,
            "timely_yes": 9,
            "response_closed_with_explanation": 6,
            "response_closed_with_monetary_relief": 4,
            "response_in_progress": 0,
        }
    )
    table = ui.response_shares_from_measures(totals)
    assert table["company_response_std"].tolist() == [
        "Closed with explanation",
        "Closed with monetary relief",
    ]
    assert table["complaints"].tolist() == [6, 4]
    assert table["share"].tolist() == pytest.approx([0.6, 0.4])
    assert ui.response_shares_from_measures(pd.Series({"complaints": 0})).empty


# ------------------------------------------------------------ state rates
POPULATION = pd.DataFrame(
    {
        "state": ["CA", "CA", "TX", "TX", "PR", None],
        "year": [2024, 2025, 2024, 2025, 2025, 2025],
        "population": [39_000_000, 39_400_000, 30_000_000, 31_000_000, 3_200_000, None],
        "population_year": [2024, 2025, 2024, 2025, 2025, None],
    }
)


def _months(year: int, count: int = 12) -> list[str]:
    return [f"{year}-{month:02d}" for month in range(1, count + 1)]


def test_state_rate_of_one_full_year_equals_the_shared_metric() -> None:
    by_state_month = pd.DataFrame(
        {
            "year_month": ["2025-01", "2025-07", "2025-03", "2025-05"],
            "state": ["CA", "CA", "TX", None],
            "complaints": [6000, 4781, 8465, 300],
        }
    )
    rates = ui.state_rates(by_state_month, POPULATION, _months(2025)).set_index("state", drop=False)
    assert rates.loc["CA", "complaints"] == 10781
    assert rates.loc["CA", "complaints_per_100k"] == metrics.complaints_per_100k(10781, 39_400_000)
    assert rates.loc["TX", "complaints_per_100k"] == metrics.complaints_per_100k(8465, 31_000_000)
    assert rates["share"].sum() == pytest.approx(1.0)
    missing = rates[rates["state"].isna()]
    assert missing["complaints"].tolist() == [300]
    assert missing["complaints_per_100k"].isna().all()


def test_state_rate_is_annualised_over_resident_years() -> None:
    by_state_month = pd.DataFrame(
        {"year_month": ["2024-12", "2025-06"], "state": ["CA", "CA"], "complaints": [100, 500]}
    )
    months = ["2024-07", "2024-08", "2024-09", "2024-10", "2024-11", "2024-12", *_months(2025, 6)]
    rates = ui.state_rates(by_state_month, POPULATION, months)
    resident_years = 39_000_000 * 0.5 + 39_400_000 * 0.5
    assert rates.loc[0, "resident_years"] == pytest.approx(resident_years)
    assert rates.loc[0, "complaints_per_100k"] == pytest.approx(600 * 100_000 / resident_years)


def test_state_rate_borrows_the_nearest_year_and_leaves_unknown_areas_without_a_rate() -> None:
    by_state_month = pd.DataFrame(
        {
            "year_month": ["2024-02", "2024-02", "2024-03"],
            "state": ["PR", "GU", "CA"],
            "complaints": [32, 5, 390],
        }
    )
    rates = ui.state_rates(by_state_month, POPULATION, _months(2024)).set_index("state")
    assert rates.loc["PR", "complaints_per_100k"] == pytest.approx(32 * 100_000 / 3_200_000)
    assert pd.isna(rates.loc["GU", "complaints_per_100k"])
    assert rates.loc["CA", "complaints_per_100k"] == pytest.approx(1.0)


def test_state_rates_of_an_empty_selection_is_an_empty_table() -> None:
    empty = pd.DataFrame(columns=["year_month", "state", "complaints"])
    result = ui.state_rates(empty, POPULATION, _months(2025))
    assert result.empty and "complaints_per_100k" in result.columns


def test_population_note_says_which_estimate_a_year_borrows() -> None:
    population = pd.DataFrame(
        {"state": ["CA", "CA"], "year": [2025, 2026], "population": [1, 1], "population_year": [2025, 2025]}
    )
    note = ui.population_years_note(population, [*_months(2025), *_months(2026, 11)])
    assert "2025 to 2026" in note
    assert "No 2026 estimate exists yet, so 2026 uses the 2025 estimate." in note
    assert "uses the" not in ui.population_years_note(population, _months(2025))


# --------------------------------------------------------- era comparison
def test_era_comparison_has_counts_shares_and_the_change_in_points() -> None:
    era_groups = pd.DataFrame(
        {
            "taxonomy_era": [ERA_LEGACY, ERA_LEGACY, ERA_CURRENT, ERA_CURRENT, ERA_CURRENT],
            "issue_group_std": ["A", "B", "A", "B", "C"],
            "complaints": [60, 40, 100, 80, 20],
        }
    )
    table = ui.era_comparison(era_groups).set_index("issue_group_std")
    assert table.loc["A", ["complaints_legacy", "complaints_current"]].tolist() == [60, 100]
    assert table.loc["A", "share_legacy"] == metrics.share_of_total(60, 100)
    assert table.loc["A", "share_current"] == metrics.share_of_total(100, 200)
    assert table.loc["A", "change_pp"] == pytest.approx(-10.0)
    assert table.loc["C", "share_legacy"] == 0.0 and table.loc["C", "change_pp"] == pytest.approx(10.0)
    assert table["share_legacy"].sum() == pytest.approx(1.0)
    assert table["share_current"].sum() == pytest.approx(1.0)
    assert table.index.tolist() == ["A", "B", "C"]


def test_era_comparison_with_one_era_does_not_invent_the_other() -> None:
    era_groups = pd.DataFrame(
        {"taxonomy_era": [ERA_CURRENT, ERA_CURRENT], "issue_group_std": ["A", "B"], "complaints": [3, 1]}
    )
    table = ui.era_comparison(era_groups)
    assert table["share_legacy"].isna().all() and table["change_pp"].isna().all()
    assert table["share_current"].tolist() == pytest.approx([0.75, 0.25])
    assert ui.era_comparison(era_groups.iloc[0:0]).empty


# ------------------------------------------------------------------ charts
def test_entities_keep_the_colours_of_the_analysis_figures() -> None:
    assert ui.sub_product_colour("Checking account") == SUB_PRODUCT_COLOURS["Checking account"]
    assert (
        ui.issue_group_colour("Deposits and withdrawals") == ISSUE_GROUP_COLOURS["Deposits and withdrawals"]
    )
    assert ui.issue_group_colour("Unmapped") == ISSUE_GROUP_COLOURS["Anomaly / unmapped"]
    assert ui.response_colour("In progress") == RESPONSE_COLOURS["In progress"]
    assert ui.sub_product_colour("A label nobody planned") == GREY
    assert ui.sub_product_colour(None) == GREY


def test_styled_chart_states_the_measure_and_labels_both_axes() -> None:
    fig = ui.styled(
        go.Figure(go.Bar(x=["2024"], y=[1])),
        "Complaints received per month",
        "Count of complaints by month of receipt",
        "Month received",
        "Complaints",
    )
    assert "Complaints received per month" in fig.layout.title.text
    assert "Count of complaints by month of receipt" in fig.layout.title.text
    assert fig.layout.xaxis.title.text == "Month received"
    assert fig.layout.yaxis.title.text == "Complaints"
    assert fig.layout.height == ui.CHART_HEIGHT


def test_taxonomy_marker_is_a_labelled_line_in_april_2017() -> None:
    fig = ui.add_taxonomy_marker(
        go.Figure(go.Scatter(x=pd.to_datetime(["2016-01-01", "2018-01-01"]), y=[1, 2]))
    )
    (shape,) = fig.layout.shapes
    assert pd.Timestamp(shape.x0) == pd.Timestamp("2017-04-01") == pd.Timestamp(shape.x1)
    assert shape.line.dash == "dash"
    (annotation,) = fig.layout.annotations
    assert "Apr 2017" in annotation.text


def test_limitations_cover_the_lecturers_constraints() -> None:
    text = " ".join(f"{heading} {body}" for heading, body in ui.LIMITATIONS).lower()
    for phrase in (
        "not a statistical sample",
        "no causal claim",
        "not a quality ranking",
        "april 2017",
        "analytical judgement",
        "not the number of bank customers",
        "not the time a company took to resolve",
    ):
        assert phrase in text, phrase
    assert ui.START_COMMAND == "docker compose up -d"

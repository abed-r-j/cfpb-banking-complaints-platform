"""Every dashboard page, run in-process against a seeded scratch database.

Covered: each page renders without an exception; an empty selection gives a
friendly message and no figure; the KPI tiles equal the same measures computed
by ``analytics.metrics`` from the seeded rows; filters are pushed down, follow
the user across pages and can be reset; a stale dataset shows a warning.
"""

from __future__ import annotations

import itertools
import secrets
from collections import Counter
from collections.abc import Callable
from typing import Any

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from analytics import analysis, metrics
from config.settings import get_settings
from dashboard import components as ui
from dashboard import data_access
from database.client import create_client
from tests.integration.dashboard.conftest import APP, HIGH_WATER_MARK, Seeded
from tests.unit.analytics.frames import inputs_from_rows
from tests.unit.database.curated_fixture import CHANNELS, COMPANIES, CURATION_RUN_ID, STATES, SUB_PRODUCTS

pytestmark = pytest.mark.integration

ANALYTIC_PAGES = {
    "overview": "Overview and trends",
    "issues": "Issue composition",
    "geography": "Geography",
    "responses": "Companies and responses",
}
PLATFORM_PAGES = {"quality": "Data quality and lineage", "about": "About and limitations"}
ALL_PAGES = {**ANALYTIC_PAGES, **PLATFORM_PAGES}
EMPTY_MESSAGE = "No complaints match this selection."


def assert_healthy(at: AppTest) -> None:
    """No exception, and none of the error states of the application."""
    assert not at.exception, [error.value for error in at.exception]
    assert not at.error, [error.value for error in at.error]


def tiles(at: AppTest) -> dict[str, str]:
    """KPI tiles of the page: label to displayed value."""
    return {metric.label: metric.value for metric in at.metric}


def page_text(at: AppTest) -> str:
    """Markdown, captions and messages of the main area, joined."""
    groups = (at.main.markdown, at.main.caption, at.main.info, at.main.warning)
    return "\n".join(str(element.value) for group in groups for element in group)


def empty_combination(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Return a sidebar selection (one month, state, channel, sub-product) that matches no row."""
    taken = Counter(
        (row["year_month"], row["state"], row["submitted_via"], row["sub_product_std"]) for row in rows
    )
    months = sorted({row["year_month"] for row in rows})
    states = [state for state in STATES if state is not None]
    for month, state, channel, sub_product in itertools.product(months, states, CHANNELS, SUB_PRODUCTS):
        if taken[(month, state, channel, sub_product)] == 0:
            return {
                ui.KEY_FROM: month,
                ui.KEY_TO: month,
                ui.KEY_STATES: [state],
                ui.KEY_CHANNELS: [channel],
                ui.KEY_SUB_PRODUCTS: [sub_product],
            }
    raise AssertionError("the fixture has no empty combination")


# ------------------------------------------------------------------ renders
@pytest.mark.parametrize(("page", "title"), ALL_PAGES.items())
def test_page_renders_on_a_seeded_database(page: str, title: str, open_page: Callable[..., AppTest]) -> None:
    at = open_page(page)
    assert_healthy(at)
    assert [element.value for element in at.title] == [title]
    labels = [select.label for select in at.sidebar.selectbox] + [m.label for m in at.sidebar.multiselect]
    assert labels == [
        "From month",
        "To month",
        "Sub-product",
        "State",
        "Submission channel",
        "Issue group (harmonised)",
    ]
    assert [button.label for button in at.sidebar.button] == ["Reset filters"]
    if page in ANALYTIC_PAGES:
        assert len(at.metric) >= 4
        assert any("Limitations" in expander.label for expander in at.expander)
        assert at.get("plotly_chart"), "an analytic page draws at least one chart"
        assert at.get("download_button"), "every chart and table has a CSV download"


def test_overview_and_issues_label_the_pre_declared_questions(open_page: Callable[..., AppTest]) -> None:
    overview, issues = open_page("overview"), open_page("issues")
    assert any("Pre-declared analytical question Q1, answered live" in info.value for info in overview.info)
    assert any("Pre-declared analytical question Q2, answered live" in info.value for info in issues.info)
    geography = open_page("geography")
    assert not any("Pre-declared analytical question" in info.value for info in geography.info)


def test_stale_dataset_shows_a_warning_badge_and_the_vintage(
    open_page: Callable[..., AppTest], seeded: Seeded
) -> None:
    """The seeded data ends in 2018, far beyond the 7-day threshold."""
    at = open_page("overview")
    latest = max(row["date_received"] for row in seeded.rows)
    assert [warning.value for warning in at.sidebar.warning if warning.value.startswith("Stale data")]
    assert not at.sidebar.success
    assert any(f"{latest:%d %b %Y}" in warning.value for warning in at.main.warning)
    assert f"curation run {CURATION_RUN_ID}" in page_text(at)
    assert f"{len(seeded.rows):,} complaints served" in page_text(at)


# ---------------------------------------------------------- empty selection
@pytest.mark.parametrize("page", ANALYTIC_PAGES)
def test_empty_selection_gives_a_message_and_no_chart(
    page: str, open_page: Callable[..., AppTest], seeded: Seeded
) -> None:
    at = open_page(page, **empty_combination(seeded.rows))
    assert_healthy(at)
    assert any(EMPTY_MESSAGE in info.value for info in at.main.info)
    assert not at.metric
    assert not at.get("plotly_chart")
    assert not at.main.dataframe
    assert any("Limitations" in expander.label for expander in at.expander)


@pytest.mark.parametrize("page", PLATFORM_PAGES)
def test_platform_pages_do_not_depend_on_the_selection(
    page: str, open_page: Callable[..., AppTest], seeded: Seeded
) -> None:
    at = open_page(page, **empty_combination(seeded.rows))
    assert_healthy(at)
    assert not any(EMPTY_MESSAGE in info.value for info in at.main.info)


def test_reversed_months_are_read_as_a_period(open_page: Callable[..., AppTest], seeded: Seeded) -> None:
    at = open_page("overview", **{ui.KEY_FROM: "2018-06", ui.KEY_TO: "2018-01"})
    assert_healthy(at)
    expected = sum(1 for row in seeded.rows if "2018-01" <= row["year_month"] <= "2018-06")
    assert tiles(at)["Complaints in the selection"] == f"{expected:,}"
    assert "Jan 2018 to Jun 2018" in page_text(at)


# ------------------------------------------------------- KPIs equal metrics
def test_overview_kpis_equal_the_analysis_measures(open_page: Callable[..., AppTest], seeded: Seeded) -> None:
    """The tiles show exactly what ``analytics`` computes from the same rows."""
    rows = seeded.rows
    latest = max(row["date_received"] for row in rows)
    inputs = inputs_from_rows(rows, latest=latest)
    periods = analysis.derive_periods(list(inputs.monthly_sub_product["year_month"]), latest)
    expected = analysis.analyse_q1(inputs.monthly_sub_product, periods, len(rows))
    frame = pd.DataFrame(rows)
    timely_yes = int((frame["timely_response"] == True).sum())  # noqa: E712
    timely_no = int((frame["timely_response"] == False).sum())  # noqa: E712
    window = expected.numbers["latest_12_complete_months"]
    top = expected.tables["q1_sub_product_overall"].iloc[0]

    shown = tiles(open_page("overview"))
    assert shown["Complaints in the selection"] == f"{metrics.complaint_count(inputs.monthly_sub_product):,}"
    assert shown["Complaints in the selection"] == f"{len(rows):,}"
    assert shown["Latest 12 complete months"] == f"{window['complaints']:,}"
    assert shown["Largest sub-product share"] == ui.fmt_pct(top["share_of_total"])
    assert shown["Timely company response"] == ui.fmt_pct(
        metrics.timely_response_share(timely_yes, timely_no), 2
    )
    month_tile = f"Latest complete month ({ui.month_label(periods.last_complete_month)})"
    monthly = expected.tables["q1_monthly_volume"].set_index("year_month")
    assert shown[month_tile] == f"{int(monthly.loc[periods.last_complete_month, 'complaints']):,}"


def test_overview_kpis_follow_the_filters(open_page: Callable[..., AppTest], seeded: Seeded) -> None:
    selection = {
        ui.KEY_FROM: "2016-01",
        ui.KEY_TO: "2017-12",
        ui.KEY_STATES: ["CA", data_access.MISSING_STATE],
        ui.KEY_SUB_PRODUCTS: ["Checking account", "Savings account"],
        ui.KEY_CHANNELS: ["Web", "Phone"],
    }
    kept = [
        row
        for row in seeded.rows
        if "2016-01" <= row["year_month"] <= "2017-12"
        and row["state"] in ("CA", None)
        and row["sub_product_std"] in ("Checking account", "Savings account")
        and row["submitted_via"] in ("Web", "Phone")
    ]
    assert kept, "the selection must match some rows"
    yes = sum(1 for row in kept if row["timely_response"] is True)
    no = sum(1 for row in kept if row["timely_response"] is False)
    at = open_page("overview", **selection)
    assert_healthy(at)
    shown = tiles(at)
    assert shown["Complaints in the selection"] == f"{len(kept):,}"
    assert shown["Timely company response"] == ui.fmt_pct(metrics.timely_response_share(yes, no), 2)
    share = ui.fmt_pct(metrics.share_of_total(len(kept), len(seeded.rows)))
    assert any(caption.value.startswith(f"{share} of the") for caption in at.main.caption)
    assert "state: CA, (missing or invalid)" in page_text(at)


def test_issue_page_splits_the_eras_exactly(open_page: Callable[..., AppTest], seeded: Seeded) -> None:
    """Legacy and current totals equal a complaint-level count, with and without filters."""
    eras = Counter(row["taxonomy_era"] for row in seeded.rows)
    shown = tiles(open_page("issues"))
    assert shown["Legacy taxonomy (before Apr 2017)"] == f"{eras[analysis.ERA_LEGACY]:,}"
    assert shown["Current taxonomy"] == f"{eras[analysis.ERA_CURRENT]:,}"
    groups = Counter(row["issue_group_std"] for row in seeded.rows)
    largest = max(groups.values())
    assert shown["Largest issue group share"] == ui.fmt_pct(metrics.share_of_total(largest, len(seeded.rows)))

    selection = {ui.KEY_FROM: "2017-01", ui.KEY_TO: "2017-08", ui.KEY_CHANNELS: ["Web", "Referral"]}
    kept = [
        row
        for row in seeded.rows
        if "2017-01" <= row["year_month"] <= "2017-08" and row["submitted_via"] in ("Web", "Referral")
    ]
    filtered = Counter(row["taxonomy_era"] for row in kept)
    assert filtered[analysis.ERA_LEGACY] and filtered[analysis.ERA_CURRENT]
    at = open_page("issues", **selection)
    assert_healthy(at)
    shown = tiles(at)
    assert shown["Complaints in the selection"] == f"{len(kept):,}"
    assert shown["Legacy taxonomy (before Apr 2017)"] == f"{filtered[analysis.ERA_LEGACY]:,}"
    assert shown["Current taxonomy"] == f"{filtered[analysis.ERA_CURRENT]:,}"
    assert "Both taxonomies were in use in Apr 2017" in page_text(at)


def test_geography_tiles_equal_the_rows(open_page: Callable[..., AppTest], seeded: Seeded) -> None:
    rows = seeded.rows
    with_state = sum(1 for row in rows if row["state"] is not None)
    at = open_page("geography")
    shown = tiles(at)
    assert shown["From the 50 states and DC"] == f"{with_state:,}"
    assert shown["Missing or invalid state"] == f"{len(rows) - with_state:,}"
    assert f"**Missing or invalid state:** {len(rows) - with_state:,} complaints" in page_text(at)
    assert "resident population, not the number of bank customers" in page_text(at)
    assert [radio.label for radio in at.main.radio] == ["Measure"]
    assert at.main.radio[0].options == [
        "Complaints per 100,000 residents per year",
        "Complaints (count)",
    ]
    at.main.radio[0].set_value("Complaints (count)").run()
    assert_healthy(at)
    assert tiles(at)["From the 50 states and DC"] == f"{with_state:,}"


def test_company_section_reports_volume_shares_and_never_a_quality_ranking(
    open_page: Callable[..., AppTest], seeded: Seeded
) -> None:
    volumes = Counter(row["company"] for row in seeded.rows)
    at = open_page("responses")
    shown = tiles(at)
    assert shown["Company labels with a complaint"] == f"{len(COMPANIES):,}"
    assert shown["Largest label"] == ui.fmt_pct(metrics.top_n_share(volumes.values(), 1))
    assert shown["HHI of complaint volume"] == ui.fmt_int(metrics.hhi(volumes.values()))
    assert any("Volume reflects size, not quality" in warning.value for warning in at.main.warning)
    text = page_text(at).lower()
    assert "not a ranking of quality" in text
    for word in ("best", "worst", "better bank", "worse bank"):
        assert word not in text

    order = next(radio for radio in at.main.radio if radio.label == "List companies")
    assert order.options == ["Alphabetical", "By complaint volume"] and order.value == "Alphabetical"
    selector = next(select for select in at.main.selectbox if select.label.startswith("Company profile"))
    assert selector.options == [f"{name}  ({volumes[name]:,} complaints)" for name in sorted(volumes)]

    company = max(volumes, key=lambda name: volumes[name])
    selector.select(company).run()
    assert_healthy(at)
    shown = tiles(at)
    assert shown["Complaints naming this company"] == f"{volumes[company]:,}"
    mine = [row for row in seeded.rows if row["company"] == company]
    yes = sum(1 for row in mine if row["timely_response"] is True)
    no = sum(1 for row in mine if row["timely_response"] is False)
    assert shown["Timely response (this company)"] == ui.fmt_pct(metrics.timely_response_share(yes, no), 2)

    order = next(radio for radio in at.main.radio if radio.label == "List companies")
    order.set_value("By complaint volume").run()
    assert_healthy(at)
    selector = next(select for select in at.main.selectbox if select.label.startswith("Company profile"))
    by_volume = sorted(volumes, key=lambda name: (-volumes[name], name))
    assert selector.options == [f"{name}  ({volumes[name]:,} complaints)" for name in by_volume]


def test_quality_page_shows_checks_reconciliation_and_lineage(
    open_page: Callable[..., AppTest], seeded: Seeded
) -> None:
    at = open_page("quality")
    assert_healthy(at)
    shown = tiles(at)
    latest = max(row["date_received"] for row in seeded.rows)
    assert shown["Latest complaint received"] == f"{latest:%d %b %Y}"
    assert shown["Quality status"] == "PASS"
    assert (shown["Checks passed"], shown["Warnings"], shown["Failures"]) == ("1", "1", "0")
    text = page_text(at)
    assert HIGH_WATER_MARK["date_received"] in text and str(HIGH_WATER_MARK["complaint_id"]) in text
    assert "docs/data-quality.md" in text
    assert "Every collection holds exactly the curated row count" in text
    assert any(warning.value.startswith("Stale data") for warning in at.main.warning)


# ---------------------------------------------------------- shared filters
def test_filters_follow_the_user_across_pages_and_reset(
    open_page: Callable[..., AppTest], seeded: Seeded
) -> None:
    at = open_page("overview")
    states = next(select for select in at.sidebar.multiselect if select.label == "State")
    states.set_value(["TX"]).run()
    assert_healthy(at)
    texas = sum(1 for row in seeded.rows if row["state"] == "TX")
    assert tiles(at)["Complaints in the selection"] == f"{texas:,}"

    at.switch_page("views/issues.py").run()
    assert_healthy(at)
    assert [title.value for title in at.title] == ["Issue composition"]
    assert tiles(at)["Complaints in the selection"] == f"{texas:,}"
    assert "state: TX" in page_text(at)

    at.switch_page("views/geography.py").run()
    assert tiles(at)["Complaints in the selection"] == f"{texas:,}"

    at.sidebar.button[0].click().run()
    assert_healthy(at)
    assert tiles(at)["Complaints in the selection"] == f"{len(seeded.rows):,}"
    assert next(s for s in at.sidebar.multiselect if s.label == "State").value == []


# ------------------------------------------------------------- other states
def test_database_without_a_published_dataset_shows_the_load_command(
    seeded: Seeded, monkeypatch: pytest.MonkeyPatch
) -> None:
    empty_name = f"cfpb_{secrets.token_hex(4)}_test"
    monkeypatch.setenv("MONGO_DB", empty_name)
    get_settings.cache_clear()
    at = AppTest.from_file(APP, default_timeout=60)
    at.run()
    assert not at.exception
    assert [title.value for title in at.title] == ["No data has been loaded yet"]
    assert ui.LOAD_COMMAND in [block.value for block in at.code]
    assert not at.metric
    client = create_client(get_settings())
    try:
        assert empty_name not in client.list_database_names(), "the dashboard must not create anything"
    finally:
        client.close()


# ------------------------------------------------- data access on MongoDB
def test_data_access_totals_equal_the_curated_row_count(seeded: Seeded) -> None:
    source, rows = seeded.source, seeded.rows
    everything = data_access.Filters()
    assert set(data_access.collection_totals(source).values()) == {len(rows)}
    assert int(data_access.cube_frame(source, everything, ("year_month",))["complaints"].sum()) == len(rows)
    by_state = data_access.cube_frame(source, everything, ("state",))
    assert int(by_state.loc[by_state["state"].isna(), "complaints"].sum()) == sum(
        1 for row in rows if row["state"] is None
    )
    assert int(data_access.issue_frame(source, everything, ("taxonomy_era",))["complaints"].sum()) == len(
        rows
    )
    companies = data_access.company_frame(source, everything, ("company",))
    assert dict(zip(companies["company"], companies["complaints"], strict=True)) == dict(
        Counter(row["company"] for row in rows)
    )
    options = data_access.filter_options(source)
    assert options.months == tuple(sorted({row["year_month"] for row in rows}))
    assert set(options.states) == {"CA", "TX", "NY", "FL", data_access.MISSING_STATE}
    assert set(options.sub_products) == set(SUB_PRODUCTS) and set(options.channels) == set(CHANNELS)
    assert data_access.high_water_mark(source) == HIGH_WATER_MARK
    report = data_access.latest_quality_report(source)
    assert report is not None and report["run_id"] == CURATION_RUN_ID
    assert data_access.recent_runs(source)[0]["run_type"] in {"serving_load", "ingestion_incremental"}


def test_era_cross_tab_from_aggregates_equals_a_complaint_level_count(seeded: Seeded) -> None:
    source = seeded.source
    for filters in (
        data_access.Filters(),
        data_access.Filters(
            month_from="2017-03", month_to="2017-05", states=("NY", data_access.MISSING_STATE)
        ),
        data_access.Filters(sub_products=("Unknown",), issue_groups=("Deposits and withdrawals",)),
    ):
        kept = [
            row
            for row in seeded.rows
            if (filters.month_from is None or row["year_month"] >= filters.month_from)
            and (filters.month_to is None or row["year_month"] <= filters.month_to)
            and (not filters.states or row["state"] in ("NY", None))
            and (not filters.sub_products or row["sub_product_std"] in filters.sub_products)
            and (not filters.issue_groups or row["issue_group_std"] in filters.issue_groups)
        ]
        frame, mixed = data_access.era_issue_groups(source, filters)
        observed = {
            (era, group): count
            for era, group, count in zip(
                frame["taxonomy_era"], frame["issue_group_std"], frame["complaints"], strict=True
            )
        }
        assert observed == dict(Counter((row["taxonomy_era"], row["issue_group_std"]) for row in kept))
        assert mixed == ["2017-04"]


def test_a_repeated_query_is_served_from_the_cache_until_the_next_load(seeded: Seeded) -> None:
    source = seeded.source
    filters = data_access.Filters(month_from="2016-01", month_to="2016-12", channels=("Fax-not-present",))
    data_access.clear_timings()
    data_access.cube_frame(source, filters, ("year_month",), label="first")
    data_access.cube_frame(source, filters, ("year_month",), label="second")
    reloaded = data_access.Source(source.uri, source.database, token=f"{source.token}-next-load")
    data_access.cube_frame(reloaded, filters, ("year_month",), label="after a new load")
    cached = {timing.label: timing.cached for timing in data_access.recent_timings()}
    assert cached == {"first": False, "second": True, "after a new load": False}


def test_filtered_queries_use_the_indexes(seeded: Seeded) -> None:
    """The pushed-down ``$match`` is served by the index it was written for."""
    filters = data_access.Filters(month_from="2016-01", month_to="2016-06", states=("CA",))

    def winning_plan(collection: str, pipeline: list[dict[str, Any]]) -> str:
        command = {"aggregate": collection, "pipeline": pipeline, "cursor": {}}
        return str(seeded.db.command("explain", command, verbosity="queryPlanner"))

    cube = winning_plan("agg_monthly_cube", data_access.cube_pipeline(filters, ["year_month", "state"]))
    assert "ix_month_state" in cube and "COLLSCAN" not in cube
    profile = winning_plan(
        "agg_company_monthly", data_access.company_pipeline(filters, ["year_month"], company=COMPANIES[0])
    )
    assert "ix_company_month" in profile and "COLLSCAN" not in profile
    mixed = winning_plan("complaints", data_access.mixed_month_pipeline(filters, ["2017-04"]))
    assert "date_received" in mixed and "COLLSCAN" not in mixed

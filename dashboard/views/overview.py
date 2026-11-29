"""View 1: overview and trends. Answers the pre-declared question Q1 live.

One query: ``agg_monthly_cube`` rolled up to month x sub-product under the
sidebar filters. The tables come from ``analytics.analysis.analyse_q1``, the
function that produces the analysis report, so both agree to the last digit.
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from analytics import analysis, metrics
from analytics.charts import BLUE, GREY, SUB_PRODUCT_COLOURS
from dashboard import components as ui
from dashboard import data_access

QUESTION = (
    "How has the monthly number of checking and savings complaints received by the CFPB changed, "
    "and how is that volume split across sub-products?"
)
MEASURES = ("complaints", "timely_yes", "timely_no", "timely_invalid")
SHARE_VIEW = "Share of the year"
COUNT_VIEW = "Complaints"
SHORT_PERIOD_MONTHS = 24
"""Below this number of complete months the monthly line also shows its points."""


def channel_chart(channels: pd.DataFrame) -> go.Figure:
    """Submission channels of the selection: share of the selection, with the count on the bar."""
    frame = channels.iloc[::-1]
    fig = go.Figure(
        go.Bar(
            x=frame["share"],
            y=frame["submitted_via"],
            orientation="h",
            marker={"color": BLUE},
            text=[
                f"{ui.fmt_pct(share)}  ({ui.fmt_int(count)})"
                for share, count in zip(frame["share"], frame["complaints"], strict=True)
            ],
            textposition="auto",
            hovertext=[
                f"{name}<br>Complaints: {ui.fmt_int(count)}<br>Share of the selection: {ui.fmt_pct(share, 2)}"
                for name, count, share in zip(
                    frame["submitted_via"], frame["complaints"], frame["share"], strict=True
                )
            ],
            hoverinfo="text",
        )
    )
    ui.styled(
        fig,
        "Submission channel",
        "Share of the complaints in the selection; count in brackets",
        "Share of the selection",
        "",
        height=360,
    )
    fig.update_xaxes(tickformat=".0%", showgrid=True, gridcolor=ui.GRID)
    fig.update_yaxes(showgrid=False, type="category")
    return fig


def year_over_year_text(latest: pd.DataFrame, month: str | None) -> str:
    """Secondary line of the latest-month tile: the change on the same month a year earlier."""
    if not len(latest):
        return "The selection holds no complete month"
    change, earlier = latest["yoy_change"].iloc[0], latest["previous_year"].iloc[0]
    if pd.isna(change):
        reason = (
            "no complaint in the same month a year earlier"
            if not pd.isna(earlier)
            else "the same month a year earlier is outside the selected period"
        )
        return f"{ui.month_label(month)}; {reason}"
    return f"{ui.month_label(month)}: {ui.fmt_change(change)} on the same month a year earlier"


def monthly_chart(monthly: pd.DataFrame, total: int) -> tuple[go.Figure, pd.DataFrame]:
    """Monthly complaints (complete months) with the trailing 12-month mean."""
    table = metrics.add_share(monthly, name="share_of_selection")
    complete = table[~table["is_partial_month"]]
    dates = ui.month_to_date(complete["year_month"])
    hover = [
        f"{ui.month_label(month)}<br>Complaints: {ui.fmt_int(count)}<br>"
        f"Share of the selection: {ui.fmt_pct(share, 2)}<br>Year over year: {ui.fmt_change(yoy)}"
        for month, count, share, yoy in zip(
            complete["year_month"],
            complete["complaints"],
            complete["share_of_selection"],
            complete["yoy_change"],
            strict=True,
        )
    ]
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=dates,
            y=complete["complaints"],
            # A line needs two points: short periods also get a marker per month.
            mode="lines+markers" if len(complete) < SHORT_PERIOD_MONTHS else "lines",
            name="Complaints per month",
            line={"color": BLUE, "width": 2},
            marker={"size": 6, "color": BLUE},
            hovertext=hover,
            hoverinfo="text",
        )
    )
    if complete["trailing_12m_mean"].notna().any():
        fig.add_trace(
            go.Scatter(
                x=dates,
                y=complete["trailing_12m_mean"],
                mode="lines",
                name="Trailing 12-month mean",
                line={"color": GREY, "width": 2, "dash": "dot"},
                hovertemplate="%{x|%b %Y}<br>Trailing 12-month mean: %{y:,.0f}<extra></extra>",
            )
        )
    fig.update_layout(showlegend=True)
    ui.styled(
        fig,
        "Complaints received per month",
        f"Count of complaints by month of receipt; {ui.fmt_int(total)} complaints in the selection",
        "Month received",
        "Complaints",
    )
    if len(dates) and dates.min() <= pd.Timestamp(f"{ui.TAXONOMY_CHANGE_MONTH}-01") <= dates.max():
        ui.add_taxonomy_marker(fig)
    fig.update_yaxes(rangemode="tozero", tickformat=",")
    return fig, table


def sub_product_chart(annual: pd.DataFrame, view: str) -> go.Figure:
    """Sub-product split per year, as shares of the year or as counts."""
    frame = annual.copy()
    frame["label"] = frame["year"].astype(str) + frame["is_partial_year"].map({True: "*", False: ""})
    present = set(frame["sub_product_std"])
    ordered = [name for name in SUB_PRODUCT_COLOURS if name in present]
    ordered += sorted(present - set(ordered))
    fig = go.Figure()
    for name in ordered:
        part = frame[frame["sub_product_std"] == name]
        hover = [
            f"{label}<br>{name}<br>Complaints: {ui.fmt_int(count)}<br>Share of the year: {ui.fmt_pct(share)}"
            for label, count, share in zip(
                part["label"], part["complaints"], part["share_of_year"], strict=True
            )
        ]
        fig.add_trace(
            go.Bar(
                x=part["label"],
                y=part["share_of_year"] if view == SHARE_VIEW else part["complaints"],
                name=name,
                marker={"color": ui.sub_product_colour(name)},
                hovertext=hover,
                hoverinfo="text",
            )
        )
    fig.update_layout(barmode="stack", bargap=0.25)
    ui.styled(
        fig,
        "Sub-product split by year",
        ("Share of the year's complaints" if view == SHARE_VIEW else "Count of complaints")
        + "; * = incomplete year",
        "Year received (taxonomy changed in April 2017)",
        "Share of the year" if view == SHARE_VIEW else "Complaints",
        height=500,
        legend_y=-0.32,
    )
    fig.update_xaxes(type="category", tickangle=-45)
    fig.update_yaxes(tickformat=".0%" if view == SHARE_VIEW else ",")
    return fig


def answer_text(numbers: dict, overall: pd.DataFrame) -> str:
    """Write the live answer to Q1 from the computed numbers (descriptive only)."""
    sentences: list[str] = []
    first, last = numbers["first_complete_year"], numbers["last_complete_year"]
    if first and last and first["year"] != last["year"]:
        sentences.append(
            f"Yearly volume went from **{ui.fmt_int(first['complaints'])}** in {first['year']} to "
            f"**{ui.fmt_int(last['complaints'])}** in {last['year']} "
            f"({ui.fmt_change(numbers['change_first_to_last_complete_year'])})."
        )
    window = numbers["latest_12_complete_months"]
    if window:
        change = (
            f", {ui.fmt_change(window['change'])} on the 12 months before"
            if window["change"] is not None
            else ""
        )
        sentences.append(
            f"The latest 12 complete months ({ui.month_label(window['from'])} to "
            f"{ui.month_label(window['to'])}) total **{ui.fmt_int(window['complaints'])}**{change}."
        )
    peak = numbers["peak_month"]
    if peak:
        sentences.append(
            f"The busiest month is {ui.month_label(peak['year_month'])} ({ui.fmt_int(peak['complaints'])})."
        )
    if len(overall):
        top = overall.iloc[0]
        sentences.append(
            f"**{top['sub_product_std']}** accounts for {ui.fmt_pct(top['share_of_total'])} of the selection "
            f"({ui.fmt_int(top['complaints'])} complaints)."
        )
    partial = numbers["partial_month"]
    if partial:
        sentences.append(
            f"{ui.month_label(partial['year_month'])} is partial "
            f"({ui.fmt_int(partial['complaints'])} complaints received through "
            f"{partial['received_through']:%d %b %Y}); it is counted in the totals but not drawn on the "
            "trend line and not used in any change."
        )
    return " ".join(sentences)


def render() -> None:
    """Render the overview page."""
    context = ui.get_context()
    ui.page_header(
        context,
        "Overview and trends",
        "How many checking and savings complaints the CFPB received, month by month, and in which kind of "
        "account. Counts are always shown with the share they represent.",
    )
    frame = data_access.cube_frame(
        context.source,
        context.filters,
        ("year_month", "sub_product_std"),
        MEASURES,
        "overview: month x sub-product",
    )
    total = metrics.complaint_count(frame)
    if total == 0:
        ui.empty_state(context)
        ui.limitations_expander()
        return

    # Completeness follows the calendar months of the selected period, not the months that happen to
    # have a row: under a narrow filter a month with no complaint is a zero, not a gap.
    periods = analysis.derive_periods(context.selected_months, context.freshness.latest_date_received)
    volume = frame[["year_month", "sub_product_std", "complaints"]]
    result = analysis.analyse_q1(volume, periods, context.freshness.curated_rows or total)
    numbers, tables = result.numbers, result.tables
    monthly, overall = tables["q1_monthly_volume"], tables["q1_sub_product_overall"]

    latest = monthly[monthly["year_month"] == periods.last_complete_month]
    latest_count = int(latest["complaints"].iloc[0]) if len(latest) else None
    window = numbers["latest_12_complete_months"]
    timely_yes, timely_no = int(frame["timely_yes"].sum()), int(frame["timely_no"].sum())
    top = overall.iloc[0]
    ui.kpi_row(
        [
            (
                "Complaints in the selection",
                ui.fmt_int(total),
                f"{ui.fmt_pct(metrics.share_of_total(total, context.freshness.curated_rows))} of the "
                f"{ui.fmt_int(context.freshness.curated_rows)} complaints served",
                "Count of complaints received by the CFPB that match the sidebar selection.",
            ),
            (
                "Latest complete month",
                ui.fmt_int(latest_count),
                year_over_year_text(latest, periods.last_complete_month),
                "The latest complete month of the selected period. The partial latest month is excluded.",
            ),
            (
                "Latest 12 complete months",
                ui.fmt_int(window["complaints"]) if window else ui.EM_DASH,
                (
                    (
                        f"{ui.fmt_change(window['change'])} on the 12 months before"
                        if window["change"] is not None
                        else (
                            "The 12 months before are outside the selected period"
                            if window["previous_12_months"] is None
                            else "No complaint in the 12 months before"
                        )
                    )
                    if window
                    else "Needs 12 complete months in the selection"
                ),
                "Sum of the twelve most recent complete calendar months of the selected period "
                "(a month without a complaint counts zero).",
            ),
            (
                "Largest sub-product share",
                ui.fmt_pct(top["share_of_total"]),
                f"{top['sub_product_std']}: {ui.fmt_int(top['complaints'])} complaints",
                "Share of the selection held by the sub-product with the most complaints.",
            ),
            (
                "Timely company response",
                ui.fmt_pct(metrics.timely_response_share(timely_yes, timely_no), 2),
                f"{ui.fmt_int(timely_no)} not timely; "
                f"{ui.fmt_int(frame['timely_invalid'].sum())} without a valid flag",
                metrics.TIMELY_CAVEAT,
            ),
        ]
    )

    ui.question_banner("Q1", QUESTION)
    st.markdown(answer_text(numbers, overall))

    left, right = st.columns([3, 2], gap="large")
    with left:
        fig, table = monthly_chart(monthly, total)
        if monthly["is_partial_month"].all():
            st.caption(
                "The selected period holds no complete month, so no monthly trend is drawn. "
                "Widen the period to see one."
            )
            ui.download_table(table, "q1_monthly_volume")
        else:
            ui.show_chart(fig, table, "q1_monthly_volume")
        if numbers["partial_month"]:
            partial = numbers["partial_month"]
            st.caption(
                f"{ui.month_label(partial['year_month'])} is partial "
                f"({ui.fmt_int(partial['complaints'])} complaints so far) and is not drawn."
            )
    with right:
        view = st.radio(
            "Sub-product chart shows", [SHARE_VIEW, COUNT_VIEW], horizontal=True, key="overview_view"
        )
        annual = tables["q1_annual_by_sub_product"]
        ui.show_chart(sub_product_chart(annual, view), annual, "q1_annual_by_sub_product")

    channels = data_access.cube_frame(
        context.source, context.filters, ("submitted_via",), label="overview: submission channel"
    )
    channels["submitted_via"] = channels["submitted_via"].fillna("(missing)")
    channels = metrics.add_share(channels).sort_values("complaints", ascending=False, ignore_index=True)
    left, right = st.columns(2, gap="large")
    with left:
        st.subheader("Sub-products in the selection: count and share")
        ui.show_table(
            overall.rename(columns={"sub_product_std": "sub_product"}),
            "q1_sub_product_overall",
            {"complaints": "int", "share_of_total": "pct"},
        )
    with right:
        st.subheader("Submission channels in the selection: count and share")
        ui.show_chart(channel_chart(channels), channels, "submission_channels")
        st.caption(
            "How the complaint reached the CFPB. A channel missing in the source is kept under its own "
            "label, never dropped."
        )
    with st.expander("Yearly totals (count, change on the previous year, months present)"):
        ui.show_table(
            tables["q1_annual_total"],
            "q1_annual_total",
            {"complaints": "int", "change_from_previous_year": "pct"},
        )
        st.caption(
            "A change is computed between two complete years only: an incomplete year "
            "(is_partial_year) and the year after it show none."
        )
    ui.limitations_expander()


render()

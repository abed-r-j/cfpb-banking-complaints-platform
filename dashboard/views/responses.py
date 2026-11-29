"""View 4: companies and responses.

Top half: how company responses are distributed and what share was timely,
for the product as a whole (cube, all five filters). Bottom half: how
concentrated complaint volume is among company labels, and the profile of one
company chosen by the user. Company figures are shares of complaint *volume*:
volume follows the size of an institution, so nothing here is a quality
ranking and no company is described as better or worse.
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from analytics import analysis, metrics
from analytics.charts import BLUE, RESPONSE_COLOURS
from dashboard import components as ui
from dashboard import data_access

RESPONSE_MEASURES = (
    "complaints",
    "timely_yes",
    "timely_no",
    "timely_invalid",
    "interval_n",
    "interval_sum_days",
    "interval_negative",
    "interval_missing",
)
INTERVAL_COUNTS = ("interval_n", "interval_negative", "interval_missing")
SHARE_VIEW = "Share of the year"
COUNT_VIEW = "Complaints"
ALPHABETICAL = "Alphabetical"
BY_VOLUME = "By complaint volume"
NOT_A_RANKING = (
    "**Volume reflects size, not quality.** A company with more customers receives more complaints, and "
    "the CFPB publishes no customer-count denominator. The figures below are shares of complaint volume: "
    "they are not a quality ranking, and no company is described as better or worse."
)


def response_year_chart(by_year: pd.DataFrame, view: str) -> go.Figure:
    """Response categories per year (``year_label`` marks incomplete years), as shares or counts."""
    present = set(by_year["company_response_std"])
    ordered = [name for name in RESPONSE_COLOURS if name in present]
    ordered += sorted(str(name) for name in present - set(ordered))
    fig = go.Figure()
    for name in ordered:
        part = by_year[by_year["company_response_std"] == name]
        fig.add_trace(
            go.Bar(
                x=part["year_label"],
                y=part["share_of_year"] if view == SHARE_VIEW else part["complaints"],
                name=name,
                marker={"color": ui.response_colour(name)},
                hovertext=[
                    f"{year}<br>{name}<br>Complaints: {ui.fmt_int(count)}<br>"
                    f"Share of the year: {ui.fmt_pct(share)}"
                    for year, count, share in zip(
                        part["year_label"], part["complaints"], part["share_of_year"], strict=True
                    )
                ],
                hoverinfo="text",
            )
        )
    fig.update_layout(barmode="stack", bargap=0.25)
    ui.styled(
        fig,
        "Company response categories by year",
        ("Share of the year's complaints" if view == SHARE_VIEW else "Count of complaints")
        + ", all companies together; * = incomplete year",
        "Year received (closure categories changed with the taxonomy in April 2017)",
        "Share of the year" if view == SHARE_VIEW else "Complaints",
        height=520,
        legend_y=-0.3,
    )
    fig.update_xaxes(
        type="category",
        tickangle=-45,
        categoryorder="array",
        categoryarray=list(by_year.sort_values("year")["year_label"].unique()),
    )
    fig.update_yaxes(tickformat=".0%" if view == SHARE_VIEW else ",")
    return fig


def timely_chart(by_year: pd.DataFrame) -> go.Figure:
    """Timely-response share per year: yes / (yes + no).

    Complete years form the trend line. An incomplete year is drawn as a hollow
    point that is not joined to the line.
    """

    def hover(part: pd.DataFrame) -> list[str]:
        return [
            f"{year}<br>Timely response share: {ui.fmt_pct(share, 2)}<br>Timely: {ui.fmt_int(yes)}<br>"
            f"Not timely: {ui.fmt_int(no)}<br>Share of the year not timely: {ui.fmt_pct(1 - share, 2)}"
            for year, share, yes, no in zip(
                part["year_label"], part["timely_share"], part["timely_yes"], part["timely_no"], strict=True
            )
        ]

    complete, partial = by_year[~by_year["is_partial_year"]], by_year[by_year["is_partial_year"]]
    fig = go.Figure()
    if len(complete):
        fig.add_trace(
            go.Scatter(
                x=complete["year_label"],
                y=complete["timely_share"],
                mode="lines+markers",
                name="Complete year",
                line={"color": BLUE, "width": 2},
                marker={"size": 7},
                hovertext=hover(complete),
                hoverinfo="text",
            )
        )
    if len(partial):
        fig.add_trace(
            go.Scatter(
                x=partial["year_label"],
                y=partial["timely_share"],
                mode="markers",
                name="Incomplete year (*), not on the trend line",
                marker={"size": 9, "symbol": "circle-open", "color": BLUE, "line": {"width": 2}},
                hovertext=hover(partial),
                hoverinfo="text",
            )
        )
    ui.styled(
        fig,
        "Timely company response by year",
        "Share of complaints with a valid flag: yes / (yes + no); the axis does not start at zero",
        "Year received",
        "Timely response share",
        height=520,
        legend_y=-0.3,
    )
    fig.update_layout(showlegend=True)
    fig.update_xaxes(
        type="category",
        tickangle=-45,
        categoryorder="array",
        categoryarray=list(by_year.sort_values("year")["year_label"]),
    )
    fig.update_yaxes(tickformat=".1%")
    return fig


def responses_section(context: ui.Context, frame: pd.DataFrame, total: int) -> None:
    """Distribution of the response categories and the timely share, all companies together."""
    overall = metrics.response_category_shares(frame).sort_values(
        "complaints", ascending=False, ignore_index=True
    )
    with_year = frame.assign(year=frame["year_month"].str[:4].astype(int))
    by_year = metrics.response_category_shares(with_year, within="year", name="share_of_year")
    yearly = with_year.groupby("year", as_index=False)[list(RESPONSE_MEASURES)].sum()
    yearly = metrics.add_mean_referral_interval(metrics.add_timely_share(yearly))
    # Incomplete years of the selected period are starred on both charts, as on the overview.
    periods = analysis.derive_periods(context.selected_months, context.freshness.latest_date_received)
    labels = ui.year_labels(sorted(yearly["year"]), periods.complete_years)
    for table in (by_year, yearly):
        table["year_label"] = table["year"].map(labels)
        table["is_partial_year"] = ~table["year"].isin(periods.complete_years)

    def category(name: str) -> tuple[int, float | None]:
        count = metrics.complaint_count(overall[overall["company_response_std"] == name])
        return count, metrics.share_of_total(count, total)

    explanation, monetary, progress = (
        category("Closed with explanation"),
        category("Closed with monetary relief"),
        category("In progress"),
    )
    timely_yes, timely_no = int(frame["timely_yes"].sum()), int(frame["timely_no"].sum())
    ui.kpi_row(
        [
            (
                "Complaints in the selection",
                ui.fmt_int(total),
                f"{ui.fmt_pct(metrics.share_of_total(total, context.freshness.curated_rows))} of the "
                f"{ui.fmt_int(context.freshness.curated_rows)} complaints served",
                "Count of complaints that match the sidebar selection.",
            ),
            (
                "Closed with explanation",
                ui.fmt_pct(explanation[1]),
                f"{ui.fmt_int(explanation[0])} complaints",
                "Share of the selection; the category is reported by the company.",
            ),
            (
                "Monetary relief",
                ui.fmt_pct(monetary[1]),
                f"{ui.fmt_int(monetary[0])} closed with monetary relief",
                "Share of the selection closed with monetary relief; the category is reported by the "
                "company.",
            ),
            (
                "Timely company response",
                ui.fmt_pct(metrics.timely_response_share(timely_yes, timely_no), 2),
                f"{ui.fmt_int(timely_no)} not timely; "
                f"{ui.fmt_int(frame['timely_invalid'].sum())} without a valid flag",
                metrics.TIMELY_CAVEAT,
            ),
            (
                "In progress",
                ui.fmt_int(progress[0]),
                f"{ui.fmt_pct(progress[1])} of the selection",
                "Recent complaints are still open simply because they are recent.",
            ),
        ]
    )
    view = st.radio("Response chart shows", [SHARE_VIEW, COUNT_VIEW], horizontal=True, key="responses_view")
    left, right = st.columns(2, gap="large")
    with left:
        ui.show_chart(response_year_chart(by_year, view), by_year, "q4_response_by_year")
    with right:
        ui.show_chart(timely_chart(yearly), yearly, "q4_timely_by_year")
    st.subheader("Response categories in the selection: count and share")
    ui.show_table(overall, "q4_response_overall", {"complaints": "int", "share": "pct"})
    st.subheader("By year: timely share and the CFPB's receipt-to-referral interval")
    interval = yearly.drop(columns=["year_label", "interval_sum_days"]).rename(
        columns={
            "interval_n": "interval_valid",
            "interval_negative": "interval_negative_dates",
            "interval_missing": "interval_missing_dates",
        }
    )
    ui.show_table(
        interval,
        "q4_timely_and_interval_by_year",
        {
            "complaints": "int",
            "timely_yes": "int",
            "timely_no": "int",
            "timely_invalid": "int",
            "timely_share": "pct",
            "interval_valid": "int",
            "interval_negative_dates": "int",
            "interval_missing_dates": "int",
            "mean_days_to_referral": "float",
        },
    )
    valid, negative, absent = (int(yearly[name].sum()) for name in INTERVAL_COUNTS)
    st.caption(
        f"Receipt-to-referral interval in the selection: {ui.fmt_int(valid)} complaints with two valid "
        f"dates (the mean uses these), {ui.fmt_int(negative)} where the referral date is before the "
        f"receipt date (excluded and counted), {ui.fmt_int(absent)} with a missing date. "
        f"{metrics.REFERRAL_INTERVAL_CAVEAT} is_partial_year marks the incomplete years (* on the charts)."
    )


def company_profile(context: ui.Context, company: str, company_total: int, all_total: int) -> None:
    """The profile of one company: its own volume over time and its own response mix."""
    measures = (*data_access.COMPANY_TIMELY_MEASURES, *data_access.company_response_measures(context.source))
    monthly = data_access.company_frame(
        context.source, context.filters, ("year_month",), measures, company=company, label="company profile"
    )
    timely_yes, timely_no = int(monthly["timely_yes"].sum()), int(monthly["timely_no"].sum())
    st.markdown(f"#### {company}")
    ui.kpi_row(
        [
            (
                "Complaints naming this company",
                ui.fmt_int(company_total),
                f"{ui.fmt_pct(metrics.share_of_total(company_total, all_total))} of the complaint "
                "volume in the selection",
                metrics.VOLUME_SHARE_CAVEAT,
            ),
            (
                "Months with at least one complaint",
                ui.fmt_int(len(monthly)),
                f"{ui.month_label(monthly['year_month'].min())} to "
                f"{ui.month_label(monthly['year_month'].max())}",
                "Months of the selection in which the CFPB received a complaint about this company label.",
            ),
            (
                "Timely response (this company)",
                ui.fmt_pct(metrics.timely_response_share(timely_yes, timely_no), 2),
                f"{ui.fmt_int(timely_no)} not timely out of {ui.fmt_int(timely_yes + timely_no)} "
                "with a valid flag",
                metrics.TIMELY_CAVEAT + " A share on a few complaints moves with a single case.",
            ),
        ]
    )
    table = metrics.add_share(monthly[["year_month", "complaints"]], name="share_of_company_complaints")
    fig = go.Figure(
        go.Bar(
            x=ui.month_to_date(table["year_month"]),
            y=table["complaints"],
            marker={"color": BLUE},
            name="Complaints per month",
            hovertext=[
                f"{ui.month_label(month)}<br>Complaints: {ui.fmt_int(count)}<br>"
                f"Share of this company's complaints: {ui.fmt_pct(share, 2)}"
                for month, count, share in zip(
                    table["year_month"],
                    table["complaints"],
                    table["share_of_company_complaints"],
                    strict=True,
                )
            ],
            hoverinfo="text",
        )
    )
    ui.styled(
        fig,
        "Complaints naming this company, per month",
        "Count by month of receipt; the latest month can be partial",
        "Month received",
        "Complaints",
        height=400,
    )
    dates = ui.month_to_date(table["year_month"])
    if len(dates) and dates.min() <= pd.Timestamp(f"{ui.TAXONOMY_CHANGE_MONTH}-01") <= dates.max():
        ui.add_taxonomy_marker(fig)
    fig.update_yaxes(rangemode="tozero", tickformat=",")
    left, right = st.columns([3, 2], gap="large")
    with left:
        ui.show_chart(fig, table, "company_monthly")
    with right:
        st.markdown("**This company's responses: count and share of its own complaints**")
        ui.show_table(
            ui.response_shares_from_measures(monthly.drop(columns="year_month").sum()),
            "company_responses",
            {"complaints": "int", "share": "pct"},
        )


def companies_section(context: ui.Context) -> None:
    """Concentration of complaint volume and the company selector."""
    st.header("Companies: concentration of complaint volume and one company's profile")
    st.warning(NOT_A_RANKING, icon=":material/balance:")
    ui.filter_scope_note("period and sub-product", "state, submission channel and issue group")
    companies = data_access.company_frame(
        context.source,
        context.filters.only("sub_products"),
        ("company",),
        label="companies: volume per label",
    )
    companies = companies.dropna(subset=["company"])
    all_total = metrics.complaint_count(companies)
    if all_total == 0:
        st.info("No company has a complaint in the selected period and sub-products.")
        return
    summary = metrics.concentration_summary(companies["complaints"])
    ui.kpi_row(
        [
            (
                "Company labels",
                ui.fmt_int(summary["units"]),
                f"with at least one complaint; {ui.fmt_int(summary['complaints'])} complaints",
                "Company labels with at least one complaint in the selection. A label is the company name "
                "as recorded by the CFPB; subsidiaries are separate labels.",
            ),
            (
                "Largest label",
                ui.fmt_pct(summary["top_1_share"]),
                "of the complaint volume",
                metrics.CONCENTRATION_CAVEAT,
            ),
            (
                "5 largest labels",
                ui.fmt_pct(summary["top_5_share"]),
                "of the complaint volume",
                metrics.CONCENTRATION_CAVEAT,
            ),
            (
                "10 largest labels",
                ui.fmt_pct(summary["top_10_share"]),
                "of the complaint volume",
                metrics.CONCENTRATION_CAVEAT,
            ),
            (
                "HHI of complaint volume",
                ui.fmt_int(summary["hhi"]),
                "0 to 10,000; not market concentration",
                metrics.CONCENTRATION_CAVEAT,
            ),
        ]
    )
    table = metrics.add_share(companies, name="share_of_volume")
    left, right = st.columns([1, 2])
    order = left.radio("List companies", [ALPHABETICAL, BY_VOLUME], horizontal=True, key="company_order")
    if order == ALPHABETICAL:
        table = table.sort_values("company", key=lambda names: names.str.casefold(), ignore_index=True)
    else:
        table = table.sort_values(["complaints", "company"], ascending=[False, True], ignore_index=True)
    volumes = dict(zip(table["company"], table["complaints"], strict=True))
    if "company_choice" in st.session_state and st.session_state["company_choice"] not in volumes:
        del st.session_state["company_choice"]
    company = right.selectbox(
        "Company profile (type to search)",
        list(volumes),
        index=None,
        key="company_choice",
        format_func=lambda name: f"{name}  ({volumes[name]:,} complaints)",
        placeholder="Choose a company",
    )
    st.caption(
        "The order of this list is alphabetical or by volume, as chosen above. Volume order shows which "
        "labels account for most complaints; it reflects size and is not a ranking of quality."
    )
    if company:
        company_profile(context, company, int(volumes[company]), all_total)
    with st.expander(
        "All company labels in the selection: complaints and share of volume", expanded=not company
    ):
        ui.show_table(
            table, "company_volume_shares", {"complaints": "int", "share_of_volume": "pct"}, height=380
        )


def render() -> None:
    """Render the companies and responses page."""
    context = ui.get_context()
    ui.page_header(
        context,
        "Companies and responses",
        "What happens after the CFPB forwards a complaint (response category, timeliness), and how "
        "complaint volume is spread across companies.",
    )
    frame = data_access.cube_frame(
        context.source,
        context.filters,
        ("year_month", "company_response_std"),
        RESPONSE_MEASURES,
        "responses: month x category",
    )
    total = metrics.complaint_count(frame)
    if total == 0:
        ui.empty_state(context)
        ui.limitations_expander()
        return
    st.header("Responses: distribution and timeliness (all companies together)")
    responses_section(context, frame, total)
    companies_section(context)
    ui.limitations_expander()


render()

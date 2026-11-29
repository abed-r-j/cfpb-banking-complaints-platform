"""View 2: issue composition. Answers the pre-declared question Q2 live.

Shares come from ``analytics.metrics.add_share``. The comparison between the
legacy and the current taxonomy is exact: months with one taxonomy are read
from the cube, the month where both were in use from one indexed ``$group``.
The drill-down shows the verbatim source issues and sub-issues of
``agg_issue_monthly`` next to the harmonised group they were mapped to.
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from analytics import metrics
from analytics.analysis import ERA_CURRENT, ERA_LABELS, ERA_LEGACY, derive_periods
from analytics.charts import ERA_COLOURS, ISSUE_GROUP_COLOURS
from dashboard import components as ui
from dashboard import data_access

QUESTION = (
    "Which harmonised issue groups account for the largest share of complaints, and how did that mix "
    "differ between the legacy taxonomy (before April 2017) and the current one, and move year by year?"
)
SHARE_VIEW = "Share of the year"
COUNT_VIEW = "Complaints"
ALL_ISSUES = "All source issues"
NO_SUB_ISSUE = "(no sub-issue)"
SPLIT_ISSUE = "several groups, by sub-issue (select the issue to see them)"
TOP_SOURCE_LABELS = 12


def overall_chart(overall: pd.DataFrame) -> go.Figure:
    """Issue groups of the selection: share of the selection, with the count on the bar."""
    frame = overall.iloc[::-1]
    fig = go.Figure(
        go.Bar(
            x=frame["share_of_total"],
            y=frame["issue_group_std"],
            orientation="h",
            marker={"color": [ui.issue_group_colour(name) for name in frame["issue_group_std"]]},
            text=[
                f"{ui.fmt_pct(share)}  ({ui.fmt_int(count)})"
                for share, count in zip(frame["share_of_total"], frame["complaints"], strict=True)
            ],
            textposition="auto",
            hovertext=[
                f"{name}<br>Complaints: {ui.fmt_int(count)}<br>Share of the selection: {ui.fmt_pct(share)}"
                for name, count, share in zip(
                    frame["issue_group_std"], frame["complaints"], frame["share_of_total"], strict=True
                )
            ],
            hoverinfo="text",
        )
    )
    ui.styled(
        fig,
        "Issue groups: share of the complaints in the selection",
        "Harmonised issue groups (team's mapping of both taxonomies); count in brackets",
        "Share of the selection",
        "",
    )
    fig.update_xaxes(tickformat=".0%", showgrid=True, gridcolor=ui.GRID)
    fig.update_yaxes(showgrid=False)
    return fig


def era_chart(comparison: pd.DataFrame) -> go.Figure:
    """Share of each issue group inside the legacy and inside the current taxonomy."""
    frame = comparison.iloc[::-1]
    fig = go.Figure()
    for era, suffix in ((ERA_CURRENT, "current"), (ERA_LEGACY, "legacy")):
        fig.add_trace(
            go.Bar(
                x=frame[f"share_{suffix}"],
                y=frame["issue_group_std"],
                orientation="h",
                name=ERA_LABELS[era],
                marker={"color": ERA_COLOURS[era]},
                hovertext=[
                    f"{name}<br>{ERA_LABELS[era]}<br>Complaints: {ui.fmt_int(count)}<br>"
                    f"Share of the era: {ui.fmt_pct(share)}"
                    for name, count, share in zip(
                        frame["issue_group_std"],
                        frame[f"complaints_{suffix}"],
                        frame[f"share_{suffix}"],
                        strict=True,
                    )
                ],
                hoverinfo="text",
            )
        )
    fig.update_layout(barmode="group", legend={"traceorder": "reversed"})
    ui.styled(
        fig,
        "Issue mix inside each taxonomy era (share of the era's complaints)",
        "Legacy = product 'Bank account or service'; current = 'Checking or savings account'",
        "Share of the era",
        "",
    )
    fig.update_xaxes(tickformat=".0%", showgrid=True, gridcolor=ui.GRID)
    fig.update_yaxes(showgrid=False)
    return fig


def year_chart(by_year: pd.DataFrame, view: str) -> go.Figure:
    """Issue mix per year (``year_label`` marks incomplete years), as shares of the year or as counts."""
    present = set(by_year["issue_group_std"])
    ordered = [name for name in ISSUE_GROUP_COLOURS if name in present]
    ordered += sorted(name for name in present - set(ordered) if name is not None)
    fig = go.Figure()
    for name in ordered:
        part = by_year[by_year["issue_group_std"] == name]
        fig.add_trace(
            go.Bar(
                x=part["year_label"],
                y=part["share_of_year"] if view == SHARE_VIEW else part["complaints"],
                name=name,
                marker={"color": ui.issue_group_colour(name)},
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
        "Issue mix by year" + (" (share of the year's complaints)" if view == SHARE_VIEW else " (count)"),
        "Harmonised issue groups; the taxonomy changed in April 2017, so 2017 holds both; "
        "* = incomplete year",
        "Year received",
        "Share of the year" if view == SHARE_VIEW else "Complaints",
        height=480,
        legend_y=-0.22,
    )
    ordered_years = by_year.drop_duplicates("year").sort_values("year")
    years = [int(year) for year in ordered_years["year"]]
    fig.update_xaxes(type="category", categoryorder="array", categoryarray=list(ordered_years["year_label"]))
    fig.update_yaxes(tickformat=".0%" if view == SHARE_VIEW else ",")
    if ui.TAXONOMY_CHANGE_YEAR in years:
        # On a category axis a shape is placed by position: the left edge of the 2017 bar.
        ui.add_taxonomy_marker(fig, x=years.index(ui.TAXONOMY_CHANGE_YEAR) - 0.5)
    return fig


def answer_text(overall: pd.DataFrame, comparison: pd.DataFrame) -> str:
    """Write the live answer to Q2 from the computed tables (descriptive only)."""
    top = overall.iloc[0]
    sentences = [
        f"**{top['issue_group_std']}** is the largest group with {ui.fmt_int(top['complaints'])} complaints "
        f"({ui.fmt_pct(top['share_of_total'])} of the selection)."
    ]
    both = comparison.dropna(subset=["share_legacy", "share_current"])
    if len(both):
        row = both[both["issue_group_std"] == top["issue_group_std"]]
        if len(row):
            sentences.append(
                f"It held {ui.fmt_pct(row['share_legacy'].iloc[0])} of the legacy-taxonomy complaints and "
                f"{ui.fmt_pct(row['share_current'].iloc[0])} of the current-taxonomy ones "
                f"({ui.fmt_points(row['change_pp'].iloc[0])})."
            )
        mover = both.loc[both["change_pp"].abs().idxmax()]
        sentences.append(
            f"The largest difference between the eras is **{mover['issue_group_std']}**: "
            f"{ui.fmt_pct(mover['share_legacy'])} before, {ui.fmt_pct(mover['share_current'])} after "
            f"({ui.fmt_points(mover['change_pp'])})."
        )
        sentences.append(
            "A difference across April 2017 can come from the form itself (new issues, mandatory "
            "sub-issues, different wording) and is not evidence of a change in what consumers experienced."
        )
    else:
        sentences.append(
            "The selection holds complaints from one taxonomy era only, so the eras are not compared."
        )
    return " ".join(sentences)


def drill_down(context: ui.Context) -> None:
    """Source issues and sub-issues of one taxonomy era, with the group they were mapped to."""
    st.subheader("Drill-down: verbatim source issues and sub-issues")
    ui.filter_scope_note(
        "period, sub-product, issue group (through the mapping)", "state and submission channel"
    )
    labels = data_access.issue_frame(
        context.source,
        context.filters,
        ("taxonomy_era", "issue_src", "sub_issue_src"),
        label="issues: source labels by era",
    )
    lookup = ui.issue_group_lookup()
    labels["issue_group_std"] = [
        lookup(era, issue, sub_issue)
        for era, issue, sub_issue in zip(
            labels["taxonomy_era"], labels["issue_src"], labels["sub_issue_src"], strict=True
        )
    ]
    if context.filters.issue_groups:
        labels = labels[labels["issue_group_std"].isin(context.filters.issue_groups)]
    eras = [era for era in (ERA_CURRENT, ERA_LEGACY) if (labels["taxonomy_era"] == era).any()]
    if not eras:
        st.info("No source label matches the period, sub-product and issue-group filters.")
        return
    left, right = st.columns([1, 2])
    era = left.radio("Taxonomy era", eras, format_func=ERA_LABELS.get, horizontal=True, key="issues_era")
    in_era = metrics.add_share(labels[labels["taxonomy_era"] == era], name="share_of_era")
    in_era["issue_src"] = in_era["issue_src"].fillna("(no issue)")
    in_era["sub_issue_src"] = in_era["sub_issue_src"].fillna(NO_SUB_ISSUE)
    by_issue = in_era.groupby(["issue_src", "issue_group_std"], as_index=False)[
        ["complaints", "share_of_era"]
    ].sum()
    by_issue = by_issue.sort_values("complaints", ascending=False, ignore_index=True)
    # One bar per source issue: an issue whose sub-issues go to several groups is labelled as split.
    per_issue = in_era.groupby("issue_src", as_index=False).agg(
        complaints=("complaints", "sum"),
        share_of_era=("share_of_era", "sum"),
        groups=("issue_group_std", lambda values: sorted(set(values))),
    )
    per_issue["issue_group_std"] = per_issue["groups"].map(
        lambda groups: groups[0] if len(groups) == 1 else SPLIT_ISSUE
    )
    per_issue = per_issue.sort_values("complaints", ascending=False, ignore_index=True)
    choices = [ALL_ISSUES, *per_issue["issue_src"]]
    if st.session_state.get("issues_source_issue") not in choices:
        st.session_state["issues_source_issue"] = ALL_ISSUES
    issue = right.selectbox("Source issue (largest first)", choices, key="issues_source_issue")

    if issue == ALL_ISSUES:
        shown = per_issue.head(TOP_SOURCE_LABELS).iloc[::-1]
        labels_axis, title = shown["issue_src"], f"Source issues with the most complaints ({ERA_LABELS[era]})"
        table = by_issue
    else:
        table = in_era[in_era["issue_src"] == issue].sort_values(
            "complaints", ascending=False, ignore_index=True
        )
        table = table[["issue_src", "sub_issue_src", "issue_group_std", "complaints", "share_of_era"]]
        shown = table.head(TOP_SOURCE_LABELS).iloc[::-1]
        labels_axis, title = shown["sub_issue_src"], f"Sub-issues of '{issue}' ({ERA_LABELS[era]})"
    fig = go.Figure(
        go.Bar(
            x=shown["complaints"],
            y=labels_axis,
            orientation="h",
            marker={"color": [ui.issue_group_colour(group) for group in shown["issue_group_std"]]},
            hovertext=[
                f"{label}<br>Group: {group}<br>Complaints: {ui.fmt_int(count)}<br>"
                f"Share of the era: {ui.fmt_pct(share)}"
                for label, group, count, share in zip(
                    labels_axis,
                    shown["issue_group_std"],
                    shown["complaints"],
                    shown["share_of_era"],
                    strict=True,
                )
            ],
            hoverinfo="text",
        )
    )
    ui.styled(
        fig,
        title,
        "Verbatim CFPB labels, coloured by harmonised group; count of complaints",
        "Complaints",
        "",
    )
    fig.update_xaxes(tickformat=",", showgrid=True, gridcolor=ui.GRID)
    fig.update_yaxes(showgrid=False)
    chart_column, table_column = st.columns([3, 2], gap="large")
    with chart_column:
        ui.show_chart(fig, table, "q2_source_labels")
    with table_column:
        ui.show_table(
            table, "q2_source_labels_table", {"complaints": "int", "share_of_era": "pct"}, height=400
        )
    if era == ERA_LEGACY:
        st.caption("The legacy taxonomy had no sub-issue: a missing sub-issue there means 'not applicable'.")


def render() -> None:
    """Render the issue composition page."""
    context = ui.get_context()
    ui.page_header(
        context,
        "Issue composition",
        "What the complaints are about: six harmonised issue groups, compared across the April 2017 "
        "taxonomy change, with a drill-down to the CFPB's own issue and sub-issue labels.",
    )
    by_month = data_access.cube_frame(
        context.source, context.filters, ("year_month", "issue_group_std"), label="issue groups per month"
    )
    total = metrics.complaint_count(by_month)
    if total == 0:
        ui.empty_state(context)
        ui.limitations_expander()
        return

    overall = by_month.groupby("issue_group_std", dropna=False, as_index=False)["complaints"].sum()
    overall = metrics.add_share(overall, name="share_of_total").sort_values(
        "complaints", ascending=False, ignore_index=True
    )
    era_groups, mixed_months = data_access.era_issue_groups(context.source, context.filters)
    comparison = ui.era_comparison(era_groups)
    with_year = by_month.assign(year=by_month["year_month"].str[:4].astype(int))
    by_year = with_year.groupby(["year", "issue_group_std"], dropna=False, as_index=False)["complaints"].sum()
    by_year = metrics.add_share(by_year, within="year", name="share_of_year")
    # Incomplete years of the selected period are starred, as on the overview.
    periods = derive_periods(context.selected_months, context.freshness.latest_date_received)
    by_year["year_label"] = by_year["year"].map(
        ui.year_labels(sorted(by_year["year"].unique()), periods.complete_years)
    )
    by_year["is_partial_year"] = ~by_year["year"].isin(periods.complete_years)

    era_totals = era_groups.groupby("taxonomy_era")["complaints"].sum()
    legacy, current = int(era_totals.get(ERA_LEGACY, 0)), int(era_totals.get(ERA_CURRENT, 0))
    top = overall.iloc[0]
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
                "Largest issue group share",
                ui.fmt_pct(top["share_of_total"]),
                f"{top['issue_group_std']}: {ui.fmt_int(top['complaints'])} complaints",
                "Share of the selection held by the issue group with the most complaints.",
            ),
            (
                "Legacy taxonomy (before Apr 2017)",
                ui.fmt_int(legacy),
                f"{ui.fmt_pct(metrics.share_of_total(legacy, total))} of the selection",
                "Complaints filed under the product 'Bank account or service'.",
            ),
            (
                "Current taxonomy",
                ui.fmt_int(current),
                f"{ui.fmt_pct(metrics.share_of_total(current, total))} of the selection",
                "Complaints filed under the product 'Checking or savings account'.",
            ),
        ]
    )

    ui.question_banner("Q2", QUESTION)
    st.markdown(answer_text(overall, comparison))

    left, right = st.columns(2, gap="large")
    with left:
        ui.show_chart(overall_chart(overall), overall, "q2_issue_group_overall")
    with right:
        ui.show_chart(era_chart(comparison), comparison, "q2_issue_group_by_era")
        if mixed_months:
            months = ", ".join(ui.month_label(month) for month in mixed_months)
            st.caption(f"Both taxonomies were in use in {months}; that month is split exactly by era.")

    st.subheader("Legacy and current taxonomy side by side: count and share")
    ui.show_table(
        comparison,
        "q2_issue_group_era_table",
        {
            "complaints_legacy": "int",
            "share_legacy": "pct",
            "complaints_current": "int",
            "share_current": "pct",
            "change_pp": "float",
        },
    )
    st.caption(
        "change_pp = share in the current taxonomy minus share in the legacy taxonomy, in percentage points."
    )

    view = st.radio("Yearly chart shows", [SHARE_VIEW, COUNT_VIEW], horizontal=True, key="issues_view")
    ui.show_chart(year_chart(by_year, view), by_year, "q2_issue_group_by_year")

    drill_down(context)
    ui.limitations_expander()


render()

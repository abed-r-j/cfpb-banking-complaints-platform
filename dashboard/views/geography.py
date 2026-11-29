"""View 3: geography. States compared by count and per 100,000 residents.

One cube roll-up (month x state) under the sidebar filters, joined to the
Census population stored in ``agg_state_summary``. The rate is annualised
over resident-years, so it means the same thing for one month, one year or
the whole period (see ``dashboard.components.state_rates``).
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from analytics import metrics
from analytics.charts import BLUE, SEQUENTIAL
from dashboard import components as ui
from dashboard import data_access

RATE_VIEW = "Complaints per 100,000 residents per year"
COUNT_VIEW = "Complaints (count)"
TILE_MAP = "Tile grid (works offline)"
OUTLINE_MAP = "Geographic outline (needs internet)"
TOP_AREAS = 15


def enrich(rates: pd.DataFrame) -> pd.DataFrame:
    """Add the area name and category to the state table (null state = missing or invalid)."""
    reference = ui.state_reference().set_index("code")
    frame = rates.copy()
    frame["area"] = frame["state"].map(reference["name"])
    frame["category"] = frame["state"].map(reference["category"])
    unknown = frame["state"].isna()
    frame.loc[unknown, "area"] = "Missing or invalid state"
    frame.loc[unknown, "category"] = "missing"
    frame["area"] = frame["area"].fillna(frame["state"])
    frame["category"] = frame["category"].fillna("missing")
    frame["area_type"] = frame["category"].map(ui.STATE_CATEGORY_LABELS).fillna(frame["category"])
    return frame


def _hover(frame: pd.DataFrame) -> list[str]:
    return [
        f"{area} ({code})<br>Complaints: {ui.fmt_int(count)}<br>"
        f"Share of the selection: {ui.fmt_pct(share)}<br>"
        f"Per 100,000 residents per year: {ui.fmt_number(rate)}"
        for area, code, count, share, rate in zip(
            frame["area"],
            frame["state"],
            frame["complaints"],
            frame["share"],
            frame["complaints_per_100k"],
            strict=True,
        )
    ]


def tile_map_chart(mapped: pd.DataFrame, view: str) -> go.Figure:
    """Tile-grid map of the 50 states and DC: one square per state, drawn without any outline file.

    Every state has the same area, so a small state is as readable as a large
    one, and the chart needs no internet connection.
    """
    column = "complaints_per_100k" if view == RATE_VIEW else "complaints"
    steps = [[index / (len(SEQUENTIAL) - 1), colour] for index, colour in enumerate(SEQUENTIAL)]
    codes = {code: code for code in ui.state_tile_positions()}
    values = {
        code: value
        for code, value in zip(mapped["state"], mapped[column], strict=True)
        if code in codes and not pd.isna(value)
    }
    hover = dict(zip(mapped["state"], _hover(mapped), strict=True))
    fig = go.Figure()
    # Every tile first, in neutral grey: a state without a complaint or a rate stays visible.
    fig.add_trace(
        go.Heatmap(
            z=ui.state_tile_matrix(dict.fromkeys(codes, 0)),
            text=ui.state_tile_matrix(codes, ""),
            texttemplate="%{text}",
            textfont={"size": 13, "color": ui.INK_SECONDARY},
            colorscale=[[0, ui.GRID], [1, ui.GRID]],
            zmin=0,
            zmax=1,
            showscale=False,
            hoverinfo="skip",
            xgap=4,
            ygap=4,
        )
    )
    fig.add_trace(
        go.Heatmap(
            z=ui.state_tile_matrix(values),
            text=ui.state_tile_matrix({code: code for code in values}, ""),
            texttemplate="%{text}",
            textfont={"size": 13},
            hovertext=ui.state_tile_matrix({code: hover[code] for code in values}, ""),
            hoverinfo="text",
            hoverongaps=False,
            colorscale=steps,
            colorbar={
                "title": {"text": "Per 100,000" if view == RATE_VIEW else "Complaints"},
                "thickness": 14,
            },
            xgap=4,
            ygap=4,
        )
    )
    ui.styled(
        fig,
        f"{view} by state",
        "50 states and DC, one tile per state placed roughly where it lies; resident population from "
        "the US Census Bureau",
        "",
        "",
        height=470,
    )
    fig.update_xaxes(visible=False, constrain="domain")
    fig.update_yaxes(visible=False, autorange="reversed", scaleanchor="x", constrain="domain")
    fig.update_layout(margin={"l": 0, "r": 0, "t": 84, "b": 0})
    return fig


def map_chart(mapped: pd.DataFrame, view: str) -> go.Figure:
    """US choropleth of the 50 states and DC (the browser loads the state outlines from the Plotly CDN)."""
    column = "complaints_per_100k" if view == RATE_VIEW else "complaints"
    steps = [[index / (len(SEQUENTIAL) - 1), colour] for index, colour in enumerate(SEQUENTIAL)]
    fig = go.Figure(
        go.Choropleth(
            locations=mapped["state"],
            z=mapped[column],
            locationmode="USA-states",
            colorscale=steps,
            marker={"line": {"color": "white", "width": 0.7}},
            colorbar={
                "title": {"text": "Per 100,000" if view == RATE_VIEW else "Complaints"},
                "thickness": 14,
            },
            hovertext=_hover(mapped),
            hoverinfo="text",
        )
    )
    ui.styled(
        fig,
        f"{view} by state",
        "50 states and DC; resident population from the US Census Bureau, not bank customers",
        "",
        "",
        height=470,
    )
    fig.update_layout(
        geo={"scope": "usa", "bgcolor": ui.SURFACE, "lakecolor": ui.SURFACE, "showlakes": False},
        margin={"l": 0, "r": 0, "t": 84, "b": 0},
    )
    return fig


def bar_chart(areas: pd.DataFrame, view: str) -> go.Figure:
    """The areas with the highest value of the chosen measure (works without the map tiles)."""
    column = "complaints_per_100k" if view == RATE_VIEW else "complaints"
    shown = areas.dropna(subset=[column]).sort_values(column, ascending=False).head(TOP_AREAS).iloc[::-1]
    fig = go.Figure(
        go.Bar(
            x=shown[column],
            y=shown["state"],
            orientation="h",
            marker={"color": BLUE},
            hovertext=_hover(shown),
            hoverinfo="text",
        )
    )
    ui.styled(
        fig,
        f"{TOP_AREAS} areas with the highest value",
        view,
        "Per 100,000 residents per year" if view == RATE_VIEW else "Complaints",
        "",
        height=470,
    )
    fig.update_xaxes(tickformat=",", showgrid=True, gridcolor=ui.GRID)
    fig.update_yaxes(showgrid=False, type="category")
    return fig


def render() -> None:
    """Render the geography page."""
    context = ui.get_context()
    ui.page_header(
        context,
        "Geography",
        "Where complaints come from: a raw count mostly reproduces population size, so each state is "
        "also shown per 100,000 residents.",
    )
    by_state_month = data_access.cube_frame(
        context.source, context.filters, ("year_month", "state"), label="geography: month x state"
    )
    total = metrics.complaint_count(by_state_month)
    if total == 0:
        ui.empty_state(context)
        ui.limitations_expander()
        return

    population = data_access.population_frame(context.source)
    months = context.selected_months
    areas = enrich(ui.state_rates(by_state_month, population, months))
    mapped = areas[areas["category"].isin(ui.MAP_CATEGORIES)]
    with_population = areas.dropna(subset=["resident_years"])
    others = areas[~areas["category"].isin((*ui.MAP_CATEGORIES, "missing"))]
    missing = metrics.complaint_count(areas[areas["category"] == "missing"])
    combined_rate = metrics.complaints_per_100k(
        metrics.complaint_count(with_population), float(with_population["resident_years"].sum())
    )
    rated = with_population.dropna(subset=["complaints_per_100k"])
    highest = rated.loc[rated["complaints_per_100k"].idxmax()] if len(rated) else None
    mapped_count = metrics.complaint_count(mapped)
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
                "From the 50 states and DC",
                ui.fmt_int(mapped_count),
                f"{ui.fmt_pct(metrics.share_of_total(mapped_count, total))} of the selection",
                "Complaints whose state is one of the 50 states or the District of Columbia.",
            ),
            (
                "Rate, all rated areas",
                ui.fmt_number(combined_rate),
                "complaints per 100,000 residents per year",
                "All areas with a population figure together. " + metrics.POPULATION_RATE_CAVEAT,
            ),
            (
                "Highest rate",
                ui.fmt_number(highest["complaints_per_100k"]) if highest is not None else ui.EM_DASH,
                (
                    f"{highest['area']}: {ui.fmt_int(highest['complaints'])} complaints"
                    if highest is not None
                    else "No area with a population figure"
                ),
                "Small populations give unstable rates: a few dozen complaints move the figure.",
            ),
            (
                "Missing or invalid state",
                ui.fmt_int(missing),
                f"{ui.fmt_pct(metrics.share_of_total(missing, total))} of the selection",
                "Complaints without a usable state; they are counted, never dropped.",
            ),
        ]
    )

    choice, style_choice = st.columns([3, 2], gap="large")
    view = choice.radio("Measure", [RATE_VIEW, COUNT_VIEW], horizontal=True, key="geography_view")
    style = style_choice.radio(
        "Map",
        [TILE_MAP, OUTLINE_MAP],
        horizontal=True,
        key="geography_map",
        help="The tile grid is drawn by the dashboard itself and works offline. The geographic outline "
        "is downloaded by the browser from the Plotly CDN, so it needs an internet connection.",
    )
    if context.filters.states:
        st.caption("A state filter is active: only the selected areas are shown.")
    left, right = st.columns([3, 2], gap="large")
    export = areas[
        ["state", "area", "area_type", "complaints", "share", "resident_years", "complaints_per_100k"]
    ]
    with left:
        chart = tile_map_chart(mapped, view) if style == TILE_MAP else map_chart(mapped, view)
        ui.show_chart(chart, export, "q3_states")
    with right:
        ui.show_chart(bar_chart(areas, view), export, "q3_states_highest")
    st.caption(
        f"{ui.population_years_note(population, months)} The rate divides complaints by resident-years "
        "(each year's population weighted by the selected months / 12); a partial latest month is "
        "counted as a full month, which slightly understates the rate. "
        f"{metrics.POPULATION_RATE_CAVEAT} The tile grid needs no internet connection; a grey tile has "
        "no complaint (or no rate) in the selection."
    )

    formats = {"complaints": "int", "share": "pct", "resident_years": "int", "complaints_per_100k": "float"}
    columns = ["state", "area", "complaints", "share", "resident_years", "complaints_per_100k"]
    st.subheader("States and DC: count, share and rate")
    ui.show_table(mapped[columns].reset_index(drop=True), "q3_states_table", formats, height=420)
    st.subheader("Shown separately: territories, military addresses and other areas")
    if len(others):
        ui.show_table(
            others[
                ["state", "area", "area_type", "complaints", "share", "resident_years", "complaints_per_100k"]
            ].reset_index(drop=True),
            "q3_other_areas_table",
            formats,
        )
        st.caption(
            "Puerto Rico has a Census estimate and therefore a rate; the other territories, the military "
            "codes (AA, AE, AP) and the freely associated states have none."
        )
    else:
        st.caption(
            "No complaint in the selection comes from a territory, a military address or another area."
        )
    st.markdown(
        f"**Missing or invalid state:** {ui.fmt_int(missing)} complaints "
        f"({ui.fmt_pct(metrics.share_of_total(missing, total))} of the selection) have no usable state and "
        "appear in no row above."
    )
    ui.limitations_expander()


render()

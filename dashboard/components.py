"""Shared building blocks of the dashboard pages.

Three kinds of helpers live here:

* **pure functions** (formatting, freshness status, state rates, label
  look-ups): no Streamlit call, unit-tested;
* **chart helpers**: one Plotly theme and the entity colours of
  ``analytics.charts``, so a sub-product or an issue group has the same
  colour in the dashboard and in the analysis figures;
* **Streamlit widgets**: the global sidebar filters (kept in session state so
  they follow the user from page to page), KPI tiles, the freshness badge, the
  limitations note, and the empty and error states.

Nothing in this module talks to MongoDB; pages get their data from
``dashboard.data_access``.
"""

from __future__ import annotations

import csv
import re
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from functools import lru_cache
from typing import Any

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from analytics import metrics
from analytics.analysis import ERA_CURRENT, ERA_LEGACY, TAXONOMY_CHANGE_MONTH
from analytics.charts import (
    AXIS,
    GREY,
    GRID,
    INK,
    INK_SECONDARY,
    ISSUE_GROUP_COLOURS,
    ISSUE_GROUP_FOLD,
    RESPONSE_COLOURS,
    SUB_PRODUCT_COLOURS,
    SURFACE,
)
from config.settings import STATE_CODES_FILE, load_quality_thresholds
from dashboard.data_access import (
    MISSING_STATE,
    RESPONSE_MEASURE_PREFIX,
    FilterOptions,
    Filters,
    Freshness,
    Source,
)
from processing.reference import load_curation_rules

APP_TITLE = "CFPB checking and savings complaints"
TAXONOMY_CHANGE_YEAR = int(TAXONOMY_CHANGE_MONTH[:4])
START_COMMAND = "docker compose up -d"
LOAD_COMMAND = "docker compose run --rm app python -m scripts.pipeline historical"
STATUS_COMMAND = "docker compose ps"
DEFAULT_FRESHNESS_THRESHOLD_DAYS = 7
CHART_HEIGHT = 430
FONT_FAMILY = "Source Sans Pro, Segoe UI, Helvetica, Arial, sans-serif"
PLOTLY_CONFIG: dict[str, Any] = {"displaylogo": False, "modeBarButtonsToRemove": ["lasso2d", "select2d"]}

CONTEXT_KEY = "dashboard_context"
KEY_FROM = "filter_month_from"
KEY_TO = "filter_month_to"
KEY_SUB_PRODUCTS = "filter_sub_products"
KEY_STATES = "filter_states"
KEY_CHANNELS = "filter_channels"
KEY_ISSUE_GROUPS = "filter_issue_groups"
KEY_DATASET_EDGES = "filter_dataset_edges"
"""Session key of the (first, last) month the dataset offered on the previous run."""
KEY_PERIOD_NOTICE = "filter_period_notice"

EM_DASH = "n/a"
"""Text shown for an undefined value (a ratio with no denominator)."""

STATE_CATEGORY_LABELS = {
    "state": "State",
    "dc": "District of Columbia",
    "territory": "Territory",
    "military": "Military address",
    "other": "Freely associated state",
    "missing": "Missing or invalid",
}
MAP_CATEGORIES = ("state", "dc")
"""Areas drawn on the US map (the 50 states and the District of Columbia)."""

STATE_TILE_ROWS: tuple[str, ...] = (
    "AK .  .  .  .  .  .  .  .  .  ME",
    ".  .  .  .  .  .  .  .  .  VT NH",
    "WA ID MT ND MN IL WI MI NY RI MA",
    "OR NV WY SD IA IN OH PA NJ CT . ",
    "CA UT CO NE MO KY WV VA MD DE . ",
    ".  AZ NM KS AR TN NC SC DC .  . ",
    ".  .  .  OK LA MS AL GA .  .  . ",
    "HI .  .  TX .  .  .  .  FL .  . ",
)
"""Tile-grid map: one square per state, placed roughly where the state lies.

The layout is drawn by the application itself, so the map needs no outline
file and works without an internet connection.
"""

LIMITATIONS = (
    ("Complaints are not a sample of customers.", metrics.NOT_A_SAMPLE_CAVEAT),
    (
        "Descriptive only.",
        "Every figure describes what was filed with the CFPB. Nothing here explains why a number "
        "moved, and no causal claim is made.",
    ),
    ("Companies are never ranked.", metrics.VOLUME_SHARE_CAVEAT),
    (
        "The taxonomy changed in April 2017.",
        'Before it the product was "Bank account or service" (five issues, no sub-issue); after it '
        '"Checking or savings account". The harmonised sub-products and issue groups are the '
        "team's analytical judgement (config/taxonomy_mapping.yaml), not a CFPB crosswalk, so a "
        "shift across April 2017 can be an artefact of the form.",
    ),
    ("Population rates use residents.", metrics.POPULATION_RATE_CAVEAT),
    ("Referral interval.", metrics.REFERRAL_INTERVAL_CAVEAT),
    ("Timely response.", metrics.TIMELY_CAVEAT),
    (
        "Recent months are incomplete.",
        "The latest month is partial and recent weeks are revised upwards by later publications; "
        "the partial month is flagged and never drawn on a trend line.",
    ),
)


# ------------------------------------------------------------- formatting
def _missing(value: Any) -> bool:
    return value is None or value is pd.NA or (isinstance(value, float) and value != value)


def fmt_int(value: Any) -> str:
    """Format a count with thousands separators (``503,228``); undefined values as ``n/a``."""
    return EM_DASH if _missing(value) else f"{round(float(value)):,}"


def fmt_pct(value: Any, digits: int = 1) -> str:
    """Format a fraction as a percentage (``0.791`` gives ``79.1%``)."""
    return EM_DASH if _missing(value) else f"{float(value) * 100:,.{digits}f}%"


def fmt_change(value: Any, digits: int = 1) -> str:
    """Format a relative change with its sign (``0.141`` gives ``+14.1%``)."""
    return EM_DASH if _missing(value) else f"{float(value) * 100:+,.{digits}f}%"


def fmt_points(value: Any, digits: int = 1) -> str:
    """Format a difference between two shares in percentage points (``+6.3 pp``)."""
    return EM_DASH if _missing(value) else f"{float(value):+,.{digits}f} pp"


def fmt_number(value: Any, digits: int = 1) -> str:
    """Format a decimal number with thousands separators."""
    return EM_DASH if _missing(value) else f"{float(value):,.{digits}f}"


def month_label(month: str | None) -> str:
    """Return ``Nov 2026`` for ``2026-11``."""
    if not month:
        return EM_DASH
    return datetime.strptime(month, "%Y-%m").strftime("%b %Y")


def month_to_date(months: pd.Series) -> pd.Series:
    """Return the first day of each ``YYYY-MM`` month as a timestamp (for a time axis)."""
    return pd.to_datetime(months.astype(str) + "-01", format="%Y-%m-%d")


def csv_bytes(frame: pd.DataFrame) -> bytes:
    """Return ``frame`` as UTF-8 CSV bytes (with a BOM so that Excel opens it correctly)."""
    return frame.to_csv(index=False).encode("utf-8-sig")


def open_ended(month_from: str, month_to: str, months: Sequence[str]) -> tuple[str | None, str | None]:
    """Drop a bound that sits at the edge of the dataset.

    A period that starts at the first month (or ends at the last one) needs no
    ``$match`` on that side. With both bounds open the aggregate is read with
    one collection scan, which is faster than an index scan over every month.
    """
    first, last = (months[0], months[-1]) if months else (None, None)
    return (None if month_from == first else month_from, None if month_to == last else month_to)


def follow_dataset_edge(chosen: str | None, previous_edge: str | None, new_edge: str) -> str | None:
    """Return the period bound to use after the dataset's first or last month moved.

    A bound that sat on the previous edge of the dataset meant "from the start"
    or "up to the latest data": it follows the edge, so a load that adds a month
    is shown in an open session. A bound the user set to any other month is a
    deliberate choice and is returned unchanged.
    """
    if previous_edge is not None and previous_edge != new_edge and chosen == previous_edge:
        return new_edge
    return chosen


def year_labels(years: Sequence[int], complete_years: Sequence[int]) -> dict[int, str]:
    """Return ``{year: axis label}`` with an asterisk on every incomplete year (``2026*``)."""
    complete = {int(year) for year in complete_years}
    return {int(year): f"{int(year)}{'' if int(year) in complete else '*'}" for year in years}


def state_tile_positions() -> dict[str, tuple[int, int]]:
    """Return ``{state code: (row, column)}`` of the tile-grid map."""
    return {
        code: (row, column)
        for row, line in enumerate(STATE_TILE_ROWS)
        for column, code in enumerate(line.split())
        if code != "."
    }


def state_tile_matrix(values: dict[str, Any], fill: Any = None) -> list[list[Any]]:
    """Lay ``{state code: value}`` out on the tile grid (``fill`` where no tile or no value)."""
    width = max(len(line.split()) for line in STATE_TILE_ROWS)
    matrix: list[list[Any]] = [[fill] * width for _ in STATE_TILE_ROWS]
    for code, (row, column) in state_tile_positions().items():
        if code in values:
            matrix[row][column] = values[code]
    return matrix


def describe_filters(filters: Filters, months: Sequence[str] = ()) -> str:
    """Return a one-line description of the active selection.

    ``months`` are the months of the dataset; they name an open bound.
    """
    first = filters.month_from or (months[0] if months else None)
    last = filters.month_to or (months[-1] if months else None)
    parts = [f"{month_label(first)} to {month_label(last)}"]
    for label, values in (
        ("sub-product", filters.sub_products),
        ("state", filters.states),
        ("channel", filters.channels),
        ("issue group", filters.issue_groups),
    ):
        if values:
            shown = ", ".join(values[:3]) + (f" and {len(values) - 3} more" if len(values) > 3 else "")
            parts.append(f"{label}: {shown}")
    return " | ".join(parts)


# -------------------------------------------------------------- freshness
@dataclass(frozen=True)
class FreshnessStatus:
    """Whether the served dataset is recent enough."""

    level: str
    """``fresh``, ``stale`` or ``unknown``."""
    age_days: int | None
    threshold_days: int
    message: str


def freshness_threshold_days() -> int:
    """Return the ``freshness_days`` warning threshold of ``config/quality_thresholds.yaml``."""
    for check in load_quality_thresholds().get("warn", []):
        if check.get("name") == "freshness_days":
            return int(check["threshold"])
    return DEFAULT_FRESHNESS_THRESHOLD_DAYS


def freshness_status(latest: date | None, today: date, threshold_days: int) -> FreshnessStatus:
    """Classify the age of the latest ``date_received``.

    ``stale`` when the latest complaint was received more than
    ``threshold_days`` days before ``today`` (same rule as the quality check).
    """
    if latest is None:
        return FreshnessStatus("unknown", None, threshold_days, "Data freshness is unknown.")
    age = (today - latest).days
    day_word = "day" if abs(age) == 1 else "days"
    if age > threshold_days:
        message = (
            f"Stale data: the latest complaint was received on {latest:%d %b %Y}, {age:,} {day_word} "
            f"ago (warning threshold: {threshold_days} days)."
        )
        return FreshnessStatus("stale", age, threshold_days, message)
    return FreshnessStatus(
        "fresh", age, threshold_days, f"Data through {latest:%d %b %Y} ({age:,} {day_word} old)."
    )


def today_utc() -> date:
    """Return the current UTC date."""
    return datetime.now(UTC).date()


# ---------------------------------------------------------- reference data
@lru_cache(maxsize=1)
def state_reference() -> pd.DataFrame:
    """Return ``config/reference/state_codes.csv`` (``code``, ``name``, ``category``)."""
    with STATE_CODES_FILE.open(encoding="utf-8", newline="") as handle:
        rows = [
            {"code": row["code"].strip().upper(), "name": row["name"].strip(), "category": row["category"]}
            for row in csv.DictReader(handle)
        ]
    return pd.DataFrame(rows, columns=["code", "name", "category"])


def state_names() -> dict[str, str]:
    """Return ``{two-letter code: name}``."""
    reference = state_reference()
    return dict(zip(reference["code"], reference["name"], strict=True))


def state_option_label(code: str) -> str:
    """Return ``CA - California`` for the state filter."""
    if code == MISSING_STATE:
        return "Missing or invalid state"
    name = state_names().get(code)
    return f"{code} - {name}" if name else code


@lru_cache(maxsize=1)
def issue_group_lookup() -> Callable[[str | None, str | None, str | None], str]:
    """Return a function mapping (taxonomy era, source issue, source sub-issue) to its issue group.

    The rules are those of ``config/taxonomy_mapping.yaml``, the same ones the
    curation job applies; an unknown combination maps to the "Unmapped" group.
    """
    rules = load_curation_rules()
    product_of_era = {era: product for product, era in rules.taxonomy_era_by_product.items()}
    by_issue = {(product, issue): group for product, issue, group in rules.issue_level_groups}
    by_sub_issue = {
        (product, issue, sub_issue): group
        for product, issue, sub_issue, group in rules.sub_issue_level_groups
    }

    def lookup(taxonomy_era: str | None, issue: str | None, sub_issue: str | None) -> str:
        product = product_of_era.get(taxonomy_era or "")
        if product is None or issue is None:
            return rules.unmapped_issue_group_std
        if (product, issue) in by_issue:
            return by_issue[(product, issue)]
        return by_sub_issue.get((product, issue, sub_issue), rules.unmapped_issue_group_std)

    return lookup


def response_measure_name(category: str) -> str:
    """Return the ``agg_company_monthly`` measure of a response category.

    ``Closed (legacy, no relief)`` gives ``response_closed_legacy_no_relief``.
    """
    slug = re.sub(r"[^a-z0-9]+", "_", category.lower()).strip("_")
    return f"{RESPONSE_MEASURE_PREFIX}{slug}"


def response_measure_labels() -> dict[str, str]:
    """Return ``{measure name: response category}`` for every known category."""
    return {response_measure_name(category): category for category in RESPONSE_COLOURS}


# ------------------------------------------------------------ pure measures
def state_rates(
    by_state_month: pd.DataFrame, population: pd.DataFrame, months: Sequence[str]
) -> pd.DataFrame:
    """Return complaints, share and complaints per 100,000 residents per year, by state.

    ``by_state_month`` has ``year_month``, ``state`` and ``complaints`` for the
    selection; ``population`` has ``state``, ``year``, ``population``;
    ``months`` are the months of the selected period. The denominator is
    *resident-years*: the population of each year weighted by the share of the
    year that is selected (months / 12). For one full calendar year this is the
    population of that year, so the rate equals
    ``analytics.metrics.complaints_per_100k(complaints, population)``. A state
    without an estimate for a year takes its nearest available year; a state
    with no estimate at all gets no rate.
    """
    columns = ["state", "complaints", "share", "resident_years", "complaints_per_100k"]
    if by_state_month.empty:
        return pd.DataFrame(columns=columns)
    totals = by_state_month.groupby("state", dropna=False, as_index=False)["complaints"].sum()
    totals = metrics.add_share(totals)
    months_per_year = Counter(int(month[:4]) for month in months)
    years = sorted(months_per_year)
    known = population.dropna(subset=["state", "population"])
    if known.empty or not years:
        totals["resident_years"] = float("nan")
    else:
        wide = known.pivot_table(index="state", columns="year", values="population", aggfunc="max")
        wide = wide.reindex(columns=sorted(set(wide.columns) | set(years))).ffill(axis=1).bfill(axis=1)
        weights = pd.Series({year: months_per_year[year] / 12 for year in years})
        resident_years = wide[years].mul(weights, axis=1).sum(axis=1, min_count=1)
        totals["resident_years"] = totals["state"].map(resident_years)
    result = metrics.add_per_100k(totals, population="resident_years")
    return result[columns].sort_values("complaints", ascending=False, ignore_index=True)


def population_years_note(population: pd.DataFrame, months: Sequence[str]) -> str:
    """Return the sentence that states which Census estimates the rates use."""
    years = sorted({int(month[:4]) for month in months})
    if not years:
        return "No period selected."
    rows = population[population["year"].isin(years)].dropna(subset=["population_year"])
    borrowed = sorted(
        {
            (int(year), int(estimate))
            for year, estimate in zip(rows["year"], rows["population_year"], strict=True)
            if int(year) != int(estimate)
        }
    )
    span = str(years[0]) if len(years) == 1 else f"{years[0]} to {years[-1]}"
    note = (
        f"Population: US Census Bureau 1 July resident estimates for {span} "
        "(Vintage 2020 for 2012-2019, Vintage 2025 for 2020-2025)."
    )
    for year, estimate in borrowed:
        note += f" No {year} estimate exists yet, so {year} uses the {estimate} estimate."
    return note


def era_comparison(era_groups: pd.DataFrame) -> pd.DataFrame:
    """Return counts and shares per issue group inside each taxonomy era, side by side.

    Columns: ``issue_group_std``, ``complaints_legacy``, ``share_legacy``,
    ``complaints_current``, ``share_current``, ``change_pp`` (current minus
    legacy share, in percentage points). Shares use
    ``analytics.metrics.add_share`` within the era.
    """
    columns = [
        "issue_group_std",
        "complaints_legacy",
        "share_legacy",
        "complaints_current",
        "share_current",
        "change_pp",
    ]
    if era_groups.empty:
        return pd.DataFrame(columns=columns)
    shares = metrics.add_share(era_groups, within="taxonomy_era", name="share_of_era")
    result = pd.DataFrame({"issue_group_std": sorted(shares["issue_group_std"].dropna().unique())})
    for era, suffix in ((ERA_LEGACY, "legacy"), (ERA_CURRENT, "current")):
        part = shares[shares["taxonomy_era"] == era].set_index("issue_group_std")
        result[f"complaints_{suffix}"] = (
            result["issue_group_std"].map(part["complaints"]).fillna(0).astype(int)
        )
        result[f"share_{suffix}"] = result["issue_group_std"].map(part["share_of_era"])
    for suffix in ("legacy", "current"):
        has_era = result[f"complaints_{suffix}"].sum() > 0
        result[f"share_{suffix}"] = result[f"share_{suffix}"].fillna(0.0) if has_era else float("nan")
    result["change_pp"] = (result["share_current"] - result["share_legacy"]) * 100
    order = result["complaints_legacy"] + result["complaints_current"]
    return (
        result.assign(_order=order)
        .sort_values("_order", ascending=False)
        .drop(columns="_order")[columns]
        .reset_index(drop=True)
    )


def response_shares_from_measures(totals: pd.Series) -> pd.DataFrame:
    """Turn summed ``response_*`` measures into the category table (count and share)."""
    labels = response_measure_labels()
    rows = [
        {"company_response_std": labels.get(name, name), "complaints": int(value)}
        for name, value in totals.items()
        if str(name).startswith(RESPONSE_MEASURE_PREFIX) and int(value) > 0
    ]
    frame = pd.DataFrame(rows, columns=["company_response_std", "complaints"])
    if frame.empty:
        return frame.assign(share=pd.Series(dtype=float))
    return metrics.add_share(frame).sort_values("complaints", ascending=False, ignore_index=True)


# ------------------------------------------------------------------ charts
def colour_of(mapping: dict[str, str], label: Any) -> str:
    """Return the fixed colour of an entity (grey for residual or unknown labels)."""
    return mapping.get(ISSUE_GROUP_FOLD.get(label, label), GREY)


def sub_product_colour(label: Any) -> str:
    """Return the colour of a sub-product (same as the analysis figures)."""
    return colour_of(SUB_PRODUCT_COLOURS, label)


def issue_group_colour(label: Any) -> str:
    """Return the colour of an issue group (anomaly and unmapped groups are grey)."""
    return colour_of(ISSUE_GROUP_COLOURS, label)


def response_colour(label: Any) -> str:
    """Return the colour of a company-response category."""
    return colour_of(RESPONSE_COLOURS, label)


def styled(
    fig: go.Figure,
    title: str,
    subtitle: str,
    x_title: str,
    y_title: str,
    height: int = CHART_HEIGHT,
    legend_bottom: bool = True,
    legend_y: float = -0.18,
) -> go.Figure:
    """Apply the shared theme: title that states the measure, axis titles, quiet grid."""
    heading = f"<b>{title}</b><br><span style='font-size:13px;color:{INK_SECONDARY}'>{subtitle}</span>"
    fig.update_layout(
        title={"text": heading, "x": 0, "xanchor": "left", "y": 0.97, "yanchor": "top", "font": {"size": 17}},
        height=height,
        margin={"l": 10, "r": 20, "t": 84, "b": 10},
        paper_bgcolor=SURFACE,
        plot_bgcolor=SURFACE,
        font={"family": FONT_FAMILY, "size": 14, "color": INK},
        hoverlabel={"font": {"family": FONT_FAMILY, "size": 13}, "bgcolor": "white"},
        legend=(
            {"orientation": "h", "yanchor": "top", "y": legend_y, "x": 0, "title": {"text": ""}}
            if legend_bottom
            else {"title": {"text": ""}}
        ),
        separators=".,",
    )
    fig.update_xaxes(
        title={"text": x_title, "font": {"size": 13, "color": INK_SECONDARY}},
        showgrid=False,
        linecolor=AXIS,
        tickcolor=AXIS,
        automargin=True,
    )
    fig.update_yaxes(
        title={"text": y_title, "font": {"size": 13, "color": INK_SECONDARY}},
        gridcolor=GRID,
        zerolinecolor=AXIS,
        automargin=True,
    )
    return fig


def add_taxonomy_marker(
    fig: go.Figure, x: Any = None, label: str = "Taxonomy change (Apr 2017)"
) -> go.Figure:
    """Draw the April 2017 taxonomy change as a dashed vertical line with a label."""
    position = pd.Timestamp(f"{TAXONOMY_CHANGE_MONTH}-01") if x is None else x
    fig.add_shape(
        type="line",
        x0=position,
        x1=position,
        y0=0,
        y1=1,
        xref="x",
        yref="paper",
        line={"color": INK_SECONDARY, "width": 1.2, "dash": "dash"},
    )
    fig.add_annotation(
        x=position,
        y=1.0,
        xref="x",
        yref="paper",
        text=label,
        showarrow=False,
        xanchor="left",
        yanchor="bottom",
        xshift=4,
        font={"size": 12, "color": INK_SECONDARY},
    )
    return fig


def show_chart(fig: go.Figure, table: pd.DataFrame, name: str) -> None:
    """Render a chart with the CSV download of the aggregated table behind it."""
    st.plotly_chart(fig, width="stretch", key=f"chart_{name}", config=PLOTLY_CONFIG)
    download_table(table, name)


def download_table(
    table: pd.DataFrame, name: str, label: str = "Download the data behind this chart (CSV)"
) -> None:
    """Offer ``table`` as a CSV download."""
    st.download_button(
        label,
        data=csv_bytes(table),
        file_name=f"{name}.csv",
        mime="text/csv",
        key=f"download_{name}",
        on_click="ignore",
    )


def show_table(
    table: pd.DataFrame, name: str, formats: dict[str, str] | None = None, height: int | None = None
) -> None:
    """Render an aggregated table with number formats and its CSV download."""
    config: dict[str, Any] = {}
    for column, kind in (formats or {}).items():
        if column not in table.columns:
            continue
        if kind == "int":
            config[column] = st.column_config.NumberColumn(format="localized")
        elif kind == "pct":
            config[column] = st.column_config.NumberColumn(format="%.1f%%")
        elif kind == "float":
            config[column] = st.column_config.NumberColumn(format="%.1f")
    shown = table.copy()
    for column, kind in (formats or {}).items():
        if kind == "pct" and column in shown.columns:
            shown[column] = pd.to_numeric(shown[column], errors="coerce") * 100
    options: dict[str, Any] = {"hide_index": True, "width": "stretch", "column_config": config}
    if height is not None:
        options["height"] = height
    st.dataframe(shown, **options)
    download_table(table, name, "Download this table (CSV)")


# ----------------------------------------------------------------- context
@dataclass(frozen=True)
class Context:
    """Everything a page needs: where to read, the selection and the data vintage."""

    source: Source
    filters: Filters
    options: FilterOptions
    freshness: Freshness
    status: FreshnessStatus

    @property
    def selected_months(self) -> list[str]:
        """Months of the dataset inside the selected period."""
        return [
            month
            for month in self.options.months
            if (self.filters.month_from is None or month >= self.filters.month_from)
            and (self.filters.month_to is None or month <= self.filters.month_to)
        ]

    def describe(self) -> str:
        """One-line description of the selection (an open bound is named by the dataset's edge)."""
        return describe_filters(self.filters, self.options.months)


def set_context(context: Context) -> None:
    """Store the context of this run for the page that is about to render."""
    st.session_state[CONTEXT_KEY] = context


def get_context() -> Context:
    """Return the context prepared by ``dashboard/app.py`` (stops the page when there is none)."""
    context = st.session_state.get(CONTEXT_KEY)
    if not isinstance(context, Context):
        st.error("Open the dashboard through dashboard/app.py.")
        st.stop()
    return context


# ----------------------------------------------------------------- sidebar
def _default_period(options: FilterOptions) -> tuple[str, str]:
    return options.months[0], options.months[-1]


def reset_filters(options: FilterOptions) -> None:
    """Put every filter back to "everything" (callback of the reset button)."""
    first, last = _default_period(options)
    st.session_state[KEY_FROM] = first
    st.session_state[KEY_TO] = last
    for key in (KEY_SUB_PRODUCTS, KEY_STATES, KEY_CHANNELS, KEY_ISSUE_GROUPS):
        st.session_state[key] = []


def _sanitise_state(options: FilterOptions) -> None:
    """Keep the session selection valid for the current dataset.

    A period bound that sat on the edge of the dataset follows that edge when a
    new load moves it (see :func:`follow_dataset_edge`); values that the
    dataset no longer offers are dropped. Runs before the widgets are created,
    which is the only moment their keyed state may be written.
    """
    first, last = _default_period(options)
    previous = st.session_state.get(KEY_DATASET_EDGES)
    st.session_state[KEY_PERIOD_NOTICE] = None
    if isinstance(previous, tuple) and len(previous) == 2:
        for key, old_edge, new_edge in ((KEY_FROM, previous[0], first), (KEY_TO, previous[1], last)):
            chosen = st.session_state.get(key)
            moved = follow_dataset_edge(chosen, old_edge, new_edge)
            if moved != chosen:
                st.session_state[key] = moved
                if key == KEY_TO:
                    st.session_state[KEY_PERIOD_NOTICE] = (
                        f"New data was loaded: the period now ends in {month_label(new_edge)}."
                    )
    st.session_state[KEY_DATASET_EDGES] = (first, last)
    if st.session_state.get(KEY_FROM) not in options.months:
        st.session_state[KEY_FROM] = first
    if st.session_state.get(KEY_TO) not in options.months:
        st.session_state[KEY_TO] = last
    for key, offered in (
        (KEY_SUB_PRODUCTS, options.sub_products),
        (KEY_STATES, options.states),
        (KEY_CHANNELS, options.channels),
        (KEY_ISSUE_GROUPS, options.issue_groups),
    ):
        chosen = st.session_state.get(key) or []
        st.session_state[key] = [value for value in chosen if value in offered]


def render_filters(options: FilterOptions) -> Filters:
    """Render the global sidebar filters and return the selection.

    The widgets are keyed, so the selection lives in session state and stays
    the same when the user moves to another page.
    """
    _sanitise_state(options)
    with st.sidebar:
        st.subheader("Filters")
        months = list(options.months)
        left, right = st.columns(2)
        left.selectbox("From month", months, key=KEY_FROM, format_func=month_label)
        right.selectbox("To month", months, key=KEY_TO, format_func=month_label)
        month_from, month_to = st.session_state[KEY_FROM], st.session_state[KEY_TO]
        if month_from > month_to:
            month_from, month_to = month_to, month_from
            st.caption("The two months were given in reverse order; the period between them is used.")
        if st.session_state.get(KEY_PERIOD_NOTICE):
            st.caption(st.session_state[KEY_PERIOD_NOTICE])
        st.multiselect(
            "Sub-product", list(options.sub_products), key=KEY_SUB_PRODUCTS, placeholder="All sub-products"
        )
        st.multiselect(
            "State",
            list(options.states),
            key=KEY_STATES,
            format_func=state_option_label,
            placeholder="All states and territories",
        )
        st.multiselect(
            "Submission channel", list(options.channels), key=KEY_CHANNELS, placeholder="All channels"
        )
        st.multiselect(
            "Issue group (harmonised)",
            list(options.issue_groups),
            key=KEY_ISSUE_GROUPS,
            placeholder="All issue groups",
        )
        st.button(
            "Reset filters",
            on_click=reset_filters,
            args=(options,),
            width="stretch",
            help="An empty filter means no restriction. The selection is kept from page to page.",
        )
    month_from, month_to = open_ended(month_from, month_to, options.months)
    return Filters(
        month_from=month_from,
        month_to=month_to,
        sub_products=tuple(st.session_state[KEY_SUB_PRODUCTS]),
        states=tuple(st.session_state[KEY_STATES]),
        channels=tuple(st.session_state[KEY_CHANNELS]),
        issue_groups=tuple(st.session_state[KEY_ISSUE_GROUPS]),
    )


def freshness_badge(freshness: Freshness, status: FreshnessStatus) -> None:
    """Show the data-freshness indicator in the sidebar (a warning when the data is stale)."""
    with st.sidebar:
        if status.level == "stale":
            st.warning(status.message, icon=":material/warning:")
        elif status.level == "fresh":
            st.success(status.message, icon=":material/check_circle:")
        else:
            st.info(status.message, icon=":material/help:")
        refreshed = freshness.latest_serving_refresh_at
        when = f"Refreshed {refreshed:%Y-%m-%d %H:%M} UTC" if refreshed else "Refresh time unknown"
        quality = freshness.quality_status or "n/a"
        if quality.lower() in ("warn", "fail"):
            quality += " (explained on Data quality)"
        st.caption(f"{when} | {fmt_int(freshness.curated_rows)} complaints | quality: {quality}")


def inject_style() -> None:
    """Tighten the default page padding so a 1920x1080 screen share shows more of each view."""
    st.markdown(
        "<style>"
        ".block-container {padding-top: 2.4rem; padding-bottom: 2rem;}"
        "[data-testid='stSidebarUserContent'] {padding-top: 0.5rem;}"
        "[data-testid='stMetricValue'] {font-size: 2rem;}"
        "</style>",
        unsafe_allow_html=True,
    )


# -------------------------------------------------------------- page parts
def page_header(context: Context, title: str, intro: str) -> None:
    """Render the page title, what the page shows and the active selection."""
    st.title(title)
    st.caption(intro)
    if context.status.level == "stale":
        st.warning(context.status.message, icon=":material/warning:")
    st.markdown(f"**Selection:** {context.describe()}  \n**Data:** {vintage_line(context)}")


def vintage_line(context: Context) -> str:
    """Return the one-line data vintage shown under every page title."""
    freshness = context.freshness
    refreshed = freshness.latest_serving_refresh_at
    parts = [
        context.status.message.rstrip("."),
        f"serving layer refreshed {refreshed:%Y-%m-%d %H:%M} UTC" if refreshed else "serving refresh unknown",
        f"{fmt_int(freshness.curated_rows)} complaints served",
        f"curation run {freshness.curation_run_id or 'n/a'}",
    ]
    return " | ".join(parts)


def question_banner(code: str, question: str) -> None:
    """Label a section as the live answer to a pre-declared analytical question."""
    st.info(
        f"**Pre-declared analytical question {code}, answered live.** {question}  \n"
        "Declared in docs/analysis/questions.md before any result was produced; the numbers below are "
        "computed by the same functions as the analysis report (analytics/metrics.py).",
        icon=":material/help_center:",
    )


def kpi_row(tiles: Sequence[tuple[str, str, str | None, str | None]]) -> None:
    """Render KPI tiles: ``(label, value, secondary line, help text)``.

    The secondary line carries the share or the comparison that goes with the
    count; it is shown in neutral colour because no direction is "good".
    """
    columns = st.columns(len(tiles))
    for column, (label, value, secondary, help_text) in zip(columns, tiles, strict=True):
        with column.container(border=True, height="stretch"):
            st.metric(label, value, help=help_text)
            st.caption(secondary or "&nbsp;")


def limitations_expander(expanded: bool = False) -> None:
    """Render the limitations note shown on every analytical page."""
    with st.expander(
        "Limitations: what these figures can and cannot say", expanded=expanded, icon=":material/info:"
    ):
        for heading, text in LIMITATIONS:
            st.markdown(f"**{heading}** {text}")


def filter_scope_note(applied: str, not_applied: str) -> None:
    """Say which sidebar filters a section can apply (some aggregates lack dimensions)."""
    st.caption(f"Filters applied here: {applied}. Not available in this aggregate: {not_applied}.")


def empty_state(context: Context) -> None:
    """Friendly message for a selection that matches no complaint (no chart is drawn)."""
    st.info(
        "**No complaints match this selection.**  \n"
        f"{context.describe()}  \n"
        "Widen the period or remove a filter in the sidebar, or use **Reset filters**.",
        icon=":material/filter_alt_off:",
    )


def database_unavailable_state(source: Source, detail: str) -> None:
    """Full-page message when MongoDB cannot be reached (no stack trace)."""
    st.title("The database is not available")
    st.error(
        "The dashboard could not reach MongoDB, so there is nothing to show yet. "
        "No data has been lost: the dashboard only reads.",
        icon=":material/cloud_off:",
    )
    st.markdown("**Start the stack from the repository root, then retry:**")
    st.code(START_COMMAND, language="bash")
    st.markdown("Check that the `mongo` service is healthy:")
    st.code(STATUS_COMMAND, language="bash")
    st.button("Retry", type="primary", key="retry_connection")
    with st.expander("Technical detail"):
        st.text(f"Database: {source.database}")
        st.text(_first_line(detail))


def no_data_state(source: Source) -> None:
    """Full-page message when MongoDB is reachable but holds no published dataset."""
    st.title("No data has been loaded yet")
    st.warning(
        f"MongoDB is running, but database `{source.database}` holds no published dataset "
        "(the freshness document or the aggregates are missing).",
        icon=":material/database:",
    )
    st.markdown("**Run the pipeline from the repository root, then retry:**")
    st.code(LOAD_COMMAND, language="bash")
    st.button("Retry", type="primary", key="retry_load")


def unexpected_error_state(error: Exception) -> None:
    """Message for an error nobody planned for: what to do, and the error type (never a stack trace)."""
    st.error(
        "Something went wrong while building this view. The other views may still work; the full "
        "error is in the dashboard log (`docker compose logs dashboard`).",
        icon=":material/error:",
    )
    st.button("Reload", key="retry_unexpected")
    with st.expander("Technical detail"):
        st.text(f"{type(error).__name__}: {_first_line(str(error))}")


def _first_line(text: str, limit: int = 300) -> str:
    line = text.strip().splitlines()[0] if text.strip() else "no detail"
    return line if len(line) <= limit else f"{line[:limit]}..."

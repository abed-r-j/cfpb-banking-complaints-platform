"""Figures of the analysis: static PNG (matplotlib) and interactive HTML (Plotly).

One visual system for every figure: a fixed colour per entity (a sub-product
or an issue group has the same colour everywhere), taken in order from a
colour-blind-safe categorical palette whose adjacent pairs were validated for
deuteranopia, protanopia and tritanopia; grey for residual categories; thin
marks; recessive grid; a title that states what is shown, a subtitle with the
unit and the filters, and a footer with the data vintage. Time series mark the
April 2017 taxonomy change, and the partial latest month is never drawn.
"""

from __future__ import annotations

import textwrap
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
import plotly.graph_objects as go
from matplotlib.axes import Axes
from matplotlib.figure import Figure
from matplotlib.ticker import FuncFormatter, PercentFormatter

from analytics.analysis import (
    ERA_CURRENT,
    ERA_LABELS,
    ERA_LEGACY,
    TAXONOMY_CHANGE_MONTH,
    AnalysisResult,
)

# Categorical palette (fixed order, never cycled) and chart chrome.
BLUE, ORANGE, AQUA, YELLOW, MAGENTA, GREEN, VIOLET, RED = (
    "#2a78d6",
    "#eb6834",
    "#1baf7a",
    "#eda100",
    "#e87ba4",
    "#008300",
    "#6250d6",
    "#e34948",
)
GREY = "#898781"
SURFACE = "#fcfcfb"
INK = "#0b0b0b"
INK_SECONDARY = "#52514e"
GRID = "#e1e0d9"
AXIS = "#c3c2b7"
SEQUENTIAL = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]

OTHER = "Other / unknown"
SUB_PRODUCT_COLOURS = {
    "Checking account": BLUE,
    "Savings account": ORANGE,
    "CD (Certificate of Deposit)": AQUA,
    "Other banking product or service": YELLOW,
    "Check cashing without an account (legacy)": MAGENTA,
    "Unknown": GREY,
}
ISSUE_GROUP_COLOURS = {
    "Account opening, closing, or management": BLUE,
    "Deposits and withdrawals": ORANGE,
    "Low funds / overdraft": AQUA,
    "Payments and third-party charges": YELLOW,
    "Debit or ATM card": MAGENTA,
    "Anomaly / unmapped": GREY,
}
ISSUE_GROUP_FOLD = {
    "Credit reporting / other (anomaly)": "Anomaly / unmapped",
    "Unmapped": "Anomaly / unmapped",
}
RESPONSE_COLOURS = {
    "Closed with explanation": BLUE,
    "Closed with monetary relief": ORANGE,
    "Closed with non-monetary relief": AQUA,
    "Closed (legacy, relief)": YELLOW,
    "Closed (legacy, no relief)": MAGENTA,
    "Closed (legacy, unspecified)": GREEN,
    "In progress": VIOLET,
    "Untimely response": RED,
    "Unknown": GREY,
}
ERA_COLOURS = {ERA_CURRENT: BLUE, ERA_LEGACY: ORANGE}
SEGMENT_COLOURS = {"All complaints": GREY, "Older American tag": BLUE, "Servicemember tag": ORANGE}
TOP_SHARE_COLOURS = {"top_1_share": BLUE, "top_5_share": ORANGE, "top_10_share": AQUA, "top_20_share": YELLOW}
TOP_SHARE_LABELS = {
    "top_1_share": "Largest company label",
    "top_5_share": "5 largest",
    "top_10_share": "10 largest",
    "top_20_share": "20 largest",
}

FIGURE_SIZE = (10.5, 6.0)
DPI = 140
FONT = "DejaVu Sans"


# ------------------------------------------------------------------ helpers
def source_line(result: AnalysisResult, separator: str = "\n") -> str:
    """Return the footer shared by every figure (source and data vintage)."""
    vintage = result.vintage
    through = vintage.latest_date_received.isoformat() if vintage.latest_date_received else "n/a"
    return (
        f"Source: CFPB Consumer Complaint Database, checking and "
        f"savings scope, {vintage.curated_rows:,} complaints "
        f"received through {through} (curation run {vintage.curation_run_id or 'n/a'}).{separator}"
        "Complaints are not a sample of customers."
    )


def _figure(title: str, subtitle: str, footer: str) -> tuple[Figure, Axes]:
    """Return a styled figure and axes with title, subtitle and footer placed."""
    plt.rcParams.update({"font.family": FONT, "font.size": 10, "axes.unicode_minus": False})
    fig, ax = plt.subplots(figsize=FIGURE_SIZE, dpi=DPI)
    fig.patch.set_facecolor(SURFACE)
    ax.set_facecolor(SURFACE)
    fig.subplots_adjust(left=0.08, right=0.97, top=0.82, bottom=0.24)
    fig.text(0.02, 0.962, title, fontsize=14, fontweight="bold", color=INK, ha="left", va="center")
    fig.text(
        0.02,
        0.925,
        textwrap.fill(subtitle, 125),
        fontsize=10,
        color=INK_SECONDARY,
        ha="left",
        va="top",
        linespacing=1.35,
    )
    fig.text(0.02, 0.035, footer, fontsize=7.5, color=INK_SECONDARY, ha="left", va="center", linespacing=1.4)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(AXIS)
    ax.tick_params(colors=INK_SECONDARY, length=3, color=AXIS)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    return fig, ax


def _legend(ax: Axes, columns: int = 3, **options: Any) -> None:
    """Place a frameless legend under the plot."""
    settings: dict[str, Any] = {
        "loc": "upper center",
        "bbox_to_anchor": (0.5, -0.15),
        "ncol": columns,
        "frameon": False,
        "fontsize": 9,
        "labelcolor": INK_SECONDARY,
        "handlelength": 1.4,
        "columnspacing": 1.6,
    }
    settings.update(options)
    ax.legend(**settings)


def _save(fig: Figure, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=DPI, facecolor=SURFACE)
    plt.close(fig)


def _thousands(value: float, _position: int = 0) -> str:
    return f"{value:,.0f}"


def _month_axis(ax: Axes, months: pd.Series) -> pd.DatetimeIndex:
    """Return the months as timestamps and mark the taxonomy change on ``ax``."""
    index = pd.to_datetime(months + "-01")
    change = pd.Timestamp(TAXONOMY_CHANGE_MONTH + "-01")
    if index.min() <= change <= index.max():
        ax.axvline(change, color=INK_SECONDARY, linewidth=1, linestyle=(0, (4, 3)))
        ax.annotate(
            "Taxonomy change\nApril 2017",
            xy=(change, 1.0),
            xycoords=("data", "axes fraction"),
            xytext=(6, -4),
            textcoords="offset points",
            fontsize=8.5,
            color=INK_SECONDARY,
            va="top",
        )
    return index


def _fold(frame: pd.DataFrame, column: str, mapping: dict[str, str], keys: list[str]) -> pd.DataFrame:
    """Fold residual categories into one label and sum ``complaints`` again."""
    folded = frame.assign(**{column: frame[column].replace(mapping).fillna("Unknown")})
    return folded.groupby([*keys, column], as_index=False)["complaints"].sum()


def _partial_note(result: AnalysisResult) -> str:
    periods = result.periods
    if periods.partial_month is None:
        return ""
    return (
        f" Partial month {periods.partial_month} (data through {periods.latest_date_received}) is not drawn."
    )


def _year_labels(years: list[int], result: AnalysisResult) -> list[str]:
    """Return year tick labels with an asterisk on incomplete years."""
    return [f"{year}*" if year in result.periods.partial_years else str(year) for year in years]


def _stacked_share_bars(
    ax: Axes, wide: pd.DataFrame, colours: dict[str, str], labels: list[str], horizontal: bool = False
) -> None:
    """Draw 100 % stacked bars: one bar per row of ``wide`` (rows already sum to 1)."""
    positions = range(len(wide))
    start = pd.Series(0.0, index=wide.index)
    for column in wide.columns:
        values = wide[column]
        options = {"color": colours[column], "edgecolor": SURFACE, "linewidth": 1.0, "label": column}
        if horizontal:
            ax.barh(positions, values, left=start.to_numpy(), height=0.62, **options)
        else:
            ax.bar(positions, values, bottom=start.to_numpy(), width=0.72, **options)
        start = start + values
    if horizontal:
        ax.set_yticks(list(positions), labels)
        ax.invert_yaxis()
        ax.set_xlim(0, 1)
        ax.xaxis.set_major_formatter(PercentFormatter(1.0, decimals=0))
        ax.grid(axis="y", visible=False)
        ax.grid(axis="x", color=GRID, linewidth=0.8)
    else:
        ax.set_xticks(list(positions), labels)
        ax.set_ylim(0, 1)
        ax.yaxis.set_major_formatter(PercentFormatter(1.0, decimals=0))


# ------------------------------------------------------------- static (PNG)
def figure_q1_monthly_volume(result: AnalysisResult) -> Figure:
    """Monthly complaints with the trailing 12-month mean."""
    monthly = result.questions["q1"].tables["q1_monthly_volume"]
    complete = monthly[~monthly["is_partial_month"]]
    fig, ax = _figure(
        "Checking and savings complaints received per month",
        f"Complaints received by the CFPB, {complete['year_month'].iloc[0]} "
        f"to {complete['year_month'].iloc[-1]}." + _partial_note(result),
        source_line(result),
    )
    index = _month_axis(ax, complete["year_month"])
    ax.plot(index, complete["complaints"], color="#86b6ef", linewidth=1.1, label="Complaints in the month")
    ax.plot(
        index, complete["trailing_12m_mean"], color="#184f95", linewidth=2.2, label="Trailing 12-month mean"
    )
    peak = complete.loc[complete["complaints"].idxmax()]
    ax.annotate(
        f"Peak {peak['year_month']}: {peak['complaints']:,.0f}",
        xy=(pd.Timestamp(peak["year_month"] + "-01"), peak["complaints"]),
        xytext=(-10, 0),
        textcoords="offset points",
        ha="right",
        va="center",
        fontsize=8.5,
        color=INK_SECONDARY,
    )
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(FuncFormatter(_thousands))
    ax.set_ylabel("Complaints per month", color=INK_SECONDARY)
    ax.set_xlabel("Month received", color=INK_SECONDARY)
    _legend(ax, columns=2, bbox_to_anchor=(0.5, -0.15))
    return fig


def figure_q1_sub_products(result: AnalysisResult) -> Figure:
    """Complaints per year stacked by sub-product."""
    annual = result.questions["q1"].tables["q1_annual_by_sub_product"]
    wide = annual.pivot_table(
        index="year", columns="sub_product_std", values="complaints", aggfunc="sum"
    ).fillna(0)
    wide = wide.reindex(columns=[name for name in SUB_PRODUCT_COLOURS if name in wide.columns])
    years = [int(year) for year in wide.index]
    fig, ax = _figure(
        "Complaints per year by sub-product",
        "Complaints received per calendar year, stacked by harmonised sub-product. * = incomplete year.",
        source_line(result),
    )
    bottom = pd.Series(0.0, index=wide.index)
    for column in wide.columns:
        ax.bar(
            range(len(wide)),
            wide[column],
            bottom=bottom.to_numpy(),
            width=0.72,
            color=SUB_PRODUCT_COLOURS[column],
            edgecolor=SURFACE,
            linewidth=1.0,
            label=column,
        )
        bottom = bottom + wide[column]
    for position, total in enumerate(bottom):
        ax.text(position, total, f"{total:,.0f}", ha="center", va="bottom", fontsize=8, color=INK_SECONDARY)
    ax.set_xticks(range(len(wide)), _year_labels(years, result))
    ax.yaxis.set_major_formatter(FuncFormatter(_thousands))
    ax.set_ylabel("Complaints per year", color=INK_SECONDARY)
    ax.set_xlabel("Year received (taxonomy changed in April 2017)", color=INK_SECONDARY)
    _legend(ax, columns=3, bbox_to_anchor=(0.5, -0.15))
    return fig


def _issue_share_by_year(result: AnalysisResult) -> pd.DataFrame:
    by_year = result.questions["q2"].tables["q2_issue_group_by_year"]
    folded = _fold(by_year, "issue_group_std", ISSUE_GROUP_FOLD, ["year"])
    wide = folded.pivot_table(
        index="year", columns="issue_group_std", values="complaints", aggfunc="sum"
    ).fillna(0)
    wide = wide.reindex(columns=[name for name in ISSUE_GROUP_COLOURS if name in wide.columns])
    return wide.div(wide.sum(axis=1), axis=0)


def figure_q2_issue_mix_by_year(result: AnalysisResult) -> Figure:
    """Share of each harmonised issue group within every year."""
    shares = _issue_share_by_year(result)
    years = [int(year) for year in shares.index]
    fig, ax = _figure(
        "Issue mix by year (harmonised issue groups)",
        "Share of the year's complaints. Groups are the team's harmonisation of two CFPB taxonomies; "
        "* = incomplete year.",
        source_line(result),
    )
    _stacked_share_bars(ax, shares, ISSUE_GROUP_COLOURS, _year_labels(years, result))
    if 2017 in years:
        position = years.index(2017)
        ax.axvline(position - 0.5 + 0.3, color=INK, linewidth=1, linestyle=(0, (4, 3)))
        ax.annotate(
            "Taxonomy change, April 2017",
            xy=(position - 0.2, 1.0),
            xytext=(0, 5),
            textcoords="offset points",
            fontsize=8.5,
            color=INK_SECONDARY,
            ha="center",
            va="bottom",
        )
    ax.set_ylabel("Share of the year's complaints", color=INK_SECONDARY)
    ax.set_xlabel("Year received", color=INK_SECONDARY)
    _legend(ax, columns=3, bbox_to_anchor=(0.5, -0.15))
    return fig


def figure_q2_issue_mix_by_era(result: AnalysisResult) -> Figure:
    """Share of each issue group inside the legacy and the current taxonomy."""
    by_era = result.questions["q2"].tables["q2_issue_group_by_era"]
    by_era = by_era.assign(issue_group_std=by_era["issue_group_std"].replace(ISSUE_GROUP_FOLD))
    wide = by_era.pivot_table(
        index="issue_group_std", columns="taxonomy_era", values="share_of_era", aggfunc="sum"
    )
    wide = wide.reindex(columns=[ERA_LEGACY, ERA_CURRENT]).fillna(0).sort_values(ERA_CURRENT, ascending=False)
    fig, ax = _figure(
        "Issue mix before and after the April 2017 taxonomy change",
        "Share of complaints within each taxonomy era. A difference can come from the form change itself.",
        source_line(result),
    )
    fig.subplots_adjust(left=0.30)
    height = 0.36
    for offset, era in ((-height / 2, ERA_LEGACY), (height / 2, ERA_CURRENT)):
        positions = [index + offset for index in range(len(wide))]
        bars = ax.barh(
            positions, wide[era], height=height - 0.03, color=ERA_COLOURS[era], label=ERA_LABELS[era]
        )
        ax.bar_label(
            bars, labels=[f"{value:.1%}" for value in wide[era]], padding=3, fontsize=8.5, color=INK_SECONDARY
        )
    ax.set_yticks(range(len(wide)), list(wide.index))
    ax.invert_yaxis()
    ax.xaxis.set_major_formatter(PercentFormatter(1.0, decimals=0))
    ax.set_xlim(0, max(0.05, float(wide.to_numpy().max()) * 1.15))
    ax.grid(axis="y", visible=False)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_xlabel("Share of the era's complaints", color=INK_SECONDARY)
    _legend(ax, columns=2, bbox_to_anchor=(0.3, -0.15))
    return fig


def _state_table(result: AnalysisResult) -> tuple[pd.DataFrame, int]:
    year = result.questions["q3"].numbers["headline_year"]
    return result.questions["q3"].tables[f"q3_state_rates_{year}"], year


def figure_q3_state_rates(result: AnalysisResult) -> Figure:
    """Complaints per 100,000 residents for every state, highest first."""
    table, year = _state_table(result)
    national = result.questions["q3"].numbers["national_rate_per_100k"]
    fig, ax = _figure(
        f"Complaints per 100,000 residents by state, {year}",
        "50 states, DC and PR. Denominator: resident population (US Census Bureau), not bank customers.",
        source_line(result),
    )
    ordered = table.sort_values("complaints_per_100k", ascending=False)
    ax.bar(range(len(ordered)), ordered["complaints_per_100k"], width=0.7, color=BLUE)
    ax.set_xticks(range(len(ordered)), list(ordered["state"]), fontsize=7.5)
    ax.set_xlim(-0.8, len(ordered) - 0.2)
    if national is not None:
        ax.axhline(national, color=INK, linewidth=1, linestyle=(0, (4, 3)))
        ax.annotate(
            f"All areas combined: {national:.1f}",
            xy=(len(ordered) - 1, national),
            xytext=(0, 4),
            textcoords="offset points",
            ha="right",
            fontsize=8.5,
            color=INK_SECONDARY,
        )
    ax.set_ylabel("Complaints per 100,000 residents", color=INK_SECONDARY)
    ax.set_xlabel("State (highest rate first)", color=INK_SECONDARY)
    return fig


def figure_q3_count_vs_rate(result: AnalysisResult) -> Figure:
    """Raw count against rate: how far the two orderings differ."""
    table, year = _state_table(result)
    correlation = result.questions["q3"].numbers["spearman_count_vs_rate"]
    note = "" if correlation is None else f" Spearman rank correlation {correlation:.2f}."
    fig, ax = _figure(
        f"Raw count versus rate per 100,000 residents, {year}",
        "Each point is a state (log scale for the count). "
        "Populous states lead on counts, not always on rates." + note,
        source_line(result),
    )
    ax.scatter(
        table["complaints"],
        table["complaints_per_100k"],
        s=42,
        color=BLUE,
        edgecolor=SURFACE,
        linewidth=1.2,
        zorder=3,
    )
    for row in table.itertuples():
        ax.annotate(
            row.state,
            (row.complaints, row.complaints_per_100k),
            xytext=(4, 3),
            textcoords="offset points",
            fontsize=7.5,
            color=INK_SECONDARY,
        )
    ax.set_xscale("log")
    ax.xaxis.set_major_formatter(FuncFormatter(_thousands))
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_ylim(bottom=0)
    ax.set_xlabel(f"Complaints received in {year} (log scale)", color=INK_SECONDARY)
    ax.set_ylabel("Complaints per 100,000 residents", color=INK_SECONDARY)
    return fig


def figure_q4_responses_by_year(result: AnalysisResult) -> Figure:
    """Share of each response category within every year."""
    by_year = result.questions["q4"].tables["q4_response_by_year"]
    wide = by_year.pivot_table(
        index="year", columns="company_response_std", values="complaints", aggfunc="sum"
    ).fillna(0)
    wide = wide.reindex(columns=[name for name in RESPONSE_COLOURS if name in wide.columns])
    shares = wide.div(wide.sum(axis=1), axis=0)
    years = [int(year) for year in shares.index]
    fig, ax = _figure(
        "Company response to the consumer, by year",
        "Share of the year's complaints per response category, all companies together. * = incomplete year; "
        "'Closed (legacy ...)' categories exist only before 2017.",
        source_line(result),
    )
    _stacked_share_bars(ax, shares, RESPONSE_COLOURS, _year_labels(years, result))
    ax.set_ylabel("Share of the year's complaints", color=INK_SECONDARY)
    ax.set_xlabel("Year received (taxonomy changed in April 2017)", color=INK_SECONDARY)
    _legend(ax, columns=4, bbox_to_anchor=(0.5, -0.15), fontsize=8.5)
    return fig


def figure_q4_timely_share(result: AnalysisResult) -> Figure:
    """Timely-response share per year (valid flags only)."""
    timely = result.questions["q4"].tables["q4_timely_and_referral_by_year"]
    years = [int(year) for year in timely["year"]]
    fig, ax = _figure(
        "Share of complaints with a timely company response, by year",
        "timely / (timely + not timely), valid flags only. Labels: share and number not timely ('late'). "
        "The vertical axis does not start at zero. * = incomplete year.",
        source_line(result),
    )
    ax.plot(
        range(len(timely)),
        timely["timely_share"],
        color=BLUE,
        linewidth=2,
        marker="o",
        markersize=6,
        markeredgecolor=SURFACE,
    )
    for position, (share, untimely) in enumerate(
        zip(timely["timely_share"], timely["timely_no"], strict=True)
    ):
        if pd.notna(share):
            ax.annotate(
                f"{share:.1%}\n{untimely:,.0f} late",
                (position, share),
                xytext=(0, -10),
                textcoords="offset points",
                ha="center",
                va="top",
                fontsize=7.5,
                color=INK_SECONDARY,
            )
    lowest = float(timely["timely_share"].min())
    ax.set_ylim(min(0.9, lowest - 0.03), 1.005)
    ax.yaxis.set_major_formatter(PercentFormatter(1.0, decimals=0))
    ax.set_xticks(range(len(timely)), _year_labels(years, result))
    ax.set_ylabel("Timely-response share (axis truncated)", color=INK_SECONDARY)
    ax.set_xlabel("Year received", color=INK_SECONDARY)
    return fig


def figure_q5_concentration(result: AnalysisResult) -> Figure:
    """Share of yearly complaint volume held by the largest company labels."""
    by_year = result.questions["q5"].tables["q5_concentration_by_year"]
    years = [int(year) for year in by_year["year"]]
    fig, ax = _figure(
        "Concentration of complaint volume among companies, by year",
        "Share of the year's complaints addressed to the 1, 5, 10 and 20 largest company labels. "
        "Volume mirrors company size; it is not a quality measure. * = incomplete year.",
        source_line(result),
    )
    for column, colour in TOP_SHARE_COLOURS.items():
        ax.plot(
            range(len(by_year)),
            by_year[column],
            color=colour,
            linewidth=2,
            marker="o",
            markersize=5,
            markeredgecolor=SURFACE,
            label=TOP_SHARE_LABELS[column],
        )
        ax.annotate(
            f"{by_year[column].iloc[-1]:.0%}",
            (len(by_year) - 1, by_year[column].iloc[-1]),
            xytext=(7, 0),
            textcoords="offset points",
            va="center",
            fontsize=8.5,
            color=INK_SECONDARY,
        )
    ax.set_ylim(0, 1)
    ax.set_xlim(-0.4, len(by_year) - 0.3)
    ax.yaxis.set_major_formatter(PercentFormatter(1.0, decimals=0))
    ax.set_xticks(range(len(by_year)), _year_labels(years, result))
    ax.set_ylabel("Share of the year's complaints", color=INK_SECONDARY)
    ax.set_xlabel("Year received", color=INK_SECONDARY)
    _legend(ax, columns=4, bbox_to_anchor=(0.5, -0.15))
    return fig


def figure_q5_issue_mix_by_tag(result: AnalysisResult) -> Figure:
    """Issue mix of tagged complaints next to the mix of all complaints."""
    mix = result.questions["q5"].tables["q5_issue_mix_by_tag"]
    summary = result.questions["q5"].tables["q5_tag_summary"].set_index("segment")["complaints"]
    folded = mix.assign(issue_group_std=mix["issue_group_std"].replace(ISSUE_GROUP_FOLD))
    wide = folded.pivot_table(
        index="issue_group_std", columns="segment", values="complaints", aggfunc="sum"
    ).fillna(0)
    wide = wide.div(wide.sum(axis=0), axis=1)
    wide = wide.reindex([name for name in ISSUE_GROUP_COLOURS if name in wide.index])
    segments = [name for name in SEGMENT_COLOURS if name in wide.columns]
    fig, ax = _figure(
        "Issue mix of complaints tagged Older American or Servicemember",
        "Share of each group's complaints per harmonised issue group. Tags are optional and self-reported; "
        "a complaint can carry both.",
        source_line(result),
    )
    fig.subplots_adjust(left=0.30)
    height = 0.8 / max(1, len(segments))
    for order, segment in enumerate(segments):
        positions = [index - 0.4 + height * (order + 0.5) for index in range(len(wide))]
        bars = ax.barh(
            positions,
            wide[segment],
            height=height - 0.03,
            color=SEGMENT_COLOURS[segment],
            label=f"{segment} (n = {int(summary.get(segment, 0)):,})",
        )
        ax.bar_label(
            bars,
            labels=[f"{value:.1%}" for value in wide[segment]],
            padding=3,
            fontsize=8,
            color=INK_SECONDARY,
        )
    ax.set_yticks(range(len(wide)), list(wide.index))
    ax.invert_yaxis()
    ax.xaxis.set_major_formatter(PercentFormatter(1.0, decimals=0))
    ax.set_xlim(0, max(0.05, float(wide.to_numpy().max()) * 1.15))
    ax.grid(axis="y", visible=False)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_xlabel("Share of the group's complaints", color=INK_SECONDARY)
    _legend(ax, columns=3, bbox_to_anchor=(0.3, -0.15))
    return fig


def figure_q5_issue_mix_by_channel(result: AnalysisResult) -> Figure:
    """Issue mix within each submission channel."""
    mix = result.questions["q5"].tables["q5_issue_mix_by_channel"]
    summary = result.questions["q5"].tables["q5_channel_summary"]
    folded = _fold(mix, "issue_group_std", ISSUE_GROUP_FOLD, ["submitted_via"])
    wide = folded.pivot_table(
        index="submitted_via", columns="issue_group_std", values="complaints", aggfunc="sum"
    ).fillna(0)
    wide = wide.reindex(
        index=list(summary["submitted_via"]), columns=[n for n in ISSUE_GROUP_COLOURS if n in wide.columns]
    )
    shares = wide.div(wide.sum(axis=1), axis=0)
    labels = [
        f"{row.submitted_via} (n = {row.complaints:,}){' †' if row.small_base else ''}"
        for row in summary.itertuples()
    ]
    fig, ax = _figure(
        "Issue mix by submission channel",
        "Share of each channel's complaints per harmonised issue group, whole period. "
        "† = fewer than 1,000 complaints: read with care.",
        source_line(result),
    )
    fig.subplots_adjust(left=0.20)
    _stacked_share_bars(ax, shares, ISSUE_GROUP_COLOURS, labels, horizontal=True)
    ax.set_xlabel("Share of the channel's complaints", color=INK_SECONDARY)
    _legend(ax, columns=3, bbox_to_anchor=(0.4, -0.15))
    return fig


STATIC_FIGURES = {
    "q1_monthly_volume": figure_q1_monthly_volume,
    "q1_sub_products_by_year": figure_q1_sub_products,
    "q2_issue_mix_by_year": figure_q2_issue_mix_by_year,
    "q2_issue_mix_by_era": figure_q2_issue_mix_by_era,
    "q3_state_rates": figure_q3_state_rates,
    "q3_count_vs_rate": figure_q3_count_vs_rate,
    "q4_responses_by_year": figure_q4_responses_by_year,
    "q4_timely_share_by_year": figure_q4_timely_share,
    "q5_concentration_by_year": figure_q5_concentration,
    "q5_issue_mix_by_tag": figure_q5_issue_mix_by_tag,
    "q5_issue_mix_by_channel": figure_q5_issue_mix_by_channel,
}
"""Name of every static figure and the function that draws it."""


def write_static_figures(result: AnalysisResult, directory: Path, root: Path) -> dict[str, str]:
    """Render every static figure as PNG; return ``{name: path relative to root}``."""
    written: dict[str, str] = {}
    for name, builder in STATIC_FIGURES.items():
        path = directory / f"{name}.png"
        _save(builder(result), path)
        written[name] = path.relative_to(root).as_posix()
    return written


# ------------------------------------------------------- interactive (HTML)
def _layout(title: str, subtitle: str, result: AnalysisResult, **extra: Any) -> dict[str, Any]:
    """Return the Plotly layout shared by the interactive figures."""
    layout: dict[str, Any] = {
        "title": {
            "text": f"<b>{title}</b><br><span style='font-size:12px;color:{INK_SECONDARY}'>{subtitle}</span>",
            "x": 0.01,
            "xanchor": "left",
        },
        "font": {"family": "system-ui, -apple-system, 'Segoe UI', sans-serif", "size": 12, "color": INK},
        "paper_bgcolor": SURFACE,
        "plot_bgcolor": SURFACE,
        "margin": {"l": 70, "r": 30, "t": 90, "b": 110},
        "legend": {"orientation": "h", "y": -0.18, "x": 0},
        "hovermode": "x unified",
        "annotations": [
            {
                "text": source_line(result, "<br>"),
                "xref": "paper",
                "yref": "paper",
                "x": 0,
                "y": -0.33,
                "showarrow": False,
                "font": {"size": 10, "color": INK_SECONDARY},
                "xanchor": "left",
            }
        ],
        "xaxis": {"gridcolor": GRID, "linecolor": AXIS},
        "yaxis": {"gridcolor": GRID, "linecolor": AXIS, "rangemode": "tozero"},
    }
    layout.update(extra)
    return layout


def interactive_q1(result: AnalysisResult) -> go.Figure:
    """Monthly complaints stacked by sub-product (complete months)."""
    split = result.questions["q1"].tables["q1_monthly_by_sub_product"]
    split = split[~split["is_partial_month"]]
    figure = go.Figure()
    for name, colour in SUB_PRODUCT_COLOURS.items():
        rows = split[split["sub_product_std"] == name]
        if rows.empty:
            continue
        figure.add_bar(
            x=pd.to_datetime(rows["year_month"] + "-01"),
            y=rows["complaints"],
            name=name,
            marker_color=colour,
            customdata=rows["share_of_month"],
            hovertemplate="%{y:,} complaints (%{customdata:.1%} of the month)<extra>" + name + "</extra>",
        )
    figure.update_layout(
        **_layout(
            "Checking and savings complaints received per month, by sub-product",
            "Complaints received by the CFPB per month." + _partial_note(result),
            result,
            barmode="stack",
            bargap=0.05,
        )
    )
    figure.update_yaxes(title_text="Complaints per month", tickformat=",")
    figure.update_xaxes(title_text="Month received")
    figure.add_vline(
        x=pd.Timestamp(TAXONOMY_CHANGE_MONTH + "-01"),
        line_dash="dash",
        line_color=INK_SECONDARY,
        line_width=1,
    )
    figure.add_annotation(
        x=pd.Timestamp(TAXONOMY_CHANGE_MONTH + "-01"),
        y=1,
        yref="paper",
        text="Taxonomy change, April 2017",
        showarrow=False,
        xanchor="left",
        xshift=6,
        font={"size": 11, "color": INK_SECONDARY},
    )
    return figure


def interactive_q2(result: AnalysisResult) -> go.Figure:
    """Issue-group share per year."""
    shares = _issue_share_by_year(result)
    by_year = result.questions["q2"].tables["q2_issue_group_by_year"]
    counts = _fold(by_year, "issue_group_std", ISSUE_GROUP_FOLD, ["year"]).set_index(
        ["year", "issue_group_std"]
    )["complaints"]
    labels = _year_labels([int(year) for year in shares.index], result)
    figure = go.Figure()
    for name in shares.columns:
        figure.add_bar(
            x=labels,
            y=shares[name],
            name=name,
            marker_color=ISSUE_GROUP_COLOURS[name],
            customdata=[int(counts.get((year, name), 0)) for year in shares.index],
            hovertemplate="%{y:.1%} of the year (%{customdata:,} complaints)<extra>" + name + "</extra>",
        )
    figure.update_layout(
        **_layout(
            "Issue mix by year (harmonised issue groups)",
            "Share of the year's complaints. The taxonomy changed in April 2017; groups are the team's "
            "harmonisation, not a CFPB crosswalk. * = incomplete year.",
            result,
            barmode="stack",
        )
    )
    figure.update_yaxes(title_text="Share of the year's complaints", tickformat=".0%", range=[0, 1])
    figure.update_xaxes(title_text="Year received", type="category")
    return figure


def interactive_q3(result: AnalysisResult) -> go.Figure:
    """Choropleth of complaints per 100,000 residents (needs the Plotly CDN map outlines)."""
    table, year = _state_table(result)
    figure = go.Figure(
        go.Choropleth(
            locations=table["state"],
            z=table["complaints_per_100k"].round(1),
            locationmode="USA-states",
            colorscale=[[index / (len(SEQUENTIAL) - 1), colour] for index, colour in enumerate(SEQUENTIAL)],
            marker_line_color=SURFACE,
            colorbar={"title": {"text": "Complaints per<br>100,000 residents"}},
            customdata=table[["complaints", "position_by_count", "position_by_rate"]],
            hovertemplate="<b>%{location}</b><br>%{z} per 100,000 residents (position %{customdata[2]})"
            "<br>%{customdata[0]:,} complaints (position %{customdata[1]})<extra></extra>",
        )
    )
    figure.update_layout(
        **_layout(
            f"Complaints per 100,000 residents by state, {year}",
            "Denominator: resident population (US Census Bureau), "
            "not bank customers. PR is in the table, not on the map.",
            result,
            geo={"scope": "usa", "bgcolor": SURFACE, "lakecolor": SURFACE},
            hovermode="closest",
        )
    )
    return figure


def interactive_q4(result: AnalysisResult) -> go.Figure:
    """Response-category share per year."""
    by_year = result.questions["q4"].tables["q4_response_by_year"]
    labels = dict(
        zip(
            sorted(by_year["year"].unique()),
            _year_labels(sorted(int(y) for y in by_year["year"].unique()), result),
            strict=True,
        )
    )
    figure = go.Figure()
    for name, colour in RESPONSE_COLOURS.items():
        rows = by_year[by_year["company_response_std"] == name].sort_values("year")
        if rows.empty:
            continue
        figure.add_bar(
            x=[labels[year] for year in rows["year"]],
            y=rows["share_of_year"],
            name=name,
            marker_color=colour,
            customdata=rows["complaints"],
            hovertemplate="%{y:.1%} of the year (%{customdata:,} complaints)<extra>" + name + "</extra>",
        )
    figure.update_layout(
        **_layout(
            "Company response to the consumer, by year",
            "Share of the year's complaints per response category, "
            "all companies together. * = incomplete year.",
            result,
            barmode="stack",
        )
    )
    figure.update_yaxes(title_text="Share of the year's complaints", tickformat=".0%", range=[0, 1])
    figure.update_xaxes(
        title_text="Year received",
        type="category",
        categoryorder="array",
        categoryarray=list(labels.values()),
    )
    return figure


def interactive_q5(result: AnalysisResult) -> go.Figure:
    """Top-N share of complaint volume per year."""
    by_year = result.questions["q5"].tables["q5_concentration_by_year"]
    labels = _year_labels([int(year) for year in by_year["year"]], result)
    figure = go.Figure()
    for column, colour in TOP_SHARE_COLOURS.items():
        figure.add_scatter(
            x=labels,
            y=by_year[column],
            name=TOP_SHARE_LABELS[column],
            mode="lines+markers",
            line={"color": colour, "width": 2},
            hovertemplate="%{y:.1%}<extra>" + TOP_SHARE_LABELS[column] + "</extra>",
        )
    figure.update_layout(
        **_layout(
            "Concentration of complaint volume among companies, by year",
            "Share of the year's complaints addressed to the largest company labels. Volume mirrors company "
            "size; it is not a quality measure. * = incomplete year.",
            result,
        )
    )
    figure.update_yaxes(title_text="Share of the year's complaints", tickformat=".0%", range=[0, 1])
    figure.update_xaxes(title_text="Year received", type="category")
    return figure


INTERACTIVE_FIGURES = {
    "q1_monthly_by_sub_product": interactive_q1,
    "q2_issue_mix_by_year": interactive_q2,
    "q3_state_rates_map": interactive_q3,
    "q4_responses_by_year": interactive_q4,
    "q5_concentration_by_year": interactive_q5,
}
"""Name of every interactive figure and the function that builds it."""


def write_interactive_figures(result: AnalysisResult, directory: Path, root: Path) -> dict[str, str]:
    """Write every interactive figure as a small HTML file (Plotly loaded from its CDN).

    The Plotly library (several MB) is referenced, not embedded, so each file
    stays far below the 1 MB limit; opening one needs an internet connection.
    """
    directory.mkdir(parents=True, exist_ok=True)
    written: dict[str, str] = {}
    for name, builder in INTERACTIVE_FIGURES.items():
        path = directory / f"{name}.html"
        html = builder(result).to_html(include_plotlyjs="cdn", full_html=True, config={"displaylogo": False})
        path.write_text(html, encoding="utf-8", newline="\n")
        written[name] = path.relative_to(root).as_posix()
    return written

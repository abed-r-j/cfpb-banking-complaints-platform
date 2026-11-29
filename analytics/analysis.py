"""Answers the five analytical questions of ``docs/analysis/questions.md``.

``python -m analytics.analysis [--out analytics/outputs] [--no-figures]``

The module has three layers:

* :func:`load_inputs` reads a dozen small frames from MongoDB
  (``analytics.data_access``, read-only);
* ``analyse_q1`` ... ``analyse_q5`` are pure functions of those frames and
  return tidy tables plus the key numbers (they are what the dashboard and the
  tests call);
* :func:`run` writes the saved outputs: ``tables/*.csv``, ``figures/*.png``,
  ``interactive/*.html``, ``summary.json`` and ``analysis_report.md``.

Every number in the report comes from the tables computed here. Tables that
cover every complaint are reconciled with the curated row count; a mismatch
raises :class:`ReconciliationError` and the command exits with status 1.
"""

from __future__ import annotations

import argparse
import calendar
import json
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from pymongo.database import Database

from analytics import data_access, metrics
from analytics.data_access import DataVintage
from database.client import MongoDocument, mongo_database

DEFAULT_OUTPUT_DIR = Path("analytics/outputs")
TABLES_DIR = "tables"
FIGURES_DIR = "figures"
INTERACTIVE_DIR = "interactive"
SUMMARY_NAME = "summary.json"
REPORT_NAME = "analysis_report.md"
MAX_OUTPUT_BYTES = 1_000_000

TAXONOMY_CHANGE_MONTH = "2017-04"
ERA_LEGACY = "legacy_pre_2017-04"
ERA_CURRENT = "current"
ERA_LABELS = {ERA_LEGACY: "Legacy taxonomy (before April 2017)", ERA_CURRENT: "Current taxonomy"}
POOLED_YEARS = 5
TOP_COMPANIES = 10
CONCENTRATION_TOP = (1, 5, 10, 20)
SMALL_BASE = 1_000
"""Groups with fewer complaints than this are flagged when their shares are shown."""

DASHBOARD_QUESTIONS = ("q1", "q2")
QUESTION_TITLES = {
    "q1": "Q1. Monthly volume and its split by sub-product",
    "q2": "Q2. Issue mix and how it changed across the April 2017 taxonomy change",
    "q3": "Q3. States compared per 100,000 residents",
    "q4": "Q4. Distribution of company responses and timely-response share",
    "q5": "Q5. Concentration of complaint volume; issue mix by channel and consumer tag",
}


class ReconciliationError(RuntimeError):
    """A table that covers every complaint does not sum to the curated row count."""


# ------------------------------------------------------------------- inputs
@dataclass(frozen=True)
class AnalysisInputs:
    """The frames the five questions are computed from (all small, all aggregated)."""

    vintage: DataVintage
    collection_totals: dict[str, int]
    monthly_sub_product: pd.DataFrame
    year_issue_group: pd.DataFrame
    era_issue_group: pd.DataFrame
    era_source_issue: pd.DataFrame
    states: pd.DataFrame
    year_response: pd.DataFrame
    era_response: pd.DataFrame
    year_timely: pd.DataFrame
    company_year: pd.DataFrame
    channel_issue_group: pd.DataFrame
    issue_group_tags: pd.DataFrame


def load_inputs(db: Database[MongoDocument]) -> AnalysisInputs:
    """Read every frame the analysis needs from MongoDB (read-only)."""
    timely = ("complaints", "timely_yes", "timely_no", "timely_invalid")
    interval = ("interval_n", "interval_sum_days", "interval_negative", "interval_missing")
    return AnalysisInputs(
        vintage=data_access.load_vintage(db),
        collection_totals=data_access.collection_totals(db),
        monthly_sub_product=data_access.cube(db, ["year_month", "sub_product_std"]),
        year_issue_group=data_access.cube(db, ["year", "issue_group_std"]),
        era_issue_group=data_access.era_cross_tab(db, "issue_group_std"),
        era_source_issue=data_access.issue_labels(db, ["taxonomy_era", "issue_src"]),
        states=data_access.state_summary(db),
        year_response=data_access.cube(db, ["year", "company_response_std"]),
        era_response=data_access.era_cross_tab(db, "company_response_std"),
        year_timely=data_access.cube(db, ["year"], [*timely, *interval]),
        company_year=data_access.company_volumes(db, by_year=True),
        channel_issue_group=data_access.cube(db, ["submitted_via", "issue_group_std"]),
        issue_group_tags=data_access.cube(
            db, ["issue_group_std"], ["complaints", "tag_older_american", "tag_servicemember"]
        ),
    )


# ------------------------------------------------------------------ periods
@dataclass(frozen=True)
class Periods:
    """Which months and years of the data are complete."""

    first_month: str
    last_month: str
    partial_month: str | None
    last_complete_month: str | None
    complete_years: tuple[int, ...]
    partial_years: tuple[int, ...]
    latest_date_received: date | None

    @property
    def last_complete_year(self) -> int | None:
        """Latest calendar year with twelve complete months, if any."""
        return self.complete_years[-1] if self.complete_years else None

    @property
    def first_complete_year(self) -> int | None:
        """Earliest calendar year with twelve complete months, if any."""
        return self.complete_years[0] if self.complete_years else None


def derive_periods(months: Sequence[str], latest_date_received: date | None) -> Periods:
    """Classify months and years as complete or partial.

    The latest month is partial when ``latest_date_received`` is not the last
    day of that month (unknown date: assumed complete). A year is complete
    when all twelve of its months are present and complete.
    """
    ordered = sorted({str(month) for month in months})
    if not ordered:
        raise ValueError("the dataset has no month")
    last = ordered[-1]
    partial: str | None = None
    if latest_date_received is not None and f"{latest_date_received:%Y-%m}" == last:
        days_in_month = calendar.monthrange(latest_date_received.year, latest_date_received.month)[1]
        if latest_date_received.day < days_in_month:
            partial = last
    complete_months = [month for month in ordered if month != partial]
    by_year: dict[int, set[str]] = {}
    for month in complete_months:
        by_year.setdefault(int(month[:4]), set()).add(month[5:])
    years = sorted({int(month[:4]) for month in ordered})
    complete_years = tuple(year for year in years if len(by_year.get(year, ())) == 12)
    return Periods(
        first_month=ordered[0],
        last_month=last,
        partial_month=partial,
        last_complete_month=complete_months[-1] if complete_months else None,
        complete_years=complete_years,
        partial_years=tuple(year for year in years if year not in complete_years),
        latest_date_received=latest_date_received,
    )


# ------------------------------------------------------------------ results
@dataclass
class QuestionResult:
    """Tables (name to frame) and key numbers of one question."""

    key: str
    tables: dict[str, pd.DataFrame]
    numbers: dict[str, Any]
    checks: list[dict[str, Any]] = field(default_factory=list)


def _check(name: str, observed: int, expected: int) -> dict[str, Any]:
    return {
        "name": name,
        "observed": int(observed),
        "expected": int(expected),
        "ok": int(observed) == int(expected),
    }


def _records(
    frame: pd.DataFrame, columns: Sequence[str] | None = None, limit: int | None = None
) -> list[dict[str, Any]]:
    """Return rows of ``frame`` as JSON-ready dictionaries."""
    selected = frame if columns is None else frame[list(columns)]
    if limit is not None:
        selected = selected.head(limit)
    return [{key: jsonable(value) for key, value in row.items()} for row in selected.to_dict("records")]


def jsonable(value: Any) -> Any:
    """Convert numpy / pandas scalars, dates and NaN to JSON-ready values."""
    if isinstance(value, dict):
        return {str(key): jsonable(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [jsonable(item) for item in value]
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, bool | np.bool_):
        return bool(value)
    if isinstance(value, np.integer):
        return int(value)
    if isinstance(value, float | np.floating):
        return None if np.isnan(value) else round(float(value), 6)
    if isinstance(value, datetime | date | pd.Timestamp):
        return value.isoformat()
    return value


def _year_flags(frame: pd.DataFrame, periods: Periods) -> pd.DataFrame:
    """Return ``frame`` with ``is_partial_year`` (True for years that are not complete)."""
    result = frame.copy()
    result["is_partial_year"] = ~result["year"].isin(periods.complete_years)
    return result


def _year_total(frame: pd.DataFrame, year: int | None) -> int:
    return 0 if year is None else metrics.complaint_count(frame[frame["year"] == year])


# ----------------------------------------------------------------------- Q1
def analyse_q1(monthly_sub_product: pd.DataFrame, periods: Periods, curated_rows: int) -> QuestionResult:
    """Monthly volume, its changes, and the split by sub-product.

    Input: ``year_month`` x ``sub_product_std`` with ``complaints``. The
    partial latest month is kept in the tables (``is_partial_month``) and left
    out of the changes and the trailing mean.

    The monthly series covers every calendar month from ``periods.first_month``
    to ``periods.last_month``: a month without any row counts zero complaints.
    The full dataset has no such month, but a filtered selection (one small
    state, one channel) has, and the trailing mean and the 12-month windows
    must then span twelve calendar months, not the twelve latest rows.

    A change from the previous year is computed between two complete years
    only: a year compared with, or to, an incomplete one gets no change.
    """
    by_month = monthly_sub_product.groupby("year_month", as_index=False)["complaints"].sum()
    calendar_months = pd.period_range(periods.first_month, periods.last_month, freq="M").strftime("%Y-%m")
    by_month = (
        by_month.set_index("year_month")
        .reindex(calendar_months, fill_value=0)
        .rename_axis("year_month")
        .reset_index()
    )
    by_month["is_partial_month"] = by_month["year_month"] == periods.partial_month
    complete = by_month[~by_month["is_partial_month"]]
    changes = metrics.add_period_changes(complete[["year_month", "complaints"]])
    changes["trailing_12m_mean"] = changes["complaints"].rolling(12, min_periods=12).mean()
    monthly = by_month.merge(changes.drop(columns="complaints"), on="year_month", how="left")
    monthly = monthly[
        [
            "year_month",
            "complaints",
            "is_partial_month",
            "previous_month",
            "mom_change",
            "previous_year",
            "yoy_change",
            "trailing_12m_mean",
        ]
    ].sort_values("year_month", ignore_index=True)

    split = metrics.add_share(monthly_sub_product, within="year_month", name="share_of_month")
    split["is_partial_month"] = split["year_month"] == periods.partial_month
    split = split.sort_values(["year_month", "sub_product_std"], ignore_index=True)

    with_year = monthly_sub_product.assign(year=monthly_sub_product["year_month"].str[:4].astype(int))
    annual = with_year.groupby(["year", "sub_product_std"], as_index=False)["complaints"].sum()
    annual = _year_flags(metrics.add_share(annual, within="year", name="share_of_year"), periods)
    annual_total = _year_flags(with_year.groupby("year", as_index=False)["complaints"].sum(), periods)
    annual_total["change_from_previous_year"] = [
        metrics.relative_change(current, previous)
        for current, previous in zip(
            annual_total["complaints"], annual_total["complaints"].shift(1), strict=True
        )
    ]
    partial_year = annual_total["is_partial_year"]
    after_partial = partial_year.shift(1, fill_value=False)
    annual_total.loc[partial_year | after_partial, "change_from_previous_year"] = np.nan
    annual_total["months_in_data"] = annual_total["year"].map(
        with_year.groupby("year")["year_month"].nunique()
    )

    overall = monthly_sub_product.groupby("sub_product_std", as_index=False)["complaints"].sum()
    overall = metrics.add_share(overall, name="share_of_total").sort_values(
        "complaints", ascending=False, ignore_index=True
    )

    total = metrics.complaint_count(monthly)
    peak = complete.loc[complete["complaints"].idxmax()] if len(complete) else None
    first_year, last_year = periods.first_complete_year, periods.last_complete_year
    trailing = changes.tail(12)
    previous_window = changes.iloc[-24:-12] if len(changes) >= 24 else changes.iloc[0:0]
    complete_years = annual_total[~annual_total["is_partial_year"]]
    peak_year = complete_years.loc[complete_years["complaints"].idxmax()] if len(complete_years) else None
    partial_row = monthly[monthly["is_partial_month"]]

    def sub_shares(year: int | None) -> list[dict[str, Any]]:
        rows = annual[annual["year"] == year].sort_values("complaints", ascending=False)
        return _records(rows, ["sub_product_std", "complaints", "share_of_year"])

    numbers: dict[str, Any] = {
        "total_complaints": total,
        "months_in_data": len(monthly),
        "first_month": periods.first_month,
        "last_complete_month": periods.last_complete_month,
        "partial_month": (
            None
            if partial_row.empty
            else {
                "year_month": periods.partial_month,
                "complaints": int(partial_row["complaints"].iloc[0]),
                "received_through": periods.latest_date_received,
            }
        ),
        "peak_month": None
        if peak is None
        else {"year_month": peak["year_month"], "complaints": int(peak["complaints"])},
        "first_complete_year": None
        if first_year is None
        else {"year": first_year, "complaints": _year_total(annual_total, first_year)},
        "last_complete_year": None
        if last_year is None
        else {"year": last_year, "complaints": _year_total(annual_total, last_year)},
        "change_first_to_last_complete_year": metrics.relative_change(
            _year_total(annual_total, last_year) if last_year else None,
            _year_total(annual_total, first_year) if first_year else None,
        ),
        "peak_complete_year": None
        if peak_year is None
        else {"year": int(peak_year["year"]), "complaints": int(peak_year["complaints"])},
        "latest_12_complete_months": (
            None
            if len(trailing) < 12
            else {
                "from": trailing["year_month"].iloc[0],
                "to": trailing["year_month"].iloc[-1],
                "complaints": int(trailing["complaints"].sum()),
                "previous_12_months": int(previous_window["complaints"].sum())
                if len(previous_window) == 12
                else None,
                "change": metrics.relative_change(
                    int(trailing["complaints"].sum()),
                    int(previous_window["complaints"].sum()) if len(previous_window) == 12 else None,
                ),
            }
        ),
        "annual_totals": _records(annual_total),
        "sub_products_overall": _records(overall),
        "sub_products_first_complete_year": sub_shares(first_year),
        "sub_products_last_complete_year": sub_shares(last_year),
    }
    return QuestionResult(
        key="q1",
        tables={
            "q1_monthly_volume": monthly,
            "q1_monthly_by_sub_product": split,
            "q1_annual_by_sub_product": annual,
            "q1_annual_total": annual_total,
            "q1_sub_product_overall": overall,
        },
        numbers=numbers,
        checks=[
            _check("q1_monthly_volume sums to curated rows", total, curated_rows),
            _check(
                "q1_annual_by_sub_product sums to curated rows", metrics.complaint_count(annual), curated_rows
            ),
        ],
    )


# ----------------------------------------------------------------------- Q2
def analyse_q2(
    year_issue_group: pd.DataFrame,
    era_issue_group: pd.DataFrame,
    era_source_issue: pd.DataFrame,
    periods: Periods,
    curated_rows: int,
) -> QuestionResult:
    """Issue-group mix overall, per taxonomy era and per year, plus the top source issues per era."""
    overall = year_issue_group.groupby("issue_group_std", as_index=False)["complaints"].sum()
    overall = metrics.add_share(overall, name="share_of_total").sort_values(
        "complaints", ascending=False, ignore_index=True
    )
    by_year = _year_flags(metrics.add_share(year_issue_group, within="year", name="share_of_year"), periods)
    by_year = by_year.sort_values(["year", "issue_group_std"], ignore_index=True)

    by_era = metrics.add_share(
        era_issue_group[["taxonomy_era", "issue_group_std", "complaints"]],
        within="taxonomy_era",
        name="share_of_era",
    )
    wide = by_era.pivot_table(
        index="issue_group_std", columns="taxonomy_era", values="share_of_era", aggfunc="sum"
    )
    wide = wide.reindex(columns=[ERA_LEGACY, ERA_CURRENT]).fillna(0.0)
    change = ((wide[ERA_CURRENT] - wide[ERA_LEGACY]) * 100).rename("change_pp_current_minus_legacy")
    by_era = by_era.merge(change.reset_index(), on="issue_group_std", how="left")
    by_era = by_era.sort_values(["taxonomy_era", "complaints"], ascending=[False, False], ignore_index=True)

    era_span = (
        era_issue_group.groupby("taxonomy_era")
        .agg(
            complaints=("complaints", "sum"),
            first=("first_date_received", "min"),
            last=("last_date_received", "max"),
        )
        .reset_index()
    )
    source = metrics.add_share(era_source_issue, within="taxonomy_era", name="share_of_era")
    source = source.sort_values(["taxonomy_era", "complaints"], ascending=[False, False])
    source["position_in_era"] = source.groupby("taxonomy_era").cumcount() + 1
    top_source = source[source["position_in_era"] <= 10].reset_index(drop=True)

    era_per_group = era_issue_group.groupby("issue_group_std")["complaints"].sum()
    cube_per_group = overall.set_index("issue_group_std")["complaints"]
    groups_agree = era_per_group.sort_index().to_dict() == cube_per_group.sort_index().to_dict()

    movers = change.reindex(change.abs().sort_values(ascending=False).index)
    numbers: dict[str, Any] = {
        "issue_groups_overall": _records(overall),
        "largest_group": _records(overall, limit=1)[0] if len(overall) else None,
        "eras": _records(era_span),
        "issue_groups_by_era": {
            era: _records(
                by_era[by_era["taxonomy_era"] == era], ["issue_group_std", "complaints", "share_of_era"]
            )
            for era in (ERA_LEGACY, ERA_CURRENT)
        },
        "share_change_pp_current_minus_legacy": {name: float(value) for name, value in movers.items()},
        "top_source_issues_by_era": {
            era: _records(
                top_source[top_source["taxonomy_era"] == era], ["issue_src", "complaints", "share_of_era"], 5
            )
            for era in (ERA_LEGACY, ERA_CURRENT)
        },
        "distinct_source_issues_by_era": {
            str(era): int(count)
            for era, count in source.groupby("taxonomy_era")["issue_src"].nunique(dropna=False).items()
        },
        "issue_groups_last_complete_year": _records(
            by_year[by_year["year"] == periods.last_complete_year].sort_values("complaints", ascending=False),
            ["issue_group_std", "complaints", "share_of_year"],
        ),
        "issue_groups_first_complete_year": _records(
            by_year[by_year["year"] == periods.first_complete_year].sort_values(
                "complaints", ascending=False
            ),
            ["issue_group_std", "complaints", "share_of_year"],
        ),
    }
    return QuestionResult(
        key="q2",
        tables={
            "q2_issue_group_overall": overall,
            "q2_issue_group_by_era": by_era,
            "q2_issue_group_by_year": by_year,
            "q2_top_source_issues_by_era": top_source,
        },
        numbers=numbers,
        checks=[
            _check(
                "q2_issue_group_overall sums to curated rows", metrics.complaint_count(overall), curated_rows
            ),
            _check(
                "q2_issue_group_by_era sums to curated rows", metrics.complaint_count(by_era), curated_rows
            ),
            _check(
                "q2 source issues by era sum to curated rows", metrics.complaint_count(source), curated_rows
            ),
            _check("q2 era cross-tab equals the cube per issue group", int(groups_agree), 1),
        ],
    )


# ----------------------------------------------------------------------- Q3
def _spearman(first: pd.Series, second: pd.Series) -> float | None:
    """Spearman rank correlation without SciPy (Pearson correlation of the ranks)."""
    if len(first) < 3:
        return None
    value = first.rank().corr(second.rank())
    return None if pd.isna(value) else float(value)


def analyse_q3(states: pd.DataFrame, periods: Periods, curated_rows: int) -> QuestionResult:
    """States by count and by complaints per 100,000 residents.

    Headline year: the latest complete calendar year. The pooled table sums
    complaints and resident-years over the last ``POOLED_YEARS`` complete
    years (an average annual rate, steadier for small states).
    """
    frame = metrics.add_per_100k(states.drop(columns=["complaints_per_100k"], errors="ignore"))
    year = periods.last_complete_year if periods.last_complete_year is not None else int(frame["year"].max())
    in_year = frame[frame["year"] == year]
    year_total = metrics.complaint_count(in_year)

    def ranked(rows: pd.DataFrame, share_total: int) -> pd.DataFrame:
        table = rows[rows["population"].notna() & rows["state"].notna()].copy()
        table["share_of_all_complaints"] = table["complaints"] / share_total if share_total else np.nan
        table["position_by_count"] = table["complaints"].rank(ascending=False, method="min").astype(int)
        table["position_by_rate"] = (
            table["complaints_per_100k"].rank(ascending=False, method="min").astype(int)
        )
        table["position_shift"] = table["position_by_count"] - table["position_by_rate"]
        return table.sort_values(["complaints_per_100k", "state"], ascending=[False, True], ignore_index=True)

    headline = ranked(in_year, year_total)
    headline = headline[
        [
            "state",
            "year",
            "complaints",
            "share_of_all_complaints",
            "population",
            "population_year",
            "complaints_per_100k",
            "position_by_count",
            "position_by_rate",
            "position_shift",
        ]
    ].copy()
    # Whole numbers are saved as integers: a float would be written as 1.13027e+07 in the CSV.
    for name in ("population", "population_year"):
        if headline[name].notna().all():
            headline[name] = headline[name].round().astype("int64")
    pooled_years = [y for y in periods.complete_years if y <= year][-POOLED_YEARS:] or [year]
    pooled_rows = frame[frame["year"].isin(pooled_years)]
    pooled = (
        pooled_rows[pooled_rows["population"].notna() & pooled_rows["state"].notna()]
        .groupby("state", as_index=False)
        .agg(complaints=("complaints", "sum"), population=("population", "sum"))
    )
    pooled = metrics.add_per_100k(pooled, name="complaints_per_100k_per_year")
    pooled = pooled.rename(columns={"population": "resident_years"})
    pooled["resident_years"] = pooled["resident_years"].round().astype("int64")
    pooled.insert(1, "years", f"{pooled_years[0]}-{pooled_years[-1]}")
    pooled["position_by_count"] = pooled["complaints"].rank(ascending=False, method="min").astype(int)
    pooled["position_by_rate"] = (
        pooled["complaints_per_100k_per_year"].rank(ascending=False, method="min").astype(int)
    )
    pooled = pooled.sort_values(
        ["complaints_per_100k_per_year", "state"], ascending=[False, True], ignore_index=True
    )

    coverage = frame.assign(
        coverage=np.select(
            [frame["state"].isna(), frame["population"].isna()],
            ["state missing or invalid", "state without a Census estimate"],
            default="state with a Census estimate",
        )
    )
    coverage = coverage.groupby(["year", "coverage"], as_index=False)["complaints"].sum()
    coverage = _year_flags(metrics.add_share(coverage, within="year", name="share_of_year"), periods)

    def coverage_count(label: str) -> int:
        rows = coverage[(coverage["year"] == year) & (coverage["coverage"] == label)]
        return metrics.complaint_count(rows)

    national = metrics.complaints_per_100k(headline["complaints"].sum(), headline["population"].sum())
    by_rate = headline.sort_values("complaints_per_100k", ascending=False)
    by_count = headline.sort_values("complaints", ascending=False)
    columns = [
        "state",
        "complaints",
        "share_of_all_complaints",
        "complaints_per_100k",
        "position_by_count",
        "position_by_rate",
    ]
    shift = headline.reindex(headline["position_shift"].abs().sort_values(ascending=False).index)
    top_count_set = set(by_count["state"].head(10))
    top_rate_set = set(by_rate["state"].head(10))
    numbers: dict[str, Any] = {
        "headline_year": year,
        "complaints_in_year": year_total,
        "areas_with_rate": len(headline),
        "national_rate_per_100k": national,
        "median_state_rate_per_100k": float(headline["complaints_per_100k"].median())
        if len(headline)
        else None,
        "top_by_count": _records(by_count, columns, 5),
        "top_by_rate": _records(by_rate, columns, 5),
        "bottom_by_rate": _records(by_rate.tail(5).iloc[::-1], columns),
        "top5_count_share": metrics.share_of_total(by_count["complaints"].head(5).sum(), year_total),
        "largest_position_shifts": _records(shift, [*columns, "position_shift"], 6),
        "top10_overlap": len(top_count_set & top_rate_set),
        "spearman_count_vs_rate": _spearman(headline["complaints"], headline["complaints_per_100k"]),
        "max_to_min_rate_ratio": metrics.safe_ratio(
            headline["complaints_per_100k"].max() if len(headline) else None,
            headline["complaints_per_100k"].min() if len(headline) else None,
        ),
        "complaints_state_missing": coverage_count("state missing or invalid"),
        "complaints_no_census_estimate": coverage_count("state without a Census estimate"),
        "pooled_years": pooled_years,
        "pooled_top_by_rate": _records(
            pooled,
            ["state", "complaints", "complaints_per_100k_per_year", "position_by_count", "position_by_rate"],
            5,
        ),
        "all_years_state_missing": metrics.complaint_count(frame[frame["state"].isna()]),
    }
    return QuestionResult(
        key="q3",
        tables={
            f"q3_state_rates_{year}": headline,
            "q3_state_rates_pooled": pooled,
            "q3_state_coverage_by_year": coverage,
        },
        numbers=numbers,
        checks=[
            _check("q3 state summary sums to curated rows", metrics.complaint_count(frame), curated_rows),
            _check(
                "q3_state_coverage_by_year sums to curated rows",
                metrics.complaint_count(coverage),
                curated_rows,
            ),
        ],
    )


# ----------------------------------------------------------------------- Q4
def analyse_q4(
    year_response: pd.DataFrame,
    era_response: pd.DataFrame,
    year_timely: pd.DataFrame,
    periods: Periods,
    curated_rows: int,
) -> QuestionResult:
    """Response-category distribution and the timely-response share (no company is named)."""
    overall = metrics.response_category_shares(year_response, name="share_of_total")
    overall = overall.sort_values("complaints", ascending=False, ignore_index=True)
    by_year = _year_flags(
        metrics.response_category_shares(year_response, within="year", name="share_of_year"), periods
    )
    by_era = metrics.response_category_shares(
        era_response[["taxonomy_era", "company_response_std", "complaints"]],
        within="taxonomy_era",
        name="share_of_era",
    ).sort_values(["taxonomy_era", "complaints"], ascending=[False, False], ignore_index=True)

    timely = metrics.add_mean_referral_interval(metrics.add_timely_share(year_timely))
    timely["timely_excluded_share"] = timely["timely_invalid"] / timely["complaints"].where(
        timely["complaints"] > 0
    )
    timely = _year_flags(timely.sort_values("year", ignore_index=True), periods)
    totals = year_timely.drop(columns="year").sum()

    def year_row(year: int | None) -> dict[str, Any] | None:
        rows = timely[timely["year"] == year]
        columns = [
            "year",
            "complaints",
            "timely_yes",
            "timely_no",
            "timely_invalid",
            "timely_share",
            "mean_days_to_referral",
        ]
        return _records(rows, columns)[0] if len(rows) else None

    complete = timely[~timely["is_partial_year"] & timely["timely_share"].notna()]
    relief = {"Closed with monetary relief", "Closed with non-monetary relief", "Closed (legacy, relief)"}

    def relief_share(rows: pd.DataFrame) -> float | None:
        return metrics.share_of_total(
            rows.loc[rows["company_response_std"].isin(relief), "complaints"].sum(), rows["complaints"].sum()
        )

    def category_share_by_year(category: str) -> list[dict[str, Any]]:
        rows = by_year[(by_year["company_response_std"] == category) & ~by_year["is_partial_year"]]
        return _records(rows, ["year", "complaints", "share_of_year"])

    latest_year = int(by_year["year"].max()) if len(by_year) else None
    numbers: dict[str, Any] = {
        "responses_overall": _records(overall),
        "responses_by_era": {
            era: _records(
                by_era[by_era["taxonomy_era"] == era], ["company_response_std", "complaints", "share_of_era"]
            )
            for era in (ERA_LEGACY, ERA_CURRENT)
        },
        "relief_share_overall": relief_share(overall),
        "relief_share_by_era": {
            era: relief_share(by_era[by_era["taxonomy_era"] == era]) for era in (ERA_LEGACY, ERA_CURRENT)
        },
        "monetary_relief_by_complete_year": category_share_by_year("Closed with monetary relief"),
        "explanation_by_complete_year": category_share_by_year("Closed with explanation"),
        "in_progress": metrics.complaint_count(overall[overall["company_response_std"] == "In progress"]),
        "in_progress_latest_year": {
            "year": latest_year,
            "complaints": metrics.complaint_count(
                by_year[(by_year["company_response_std"] == "In progress") & (by_year["year"] == latest_year)]
            ),
        },
        "timely_overall": {
            "timely_yes": int(totals["timely_yes"]),
            "timely_no": int(totals["timely_no"]),
            "timely_invalid": int(totals["timely_invalid"]),
            "timely_share": metrics.timely_response_share(totals["timely_yes"], totals["timely_no"]),
        },
        "timely_first_complete_year": year_row(periods.first_complete_year),
        "timely_last_complete_year": year_row(periods.last_complete_year),
        "timely_lowest_complete_year": None
        if complete.empty
        else year_row(int(complete.loc[complete["timely_share"].idxmin(), "year"])),
        "timely_highest_complete_year": None
        if complete.empty
        else year_row(int(complete.loc[complete["timely_share"].idxmax(), "year"])),
        "referral_interval_overall": {
            "mean_days": metrics.mean_referral_interval(totals["interval_sum_days"], totals["interval_n"]),
            "interval_n": int(totals["interval_n"]),
            "interval_negative": int(totals["interval_negative"]),
            "interval_missing": int(totals["interval_missing"]),
        },
    }
    timely_parts = int(totals["timely_yes"] + totals["timely_no"] + totals["timely_invalid"])
    return QuestionResult(
        key="q4",
        tables={
            "q4_response_overall": overall,
            "q4_response_by_era": by_era,
            "q4_response_by_year": by_year,
            "q4_timely_and_referral_by_year": timely,
        },
        numbers=numbers,
        checks=[
            _check(
                "q4_response_overall sums to curated rows", metrics.complaint_count(overall), curated_rows
            ),
            _check("q4_response_by_era sums to curated rows", metrics.complaint_count(by_era), curated_rows),
            _check("q4 timely yes + no + invalid equals curated rows", timely_parts, curated_rows),
        ],
    )


# ----------------------------------------------------------------------- Q5
def _mix_against_overall(frame: pd.DataFrame, segment: str, overall: pd.DataFrame) -> pd.DataFrame:
    """Return shares within ``segment`` with the difference from the overall mix (percentage points)."""
    mix = metrics.add_share(frame, within=segment, name="share_within_segment")
    mix = mix.merge(overall[["issue_group_std", "share_of_total"]], on="issue_group_std", how="left")
    mix = mix.rename(columns={"share_of_total": "share_all_complaints"})
    mix["difference_pp"] = (mix["share_within_segment"] - mix["share_all_complaints"]) * 100
    mix["segment_complaints"] = mix.groupby(segment, dropna=False)["complaints"].transform("sum")
    mix["small_base"] = mix["segment_complaints"] < SMALL_BASE
    return mix


def _dissimilarities(mix: pd.DataFrame, segment: str, overall: pd.DataFrame) -> pd.DataFrame:
    """Return one row per segment: complaints, share of all complaints, dissimilarity from the overall mix."""
    groups = list(overall["issue_group_std"])
    reference = overall.set_index("issue_group_std")["share_of_total"].reindex(groups)
    total = overall["complaints"].sum()
    rows = []
    for key, members in mix.groupby(segment, dropna=False):
        shares = members.set_index("issue_group_std")["share_within_segment"].reindex(groups)
        complaints = int(members["complaints"].sum())
        rows.append(
            {
                segment: key,
                "complaints": complaints,
                "share_of_all_complaints": metrics.share_of_total(complaints, total),
                "dissimilarity_from_overall_mix": metrics.dissimilarity_index(shares, reference),
                "small_base": complaints < SMALL_BASE,
            }
        )
    return pd.DataFrame(rows).sort_values("complaints", ascending=False, ignore_index=True)


def analyse_q5(
    company_year: pd.DataFrame,
    channel_issue_group: pd.DataFrame,
    issue_group_tags: pd.DataFrame,
    periods: Periods,
    curated_rows: int,
) -> QuestionResult:
    """Concentration of complaint volume among company labels; issue mix by channel and by tag.

    Company figures are shares of volume (``metrics.VOLUME_SHARE_CAVEAT``),
    never a quality ranking.
    """
    companies = company_year.groupby("company", as_index=False, dropna=False)["complaints"].sum()
    companies = metrics.add_share(companies, name="share_of_complaints")
    companies = companies.sort_values(["complaints", "company"], ascending=[False, True], ignore_index=True)
    companies["cumulative_share"] = companies["share_of_complaints"].cumsum()
    top_companies = companies.head(TOP_COMPANIES).copy()
    top_companies.insert(0, "position_by_volume", range(1, len(top_companies) + 1))
    top_companies["caveat"] = metrics.VOLUME_SHARE_CAVEAT

    overall_concentration = metrics.concentration_summary(companies["complaints"], CONCENTRATION_TOP)
    by_year = _year_flags(
        metrics.concentration_by_group(company_year, "year", top=CONCENTRATION_TOP), periods
    )
    curve_points = sorted({1, 2, 3, 5, 10, 20, 50, 100, 200, 500, 1000, len(companies)})
    curve = pd.DataFrame(
        {
            "largest_n_companies": [n for n in curve_points if 1 <= n <= len(companies)],
        }
    )
    curve["share_of_complaints"] = [
        metrics.top_n_share(companies["complaints"], n) for n in curve["largest_n_companies"]
    ]
    half = int((companies["cumulative_share"] < 0.5).sum()) + 1 if len(companies) else None
    one_complaint = int((companies["complaints"] == 1).sum())

    overall_mix = issue_group_tags[["issue_group_std", "complaints"]].copy()
    overall_mix = metrics.add_share(overall_mix, name="share_of_total")
    channel_mix = _mix_against_overall(channel_issue_group, "submitted_via", overall_mix)
    channel_mix = channel_mix.sort_values(
        ["segment_complaints", "submitted_via", "complaints"],
        ascending=[False, True, False],
        ignore_index=True,
    )
    channels = _dissimilarities(channel_mix, "submitted_via", overall_mix)

    segments = {
        "All complaints": "complaints",
        "Older American tag": "tag_older_american",
        "Servicemember tag": "tag_servicemember",
    }
    long = pd.concat(
        [
            issue_group_tags[["issue_group_std", column]]
            .rename(columns={column: "complaints"})
            .assign(segment=name)
            for name, column in segments.items()
        ],
        ignore_index=True,
    )[["segment", "issue_group_std", "complaints"]]
    tag_mix = _mix_against_overall(long, "segment", overall_mix)
    tags = _dissimilarities(tag_mix, "segment", overall_mix)

    def largest_differences(mix: pd.DataFrame, segment: str, key: str) -> list[dict[str, Any]]:
        rows = mix[mix[segment] == key]
        rows = rows.reindex(rows["difference_pp"].abs().sort_values(ascending=False).index)
        return _records(
            rows,
            [
                "issue_group_std",
                "complaints",
                "share_within_segment",
                "share_all_complaints",
                "difference_pp",
            ],
            3,
        )

    last_year, first_year = periods.last_complete_year, periods.first_complete_year
    numbers: dict[str, Any] = {
        "concentration_overall": overall_concentration,
        "companies_for_half_of_volume": half,
        "companies_with_one_complaint": one_complaint,
        "concentration_first_complete_year": _records(by_year[by_year["year"] == first_year]),
        "concentration_last_complete_year": _records(by_year[by_year["year"] == last_year]),
        "top_companies_by_volume": _records(
            top_companies,
            ["position_by_volume", "company", "complaints", "share_of_complaints", "cumulative_share"],
        ),
        "channels": _records(channels),
        "tags": _records(tags),
        "tag_largest_differences": {
            name: largest_differences(tag_mix, "segment", name) for name in list(segments)[1:]
        },
        "channel_largest_differences": {
            str(name): largest_differences(channel_mix, "submitted_via", name)
            for name in channels.loc[~channels["small_base"], "submitted_via"]
        },
        "caveat": metrics.CONCENTRATION_CAVEAT,
    }
    return QuestionResult(
        key="q5",
        tables={
            "q5_concentration_by_year": by_year,
            "q5_concentration_curve": curve,
            "q5_top_companies_by_volume": top_companies,
            "q5_issue_mix_by_channel": channel_mix,
            "q5_channel_summary": channels,
            "q5_issue_mix_by_tag": tag_mix,
            "q5_tag_summary": tags,
        },
        numbers=numbers,
        checks=[
            _check(
                "q5 company volumes sum to curated rows", metrics.complaint_count(companies), curated_rows
            ),
            _check(
                "q5_issue_mix_by_channel sums to curated rows",
                metrics.complaint_count(channel_mix),
                curated_rows,
            ),
            _check(
                "q5 overall issue mix sums to curated rows",
                metrics.complaint_count(overall_mix),
                curated_rows,
            ),
        ],
    )


# ------------------------------------------------------------- orchestration
@dataclass
class AnalysisResult:
    """Everything computed by one run of the analysis."""

    vintage: DataVintage
    periods: Periods
    questions: dict[str, QuestionResult]
    checks: list[dict[str, Any]]

    @property
    def reconciled(self) -> bool:
        """True when every reconciliation check passed."""
        return all(check["ok"] for check in self.checks)


def analyse(inputs: AnalysisInputs) -> AnalysisResult:
    """Compute the five questions from already-loaded frames (no I/O)."""
    rows = inputs.vintage.curated_rows
    periods = derive_periods(
        list(inputs.monthly_sub_product["year_month"]), inputs.vintage.latest_date_received
    )
    questions = {
        "q1": analyse_q1(inputs.monthly_sub_product, periods, rows),
        "q2": analyse_q2(
            inputs.year_issue_group, inputs.era_issue_group, inputs.era_source_issue, periods, rows
        ),
        "q3": analyse_q3(inputs.states, periods, rows),
        "q4": analyse_q4(inputs.year_response, inputs.era_response, inputs.year_timely, periods, rows),
        "q5": analyse_q5(
            inputs.company_year, inputs.channel_issue_group, inputs.issue_group_tags, periods, rows
        ),
    }
    checks = [
        _check(f"collection {name} sums to curated rows", total, rows)
        for name, total in inputs.collection_totals.items()
    ]
    for question in questions.values():
        checks.extend(question.checks)
    return AnalysisResult(vintage=inputs.vintage, periods=periods, questions=questions, checks=checks)


def write_tables(result: AnalysisResult, out_dir: Path) -> dict[str, str]:
    """Write one tidy CSV per table and return ``{table name: relative path}``."""
    target = out_dir / TABLES_DIR
    target.mkdir(parents=True, exist_ok=True)
    written: dict[str, str] = {}
    for question in result.questions.values():
        for name, frame in question.tables.items():
            path = target / f"{name}.csv"
            frame.to_csv(path, index=False, lineterminator="\n", float_format="%.6g", encoding="utf-8")
            written[name] = path.relative_to(out_dir).as_posix()
    return written


def build_summary(result: AnalysisResult, files: dict[str, Any]) -> dict[str, Any]:
    """Return the machine-readable summary (data vintage, key numbers, checks, files)."""
    periods = result.periods
    return jsonable(
        {
            "generated_at": datetime.now(UTC).replace(microsecond=0),
            "generator": "python -m analytics.analysis",
            "data_vintage": result.vintage.as_json(),
            "periods": {
                "first_month": periods.first_month,
                "last_month": periods.last_month,
                "partial_month": periods.partial_month,
                "last_complete_month": periods.last_complete_month,
                "complete_years": list(periods.complete_years),
                "partial_years": list(periods.partial_years),
                "taxonomy_change_month": TAXONOMY_CHANGE_MONTH,
            },
            "dashboard_questions": list(DASHBOARD_QUESTIONS),
            "questions": {
                key: {"title": QUESTION_TITLES[key], "numbers": question.numbers}
                for key, question in result.questions.items()
            },
            "reconciliation": {"all_passed": result.reconciled, "checks": result.checks},
            "caveats": {
                "not_a_sample": metrics.NOT_A_SAMPLE_CAVEAT,
                "volume_share": metrics.VOLUME_SHARE_CAVEAT,
                "concentration": metrics.CONCENTRATION_CAVEAT,
                "population_rate": metrics.POPULATION_RATE_CAVEAT,
                "referral_interval": metrics.REFERRAL_INTERVAL_CAVEAT,
                "timely": metrics.TIMELY_CAVEAT,
                "taxonomy": (
                    "The harmonised issue groups and sub-products are the team's analytical judgement "
                    "(config/taxonomy_mapping.yaml), not a CFPB "
                    "crosswalk; the taxonomy changed in April 2017."
                ),
            },
            "files": files,
        }
    )


def oversized_files(out_dir: Path, limit: int = MAX_OUTPUT_BYTES) -> list[str]:
    """Return the files under ``out_dir`` that exceed ``limit`` bytes."""
    return sorted(
        path.relative_to(out_dir).as_posix()
        for path in out_dir.rglob("*")
        if path.is_file() and path.stat().st_size > limit
    )


def run(
    db: Database[MongoDocument],
    out_dir: Path = DEFAULT_OUTPUT_DIR,
    *,
    figures: bool = True,
    log: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Run the whole analysis against ``db`` and write the saved outputs to ``out_dir``.

    Returns the summary that was written to ``summary.json``. Raises
    :class:`ReconciliationError` before anything is written when a table does
    not reconcile with the curated row count.
    """
    from analytics import report  # imported here: report imports this module

    say = log or (lambda message: None)
    out_dir.mkdir(parents=True, exist_ok=True)
    say("reading aggregates from MongoDB")
    result = analyse(load_inputs(db))
    failed = [check for check in result.checks if not check["ok"]]
    if failed:
        raise ReconciliationError(json.dumps(failed))
    files: dict[str, Any] = {"tables": write_tables(result, out_dir)}
    say(f"wrote {len(files['tables'])} tables")
    if figures:
        from analytics import charts  # matplotlib and plotly are only needed here

        files["figures"] = charts.write_static_figures(result, out_dir / FIGURES_DIR, out_dir)
        files["interactive"] = charts.write_interactive_figures(result, out_dir / INTERACTIVE_DIR, out_dir)
        say(f"wrote {len(files['figures'])} PNG and {len(files['interactive'])} HTML figures")
    else:
        files["figures"], files["interactive"] = {}, {}
    files["report"] = REPORT_NAME
    (out_dir / REPORT_NAME).write_text(report.render_report(result, files), encoding="utf-8", newline="\n")
    summary = build_summary(result, files)
    (out_dir / SUMMARY_NAME).write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n"
    )
    too_large = oversized_files(out_dir)
    if too_large:
        raise RuntimeError(f"outputs above {MAX_OUTPUT_BYTES:,} bytes: {', '.join(too_large)}")
    return summary


def main(argv: list[str] | None = None) -> int:
    """Command line entry point; prints a one-line JSON summary."""
    parser = argparse.ArgumentParser(description="Answer the five analytical questions from MongoDB.")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUTPUT_DIR, help="output directory")
    parser.add_argument("--no-figures", action="store_true", help="write tables, summary and report only")
    arguments = parser.parse_args(argv)
    try:
        with mongo_database() as db:
            summary = run(
                db,
                arguments.out,
                figures=not arguments.no_figures,
                log=lambda message: print(message, file=sys.stderr),
            )
    except ReconciliationError as error:
        print(json.dumps({"status": "failed", "error": "reconciliation", "checks": json.loads(str(error))}))
        return 1
    files = summary["files"]
    print(
        json.dumps(
            {
                "status": "success",
                "out": arguments.out.as_posix(),
                "curation_run_id": summary["data_vintage"]["curation_run_id"],
                "curated_rows": summary["data_vintage"]["curated_rows"],
                "latest_date_received": summary["data_vintage"]["latest_date_received"],
                "tables": len(files["tables"]),
                "figures": len(files["figures"]),
                "interactive": len(files["interactive"]),
                "checks_passed": sum(1 for check in summary["reconciliation"]["checks"] if check["ok"]),
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

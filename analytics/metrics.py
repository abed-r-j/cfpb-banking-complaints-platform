"""Common measures of the platform, defined once.

Every function is pure: it takes plain numbers or a pandas ``DataFrame`` /
``Series`` and returns a new value, never touching a database. The analysis
script and the dashboard both import from here, so a figure shown in two
places is computed by the same code.

Conventions
    * A ratio whose denominator is zero, missing or negative is *undefined*:
      scalar functions return ``None``, frame functions return ``NaN``. A
      ratio is never silently reported as 0.
    * Shares are fractions between 0 and 1 (multiply by 100 for a percentage);
      changes are fractions too (0.25 = +25 %). ``hhi`` is on the usual
      0 to 10,000 scale.
    * Frame functions never modify their input.

What these measures are not
    Complaints are not a statistical sample of customers, so none of these is
    an estimate of how often something happens to account holders. Company
    figures are shares of complaint *volume*, never a quality ranking.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from typing import Any

import numpy as np
import pandas as pd

COMPLAINTS = "complaints"
"""Name of the count measure in every aggregate collection."""

VOLUME_SHARE_CAVEAT = (
    "Share of complaint volume, not a quality ranking: a company with more customers receives "
    "more complaints, and the CFPB publishes no customer-count denominator."
)
CONCENTRATION_CAVEAT = (
    "Concentration of complaint volume among company labels. It mostly mirrors the size of the "
    "largest institutions; it is not market concentration and not a measure of company quality."
)
POPULATION_RATE_CAVEAT = (
    "Complaints per 100,000 residents (US Census Bureau estimate). The denominator is resident "
    "population, not the number of bank customers or accounts."
)
REFERRAL_INTERVAL_CAVEAT = (
    "Days between the CFPB receiving a complaint and referring it to the company. This is the "
    "CFPB's own interval, not the time a company took to resolve the complaint."
)
TIMELY_CAVEAT = (
    "Timely = the company responded within the CFPB deadline, as recorded by the CFPB. Complaints "
    "with a missing or invalid flag are left out of the denominator and counted separately."
)
NOT_A_SAMPLE_CAVEAT = (
    "Complaints are submissions to the CFPB, not a statistical sample of customers: volumes "
    "reflect awareness, ease of filing and company size as well as experience."
)

Number = int | float


# ------------------------------------------------------------------ scalars
def _is_missing(value: Any) -> bool:
    """Return True for ``None`` and NaN (including pandas' ``NA``)."""
    if value is None or value is pd.NA:
        return True
    try:
        return bool(math.isnan(value))
    except TypeError:
        return False


def safe_ratio(numerator: Number | None, denominator: Number | None) -> float | None:
    """Return ``numerator / denominator``, or ``None`` when it is undefined.

    Formula: ``numerator / denominator``.
    Denominator: as given; the ratio is undefined when it is missing, zero or
    negative, or when the numerator is missing.
    Caveat: building block of every share and rate below; it exists so that an
    empty group is reported as "no value" rather than as 0.
    """
    if _is_missing(numerator) or _is_missing(denominator) or denominator <= 0:  # type: ignore[operator]
        return None
    return float(numerator) / float(denominator)  # type: ignore[arg-type]


def complaint_count(frame: pd.DataFrame, column: str = COMPLAINTS) -> int:
    """Return the number of complaints in ``frame``.

    Formula: sum of the count column (aggregates are additive counts).
    Denominator: none.
    Caveat: a count of complaints *received by the CFPB*, not of problems
    experienced. An empty frame, a missing column or all-null values give 0.
    """
    if frame.empty or column not in frame.columns:
        return 0
    return int(pd.to_numeric(frame[column], errors="coerce").fillna(0).sum())


def share_of_total(part: Number | None, total: Number | None) -> float | None:
    """Return the share ``part / total`` (0 to 1).

    Formula: ``part / total``.
    Denominator: the total named by the caller (all complaints, the month, the
    year, the era ...); always state which one next to the number.
    Caveat: shares within a group sum to 1, so one share can fall while its
    count rises. ``None`` when the total is zero or missing.
    """
    return safe_ratio(part, total)


def timely_response_share(timely_yes: Number | None, timely_no: Number | None) -> float | None:
    """Return the timely-response share.

    Formula: ``timely_yes / (timely_yes + timely_no)``.
    Denominator: complaints with a valid flag only. Complaints whose flag is
    missing or invalid (``timely_invalid``) are excluded and must be reported
    next to the share.
    Caveat: "timely" is the CFPB deadline, not consumer satisfaction; never
    use it to rank companies.
    """
    if _is_missing(timely_yes) or _is_missing(timely_no):
        return None
    return safe_ratio(timely_yes, timely_yes + timely_no)  # type: ignore[operator]


def mean_referral_interval(interval_sum_days: Number | None, interval_n: Number | None) -> float | None:
    """Return the mean CFPB receipt-to-referral interval in days.

    Formula: ``interval_sum_days / interval_n``.
    Denominator: complaints with a valid interval (``referral_interval_flag =
    ok``); negative intervals and missing referral dates are excluded and
    counted in ``interval_negative`` / ``interval_missing``.
    Caveat: time from CFPB receipt to referral to the company, **not** company
    resolution time. A mean is pulled up by a few very long intervals.
    """
    return safe_ratio(interval_sum_days, interval_n)


def complaints_per_100k(complaints: Number | None, population: Number | None) -> float | None:
    """Return complaints per 100,000 residents.

    Formula: ``complaints * 100,000 / population``.
    Denominator: resident population (US Census Bureau estimate of the year).
    Caveat: residents, not bank customers; unstable for small populations.
    ``None`` where no population figure exists (missing state, military codes,
    most territories).
    """
    ratio = safe_ratio(complaints, population)
    return None if ratio is None else ratio * 100_000


def relative_change(current: Number | None, previous: Number | None) -> float | None:
    """Return the relative change from ``previous`` to ``current``.

    Formula: ``(current - previous) / previous``.
    Denominator: the earlier period's value.
    Caveat: undefined (``None``) when the earlier value is zero or missing;
    very large on small bases. Describes a difference, not its cause.
    """
    if _is_missing(current) or _is_missing(previous):
        return None
    return safe_ratio(current - previous, previous)  # type: ignore[operator]


# ------------------------------------------------------------ concentration
def _positive_volumes(volumes: Iterable[Number | None]) -> np.ndarray:
    """Return the positive, non-missing volumes as a float array."""
    values = np.asarray([float(v) for v in volumes if not _is_missing(v)], dtype=float)
    return values[values > 0]


def top_n_share(volumes: Iterable[Number | None], n: int) -> float | None:
    """Return the share of complaint volume held by the ``n`` largest units.

    Formula: sum of the ``n`` largest volumes / sum of all volumes.
    Denominator: all complaints of the units passed in.
    Caveat: concentration of *complaint volume* (see ``CONCENTRATION_CAVEAT``);
    it mirrors company size and is not a quality measure. ``None`` when there
    is no volume; with fewer than ``n`` units the share is 1.
    """
    if n < 1:
        raise ValueError("n must be at least 1")
    values = _positive_volumes(volumes)
    if values.size == 0:
        return None
    largest = np.sort(values)[::-1][:n]
    return float(largest.sum() / values.sum())


def hhi(volumes: Iterable[Number | None]) -> float | None:
    """Return the Herfindahl-Hirschman index of complaint volume (0 to 10,000).

    Formula: sum over units of (percentage share of volume) squared.
    Denominator: all complaints of the units passed in.
    Caveat: an index of how concentrated *complaint volume* is across company
    labels. It is not a market-concentration figure (complaints are not market
    share) and competition-policy thresholds do not apply. ``None`` when there
    is no volume; 10,000 when one unit holds everything.
    """
    values = _positive_volumes(volumes)
    if values.size == 0:
        return None
    shares = values / values.sum() * 100
    return float(np.square(shares).sum())


def concentration_summary(
    volumes: Iterable[Number | None], top: Sequence[int] = (1, 5, 10, 20)
) -> dict[str, float | int | None]:
    """Return unit count, total volume, top-N shares and HHI in one mapping.

    Keys: ``units`` (units with at least one complaint), ``complaints``,
    ``top_<n>_share`` for every ``n`` in ``top``, ``hhi``.
    Caveat: concentration of complaint volume, not company quality.
    """
    values = _positive_volumes(volumes)
    summary: dict[str, float | int | None] = {"units": int(values.size), "complaints": int(values.sum())}
    for n in top:
        summary[f"top_{n}_share"] = top_n_share(values, n)
    summary["hhi"] = hhi(values)
    return summary


def dissimilarity_index(shares_a: Iterable[Number | None], shares_b: Iterable[Number | None]) -> float | None:
    """Return the dissimilarity between two share distributions (0 to 1).

    Formula: half the sum of absolute differences between paired shares.
    Denominator: none (both inputs are shares over the same categories, in
    the same order, each summing to 1).
    Caveat: 0 = identical mix, 1 = no overlap; it says how different two mixes
    are, not which categories differ or why. Missing shares count as 0;
    ``None`` when the inputs are empty or of different length.
    """
    a = np.asarray([0.0 if _is_missing(v) else float(v) for v in shares_a], dtype=float)
    b = np.asarray([0.0 if _is_missing(v) else float(v) for v in shares_b], dtype=float)
    if a.size == 0 or a.size != b.size:
        return None
    return float(np.abs(a - b).sum() / 2)


# ------------------------------------------------------------------- frames
def _ratio_series(numerator: pd.Series, denominator: pd.Series) -> pd.Series:
    """Return ``numerator / denominator`` with NaN where the denominator is not positive."""
    top = pd.to_numeric(numerator, errors="coerce").astype(float)
    bottom = pd.to_numeric(denominator, errors="coerce").astype(float)
    return top / bottom.where(bottom > 0)


def add_share(
    frame: pd.DataFrame,
    within: str | Sequence[str] | None = None,
    value: str = COMPLAINTS,
    name: str = "share",
) -> pd.DataFrame:
    """Return a copy of ``frame`` with the share of ``value`` in its group total.

    Formula: ``value / sum(value)`` over the rows that share the ``within``
    keys (over the whole frame when ``within`` is ``None``).
    Denominator: the group total; name the column after it
    (``share_of_month``, ``share_of_era`` ...). Null keys form their own group.
    Caveat: NaN when the group total is zero.
    """
    result = frame.copy()
    values = pd.to_numeric(result[value], errors="coerce").fillna(0) if len(result) else result[value]
    if within is None:
        totals = pd.Series(values.sum(), index=result.index, dtype=float)
    else:
        keys = [within] if isinstance(within, str) else list(within)
        totals = values.groupby([result[key] for key in keys], dropna=False).transform("sum")
    result[name] = _ratio_series(values, totals) if len(result) else pd.Series(dtype=float)
    return result


def add_timely_share(
    frame: pd.DataFrame, yes: str = "timely_yes", no: str = "timely_no", name: str = "timely_share"
) -> pd.DataFrame:
    """Return a copy of ``frame`` with the row-wise timely-response share.

    Formula and denominator: see :func:`timely_response_share`
    (``yes / (yes + no)``; missing or invalid flags excluded).
    Caveat: aggregate the counts first, then call this; never average shares.
    """
    result = frame.copy()
    result[name] = _ratio_series(result[yes], result[yes] + result[no])
    return result


def add_mean_referral_interval(
    frame: pd.DataFrame,
    total: str = "interval_sum_days",
    n: str = "interval_n",
    name: str = "mean_days_to_referral",
) -> pd.DataFrame:
    """Return a copy of ``frame`` with the row-wise mean receipt-to-referral interval.

    Formula and denominator: see :func:`mean_referral_interval`.
    Caveat: CFPB receipt-to-referral time, not company resolution time.
    """
    result = frame.copy()
    result[name] = _ratio_series(result[total], result[n])
    return result


def add_per_100k(
    frame: pd.DataFrame,
    value: str = COMPLAINTS,
    population: str = "population",
    name: str = "complaints_per_100k",
) -> pd.DataFrame:
    """Return a copy of ``frame`` with complaints per 100,000 residents.

    Formula and denominator: see :func:`complaints_per_100k`.
    Caveat: residents, not bank customers; NaN without a population figure.
    """
    result = frame.copy()
    result[name] = _ratio_series(result[value], result[population]) * 100_000
    return result


def response_category_shares(
    frame: pd.DataFrame,
    within: str | Sequence[str] | None = None,
    category: str = "company_response_std",
    value: str = COMPLAINTS,
    name: str = "share",
) -> pd.DataFrame:
    """Return counts and shares per company-response category.

    Formula: complaints of the category / complaints of the group.
    Denominator: all complaints of the group defined by ``within`` (all
    complaints when ``None``), including "In progress" and "Unknown".
    Caveat: the closure categories changed in April 2017, so compare
    categories inside a taxonomy era. A distribution for the product as a
    whole, not a ranking of companies.
    """
    keys = [] if within is None else ([within] if isinstance(within, str) else list(within))
    columns = [*keys, category]
    if frame.empty:
        return pd.DataFrame(columns=[*columns, value, name])
    grouped = frame.groupby(columns, dropna=False, as_index=False)[value].sum()
    return add_share(grouped, within=keys or None, value=value, name=name)


def add_period_changes(
    frame: pd.DataFrame, value: str = COMPLAINTS, month: str = "year_month"
) -> pd.DataFrame:
    """Return a monthly series with month-over-month and year-over-year changes.

    ``frame`` has one row per ``YYYY-MM`` month. The result is sorted by month
    and gains ``previous_month``, ``mom_change``, ``previous_year`` and
    ``yoy_change``.

    Formula: ``(value - earlier) / earlier`` where *earlier* is the previous
    calendar month (MoM) or the same month one year before (YoY).
    Denominator: the earlier period's value.
    Caveat: a month absent from the data is a gap, not a zero: the comparison
    is then NaN instead of using a different month. Exclude a partial month
    before calling this. Monthly counts are seasonal, so prefer YoY to MoM
    when describing a trend.
    """
    extra = ["previous_month", "mom_change", "previous_year", "yoy_change"]
    if frame.empty:
        return frame.assign(**dict.fromkeys(extra, np.nan))
    result = frame.sort_values(month).reset_index(drop=True)
    periods = pd.PeriodIndex(result[month], freq="M")
    if periods.has_duplicates:
        raise ValueError("add_period_changes needs exactly one row per month")
    lookup = pd.Series(pd.to_numeric(result[value], errors="coerce").to_numpy(dtype=float), index=periods)
    current = lookup.to_numpy()
    for offset, previous, change in (
        (1, "previous_month", "mom_change"),
        (12, "previous_year", "yoy_change"),
    ):
        earlier = lookup.reindex(periods - offset).to_numpy()
        result[previous] = earlier
        with np.errstate(divide="ignore", invalid="ignore"):
            result[change] = np.where(earlier > 0, (current - earlier) / earlier, np.nan)
    return result


def concentration_by_group(
    frame: pd.DataFrame,
    group: str,
    unit: str = "company",
    value: str = COMPLAINTS,
    top: Sequence[int] = (1, 5, 10, 20),
) -> pd.DataFrame:
    """Return :func:`concentration_summary` for every value of ``group`` (e.g. per year).

    Volumes are first summed per ``unit`` inside each group.
    Caveat: concentration of complaint volume, not company quality.
    """
    columns = [group, "units", COMPLAINTS, *[f"top_{n}_share" for n in top], "hhi"]
    if frame.empty:
        return pd.DataFrame(columns=columns)
    per_unit = frame.groupby([group, unit], dropna=False, as_index=False)[value].sum()
    rows = [
        {group: key, **concentration_summary(members[value], top)}
        for key, members in per_unit.groupby(group, dropna=False)
    ]
    return pd.DataFrame(rows, columns=columns).sort_values(group).reset_index(drop=True)


__all__ = [
    "COMPLAINTS",
    "CONCENTRATION_CAVEAT",
    "NOT_A_SAMPLE_CAVEAT",
    "POPULATION_RATE_CAVEAT",
    "REFERRAL_INTERVAL_CAVEAT",
    "TIMELY_CAVEAT",
    "VOLUME_SHARE_CAVEAT",
    "add_mean_referral_interval",
    "add_per_100k",
    "add_period_changes",
    "add_share",
    "add_timely_share",
    "complaint_count",
    "complaints_per_100k",
    "concentration_by_group",
    "concentration_summary",
    "dissimilarity_index",
    "hhi",
    "mean_referral_interval",
    "relative_change",
    "response_category_shares",
    "safe_ratio",
    "share_of_total",
    "timely_response_share",
    "top_n_share",
]

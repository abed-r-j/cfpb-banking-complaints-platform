"""Aggregates published next to the curated dataset (platform contract, section 7).

Each builder takes the curated DataFrame and returns one aggregate. Every
aggregate keeps all curated rows (null group keys are kept as a group), so the
``complaints`` measure of each one sums back to the curated row count.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from processing.reference import PopulationRow
from processing.transforms import INTERVAL_MISSING_DATE, INTERVAL_NEGATIVE, INTERVAL_OK

AGG_MONTHLY_CUBE = "agg_monthly_cube"
AGG_ISSUE_MONTHLY = "agg_issue_monthly"
AGG_COMPANY_MONTHLY = "agg_company_monthly"
AGG_STATE_SUMMARY = "agg_state_summary"


def _count_if(condition: Column) -> Column:
    return F.sum(F.when(condition, 1).otherwise(0)).cast("long")


def _timely_measures() -> list[Column]:
    timely = F.col("timely_response")
    return [
        _count_if(timely).alias("timely_yes"),
        _count_if(~timely).alias("timely_no"),
        _count_if(timely.isNull()).alias("timely_invalid"),
    ]


def response_measure_name(company_response_std: str) -> str:
    """Return the measure column of a response category, e.g. ``response_closed_with_explanation``."""
    slug = re.sub(r"[^a-z0-9]+", "_", company_response_std.lower()).strip("_")
    return f"response_{slug}"


def build_monthly_cube(curated: DataFrame) -> DataFrame:
    """Build ``agg_monthly_cube``, the cube behind every dashboard view without company or sub-issue.

    Grain: ``year_month`` x ``sub_product_std`` x ``state`` x ``submitted_via``
    x ``issue_group_std`` x ``company_response_std``. ``interval_n`` and
    ``interval_sum_days`` cover the rows whose referral interval is valid and
    not negative, so ``interval_n + interval_negative + interval_missing``
    equals ``complaints``.
    """
    flag = F.col("referral_interval_flag")
    valid_interval = flag == INTERVAL_OK
    return curated.groupBy(
        "year_month", "sub_product_std", "state", "submitted_via", "issue_group_std", "company_response_std"
    ).agg(
        F.count(F.lit(1)).alias("complaints"),
        *_timely_measures(),
        _count_if(valid_interval).alias("interval_n"),
        F.sum(F.when(valid_interval, F.col("days_to_referral")).otherwise(0))
        .cast("long")
        .alias("interval_sum_days"),
        _count_if(flag == INTERVAL_NEGATIVE).alias("interval_negative"),
        _count_if(flag == INTERVAL_MISSING_DATE).alias("interval_missing"),
        _count_if(F.col("tag_older_american")).alias("tag_older_american"),
        _count_if(F.col("tag_servicemember")).alias("tag_servicemember"),
    )


def build_issue_monthly(curated: DataFrame) -> DataFrame:
    """Build ``agg_issue_monthly``: source issue and sub-issue labels per month (nulls kept)."""
    return curated.groupBy("year_month", "taxonomy_era", "sub_product_std", "issue_src", "sub_issue_src").agg(
        F.count(F.lit(1)).alias("complaints")
    )


def build_company_monthly(curated: DataFrame, company_response_std_values: Sequence[str]) -> DataFrame:
    """Build ``agg_company_monthly``: per company and month, with timely and response-category counts.

    One ``response_<category>`` measure per value of ``company_response_std``
    (see :func:`response_measure_name`); together they sum to ``complaints``.
    """
    response = F.col("company_response_std")
    response_measures = [
        _count_if(response == value).alias(response_measure_name(value))
        for value in company_response_std_values
    ]
    return curated.groupBy("year_month", "company", "sub_product_std").agg(
        F.count(F.lit(1)).alias("complaints"), *_timely_measures(), *response_measures
    )


def build_state_summary(curated: DataFrame, population: Sequence[PopulationRow]) -> DataFrame:
    """Build ``agg_state_summary``: complaints per state and year with a population rate.

    ``population`` is the resident population of the state in
    ``population_year``; that is the complaint year when the Census series has
    it, otherwise the nearest available year (the latest estimate is reused
    for later years, the earliest for earlier ones). ``complaints_per_100k``
    is null when there is no population figure for the state (territories
    other than Puerto Rico, military codes, missing or invalid states).
    """
    spark = curated.sparkSession
    lookup = spark.createDataFrame(
        [(row.state, row.year, row.population) for row in population],
        "pop_state string, population_year int, population long",
    )
    first_year = min(row.year for row in population)
    last_year = max(row.year for row in population)
    counts = curated.groupBy("state", "year").agg(F.count(F.lit(1)).alias("complaints"))
    matched_year = F.greatest(F.least(F.col("year"), F.lit(last_year)), F.lit(first_year))
    joined = counts.join(
        F.broadcast(lookup),
        (F.col("state") == F.col("pop_state")) & (matched_year == F.col("population_year")),
        "left",
    )
    rate = F.round(F.try_divide(F.col("complaints") * F.lit(100_000), F.col("population")), 4)
    return joined.select(
        "state",
        "year",
        "complaints",
        "population",
        "population_year",
        rate.alias("complaints_per_100k"),
    )


def aggregate_builders(
    company_response_std_values: Sequence[str], population: Sequence[PopulationRow]
) -> dict[str, Callable[[DataFrame], DataFrame]]:
    """Return ``{aggregate name: builder}`` for the four published aggregates."""
    return {
        AGG_MONTHLY_CUBE: build_monthly_cube,
        AGG_ISSUE_MONTHLY: build_issue_monthly,
        AGG_COMPANY_MONTHLY: lambda curated: build_company_monthly(curated, company_response_std_values),
        AGG_STATE_SUMMARY: lambda curated: build_state_summary(curated, population),
    }

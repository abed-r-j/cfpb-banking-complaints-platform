"""Named aggregation pipelines of the serving layer.

Every function returns a :class:`QuerySpec` (collection plus pipeline) and
runs nothing, so the pipelines can be inspected, tested and reused by the
dashboard. :func:`run_query` executes one by name.

``python -m database.queries --list``
``python -m database.queries timely_response_rate``
``python -m database.queries top_companies_by_share --param top=5 --param date_from=2025-01``
``python -m database.queries --write-examples database/example_queries.md``

Period parameters are ``YYYY-MM`` strings (both bounds inclusive). Most
queries read the small aggregate collections; the two that need
complaint-level fields (taxonomy era of a response, the day-level interval)
read ``complaints``.

The ``dashboard_*`` builders at the end (``DASHBOARD_QUERIES``) are not
analytical questions: they are the exact pipelines the Streamlit pages send
(``dashboard/data_access.py``, multi-select filters as ``$in``), written here
so that the index benchmark measures what the dashboard really runs. A unit
test compares each of them with the pipeline the dashboard builds.
"""

from __future__ import annotations

import argparse
import inspect
import json
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from bson import json_util
from pymongo.database import Database

from database.client import (
    AGG_COMPANY_MONTHLY,
    AGG_ISSUE_MONTHLY,
    AGG_MONTHLY_CUBE,
    AGG_STATE_SUMMARY,
    COMPLAINTS,
    FRESHNESS_DOCUMENT_ID,
    PLATFORM_META,
    MongoDocument,
    mongo_database,
)

Pipeline = list[dict[str, Any]]

INTERVAL_BOUNDARIES: tuple[int, ...] = (0, 1, 2, 3, 4, 8, 15, 31, 91)
"""Lower bounds (days) of the receipt-to-referral buckets; the last bucket is open-ended."""

COMPANY_SHARE_CAVEAT = (
    "Share of complaint volume, not a quality ranking: a company with more customers receives "
    "more complaints, and the CFPB publishes no customer-count denominator."
)


@dataclass(frozen=True)
class QuerySpec:
    """A pipeline and the collection it runs on."""

    collection: str
    pipeline: Pipeline


def _period_match(date_from: str | None, date_to: str | None) -> Pipeline:
    """Return a ``$match`` stage on ``year_month`` (inclusive bounds), or nothing."""
    bounds: dict[str, str] = {}
    if date_from:
        bounds["$gte"] = date_from
    if date_to:
        bounds["$lte"] = date_to
    return [{"$match": {"year_month": bounds}}] if bounds else []


def _share(numerator: str, denominator: str, digits: int = 4) -> dict[str, Any]:
    """Return an expression for ``numerator / denominator`` rounded, or null when undefined."""
    return {
        "$cond": [
            {"$gt": [denominator, 0]},
            {"$round": [{"$divide": [numerator, denominator]}, digits]},
            None,
        ]
    }


def _year_of_month() -> dict[str, Any]:
    """Return an expression for the year (int) of a ``YYYY-MM`` string."""
    return {"$toInt": {"$substrBytes": ["$year_month", 0, 4]}}


# ------------------------------------------------------------------ queries
def monthly_trend_yoy(date_from: str | None = None, date_to: str | None = None) -> QuerySpec:
    """Complaints per month with the same month of the previous year and the year-over-year change.

    ``yoy_change`` is null when the previous year's month is absent from the
    data (first twelve months, or a gap), never a comparison with another month.
    The period filter is applied after the comparison so that the first months
    of the requested period still have their previous-year value.
    """
    pipeline: Pipeline = [
        {"$group": {"_id": "$year_month", "complaints": {"$sum": "$complaints"}}},
        {
            "$set": {
                "year": {"$toInt": {"$substrBytes": ["$_id", 0, 4]}},
                "month": {"$toInt": {"$substrBytes": ["$_id", 5, 2]}},
            }
        },
        {
            "$setWindowFields": {
                "partitionBy": "$month",
                "sortBy": {"year": 1},
                "output": {
                    "previous_year": {"$shift": {"output": "$year", "by": -1}},
                    "previous_complaints": {"$shift": {"output": "$complaints", "by": -1}},
                },
            }
        },
        {
            "$set": {
                "complaints_previous_year": {
                    "$cond": [
                        {"$eq": ["$previous_year", {"$subtract": ["$year", 1]}]},
                        "$previous_complaints",
                        None,
                    ]
                }
            }
        },
        {
            "$project": {
                "_id": 0,
                "year_month": "$_id",
                "complaints": 1,
                "complaints_previous_year": 1,
                "yoy_change": {
                    "$cond": [
                        {"$gt": ["$complaints_previous_year", 0]},
                        {
                            "$round": [
                                {
                                    "$divide": [
                                        {"$subtract": ["$complaints", "$complaints_previous_year"]},
                                        "$complaints_previous_year",
                                    ]
                                },
                                4,
                            ]
                        },
                        None,
                    ]
                },
            }
        },
        *_period_match(date_from, date_to),
        {"$sort": {"year_month": 1}},
    ]
    return QuerySpec(AGG_MONTHLY_CUBE, pipeline)


def issue_mix_by_sub_product(date_from: str | None = None, date_to: str | None = None) -> QuerySpec:
    """Share of each harmonised issue group within every sub-product.

    The issue groups are the team's harmonisation of the legacy and current
    taxonomies (``config/taxonomy_mapping.yaml``), not a CFPB crosswalk.
    """
    pipeline: Pipeline = [
        *_period_match(date_from, date_to),
        {
            "$group": {
                "_id": {"sub_product_std": "$sub_product_std", "issue_group_std": "$issue_group_std"},
                "complaints": {"$sum": "$complaints"},
            }
        },
        {
            "$setWindowFields": {
                "partitionBy": "$_id.sub_product_std",
                "output": {"sub_product_complaints": {"$sum": "$complaints"}},
            }
        },
        {
            "$project": {
                "_id": 0,
                "sub_product_std": "$_id.sub_product_std",
                "issue_group_std": "$_id.issue_group_std",
                "complaints": 1,
                "sub_product_complaints": 1,
                "share_of_sub_product": _share("$complaints", "$sub_product_complaints"),
            }
        },
        {"$sort": {"sub_product_complaints": -1, "sub_product_std": 1, "complaints": -1}},
    ]
    return QuerySpec(AGG_MONTHLY_CUBE, pipeline)


def sub_issue_breakdown(
    taxonomy_era: str = "current",
    sub_product_std: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    top: int = 25,
) -> QuerySpec:
    """Source issue and sub-issue labels of one taxonomy era, largest first.

    The eras are never mixed: legacy complaints (before 2017-04) have no
    sub-issue at all, so their null sub-issue means "not applicable".
    """
    criteria: dict[str, Any] = {"taxonomy_era": taxonomy_era}
    if sub_product_std:
        criteria["sub_product_std"] = sub_product_std
    pipeline: Pipeline = [
        *_period_match(date_from, date_to),
        {"$match": criteria},
        {
            "$group": {
                "_id": {"issue_src": "$issue_src", "sub_issue_src": "$sub_issue_src"},
                "complaints": {"$sum": "$complaints"},
            }
        },
        {"$setWindowFields": {"output": {"era_complaints": {"$sum": "$complaints"}}}},
        {
            "$project": {
                "_id": 0,
                "issue_src": "$_id.issue_src",
                "sub_issue_src": "$_id.sub_issue_src",
                "complaints": 1,
                "share_of_era": _share("$complaints", "$era_complaints"),
            }
        },
        {"$sort": {"complaints": -1, "issue_src": 1, "sub_issue_src": 1}},
        {"$limit": int(top)},
    ]
    return QuerySpec(AGG_ISSUE_MONTHLY, pipeline)


def timely_response_rate(date_from: str | None = None, date_to: str | None = None) -> QuerySpec:
    """Timely-response rate per year: yes / (yes + no).

    Complaints whose timely flag is missing or invalid are excluded from the
    denominator and reported in their own column.
    """
    pipeline: Pipeline = [
        *_period_match(date_from, date_to),
        {
            "$group": {
                "_id": _year_of_month(),
                "complaints": {"$sum": "$complaints"},
                "timely_yes": {"$sum": "$timely_yes"},
                "timely_no": {"$sum": "$timely_no"},
                "timely_invalid": {"$sum": "$timely_invalid"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "year": "$_id",
                "complaints": 1,
                "timely_yes": 1,
                "timely_no": 1,
                "timely_invalid": 1,
                "timely_rate": _share("$timely_yes", {"$add": ["$timely_yes", "$timely_no"]}),
            }
        },
        {"$sort": {"year": 1}},
    ]
    return QuerySpec(AGG_MONTHLY_CUBE, pipeline)


def response_distribution_by_era() -> QuerySpec:
    """Company-response categories within each taxonomy era.

    The closure categories changed with the taxonomy ("Closed with relief"
    and "Closed without relief" exist only in the legacy era), so the shares
    are computed inside an era and the eras are not compared category by
    category.
    """
    pipeline: Pipeline = [
        {
            "$group": {
                "_id": {"taxonomy_era": "$taxonomy_era", "company_response_std": "$company_response_std"},
                "complaints": {"$sum": 1},
            }
        },
        {
            "$setWindowFields": {
                "partitionBy": "$_id.taxonomy_era",
                "output": {"era_complaints": {"$sum": "$complaints"}},
            }
        },
        {
            "$project": {
                "_id": 0,
                "taxonomy_era": "$_id.taxonomy_era",
                "company_response_std": "$_id.company_response_std",
                "complaints": 1,
                "share_of_era": _share("$complaints", "$era_complaints"),
            }
        },
        {"$sort": {"taxonomy_era": -1, "complaints": -1}},
    ]
    return QuerySpec(COMPLAINTS, pipeline)


def referral_interval_distribution(date_from: str | None = None, date_to: str | None = None) -> QuerySpec:
    """Distribution of the days between CFPB receipt and referral to the company.

    This is the CFPB's receipt-to-referral interval, not the time a company
    took to resolve a complaint. Negative intervals and complaints without a
    referral date are counted separately and left out of the buckets.
    """
    criteria: dict[str, Any] = {}
    if date_from:
        criteria.setdefault("date_received", {})["$gte"] = month_start(date_from)
    if date_to:
        criteria.setdefault("date_received", {})["$lt"] = month_start(next_month(date_to))
    pipeline: Pipeline = [
        *([{"$match": criteria}] if criteria else []),
        {
            "$facet": {
                "buckets": [
                    {"$match": {"referral_interval_flag": "ok"}},
                    {
                        "$bucket": {
                            "groupBy": "$days_to_referral",
                            "boundaries": list(INTERVAL_BOUNDARIES),
                            "default": "91+",
                            "output": {"complaints": {"$sum": 1}},
                        }
                    },
                ],
                "flags": [{"$group": {"_id": "$referral_interval_flag", "complaints": {"$sum": 1}}}],
                "summary": [
                    {"$match": {"referral_interval_flag": "ok"}},
                    {
                        "$group": {
                            "_id": None,
                            "complaints": {"$sum": 1},
                            "mean_days": {"$avg": "$days_to_referral"},
                            "median_days": {
                                "$percentile": {
                                    "input": "$days_to_referral",
                                    "p": [0.5],
                                    "method": "approximate",
                                }
                            },
                            "max_days": {"$max": "$days_to_referral"},
                        }
                    },
                    {
                        "$project": {
                            "_id": 0,
                            "complaints": 1,
                            "mean_days": {"$round": ["$mean_days", 2]},
                            "median_days": {"$arrayElemAt": ["$median_days", 0]},
                            "max_days": 1,
                        }
                    },
                ],
            }
        },
    ]
    return QuerySpec(COMPLAINTS, pipeline)


def state_complaints_per_100k(year: int = 2025, top: int = 60) -> QuerySpec:
    """Complaints and complaints per 100,000 residents by state for one year.

    The denominator is the Census Bureau resident population, not the number
    of bank customers. States without a population figure (some territories,
    military codes, missing state) are listed with a null rate.
    """
    pipeline: Pipeline = [
        {"$match": {"year": int(year)}},
        {
            "$project": {
                "_id": 0,
                "state": 1,
                "year": 1,
                "complaints": 1,
                "population": 1,
                "complaints_per_100k": 1,
            }
        },
        {"$sort": {"complaints_per_100k": -1, "complaints": -1, "state": 1}},
        {"$limit": int(top)},
    ]
    return QuerySpec(AGG_STATE_SUMMARY, pipeline)


def top_companies_by_share(
    date_from: str | None = None, date_to: str | None = None, top: int = 10
) -> QuerySpec:
    """Companies with the largest share of complaint volume in a period.

    Volume share is not a quality ranking: larger institutions have more
    customers and therefore more complaints (see ``COMPANY_SHARE_CAVEAT``).
    """
    pipeline: Pipeline = [
        *_period_match(date_from, date_to),
        {"$group": {"_id": "$company", "complaints": {"$sum": "$complaints"}}},
        {"$setWindowFields": {"output": {"all_complaints": {"$sum": "$complaints"}}}},
        {"$sort": {"complaints": -1, "_id": 1}},
        {"$limit": int(top)},
        {
            "$project": {
                "_id": 0,
                "company": "$_id",
                "complaints": 1,
                "share_of_complaints": _share("$complaints", "$all_complaints"),
                "caveat": {"$literal": COMPANY_SHARE_CAVEAT},
            }
        },
    ]
    return QuerySpec(AGG_COMPANY_MONTHLY, pipeline)


def channel_shift_over_time(date_from: str | None = None, date_to: str | None = None) -> QuerySpec:
    """Share of each submission channel within every year."""
    pipeline: Pipeline = [
        *_period_match(date_from, date_to),
        {
            "$group": {
                "_id": {"year": _year_of_month(), "submitted_via": "$submitted_via"},
                "complaints": {"$sum": "$complaints"},
            }
        },
        {
            "$setWindowFields": {
                "partitionBy": "$_id.year",
                "output": {"year_complaints": {"$sum": "$complaints"}},
            }
        },
        {
            "$project": {
                "_id": 0,
                "year": "$_id.year",
                "submitted_via": "$_id.submitted_via",
                "complaints": 1,
                "share_of_year": _share("$complaints", "$year_complaints"),
            }
        },
        {"$sort": {"year": 1, "complaints": -1}},
    ]
    return QuerySpec(AGG_MONTHLY_CUBE, pipeline)


def tag_segments(date_from: str | None = None, date_to: str | None = None) -> QuerySpec:
    """Complaints tagged "Older American" and "Servicemember" per year, with their shares.

    A complaint can carry both tags, so the two columns are not exclusive and
    must not be added together.
    """
    pipeline: Pipeline = [
        *_period_match(date_from, date_to),
        {
            "$group": {
                "_id": _year_of_month(),
                "complaints": {"$sum": "$complaints"},
                "tag_older_american": {"$sum": "$tag_older_american"},
                "tag_servicemember": {"$sum": "$tag_servicemember"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "year": "$_id",
                "complaints": 1,
                "tag_older_american": 1,
                "tag_servicemember": 1,
                "share_older_american": _share("$tag_older_american", "$complaints"),
                "share_servicemember": _share("$tag_servicemember", "$complaints"),
            }
        },
        {"$sort": {"year": 1}},
    ]
    return QuerySpec(AGG_MONTHLY_CUBE, pipeline)


# ------------------------------------------------- the dashboard's own queries
def _roll_up(
    match: dict[str, Any], dimensions: Sequence[str], measures: Sequence[str] = ("complaints",)
) -> Pipeline:
    """Return ``[$match, $group]`` summing ``measures`` per combination of ``dimensions``.

    The same shape as ``dashboard.data_access.group_pipeline``: the ``$match``
    stage is left out when there is no filter.
    """
    group: dict[str, Any] = {"_id": {name: f"${name}" for name in dimensions}}
    group.update({name: {"$sum": f"${name}"} for name in measures})
    return [*([{"$match": match}] if match else []), {"$group": group}]


def _month_bounds(date_from: str | None, date_to: str | None) -> dict[str, Any]:
    """Return the ``year_month`` condition of an inclusive period (empty when unbounded)."""
    stages = _period_match(date_from, date_to)
    return dict(stages[0]["$match"]) if stages else {}


def dashboard_month_by_state(
    date_from: str | None = None, date_to: str | None = None, states: Sequence[str | None] = ()
) -> QuerySpec:
    """Geography page: complaints per month and state under the period and the state filter.

    Read from ``agg_monthly_cube``; the period bounds and the multi-select
    state filter (``$in``) are the two keys of ``ix_month_state``.
    """
    match = _month_bounds(date_from, date_to)
    if states:
        match["state"] = {"$in": list(states)}
    return QuerySpec(AGG_MONTHLY_CUBE, _roll_up(match, ("year_month", "state")))


def dashboard_issue_labels(
    date_from: str | None = None, date_to: str | None = None, sub_products: Sequence[str] = ()
) -> QuerySpec:
    """Issues page: the CFPB's issue and sub-issue labels per taxonomy era for a period.

    Read from ``agg_issue_monthly``; the period and the sub-product filter are
    the keys of ``ix_month_subproduct``.
    """
    match = _month_bounds(date_from, date_to)
    if sub_products:
        match["sub_product_std"] = {"$in": list(sub_products)}
    return QuerySpec(AGG_ISSUE_MONTHLY, _roll_up(match, ("taxonomy_era", "issue_src", "sub_issue_src")))


def dashboard_company_volumes(
    date_from: str | None = None, date_to: str | None = None, sub_products: Sequence[str] = ()
) -> QuerySpec:
    """Companies page: complaint volume of every company label in a period.

    Read from ``agg_company_monthly``; with no company chosen the period
    leads, which is what ``ix_month_company`` is for.
    """
    match = _month_bounds(date_from, date_to)
    if sub_products:
        match["sub_product_std"] = {"$in": list(sub_products)}
    return QuerySpec(AGG_COMPANY_MONTHLY, _roll_up(match, ("company",)))


def dashboard_company_profile(
    company: str, date_from: str | None = None, date_to: str | None = None
) -> QuerySpec:
    """Companies page: the monthly volume and timely counts of one company.

    Read from ``agg_company_monthly``: an equality on ``company`` followed by
    the period range, the key order of ``ix_company_month``.
    """
    match: dict[str, Any] = {"company": company, **_month_bounds(date_from, date_to)}
    measures = ("complaints", "timely_yes", "timely_no", "timely_invalid")
    return QuerySpec(AGG_COMPANY_MONTHLY, _roll_up(match, ("year_month",), measures))


def dashboard_mixed_month_eras(months: Sequence[str], states: Sequence[str | None] = ()) -> QuerySpec:
    """Issues page: complaints per taxonomy era and issue group in months where both taxonomies occur.

    The only dashboard read of ``complaints`` (the era is not a dimension of
    the cube). Each month is a half-open ``date_received`` range; with a state
    filter the planner can also use ``ix_state_date`` instead of ``ix_date_received``.
    """
    if not months:
        raise ValueError("at least one month is required")
    ranges = [
        {"date_received": {"$gte": month_start(month), "$lt": month_start(next_month(month))}}
        for month in sorted(set(months))
    ]
    match: dict[str, Any] = dict(ranges[0]) if len(ranges) == 1 else {"$or": ranges}
    if states:
        match["state"] = {"$in": list(states)}
    group = {
        "_id": {"taxonomy_era": "$taxonomy_era", "issue_group_std": "$issue_group_std"},
        "complaints": {"$sum": 1},
    }
    return QuerySpec(COMPLAINTS, [{"$match": match}, {"$group": group}])


DASHBOARD_QUERIES: dict[str, Callable[..., QuerySpec]] = {
    "dashboard_month_by_state": dashboard_month_by_state,
    "dashboard_issue_labels": dashboard_issue_labels,
    "dashboard_company_volumes": dashboard_company_volumes,
    "dashboard_company_profile": dashboard_company_profile,
    "dashboard_mixed_month_eras": dashboard_mixed_month_eras,
}
"""The pipelines the dashboard pages send, by name (measured by ``database.benchmark_indexes``)."""


QUERIES: dict[str, Callable[..., QuerySpec]] = {
    "monthly_trend_yoy": monthly_trend_yoy,
    "issue_mix_by_sub_product": issue_mix_by_sub_product,
    "sub_issue_breakdown": sub_issue_breakdown,
    "timely_response_rate": timely_response_rate,
    "response_distribution_by_era": response_distribution_by_era,
    "referral_interval_distribution": referral_interval_distribution,
    "state_complaints_per_100k": state_complaints_per_100k,
    "top_companies_by_share": top_companies_by_share,
    "channel_shift_over_time": channel_shift_over_time,
    "tag_segments": tag_segments,
}
"""Registry of the named queries (name to builder)."""


# ------------------------------------------------------------------ helpers
def month_start(year_month: str) -> datetime:
    """Return midnight UTC of the first day of a ``YYYY-MM`` month."""
    year, month = (int(part) for part in year_month.split("-"))
    return datetime(year, month, 1, tzinfo=UTC)


def next_month(year_month: str) -> str:
    """Return the ``YYYY-MM`` month that follows ``year_month``."""
    first = month_start(year_month)
    year, month = (first.year + 1, 1) if first.month == 12 else (first.year, first.month + 1)
    return f"{year:04d}-{month:02d}"


def build_query(name: str, **parameters: Any) -> QuerySpec:
    """Return the :class:`QuerySpec` of the query called ``name``."""
    if name not in QUERIES:
        raise KeyError(f"unknown query {name!r}; known queries: {', '.join(QUERIES)}")
    return QUERIES[name](**parameters)


def run_query(db: Database[MongoDocument], name: str, **parameters: Any) -> list[dict[str, Any]]:
    """Run the query called ``name`` and return its result documents."""
    spec = build_query(name, **parameters)
    return list(db[spec.collection].aggregate(spec.pipeline, allowDiskUse=True))


def coerce_parameters(name: str, raw: dict[str, str]) -> dict[str, Any]:
    """Convert ``key=value`` strings to the types of the query's parameters."""
    signature = inspect.signature(QUERIES[name])
    converted: dict[str, Any] = {}
    for key, value in raw.items():
        if key not in signature.parameters:
            raise KeyError(
                f"query {name!r} has no parameter {key!r}; it accepts {list(signature.parameters)}"
            )
        default = signature.parameters[key].default
        converted[key] = int(value) if isinstance(default, int) else value
    return converted


# ------------------------------------------------------------- presentation
def to_mongosh(spec: QuerySpec) -> str:
    """Return the query as a statement that can be pasted into ``mongosh`` (one stage per line)."""
    stages = ",\n".join(f"  {json.dumps(stage, default=_mongosh_default)}" for stage in spec.pipeline)
    stages = stages.replace('"__ISODate(', "ISODate(").replace(')__"', ")")
    return f"db.{spec.collection}.aggregate([\n{stages}\n])"


def _mongosh_default(value: Any) -> str:
    if isinstance(value, datetime):
        return f"__ISODate('{value.astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')}')__"
    raise TypeError(f"cannot render {type(value).__name__} for mongosh")


def to_json(documents: list[dict[str, Any]], *, indent: int | None = 2) -> str:
    """Return query results as relaxed extended JSON (dates as ISO strings)."""
    return json_util.dumps(documents, indent=indent, json_options=json_util.RELAXED_JSON_OPTIONS)


def to_json_lines(documents: list[dict[str, Any]]) -> str:
    """Return query results as a JSON array with one document per line."""
    options = json_util.RELAXED_JSON_OPTIONS
    lines = ",\n".join(f"  {json_util.dumps(document, json_options=options)}" for document in documents)
    return f"[\n{lines}\n]" if documents else "[]"


EXAMPLE_PARAMETERS: dict[str, dict[str, Any]] = {
    "monthly_trend_yoy": {"date_from": "2025-01", "date_to": "2025-12"},
    "issue_mix_by_sub_product": {},
    "sub_issue_breakdown": {"taxonomy_era": "current", "top": 10},
    "timely_response_rate": {},
    "response_distribution_by_era": {},
    "referral_interval_distribution": {},
    "state_complaints_per_100k": {"year": 2025, "top": 10},
    "top_companies_by_share": {"date_from": "2025-01", "date_to": "2025-12", "top": 10},
    "channel_shift_over_time": {"date_from": "2022-01"},
    "tag_segments": {},
}
"""Parameters used to generate ``database/example_queries.md``."""

MAX_EXAMPLE_ROWS = 12


def render_examples(db: Database[MongoDocument]) -> str:
    """Run every named query and return the Markdown page with real outputs."""
    freshness = db[PLATFORM_META].find_one({"_id": FRESHNESS_DOCUMENT_ID}) or {}
    refreshed = freshness.get("latest_serving_refresh_at")
    latest = freshness.get("latest_date_received")
    lines = [
        "# Example queries",
        "",
        "Generated by `python -m database.queries --write-examples database/example_queries.md` "
        f"against database `{db.name}`: {freshness.get('curated_rows', 0):,} complaints, latest "
        f"`date_received` {latest.date().isoformat() if latest else 'n/a'}, serving layer refreshed "
        f"{refreshed.strftime('%Y-%m-%d %H:%M UTC') if refreshed else 'n/a'}. "
        "Do not edit by hand; regenerate after a load.",
        "",
        "Each query is a function of `database/queries.py`. The statement shown can be pasted into "
        f"`mongosh` (`docker compose exec mongo mongosh {db.name}`); the output is what the function "
        f"returned, truncated to the first {MAX_EXAMPLE_ROWS} documents.",
        "",
    ]
    for name, parameters in EXAMPLE_PARAMETERS.items():
        spec = build_query(name, **parameters)
        documents = run_query(db, name, **parameters)
        summary = inspect.getdoc(QUERIES[name]) or ""
        arguments = ", ".join(f"{key}={value!r}" for key, value in parameters.items())
        lines += [
            f"## `{name}`",
            "",
            summary,
            "",
            f"Call: `run_query(db, {name!r}{', ' + arguments if arguments else ''})` "
            f"on collection `{spec.collection}`.",
            "",
            "```javascript",
            to_mongosh(spec),
            "```",
            "",
            f"Result ({len(documents)} document{'s' if len(documents) != 1 else ''}"
            f"{f', first {MAX_EXAMPLE_ROWS} shown' if len(documents) > MAX_EXAMPLE_ROWS else ''}):",
            "",
            "```json",
            to_json_lines(documents[:MAX_EXAMPLE_ROWS]),
            "```",
            "",
        ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """Run one named query and print its result as JSON."""
    parser = argparse.ArgumentParser(description="Run a named aggregation pipeline and print JSON.")
    parser.add_argument("name", nargs="?", help="query name (see --list)")
    parser.add_argument("--param", action="append", default=[], metavar="KEY=VALUE", help="query parameter")
    parser.add_argument("--list", action="store_true", help="list the query names and exit")
    parser.add_argument("--show", action="store_true", help="print the mongosh statement instead of running")
    parser.add_argument("--write-examples", metavar="PATH", help="write the example page to PATH")
    arguments = parser.parse_args(argv)

    if arguments.list:
        for name, builder in QUERIES.items():
            print(f"{name}: {(inspect.getdoc(builder) or '').splitlines()[0]}")
        return 0
    if arguments.write_examples:
        with mongo_database() as db:
            Path(arguments.write_examples).write_text(render_examples(db), encoding="utf-8", newline="\n")
        print(json.dumps({"written": arguments.write_examples, "queries": len(EXAMPLE_PARAMETERS)}))
        return 0
    if not arguments.name or arguments.name not in QUERIES:
        parser.error(f"choose a query name from: {', '.join(QUERIES)}")
    raw = dict(item.split("=", 1) for item in arguments.param)
    parameters = coerce_parameters(arguments.name, raw)
    if arguments.show:
        print(to_mongosh(build_query(arguments.name, **parameters)))
        return 0
    with mongo_database() as db:
        print(to_json(run_query(db, arguments.name, **parameters)))
    return 0


if __name__ == "__main__":
    sys.exit(main())

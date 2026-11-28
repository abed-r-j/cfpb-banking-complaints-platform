"""MongoDB access of the dashboard: the only dashboard module that talks to the database.

Design
    * **Read-only.** Nothing here writes. Every query is a server-side
      aggregation on an aggregate collection (``agg_*``) or a small ``find``
      on the metadata collections (``platform_meta``, ``quality_reports``,
      ``pipeline_runs``). No individual complaint ever leaves the server.
    * **Filters are pushed down.** The sidebar filters become one ``$match``
      stage in front of the ``$group``, so the ``(year_month, state)`` and
      ``(company, year_month)`` indexes bound the scan.
    * **Pure builders, thin executors.** ``*_match`` and ``*_pipeline``
      functions only build dictionaries and are unit-tested without a server;
      the functions that execute them return small pandas frames.
    * **Caching.** Results are cached with ``st.cache_data`` for
      ``CACHE_TTL_SECONDS``. The cache key holds the connection, the database
      and the *serving refresh token* (``latest_serving_refresh_at`` plus the
      curation run id), so a new load invalidates every cached result at once.
    * **Fail fast.** Server selection times out after
      ``SERVER_SELECTION_TIMEOUT_MS`` and every driver error is re-raised as
      :class:`DatabaseUnavailable`, which the app turns into a full-page
      message instead of a stack trace.

The one read of the ``complaints`` collection is :func:`mixed_month_pipeline`:
the taxonomy era is not a dimension of the cube, and in a month where both
taxonomies were in use (April 2017) it cannot be derived from the month. For
those months only, one indexed ``$group`` returns complaints per era and issue
group (a handful of rows).
"""

from __future__ import annotations

import os
import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from typing import Any

import pandas as pd
import streamlit as st
from bson import json_util
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from config.settings import get_settings
from database.client import (
    AGG_COMPANY_MONTHLY,
    AGG_ISSUE_MONTHLY,
    AGG_MONTHLY_CUBE,
    AGG_STATE_SUMMARY,
    AGGREGATE_COLLECTIONS,
    APP_NAME,
    COMPLAINTS,
    FRESHNESS_DOCUMENT_ID,
    PIPELINE_RUNS,
    PLATFORM_META,
    QUALITY_REPORTS,
)
from database.queries import month_start, next_month

Pipeline = list[dict[str, Any]]

CACHE_TTL_SECONDS = 600
"""Lifetime of a cached query result. A new load invalidates it earlier (refresh token)."""

TIMEOUT_VARIABLE = "DASHBOARD_MONGO_TIMEOUT_MS"
DEFAULT_TIMEOUT_MS = 2_500
SOCKET_TIMEOUT_MS = 30_000

MISSING_STATE = "(missing or invalid)"
"""Label of the null ``state`` group in filters and tables."""

CUBE_MEASURES: tuple[str, ...] = (
    "complaints",
    "timely_yes",
    "timely_no",
    "timely_invalid",
    "interval_n",
    "interval_sum_days",
    "interval_negative",
    "interval_missing",
    "tag_older_american",
    "tag_servicemember",
)
CUBE_DIMENSIONS: tuple[str, ...] = (
    "year_month",
    "sub_product_std",
    "state",
    "submitted_via",
    "issue_group_std",
    "company_response_std",
)
ISSUE_DIMENSIONS: tuple[str, ...] = (
    "year_month",
    "taxonomy_era",
    "sub_product_std",
    "issue_src",
    "sub_issue_src",
)
COMPANY_DIMENSIONS: tuple[str, ...] = ("year_month", "company", "sub_product_std")
COMPANY_TIMELY_MEASURES: tuple[str, ...] = ("complaints", "timely_yes", "timely_no", "timely_invalid")
RESPONSE_MEASURE_PREFIX = "response_"


class DatabaseUnavailable(RuntimeError):
    """MongoDB could not be reached, or a query failed at the driver level."""


# ------------------------------------------------------------------ filters
@dataclass(frozen=True)
class Filters:
    """The sidebar selection. An empty tuple means "no restriction" on that field.

    ``month_from`` and ``month_to`` are inclusive ``YYYY-MM`` bounds (``None``
    = open). ``states`` may contain :data:`MISSING_STATE` for the null group.
    """

    month_from: str | None = None
    month_to: str | None = None
    sub_products: tuple[str, ...] = ()
    states: tuple[str, ...] = ()
    channels: tuple[str, ...] = ()
    issue_groups: tuple[str, ...] = ()

    def only(self, *names: str) -> Filters:
        """Return a copy that keeps the period and only the categorical filters in ``names``."""
        cleared = {
            name: () for name in ("sub_products", "states", "channels", "issue_groups") if name not in names
        }
        return replace(self, **cleared)

    @property
    def categorical_count(self) -> int:
        """Number of categorical filters that restrict the selection."""
        return sum(
            bool(values) for values in (self.sub_products, self.states, self.channels, self.issue_groups)
        )


@dataclass(frozen=True)
class Source:
    """Where to read from, and which publication of the data (the cache key)."""

    uri: str
    database: str
    token: str = ""


@dataclass(frozen=True)
class FilterOptions:
    """Values offered by the sidebar, each list ordered for display."""

    months: tuple[str, ...]
    sub_products: tuple[str, ...]
    states: tuple[str, ...]
    channels: tuple[str, ...]
    issue_groups: tuple[str, ...]


@dataclass(frozen=True)
class Freshness:
    """The ``platform_meta`` freshness document, typed."""

    latest_date_received: date | None
    latest_ingestion_at: datetime | None
    latest_curation_at: datetime | None
    latest_serving_refresh_at: datetime | None
    curated_rows: int | None
    curation_run_id: str | None
    load_run_id: str | None
    mapping_version: str | None
    quality_status: str | None
    source_meta: dict[str, Any] = field(default_factory=dict)

    @property
    def token(self) -> str:
        """Value that changes whenever the serving layer is reloaded."""
        refreshed = self.latest_serving_refresh_at.isoformat() if self.latest_serving_refresh_at else "none"
        return f"{refreshed}|{self.curation_run_id or 'none'}|{self.curated_rows}"


# ---------------------------------------------------------- pure: $match
def period_match(month_from: str | None, month_to: str | None) -> dict[str, Any]:
    """Return the ``year_month`` condition of an inclusive period (empty when unbounded)."""
    bounds: dict[str, str] = {}
    if month_from:
        bounds["$gte"] = month_from
    if month_to:
        bounds["$lte"] = month_to
    return {"year_month": bounds} if bounds else {}


def membership(values: Sequence[str], *, missing_label: str | None = None) -> dict[str, Any]:
    """Return ``{"$in": [...]}`` for ``values`` (``missing_label`` becomes ``None``, the null group)."""
    return {"$in": [None if value == missing_label else value for value in values]}


def cube_match(filters: Filters) -> dict[str, Any]:
    """Return the ``$match`` document of ``agg_monthly_cube`` for all five filters.

    ``year_month`` and ``state`` come first: they are the keys of the
    ``ix_month_state`` index.
    """
    match = period_match(filters.month_from, filters.month_to)
    if filters.states:
        match["state"] = membership(filters.states, missing_label=MISSING_STATE)
    if filters.sub_products:
        match["sub_product_std"] = membership(filters.sub_products)
    if filters.channels:
        match["submitted_via"] = membership(filters.channels)
    if filters.issue_groups:
        match["issue_group_std"] = membership(filters.issue_groups)
    return match


def issue_match(filters: Filters, taxonomy_era: str | None = None) -> dict[str, Any]:
    """Return the ``$match`` document of ``agg_issue_monthly``.

    That aggregate has no state, channel or issue-group dimension, so only the
    period and the sub-product filter apply (index ``ix_month_subproduct``).
    """
    match = period_match(filters.month_from, filters.month_to)
    if filters.sub_products:
        match["sub_product_std"] = membership(filters.sub_products)
    if taxonomy_era:
        match["taxonomy_era"] = taxonomy_era
    return match


def company_match(filters: Filters, company: str | None = None) -> dict[str, Any]:
    """Return the ``$match`` document of ``agg_company_monthly``.

    Only the period and the sub-product filter exist in that aggregate. With a
    ``company`` the ``ix_company_month`` index serves the query, otherwise
    ``ix_month_company``.
    """
    match: dict[str, Any] = {"company": company} if company is not None else {}
    match.update(period_match(filters.month_from, filters.month_to))
    if filters.sub_products:
        match["sub_product_std"] = membership(filters.sub_products)
    return match


def complaints_month_match(filters: Filters, months: Sequence[str]) -> dict[str, Any]:
    """Return the ``$match`` of ``complaints`` for whole ``months`` plus the categorical filters.

    The months become ``date_received`` ranges (index ``ix_date_received``).
    """
    if not months:
        raise ValueError("at least one month is required")
    ranges = [
        {"date_received": {"$gte": month_start(month), "$lt": month_start(next_month(month))}}
        for month in sorted(set(months))
    ]
    match: dict[str, Any] = dict(ranges[0]) if len(ranges) == 1 else {"$or": ranges}
    if filters.states:
        match["state"] = membership(filters.states, missing_label=MISSING_STATE)
    if filters.sub_products:
        match["sub_product_std"] = membership(filters.sub_products)
    if filters.channels:
        match["submitted_via"] = membership(filters.channels)
    if filters.issue_groups:
        match["issue_group_std"] = membership(filters.issue_groups)
    return match


# ------------------------------------------------------- pure: pipelines
def group_pipeline(
    match: dict[str, Any], dimensions: Sequence[str], measures: Sequence[str] = ("complaints",)
) -> Pipeline:
    """Return ``[$match, $group]`` summing ``measures`` per combination of ``dimensions``.

    The ``$match`` stage is omitted when ``match`` is empty. Null dimension
    values form their own group, so the result always sums to the matched total.
    """
    if not measures:
        raise ValueError("at least one measure is required")
    group: dict[str, Any] = {"_id": {name: f"${name}" for name in dimensions}}
    group.update({name: {"$sum": f"${name}"} for name in measures})
    return [*([{"$match": match}] if match else []), {"$group": group}]


def cube_pipeline(
    filters: Filters, dimensions: Sequence[str], measures: Sequence[str] = ("complaints",)
) -> Pipeline:
    """Return the pipeline of ``agg_monthly_cube`` rolled up to ``dimensions`` under ``filters``."""
    _require_known(dimensions, CUBE_DIMENSIONS, "cube dimension")
    _require_known(measures, CUBE_MEASURES, "cube measure")
    return group_pipeline(cube_match(filters), dimensions, measures)


def issue_pipeline(filters: Filters, dimensions: Sequence[str], taxonomy_era: str | None = None) -> Pipeline:
    """Return the pipeline of ``agg_issue_monthly`` rolled up to ``dimensions``."""
    _require_known(dimensions, ISSUE_DIMENSIONS, "issue dimension")
    return group_pipeline(issue_match(filters, taxonomy_era), dimensions)


def company_pipeline(
    filters: Filters,
    dimensions: Sequence[str],
    measures: Sequence[str] = ("complaints",),
    company: str | None = None,
) -> Pipeline:
    """Return the pipeline of ``agg_company_monthly`` rolled up to ``dimensions``."""
    _require_known(dimensions, COMPANY_DIMENSIONS, "company dimension")
    return group_pipeline(company_match(filters, company), dimensions, measures)


def mixed_month_pipeline(filters: Filters, months: Sequence[str]) -> Pipeline:
    """Return the ``complaints`` pipeline counting era x issue group in the given months."""
    return [
        {"$match": complaints_month_match(filters, months)},
        {
            "$group": {
                "_id": {"taxonomy_era": "$taxonomy_era", "issue_group_std": "$issue_group_std"},
                "complaints": {"$sum": 1},
            }
        },
    ]


def _require_known(names: Sequence[str], known: Sequence[str], what: str) -> None:
    unknown = [name for name in names if name not in known]
    if unknown:
        raise ValueError(f"unknown {what}: {unknown}; known: {list(known)}")


# ---------------------------------------------------------- pure: frames
def frame_from_groups(
    documents: Sequence[dict[str, Any]], dimensions: Sequence[str], measures: Sequence[str]
) -> pd.DataFrame:
    """Turn ``$group`` results into a frame: one column per dimension and measure.

    Measures are integers; null dimension values stay ``None``; rows are
    sorted by the dimensions (nulls last).
    """
    records = [
        {
            **{name: (document.get("_id") or {}).get(name) for name in dimensions},
            **{name: document.get(name, 0) for name in measures},
        }
        for document in documents
    ]
    frame = pd.DataFrame(records, columns=[*dimensions, *measures])
    for name in measures:
        frame[name] = pd.to_numeric(frame[name], errors="coerce").fillna(0).astype("int64")
    for name in dimensions:
        frame[name] = frame[name].astype(object).where(frame[name].notna(), None)
    if frame.empty or not dimensions:
        return frame
    return frame.sort_values(list(dimensions), na_position="last", key=_sort_key).reset_index(drop=True)


def _sort_key(column: pd.Series) -> pd.Series:
    """Sort mixed string/None columns without comparing ``None`` to ``str``."""
    return column.map(lambda value: "" if value is None else str(value))


def months_between(months: Sequence[str], month_from: str | None, month_to: str | None) -> list[str]:
    """Return the months of ``months`` inside the inclusive period, in order."""
    return [
        month
        for month in sorted(months)
        if (month_from is None or month >= month_from) and (month_to is None or month <= month_to)
    ]


def split_month_eras(era_months: pd.DataFrame) -> tuple[dict[str, str], list[str]]:
    """Classify months by the taxonomies present in them.

    ``era_months`` has ``taxonomy_era`` and ``year_month``. Returns
    ``({month: era} for months with one taxonomy, [months with both])``.
    """
    single: dict[str, str] = {}
    mixed: list[str] = []
    for month, eras in era_months.groupby("year_month")["taxonomy_era"]:
        present = sorted({era for era in eras if era is not None})
        if len(present) == 1:
            single[str(month)] = present[0]
        elif present:
            mixed.append(str(month))
    return single, sorted(mixed)


def assign_eras(
    month_issue_groups: pd.DataFrame, month_eras: dict[str, str], mixed: pd.DataFrame
) -> pd.DataFrame:
    """Return complaints per ``taxonomy_era`` x ``issue_group_std``.

    ``month_issue_groups`` (``year_month``, ``issue_group_std``,
    ``complaints``) supplies the months with a single taxonomy; ``mixed``
    (``taxonomy_era``, ``issue_group_std``, ``complaints``) supplies the months
    where both were in use. Months of ``month_issue_groups`` absent from
    ``month_eras`` are ignored: they are the mixed months, already counted.
    """
    columns = ["taxonomy_era", "issue_group_std", "complaints"]
    single = month_issue_groups[month_issue_groups["year_month"].isin(list(month_eras))].copy()
    single["taxonomy_era"] = single["year_month"].map(month_eras)
    combined = pd.concat([single[columns], mixed[columns]], ignore_index=True)
    if combined.empty:
        return pd.DataFrame(columns=columns).astype({"complaints": "int64"})
    result = combined.groupby(["taxonomy_era", "issue_group_std"], dropna=False, as_index=False)[
        "complaints"
    ].sum()
    result["complaints"] = result["complaints"].astype("int64")
    return result.sort_values(columns[:2], key=_sort_key).reset_index(drop=True)


def order_by_volume(frame: pd.DataFrame, column: str) -> tuple[str, ...]:
    """Return the non-null values of ``column`` ordered by complaints (largest first, then name)."""
    if frame.empty:
        return ()
    totals = frame.dropna(subset=[column]).groupby(column)["complaints"].sum().reset_index()
    totals = totals.sort_values(["complaints", column], ascending=[False, True])
    return tuple(str(value) for value in totals[column])


# ------------------------------------------------------------ connection
def timeout_ms() -> int:
    """Server selection timeout of the dashboard (``DASHBOARD_MONGO_TIMEOUT_MS``, default 2.5 s)."""
    raw = os.environ.get(TIMEOUT_VARIABLE, "")
    return int(raw) if raw.isdigit() and int(raw) > 0 else DEFAULT_TIMEOUT_MS


@st.cache_resource(show_spinner=False)
def _client(uri: str, selection_timeout_ms: int) -> MongoClient[dict[str, Any]]:
    """Return one shared client per deployment (thread-safe, pooled)."""
    return MongoClient(
        uri,
        appname=f"{APP_NAME}-dashboard",
        serverSelectionTimeoutMS=selection_timeout_ms,
        connectTimeoutMS=selection_timeout_ms,
        socketTimeoutMS=SOCKET_TIMEOUT_MS,
        retryReads=True,
        tz_aware=True,
        tzinfo=UTC,
    )


def configured_source(token: str = "") -> Source:
    """Return the deployment and database named by the environment (``MONGO_URI``, ``MONGO_DB``)."""
    settings = get_settings()
    return Source(uri=settings.mongo_uri, database=settings.mongo_db, token=token)


def _database(source: Source) -> Any:
    return _client(source.uri, timeout_ms())[source.database]


# ----------------------------------------------------------- query log
@dataclass(frozen=True)
class QueryTiming:
    """One executed or cache-served query, for the timings table."""

    label: str
    collection: str
    milliseconds: float
    cached: bool
    rows: int


_TIMINGS: deque[QueryTiming] = deque(maxlen=200)
_EXECUTIONS = {"count": 0}


def recent_timings() -> list[QueryTiming]:
    """Return the most recent query timings of this server process (newest last)."""
    return list(_TIMINGS)


def clear_timings() -> None:
    """Forget the recorded timings."""
    _TIMINGS.clear()


# ------------------------------------------------------------ executors
@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False, max_entries=512)
def _cached_aggregate(
    uri: str, database: str, token: str, collection: str, pipeline_json: str
) -> list[dict[str, Any]]:
    """Run one aggregation. Every argument is part of the cache key (``token`` = serving refresh)."""
    _EXECUTIONS["count"] += 1
    pipeline = json_util.loads(pipeline_json)
    handle = _client(uri, timeout_ms())[database][collection]
    return list(handle.aggregate(pipeline, allowDiskUse=True))


def aggregate(source: Source, collection: str, pipeline: Pipeline, label: str = "") -> list[dict[str, Any]]:
    """Run ``pipeline`` on ``collection`` through the cache and record its timing."""
    before = _EXECUTIONS["count"]
    started = time.perf_counter()
    try:
        documents = _cached_aggregate(
            source.uri, source.database, source.token, collection, json_util.dumps(pipeline)
        )
    except PyMongoError as error:
        raise DatabaseUnavailable(str(error)) from error
    elapsed = (time.perf_counter() - started) * 1000
    cached = _EXECUTIONS["count"] == before
    _TIMINGS.append(QueryTiming(label or collection, collection, elapsed, cached, len(documents)))
    return documents


def direct_read(source: Source, collection: str, label: str, operation: Callable[[Any], Any]) -> Any:
    """Run an uncached read (``find_one``, a short ``find``, a metadata count) and record its timing.

    Used for the few reads that must always be current: the freshness
    document, the run log and the high-water mark.
    """
    started = time.perf_counter()
    try:
        result = operation(_database(source)[collection])
    except PyMongoError as error:
        raise DatabaseUnavailable(str(error)) from error
    elapsed = (time.perf_counter() - started) * 1000
    rows = len(result) if isinstance(result, list) else int(result is not None)
    _TIMINGS.append(QueryTiming(label, collection, elapsed, False, rows))
    return result


def read_freshness(source: Source) -> Freshness | None:
    """Read the freshness document (never cached: it is the availability check and the cache key).

    Returns ``None`` when the database is reachable but was never loaded.
    Raises :class:`DatabaseUnavailable` when MongoDB cannot be reached.
    """
    document = direct_read(
        source,
        PLATFORM_META,
        "freshness document",
        lambda collection: collection.find_one({"_id": FRESHNESS_DOCUMENT_ID}),
    )
    if not document:
        return None
    latest = document.get("latest_date_received")
    rows = document.get("curated_rows")
    return Freshness(
        latest_date_received=latest.date() if isinstance(latest, datetime) else latest,
        latest_ingestion_at=document.get("latest_ingestion_at"),
        latest_curation_at=document.get("latest_curation_at"),
        latest_serving_refresh_at=document.get("latest_serving_refresh_at"),
        curated_rows=int(rows) if rows is not None else None,
        curation_run_id=document.get("curation_run_id"),
        load_run_id=document.get("load_run_id"),
        mapping_version=document.get("mapping_version"),
        quality_status=document.get("quality_status"),
        source_meta=document.get("source_meta") or {},
    )


def cube_frame(
    source: Source,
    filters: Filters,
    dimensions: Sequence[str],
    measures: Sequence[str] = ("complaints",),
    label: str = "",
) -> pd.DataFrame:
    """Return ``agg_monthly_cube`` rolled up to ``dimensions`` under all five filters."""
    documents = aggregate(source, AGG_MONTHLY_CUBE, cube_pipeline(filters, dimensions, measures), label)
    return frame_from_groups(documents, dimensions, measures)


def issue_frame(
    source: Source,
    filters: Filters,
    dimensions: Sequence[str],
    taxonomy_era: str | None = None,
    label: str = "",
) -> pd.DataFrame:
    """Return ``agg_issue_monthly`` rolled up to ``dimensions`` (period and sub-product filters)."""
    documents = aggregate(source, AGG_ISSUE_MONTHLY, issue_pipeline(filters, dimensions, taxonomy_era), label)
    return frame_from_groups(documents, dimensions, ("complaints",))


def company_frame(
    source: Source,
    filters: Filters,
    dimensions: Sequence[str],
    measures: Sequence[str] = ("complaints",),
    company: str | None = None,
    label: str = "",
) -> pd.DataFrame:
    """Return ``agg_company_monthly`` rolled up to ``dimensions`` (period and sub-product filters)."""
    pipeline = company_pipeline(filters, dimensions, measures, company)
    return frame_from_groups(aggregate(source, AGG_COMPANY_MONTHLY, pipeline, label), dimensions, measures)


def company_response_measures(source: Source) -> tuple[str, ...]:
    """Return the ``response_*`` measure names present in ``agg_company_monthly``."""
    pipeline: Pipeline = [{"$limit": 1}, {"$project": {"_id": 0}}]
    documents = aggregate(source, AGG_COMPANY_MONTHLY, pipeline, "company aggregate fields")
    if not documents:
        return ()
    return tuple(sorted(name for name in documents[0] if name.startswith(RESPONSE_MEASURE_PREFIX)))


def population_frame(source: Source) -> pd.DataFrame:
    """Return resident population per ``state`` x ``year`` from ``agg_state_summary``.

    Columns: ``state``, ``year``, ``population``, ``population_year`` (the
    year of the Census estimate actually used). Rows without a figure are kept
    with a null population.
    """
    pipeline: Pipeline = [
        {"$project": {"_id": 0, "state": 1, "year": 1, "population": 1, "population_year": 1}}
    ]
    documents = aggregate(source, AGG_STATE_SUMMARY, pipeline, "state population")
    frame = pd.DataFrame(documents, columns=["state", "year", "population", "population_year"])
    frame["state"] = frame["state"].astype(object).where(frame["state"].notna(), None)
    for name in ("year", "population", "population_year"):
        frame[name] = pd.to_numeric(frame[name], errors="coerce")
    return frame


def era_issue_groups(source: Source, filters: Filters) -> tuple[pd.DataFrame, list[str]]:
    """Return complaints per taxonomy era x issue group under all five filters.

    Months in which a single taxonomy was in use are read from the cube; the
    months where both were in use (returned as the second value) are counted
    by one indexed ``$group`` on ``complaints``. The result therefore equals a
    complaint-level cross-tabulation exactly.
    """
    era_months = issue_frame(
        source, filters.only(), ("taxonomy_era", "year_month"), label="taxonomy eras per month"
    )
    month_eras, mixed_months = split_month_eras(era_months)
    by_month = cube_frame(source, filters, ("year_month", "issue_group_std"), label="issue groups per month")
    measures = ("complaints",)
    dimensions = ("taxonomy_era", "issue_group_std")
    if mixed_months:
        pipeline = mixed_month_pipeline(filters, mixed_months)
        documents = aggregate(source, COMPLAINTS, pipeline, "era x issue group in mixed months")
        mixed = frame_from_groups(documents, dimensions, measures)
    else:
        mixed = frame_from_groups([], dimensions, measures)
    return assign_eras(by_month, month_eras, mixed), mixed_months


def filter_options(source: Source) -> FilterOptions:
    """Return the values offered by the sidebar filters (three small cube roll-ups, cached)."""
    everything = Filters()
    months = cube_frame(source, everything, ("year_month",), label="filter options: months")
    categories = cube_frame(
        source,
        everything,
        ("sub_product_std", "submitted_via", "issue_group_std"),
        label="filter options: categories",
    )
    states = cube_frame(source, everything, ("state",), label="filter options: states")
    codes = sorted(str(value) for value in states["state"].dropna())
    if states["state"].isna().any():
        codes.append(MISSING_STATE)
    return FilterOptions(
        months=tuple(sorted(str(month) for month in months["year_month"].dropna())),
        sub_products=order_by_volume(categories, "sub_product_std"),
        states=tuple(codes),
        channels=order_by_volume(categories, "submitted_via"),
        issue_groups=order_by_volume(categories, "issue_group_std"),
    )


def collection_totals(source: Source) -> dict[str, int]:
    """Return ``sum(complaints)`` of each aggregate and the document count of ``complaints``.

    The document count comes from the collection metadata (no scan).
    """
    count = direct_read(
        source,
        COMPLAINTS,
        "reconciliation: complaints (metadata count)",
        lambda collection: collection.estimated_document_count(),
    )
    totals: dict[str, int] = {COMPLAINTS: int(count)}
    pipeline: Pipeline = [{"$group": {"_id": None, "complaints": {"$sum": "$complaints"}}}]
    for name in AGGREGATE_COLLECTIONS:
        documents = aggregate(source, name, pipeline, f"reconciliation: {name}")
        totals[name] = int(documents[0]["complaints"]) if documents else 0
    return totals


def latest_quality_report(source: Source) -> dict[str, Any] | None:
    """Return the most recent quality report (by ``generated_at``), or ``None``."""
    pipeline: Pipeline = [{"$sort": {"generated_at": -1}}, {"$limit": 1}]
    documents = aggregate(source, QUALITY_REPORTS, pipeline, "latest quality report")
    return documents[0] if documents else None


def recent_runs(source: Source, limit: int = 15) -> list[dict[str, Any]]:
    """Return the latest pipeline runs, newest first (uncached: a run may be in progress)."""
    return direct_read(
        source,
        PIPELINE_RUNS,
        "latest pipeline runs",
        lambda collection: list(collection.find({}).sort("started_at", -1).limit(int(limit))),
    )


def high_water_mark(source: Source) -> dict[str, Any] | None:
    """Return the high-water mark recorded by the newest successful incremental run, if any."""
    criteria = {
        "run_type": "ingestion_incremental",
        "summary.high_water_mark_after": {"$ne": None},
    }
    document = direct_read(
        source,
        PIPELINE_RUNS,
        "high-water mark",
        lambda collection: collection.find_one(criteria, sort=[("started_at", -1)]),
    )
    if not document:
        return None
    mark = (document.get("summary") or {}).get("high_water_mark_after")
    return dict(mark) if isinstance(mark, dict) else None

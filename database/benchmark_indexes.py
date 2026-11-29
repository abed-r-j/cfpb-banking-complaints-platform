"""Measure what each index buys, on identical data and identical queries.

    python -m database.benchmark_indexes [--runs 9] [--output-dir docs/evidence]

The benchmark queries are of two kinds (see :func:`build_queries`):

* the dashboard's own pipelines (``database.queries.DASHBOARD_QUERIES``, the
  exact ``$match`` and ``$group`` the Streamlit pages send, multi-select
  filters as ``$in``), one per aggregate collection plus the one complaint-level
  read, so that every index the dashboard relies on has before/after evidence;
* complaint-level drill-down queries that no dashboard page runs. They show
  what the ``complaints`` indexes buy for ad hoc analysis in ``mongosh``,
  including one case where an index does not pay off.

For every benchmark query the script

1. drops the query-only indexes of the collection (``_id`` and the unique
   ``complaint_id`` index stay),
2. records ``explain("executionStats")`` and the median wall time of N runs,
3. creates the indexes of ``database/indexes.py`` again,
4. records the same two measurements,

and writes ``index_benchmark.json`` (everything measured),
``index_benchmark.md`` (a table and a verdict per query) and appends one line
to ``index_benchmark_history.jsonl`` (medians of every run). The verdicts are
computed from the measurements, including the cases where an index does not
help.

The indexes are restored in a ``finally`` block: after a failed query, after
Ctrl+C and after ``docker stop`` (SIGTERM is turned into a normal exit). Only
a hard kill or a crash of the machine can leave them dropped; any later load
or ``python -m database.indexes`` creates them again, and the dashboard stays
correct without them (only slower).

Wall time is measured in the client (query, network and decoding included)
after one warm-up run, so both phases read from a warm cache.
"""

from __future__ import annotations

import argparse
import json
import signal
import statistics
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType
from typing import Any

from pymongo.database import Database

from config.logging import get_logger, setup_logging
from database.client import (
    AGG_COMPANY_MONTHLY,
    AGG_MONTHLY_CUBE,
    COMPLAINTS,
    FRESHNESS_DOCUMENT_ID,
    PLATFORM_META,
    MongoDocument,
    mongo_database,
)
from database.indexes import (
    create_collection_indexes,
    drop_secondary_indexes,
    ensure_indexes,
    secondary_specs_for,
)
from database.queries import (
    QuerySpec,
    dashboard_company_profile,
    dashboard_company_volumes,
    dashboard_issue_labels,
    dashboard_mixed_month_eras,
    dashboard_month_by_state,
    month_start,
    next_month,
    to_mongosh,
)
from database.run_log import utc_now

log = get_logger(__name__)

DEFAULT_RUNS = 9
DEFAULT_OUTPUT_DIR = Path("docs/evidence")
PHASE_WITHOUT = "without_indexes"
PHASE_WITH = "with_indexes"
ACCESS_STAGES: frozenset[str] = frozenset(
    {
        "COLLSCAN",
        "IXSCAN",
        "COUNT_SCAN",
        "DISTINCT_SCAN",
        "EXPRESS_IXSCAN",
        "EXPRESS_CLUSTERED_IXSCAN",
        "IDHACK",
    }
)
_CHILD_KEYS: tuple[str, ...] = (
    "inputStage",
    "queryPlan",
    "outerStage",
    "innerStage",
    "thenStage",
    "elseStage",
)
HISTORY_FILE_NAME = "index_benchmark_history.jsonl"
"""One line per benchmark run (medians and speed-ups), so the run-to-run spread stays visible."""
CACHE_PRESSURE_SHARE = 0.5
"""Share of the cache above which collection scans are expected to cause evictions."""
MEANINGFUL_SPEEDUP = 1.5
"""A median must improve by this factor before the verdict calls the index a gain."""
MIXED_TAXONOMY_MONTH = "2017-04"
"""The month in which both taxonomies were in use: the dashboard reads ``complaints`` for it."""
DASHBOARD_STATES = 2
"""States selected in the benchmarked multi-select filter (the largest ones)."""


@dataclass(frozen=True)
class BenchmarkQuery:
    """One dashboard-style query: a filter plus an optional grouping."""

    name: str
    description: str
    expectation: str
    collection: str
    criteria: dict[str, Any]
    group: dict[str, Any] | None

    @property
    def pipeline(self) -> list[dict[str, Any]]:
        """The aggregation pipeline that is measured."""
        stages: list[dict[str, Any]] = [{"$match": self.criteria}]
        stages.append({"$group": self.group} if self.group else {"$count": "complaints"})
        return stages


# ------------------------------------------------------------------- queries
def _months_back(year_month: str, months: int) -> str:
    year, month = (int(part) for part in year_month.split("-"))
    index = year * 12 + (month - 1) - months
    return f"{index // 12:04d}-{index % 12 + 1:02d}"


def _period(first_month: str, last_month: str) -> dict[str, datetime]:
    """Return a half-open ``date_received`` range covering the two months inclusive."""
    return {"$gte": month_start(first_month), "$lt": month_start(next_month(last_month))}


def _top_values(db: Database[MongoDocument], collection: str, field: str, count: int) -> list[Any]:
    """Return the ``count`` non-null values of ``field`` with the most complaints, largest first."""
    rows = list(
        db[collection].aggregate(
            [
                {"$match": {field: {"$ne": None}}},
                {"$group": {"_id": f"${field}", "complaints": {"$sum": "$complaints"}}},
                {"$sort": {"complaints": -1, "_id": 1}},
                {"$limit": count},
            ]
        )
    )
    if not rows:
        raise RuntimeError(f"{collection} is empty; load the serving layer before benchmarking")
    return [row["_id"] for row in rows]


def _top_value(db: Database[MongoDocument], collection: str, field: str) -> Any:
    """Return the non-null value of ``field`` with the most complaints in an aggregate collection."""
    return _top_values(db, collection, field, 1)[0]


def dashboard_query(name: str, description: str, expectation: str, spec: QuerySpec) -> BenchmarkQuery:
    """Wrap one of the dashboard's own pipelines (``[$match, $group]``) as a benchmark query."""
    operators = [next(iter(stage)) for stage in spec.pipeline]
    if operators != ["$match", "$group"]:
        raise ValueError(f"{name}: a filtered dashboard pipeline is [$match, $group], got {operators}")
    return BenchmarkQuery(
        name,
        description,
        expectation,
        spec.collection,
        spec.pipeline[0]["$match"],
        spec.pipeline[1]["$group"],
    )


def build_dashboard_queries(db: Database[MongoDocument], last_month: str) -> list[BenchmarkQuery]:
    """Return the pipelines the dashboard pages send, with filter values that exist in the data."""
    first_24, first_12 = _months_back(last_month, 23), _months_back(last_month, 11)
    states = _top_values(db, AGG_MONTHLY_CUBE, "state", DASHBOARD_STATES)
    sub_product = _top_value(db, AGG_MONTHLY_CUBE, "sub_product_std")
    company = _top_value(db, AGG_COMPANY_MONTHLY, "company")
    chosen = " and ".join(str(state) for state in states)
    return [
        dashboard_query(
            "dashboard_month_by_state",
            f"Dashboard, Geography page: complaints per month and state, last 24 months, states {chosen} "
            "selected in the sidebar (agg_monthly_cube).",
            "Period range then state $in: both are keys of ix_month_state, so only the cube documents "
            "of those months and states are read.",
            dashboard_month_by_state(first_24, last_month, states),
        ),
        dashboard_query(
            "dashboard_issue_labels",
            f"Dashboard, Issues page: CFPB issue and sub-issue labels per era, last 24 months, "
            f"sub-product '{sub_product}' selected (agg_issue_monthly).",
            "Period range then sub-product $in: the keys of ix_month_subproduct.",
            dashboard_issue_labels(first_24, last_month, [sub_product]),
        ),
        dashboard_query(
            "dashboard_company_volumes",
            "Dashboard, Companies page: complaint volume of every company, last 12 months "
            "(agg_company_monthly).",
            "A period range and no company: ix_month_company bounds the scan to those months.",
            dashboard_company_volumes(first_12, last_month),
        ),
        dashboard_query(
            "dashboard_company_profile",
            "Dashboard, Companies page: monthly volume and timely counts of the company with the most "
            "complaints, last 24 months (agg_company_monthly).",
            "Equality on company then the period range: the key order of ix_company_month.",
            dashboard_company_profile(company, first_24, last_month),
        ),
        dashboard_query(
            "dashboard_mixed_month_eras",
            f"Dashboard, Issues page: complaints per taxonomy era and issue group in {MIXED_TAXONOMY_MONTH} "
            f"(both taxonomies in use), states {chosen} selected. The dashboard's only read of complaints.",
            "One month of date_received plus state $in: ix_date_received or ix_state_date bounds the "
            "scan to that month instead of the whole collection.",
            dashboard_mixed_month_eras([MIXED_TAXONOMY_MONTH], states),
        ),
    ]


def build_queries(db: Database[MongoDocument]) -> list[BenchmarkQuery]:
    """Return the benchmark queries, parameterised with values that exist in the data.

    First the dashboard's own pipelines (:func:`build_dashboard_queries`), then
    the complaint-level drill-down queries, which no dashboard page runs. The
    periods end at the latest month in the serving layer; the state, the
    company and the response category are the largest ones, which is the
    hardest case for an index (the least selective equality).
    """
    freshness = db[PLATFORM_META].find_one({"_id": FRESHNESS_DOCUMENT_ID})
    if not freshness or not freshness.get("latest_date_received"):
        raise RuntimeError("no freshness document; load the serving layer before benchmarking")
    last_month = freshness["latest_date_received"].strftime("%Y-%m")
    last_12 = _period(_months_back(last_month, 11), last_month)
    last_24 = _period(_months_back(last_month, 23), last_month)
    last_60 = _period(_months_back(last_month, 59), last_month)
    state = _top_value(db, AGG_MONTHLY_CUBE, "state")
    sub_product = _top_value(db, AGG_MONTHLY_CUBE, "sub_product_std")
    issue_group = _top_value(db, AGG_MONTHLY_CUBE, "issue_group_std")
    response = _top_value(db, AGG_MONTHLY_CUBE, "company_response_std")
    company = _top_value(db, AGG_COMPANY_MONTHLY, "company")
    month_key = {"$dateToString": {"date": "$date_received", "format": "%Y-%m"}}
    return [
        *build_dashboard_queries(db, last_month),
        BenchmarkQuery(
            "state_monthly_trend",
            f"Drill-down, not a dashboard view: monthly complaints of the largest state ({state}) "
            "over the last 24 months.",
            "Equality on state then a date range: ix_state_date bounds the scan to the matching documents.",
            COMPLAINTS,
            {"state": state, "date_received": last_24},
            {"_id": month_key, "complaints": {"$sum": 1}},
        ),
        BenchmarkQuery(
            "sub_product_issue_responses",
            f"Drill-down, not a dashboard view: response mix for '{sub_product}' and '{issue_group}' "
            "over the last 12 months.",
            "Two equalities then a date range: ix_subproduct_issue_date serves all three predicates.",
            COMPLAINTS,
            {"sub_product_std": sub_product, "issue_group_std": issue_group, "date_received": last_12},
            {"_id": "$company_response_std", "complaints": {"$sum": 1}},
        ),
        BenchmarkQuery(
            "company_profile",
            "Drill-down, not a dashboard view: monthly complaints of the company with the most "
            "complaints, whole history.",
            "Equality on a high-cardinality field: ix_company_date reads only that company's documents.",
            COMPLAINTS,
            {"company": company},
            {"_id": month_key, "complaints": {"$sum": 1}},
        ),
        BenchmarkQuery(
            "recent_period_by_channel",
            "Drill-down, not a dashboard view: complaints per submission channel over the last 12 "
            "months (no other filter).",
            "A range only: ix_date_received bounds the scan, but every matching document is still fetched.",
            COMPLAINTS,
            {"date_received": last_12},
            {"_id": "$submitted_via", "complaints": {"$sum": 1}},
        ),
        BenchmarkQuery(
            "dominant_response_sub_products",
            f"Drill-down, not a dashboard view: sub-product mix of the most common response "
            f"('{response}') over the last 60 months.",
            "Low selectivity: the equality keeps most documents and the grouping field is not in the "
            "index, so an index scan plus a fetch per document may cost more than one collection scan.",
            COMPLAINTS,
            {"company_response_std": response, "date_received": last_60},
            {"_id": "$sub_product_std", "complaints": {"$sum": 1}},
        ),
        BenchmarkQuery(
            "state_period_count",
            f"Drill-down, not a dashboard view: number of complaints of {state} over the last 24 months.",
            "Both predicates are in ix_state_date and no other field is needed: the count can be "
            "answered from the index alone.",
            COMPLAINTS,
            {"state": state, "date_received": last_24},
            None,
        ),
        BenchmarkQuery(
            "cube_state_period",
            f"The same count read from agg_monthly_cube ({state}, last 24 months, one state as an "
            "equality): the collection the dashboard reads instead of complaints.",
            "The cube is small; ix_month_state narrows it further to the months and the state.",
            AGG_MONTHLY_CUBE,
            {"year_month": {"$gte": _months_back(last_month, 23), "$lte": last_month}, "state": state},
            {"_id": None, "complaints": {"$sum": "$complaints"}},
        ),
    ]


# -------------------------------------------------------------------- explain
def find_execution(explained: Any) -> dict[str, Any] | None:
    """Return the first sub-document of an explain output holding the plan and its statistics."""
    if isinstance(explained, dict):
        if "queryPlanner" in explained and "executionStats" in explained:
            return explained
        children: list[Any] = list(explained.values())
    elif isinstance(explained, list):
        children = explained
    else:
        return None
    for child in children:
        found = find_execution(child)
        if found is not None:
            return found
    return None


def plan_stages(plan: Any) -> list[dict[str, Any]]:
    """Return every stage of a winning plan, root first (classic and slot-based layouts)."""
    if not isinstance(plan, dict):
        return []
    stages = [plan] if "stage" in plan else []
    for key in _CHILD_KEYS:
        stages.extend(plan_stages(plan.get(key)))
    for child in plan.get("inputStages", []):
        stages.extend(plan_stages(child))
    return stages


def summarise_explain(explained: dict[str, Any]) -> dict[str, Any]:
    """Reduce an explain output to the numbers reported by the benchmark."""
    execution = find_execution(explained)
    if execution is None:
        raise ValueError("the explain output holds no executionStats")
    stages = plan_stages(execution["queryPlanner"]["winningPlan"])
    names = list(dict.fromkeys(stage["stage"] for stage in stages))
    access = [stage for stage in stages if stage["stage"] in ACCESS_STAGES]
    stats = execution["executionStats"]
    return {
        "winning_plan_stages": names,
        "access_stage": access[0]["stage"] if access else (names[-1] if names else None),
        "index_name": next((stage["indexName"] for stage in access if "indexName" in stage), None),
        "total_docs_examined": stats["totalDocsExamined"],
        "total_keys_examined": stats["totalKeysExamined"],
        "execution_time_millis": stats["executionTimeMillis"],
        "n_returned": stats["nReturned"],
    }


# ---------------------------------------------------------------- measurement
def explain_query(db: Database[MongoDocument], query: BenchmarkQuery) -> dict[str, Any]:
    """Return the summarised ``explain("executionStats")`` of ``query``."""
    explained = db.command(
        "explain",
        {"aggregate": query.collection, "pipeline": query.pipeline, "cursor": {}},
        verbosity="executionStats",
    )
    return summarise_explain(explained)


def time_query(db: Database[MongoDocument], query: BenchmarkQuery, runs: int) -> dict[str, Any]:
    """Run ``query`` once to warm up, then ``runs`` times; return the wall times in milliseconds."""
    collection = db[query.collection]
    result = list(collection.aggregate(query.pipeline))
    samples: list[float] = []
    for _ in range(runs):
        started = time.perf_counter()
        result = list(collection.aggregate(query.pipeline))
        samples.append((time.perf_counter() - started) * 1000)
    return {
        "runs": runs,
        "median_ms": round(statistics.median(samples), 2),
        "min_ms": round(min(samples), 2),
        "max_ms": round(max(samples), 2),
        "result_documents": len(result),
        "result_complaints": sum(int(document.get("complaints", 0)) for document in result),
    }


def measure(db: Database[MongoDocument], query: BenchmarkQuery, runs: int) -> dict[str, Any]:
    """Return the timings and the explain summary of ``query`` in the current index state.

    The timed runs come first, so the explain statistics are also taken on a warm cache.
    """
    timing = time_query(db, query, runs)
    return {"explain": explain_query(db, query), "timing": timing}


def index_footprint(db: Database[MongoDocument], collection: str) -> dict[str, Any]:
    """Return the document count and the size of every index of ``collection``."""
    stats = db.command("collStats", collection)
    return {
        "documents": stats["count"],
        "data_size_bytes": stats["size"],
        "storage_size_bytes": stats["storageSize"],
        "index_sizes_bytes": stats["indexSizes"],
        "total_index_size_bytes": stats["totalIndexSize"],
    }


def verdict(
    query: BenchmarkQuery, without: dict[str, Any], with_indexes: dict[str, Any], documents: int
) -> str:
    """Return one sentence, computed from the measurements, on whether the index helped."""
    before, after = without["timing"]["median_ms"], with_indexes["timing"]["median_ms"]
    plan = with_indexes["explain"]
    examined_before = without["explain"]["total_docs_examined"]
    examined_after = plan["total_docs_examined"]
    ratio = before / after if after > 0 else float("inf")
    used = plan["index_name"]
    if used is None:
        return (
            f"The planner did not use an index ({plan['access_stage']}); median {before} ms before "
            f"and {after} ms after."
        )
    share = examined_after / documents if documents else 0.0
    fetched = (
        "0 (answered from the index alone)"
        if examined_after == 0
        else f"{examined_after:,} ({share:.1%} of the collection)"
    )
    examined = (
        f"documents examined {examined_before:,} -> {fetched}, keys examined {plan['total_keys_examined']:,}"
    )
    if ratio >= MEANINGFUL_SPEEDUP:
        return (
            f"Helps: {used} ({plan['access_stage']}), {examined}; "
            f"median {before} -> {after} ms ({ratio:.1f}x faster)."
        )
    if ratio > 1 / MEANINGFUL_SPEEDUP:
        return (
            f"No meaningful gain: {used} is used, {examined}; median {before} -> {after} ms "
            f"({ratio:.2f}x), within noise of the collection scan."
        )
    return (
        f"Slower with the index: {used} is used, {examined}; median {before} -> {after} ms "
        f"({1 / ratio:.1f}x slower), because fetching that many documents one by one through the "
        "index costs more than one sequential scan."
    )


def run_benchmark(db: Database[MongoDocument], runs: int = DEFAULT_RUNS) -> dict[str, Any]:
    """Measure every benchmark query without and with the indexes; restore the indexes at the end."""
    queries = build_queries(db)
    collections = list(dict.fromkeys(query.collection for query in queries))
    results: dict[str, dict[str, Any]] = {query.name: {} for query in queries}
    build_seconds: dict[str, float] = {}
    started_at = utc_now()
    try:
        dropped = {name: drop_secondary_indexes(db, name) for name in collections}
        log.info("secondary indexes dropped", extra={"dropped": dropped})
        for query in queries:
            results[query.name][PHASE_WITHOUT] = measure(db, query, runs)
        for name in collections:
            clock = time.perf_counter()
            create_collection_indexes(db[name], secondary_specs_for(name))
            build_seconds[name] = round(time.perf_counter() - clock, 2)
        for query in queries:
            results[query.name][PHASE_WITH] = measure(db, query, runs)
    finally:
        # Also reached on Ctrl+C and on SIGTERM (see main): the indexes never stay dropped.
        ensure_indexes(db)
        log.info("indexes restored", extra={"collections": collections})
    footprint = {name: index_footprint(db, name) for name in collections}
    freshness = db[PLATFORM_META].find_one({"_id": FRESHNESS_DOCUMENT_ID}) or {}
    server = db.client.server_info()
    cache = db.client.admin.command("serverStatus")["wiredTiger"]["cache"]
    report_queries = []
    for query in queries:
        without, with_indexes = results[query.name][PHASE_WITHOUT], results[query.name][PHASE_WITH]
        same_result = (
            without["timing"]["result_complaints"] == with_indexes["timing"]["result_complaints"]
            and without["timing"]["result_documents"] == with_indexes["timing"]["result_documents"]
        )
        if not same_result:
            raise RuntimeError(f"query {query.name} returned different results in the two phases")
        report_queries.append(
            {
                "name": query.name,
                "description": query.description,
                "expectation": query.expectation,
                "collection": query.collection,
                "pipeline": query.pipeline,
                PHASE_WITHOUT: without,
                PHASE_WITH: with_indexes,
                "verdict": verdict(query, without, with_indexes, footprint[query.collection]["documents"]),
            }
        )
    return {
        "generated_at": utc_now().isoformat(),
        "started_at": started_at.isoformat(),
        "database": db.name,
        "mongodb_version": server.get("version"),
        "runs_per_query": runs,
        "method": (
            "Same data and same pipelines in both phases. Phase 1: query-only indexes dropped. "
            "Phase 2: indexes of database/indexes.py created. Each phase: one warm-up run, the median "
            "client-side wall time of the timed runs, then explain('executionStats') once."
        ),
        "curated_rows": freshness.get("curated_rows"),
        "curation_run_id": freshness.get("curation_run_id"),
        "latest_date_received": freshness.get("latest_date_received"),
        "collections": footprint,
        "index_build_seconds": build_seconds,
        "wiredtiger_cache": {
            "maximum_bytes": int(cache["maximum bytes configured"]),
            "bytes_in_cache_after_run": int(cache["bytes currently in the cache"]),
        },
        "queries": report_queries,
    }


# ------------------------------------------------------------------ rendering
def _json_default(value: Any) -> str:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat()
    raise TypeError(f"cannot serialise {type(value).__name__}")


def _megabytes(size_bytes: int) -> str:
    return f"{size_bytes / 1_048_576:.1f} MB"


def cache_note(report: dict[str, Any]) -> list[str]:
    """Return the Markdown section that relates the collection sizes to the storage-engine cache.

    A collection scan has to bring every document through the cache. When
    the data is a large share of the cache, pages are evicted and read again,
    so the timings without indexes depend on what else used the cache; the
    section states the measured sizes so the spread (min-max) can be judged.
    """
    cache = report.get("wiredtiger_cache")
    if not cache:
        return []
    maximum = cache["maximum_bytes"]
    data = sum(footprint["data_size_bytes"] for footprint in report["collections"].values())
    share = data / maximum if maximum else 0.0
    lines = [
        "## Cache and run-to-run variation",
        "",
        f"WiredTiger cache: {_megabytes(maximum)} configured, "
        f"{_megabytes(cache['bytes_in_cache_after_run'])} in use after the run. The benchmarked "
        f"collections hold {_megabytes(data)} of uncompressed documents ({share:.0%} of the cache).",
        "",
    ]
    if share >= CACHE_PRESSURE_SHARE:
        lines += [
            "A collection scan has to pass every one of those documents through the cache, which starts "
            "evicting pages at 80% full, so scans compete with everything else MongoDB holds in memory: "
            "their timings (see the min-max column) change from run to run, and a speed-up computed "
            "against them changes with it. The index plans read a small part of the data and depend far "
            "less on the cache. Read the medians as orders of magnitude and the documents examined as "
            "exact; `index_benchmark_history.jsonl` keeps the medians of every run.",
            "",
        ]
    return lines


def render_markdown(report: dict[str, Any]) -> str:
    """Return the benchmark report as Markdown."""
    latest = report.get("latest_date_received")
    lines = [
        "# Index benchmark",
        "",
        f"Generated {report['generated_at']} by `python -m database.benchmark_indexes` on database "
        f"`{report['database']}` (MongoDB {report['mongodb_version']}): "
        f"{report['curated_rows']:,} complaints, "
        f"latest `date_received` {latest.date().isoformat() if isinstance(latest, datetime) else latest}, "
        f"curation run `{report['curation_run_id']}`. Do not edit by hand.",
        "",
        f"Method: {report['method']} Timed runs per query and phase: {report['runs_per_query']}.",
        "",
        "## Results",
        "",
        "| Query | Phase | Winning plan (access) | Index | Docs examined | Keys examined | "
        "executionTimeMillis | Median wall ms (min-max) |",
        "|---|---|---|---|---:|---:|---:|---:|",
    ]
    for query in report["queries"]:
        for phase, label in ((PHASE_WITHOUT, "no index"), (PHASE_WITH, "indexed")):
            explain, timing = query[phase]["explain"], query[phase]["timing"]
            lines.append(
                f"| `{query['name']}` | {label} | {explain['access_stage']} | "
                f"{'`' + explain['index_name'] + '`' if explain['index_name'] else '-'} | "
                f"{explain['total_docs_examined']:,} | {explain['total_keys_examined']:,} | "
                f"{explain['execution_time_millis']} | "
                f"{timing['median_ms']} ({timing['min_ms']}-{timing['max_ms']}) |"
            )
    lines += ["", "## Reading the results", ""]
    for query in report["queries"]:
        lines += [
            f"### `{query['name']}` on `{query['collection']}`",
            "",
            query["description"],
            "",
            f"- Expectation before measuring: {query['expectation']}",
            f"- Measured: {query['verdict']}",
            "- Full plan stages with indexes: "
            + " > ".join(query[PHASE_WITH]["explain"]["winning_plan_stages"]),
            "",
            "```javascript",
            to_mongosh(QuerySpec(query["collection"], query["pipeline"])),
            "```",
            "",
        ]
    lines += cache_note(report)
    lines += [
        "## Cost of the indexes",
        "",
        "| Collection | Documents | Data size | All indexes | Build time of the query indexes |",
        "|---|---:|---:|---:|---:|",
    ]
    for name, footprint in report["collections"].items():
        lines.append(
            f"| `{name}` | {footprint['documents']:,} | {_megabytes(footprint['data_size_bytes'])} | "
            f"{_megabytes(footprint['total_index_size_bytes'])} | "
            f"{report['index_build_seconds'].get(name)} s |"
        )
    lines += ["", "Size per index:", ""]
    for name, footprint in report["collections"].items():
        sizes = ", ".join(
            f"`{index}` {_megabytes(size)}" for index, size in sorted(footprint["index_sizes_bytes"].items())
        )
        lines.append(f"- `{name}`: {sizes}")
    lines.append("")
    return "\n".join(lines)


def write_report(report: dict[str, Any], output_dir: Path) -> tuple[Path, Path]:
    """Write ``index_benchmark.json`` and ``index_benchmark.md`` and return their paths."""
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path, markdown_path = output_dir / "index_benchmark.json", output_dir / "index_benchmark.md"
    json_path.write_text(
        json.dumps(report, indent=2, default=_json_default) + "\n", encoding="utf-8", newline="\n"
    )
    markdown_path.write_text(render_markdown(report), encoding="utf-8", newline="\n")
    with (output_dir / HISTORY_FILE_NAME).open("a", encoding="utf-8", newline="\n") as history:
        history.write(json.dumps(history_entry(report), default=_json_default) + "\n")
    return json_path, markdown_path


def history_entry(report: dict[str, Any]) -> dict[str, Any]:
    """Return the one-line summary of a run that is appended to the benchmark history."""
    queries = {}
    for query in report["queries"]:
        before = query[PHASE_WITHOUT]["timing"]["median_ms"]
        after = query[PHASE_WITH]["timing"]["median_ms"]
        queries[query["name"]] = {
            "no_index_median_ms": before,
            "indexed_median_ms": after,
            "speedup": round(before / after, 2) if after else None,
            "indexed_docs_examined": query[PHASE_WITH]["explain"]["total_docs_examined"],
        }
    return {
        "generated_at": report["generated_at"],
        "database": report["database"],
        "curated_rows": report["curated_rows"],
        "runs_per_query": report["runs_per_query"],
        "queries": queries,
    }


def _exit_on_sigterm(signum: int, frame: FrameType | None) -> None:
    """Turn ``docker stop`` into a normal interpreter exit, so ``finally`` blocks run."""
    raise SystemExit(143)


def main(argv: list[str] | None = None) -> int:
    """Run the benchmark against the configured database and write the two reports."""
    parser = argparse.ArgumentParser(description="Benchmark the serving-layer indexes.")
    parser.add_argument("--runs", type=int, default=DEFAULT_RUNS, help="timed runs per query and phase")
    parser.add_argument(
        "--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR, help="where to write the reports"
    )
    arguments = parser.parse_args(argv)
    if arguments.runs < 1:
        parser.error("--runs must be at least 1")
    setup_logging()
    # docker stop sends SIGTERM: leave through the finally block that restores the indexes.
    signal.signal(signal.SIGTERM, _exit_on_sigterm)
    started = time.perf_counter()
    with mongo_database() as db:
        report = run_benchmark(db, arguments.runs)
    json_path, markdown_path = write_report(report, arguments.output_dir)
    summary = {
        "command": "benchmark_indexes",
        "queries": len(report["queries"]),
        "json": str(json_path),
        "markdown": str(markdown_path),
        "duration_seconds": round(time.perf_counter() - started, 1),
    }
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())

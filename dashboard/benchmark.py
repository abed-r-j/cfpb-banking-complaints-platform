"""Measure the dashboard's queries, page by page, on the configured database.

``python -m dashboard.benchmark [--out docs/evidence/dashboard_query_timings.json] [--repeat 5]``

For every page the queries that page runs are executed through
``dashboard.data_access`` twice per scenario:

* **uncached**: the Streamlit cache is cleared first, so each number is the
  full round trip to MongoDB (median of ``--repeat`` runs);
* **cached**: the same call again, served from ``st.cache_data`` (the few
  reads that must always be current, such as the freshness document and the
  run log, are never cached and are counted in both columns).

Three scenarios are measured: the whole dataset (no filter: one collection
scan per aggregate), a period that leaves out only the first month (the worst
case: an index scan over almost every month) and a typical filtered selection
(one year, one state, one channel: a narrow index range). The script only reads.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import streamlit as st

from dashboard import data_access as da
from dashboard.data_access import Filters, Source

TARGET_MS = 1_000
"""Budget per query (server round trip, uncached)."""


def page_queries(source: Source, filters: Filters, company: str | None) -> dict[str, Callable[[], Any]]:
    """Return, per page, a function that runs exactly the queries of that page."""

    def shell() -> None:
        da.read_freshness(source)
        da.filter_options(source)

    def overview() -> None:
        measures = ("complaints", "timely_yes", "timely_no", "timely_invalid")
        da.cube_frame(
            source, filters, ("year_month", "sub_product_std"), measures, "overview: month x sub-product"
        )
        da.cube_frame(source, filters, ("submitted_via",), label="overview: submission channel")

    def issues() -> None:
        da.cube_frame(source, filters, ("year_month", "issue_group_std"), label="issue groups per month")
        da.era_issue_groups(source, filters)
        dimensions = ("taxonomy_era", "issue_src", "sub_issue_src")
        da.issue_frame(source, filters, dimensions, label="issues: source labels by era")

    def geography() -> None:
        da.cube_frame(source, filters, ("year_month", "state"), label="geography: month x state")
        da.population_frame(source)

    def responses() -> None:
        measures = (
            "complaints",
            "timely_yes",
            "timely_no",
            "timely_invalid",
            "interval_n",
            "interval_sum_days",
            "interval_negative",
            "interval_missing",
        )
        dimensions = ("year_month", "company_response_std")
        da.cube_frame(source, filters, dimensions, measures, "responses: month x category")
        da.company_frame(
            source, filters.only("sub_products"), ("company",), label="companies: volume per label"
        )
        if company is not None:
            profile = (*da.COMPANY_TIMELY_MEASURES, *da.company_response_measures(source))
            da.company_frame(
                source, filters, ("year_month",), profile, company=company, label="company profile"
            )

    def quality() -> None:
        da.latest_quality_report(source)
        da.collection_totals(source)
        da.high_water_mark(source)
        da.recent_runs(source)

    return {
        "sidebar (every page)": shell,
        "overview": overview,
        "issues": issues,
        "geography": geography,
        "companies-responses": responses,
        "data-quality": quality,
    }


def measure(run: Callable[[], Any], repeat: int) -> dict[str, Any]:
    """Time one page: uncached (cache cleared before each run) and cached."""
    uncached_totals: list[float] = []
    slowest: dict[str, float] = {}
    for _ in range(repeat):
        st.cache_data.clear()
        da.clear_timings()
        run()
        timings = da.recent_timings()
        uncached_totals.append(sum(timing.milliseconds for timing in timings))
        for timing in timings:
            slowest[timing.label] = max(slowest.get(timing.label, 0.0), timing.milliseconds)
    da.clear_timings()
    run()
    cached = da.recent_timings()
    return {
        "queries": len(cached),
        "uncached_total_ms_median": round(statistics.median(uncached_totals), 1),
        "uncached_total_ms_max": round(max(uncached_totals), 1),
        "slowest_query_ms_max": {label: round(value, 1) for label, value in sorted(slowest.items())},
        "cached_total_ms": round(sum(timing.milliseconds for timing in cached), 2),
        "served_from_cache": sum(timing.cached for timing in cached),
    }


def run(repeat: int = 5) -> dict[str, Any]:
    """Benchmark every page on the configured database and return the report."""
    base = da.configured_source()
    freshness = da.read_freshness(base)
    if freshness is None:
        raise SystemExit("the database holds no published dataset")
    source = da.configured_source(freshness.token)
    options = da.filter_options(source)
    companies = da.company_frame(source, Filters(), ("company",))
    company = str(companies.sort_values("complaints").iloc[-1]["company"]) if len(companies) else None
    last_year = options.months[-1][:4] if len(options.months) < 24 else str(int(options.months[-1][:4]) - 1)
    second_month = options.months[min(1, len(options.months) - 1)]
    scenarios = {
        "whole dataset (no filter)": Filters(),
        f"from {second_month} (index scan over almost every month)": Filters(month_from=second_month),
        f"{last_year}, state CA, channel Web": Filters(
            month_from=f"{last_year}-01", month_to=f"{last_year}-12", states=("CA",), channels=("Web",)
        ),
    }
    report: dict[str, Any] = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "database": source.database,
        "curated_rows": freshness.curated_rows,
        "curation_run_id": freshness.curation_run_id,
        "repeat": repeat,
        "target_ms_per_query": TARGET_MS,
        "company_profile_measured": "the label with the most complaints",
        "scenarios": {},
    }
    worst = 0.0
    for name, filters in scenarios.items():
        pages = {
            page: measure(action, repeat) for page, action in page_queries(source, filters, company).items()
        }
        report["scenarios"][name] = pages
        worst = max(
            [worst, *(value for page in pages.values() for value in page["slowest_query_ms_max"].values())]
        )
    report["slowest_query_ms"] = round(worst, 1)
    report["within_target"] = worst < TARGET_MS
    return report


def as_table(report: dict[str, Any]) -> str:
    """Return the report as a fixed-width text table."""
    lines = [
        f"database {report['database']}: {report['curated_rows']:,} complaints, "
        f"median of {report['repeat']} runs, target {report['target_ms_per_query']} ms per query",
    ]
    for scenario, pages in report["scenarios"].items():
        lines += [
            "",
            scenario,
            f"  {'page':24s}{'queries':>8s}{'uncached ms':>13s}{'slowest ms':>12s}{'cached ms':>11s}",
        ]
        for page, numbers in pages.items():
            slowest = max(numbers["slowest_query_ms_max"].values(), default=0.0)
            lines.append(
                f"  {page:24s}{numbers['queries']:>8d}{numbers['uncached_total_ms_median']:>13.1f}"
                f"{slowest:>12.1f}{numbers['cached_total_ms']:>11.2f}"
            )
    lines += [
        "",
        f"slowest single query: {report['slowest_query_ms']} ms; within target: {report['within_target']}",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; exits 1 when a query is slower than the target."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, help="also write the report as JSON to this path")
    parser.add_argument("--repeat", type=int, default=5, help="uncached runs per page (default 5)")
    arguments = parser.parse_args(argv)
    try:
        report = run(arguments.repeat)
    except da.DatabaseUnavailable as error:
        print(f"MongoDB is not reachable: {error}", file=sys.stderr)
        return 1
    print(as_table(report))
    if arguments.out:
        arguments.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n")
    return 0 if report["within_target"] else 1


if __name__ == "__main__":
    sys.exit(main())

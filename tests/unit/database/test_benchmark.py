"""Explain parsing, verdicts and rendering of the index benchmark (no service needed)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from database.benchmark_indexes import (
    PHASE_WITH,
    PHASE_WITHOUT,
    BenchmarkQuery,
    _months_back,
    _period,
    cache_note,
    find_execution,
    history_entry,
    plan_stages,
    render_markdown,
    summarise_explain,
    verdict,
)

pytestmark = pytest.mark.unit

CLASSIC_EXPLAIN: dict[str, Any] = {
    "stages": [
        {
            "$cursor": {
                "queryPlanner": {
                    "winningPlan": {
                        "stage": "FETCH",
                        "inputStage": {"stage": "IXSCAN", "indexName": "ix_state_date", "keyPattern": {}},
                    }
                },
                "executionStats": {
                    "nReturned": 120,
                    "executionTimeMillis": 3,
                    "totalKeysExamined": 120,
                    "totalDocsExamined": 120,
                },
            }
        },
        {"$group": {"_id": "$x"}},
    ],
    "ok": 1.0,
}

SLOT_BASED_EXPLAIN: dict[str, Any] = {
    "queryPlanner": {
        "winningPlan": {
            "queryPlan": {"stage": "GROUP", "inputStage": {"stage": "COLLSCAN", "direction": "forward"}},
            "slotBasedPlan": {"stages": "..."},
        }
    },
    "executionStats": {
        "nReturned": 7,
        "executionTimeMillis": 410,
        "totalKeysExamined": 0,
        "totalDocsExamined": 503228,
    },
}


def test_classic_explain_is_summarised() -> None:
    assert summarise_explain(CLASSIC_EXPLAIN) == {
        "winning_plan_stages": ["FETCH", "IXSCAN"],
        "access_stage": "IXSCAN",
        "index_name": "ix_state_date",
        "total_docs_examined": 120,
        "total_keys_examined": 120,
        "execution_time_millis": 3,
        "n_returned": 120,
    }


def test_slot_based_explain_is_summarised() -> None:
    summary = summarise_explain(SLOT_BASED_EXPLAIN)
    assert summary["winning_plan_stages"] == ["GROUP", "COLLSCAN"]
    assert summary["access_stage"] == "COLLSCAN"
    assert summary["index_name"] is None
    assert summary["total_docs_examined"] == 503228


def test_explain_without_statistics_is_rejected() -> None:
    assert find_execution({"queryPlanner": {}, "ok": 1}) is None
    with pytest.raises(ValueError, match="executionStats"):
        summarise_explain({"queryPlanner": {}, "ok": 1})


def test_plan_stages_walks_branches() -> None:
    plan = {
        "stage": "OR",
        "inputStages": [
            {"stage": "FETCH", "inputStage": {"stage": "IXSCAN", "indexName": "a"}},
            {"stage": "IXSCAN", "indexName": "b"},
        ],
    }
    assert [stage["stage"] for stage in plan_stages(plan)] == ["OR", "FETCH", "IXSCAN", "IXSCAN"]
    assert plan_stages(None) == []


def test_period_helpers() -> None:
    assert _months_back("2026-11", 11) == "2025-12"
    assert _months_back("2026-01", 1) == "2025-12"
    assert _months_back("2026-12", 0) == "2026-12"
    assert _months_back("2026-03", 24) == "2024-03"
    assert _period("2025-12", "2026-11") == {
        "$gte": datetime(2025, 12, 1, tzinfo=UTC),
        "$lt": datetime(2026, 12, 1, tzinfo=UTC),
    }


def _query(group: dict[str, Any] | None = None) -> BenchmarkQuery:
    return BenchmarkQuery("q", "description", "expectation", "complaints", {"state": "CA"}, group)


def test_benchmark_query_pipeline_counts_or_groups() -> None:
    assert _query().pipeline == [{"$match": {"state": "CA"}}, {"$count": "complaints"}]
    grouped = _query({"_id": "$year", "complaints": {"$sum": 1}}).pipeline
    assert grouped[1] == {"$group": {"_id": "$year", "complaints": {"$sum": 1}}}


def _phase(median: float, docs: int, keys: int, access: str, index: str | None) -> dict[str, Any]:
    return {
        "explain": {
            "winning_plan_stages": [access],
            "access_stage": access,
            "index_name": index,
            "total_docs_examined": docs,
            "total_keys_examined": keys,
            "execution_time_millis": int(median),
            "n_returned": 1,
        },
        "timing": {"median_ms": median, "min_ms": median, "max_ms": median, "runs": 3},
    }


def test_verdict_reports_a_gain_only_when_the_median_improves_clearly() -> None:
    without = _phase(300.0, 500_000, 0, "COLLSCAN", None)
    helps = verdict(_query(), without, _phase(10.0, 5_000, 5_000, "IXSCAN", "ix_state_date"), 500_000)
    assert helps.startswith("Helps: ix_state_date")
    assert "30.0x faster" in helps
    assert "1.0% of the collection" in helps

    same = verdict(_query(), without, _phase(280.0, 400_000, 400_000, "IXSCAN", "ix_response_date"), 500_000)
    assert same.startswith("No meaningful gain")

    slower = verdict(
        _query(), without, _phase(900.0, 400_000, 400_000, "IXSCAN", "ix_response_date"), 500_000
    )
    assert slower.startswith("Slower with the index")
    assert "3.0x slower" in slower

    unused = verdict(_query(), without, _phase(310.0, 500_000, 0, "COLLSCAN", None), 500_000)
    assert unused.startswith("The planner did not use an index")


def test_markdown_report_has_one_row_per_query_and_phase() -> None:
    without = _phase(300.0, 500_000, 0, "COLLSCAN", None)
    indexed = _phase(10.0, 5_000, 5_000, "IXSCAN", "ix_state_date")
    report = {
        "generated_at": "2026-11-28T12:00:00+00:00",
        "database": "cfpb_test",
        "mongodb_version": "8.0.38",
        "curated_rows": 500_000,
        "latest_date_received": datetime(2026, 11, 27, tzinfo=UTC),
        "curation_run_id": "20261128T110000Z-0000abcd",
        "method": "Same data in both phases.",
        "runs_per_query": 3,
        "queries": [
            {
                "name": "q",
                "description": "description",
                "expectation": "expectation",
                "collection": "complaints",
                "pipeline": _query().pipeline,
                PHASE_WITHOUT: without,
                PHASE_WITH: indexed,
                "verdict": verdict(_query(), without, indexed, 500_000),
            }
        ],
        "collections": {
            "complaints": {
                "documents": 500_000,
                "data_size_bytes": 400 * 1_048_576,
                "total_index_size_bytes": 50 * 1_048_576,
                "index_sizes_bytes": {"_id_": 10 * 1_048_576, "ix_state_date": 4 * 1_048_576},
            }
        },
        "index_build_seconds": {"complaints": 4.2},
    }
    markdown = render_markdown(report)
    assert "## Cache and run-to-run variation" not in markdown
    assert history_entry(report) == {
        "generated_at": "2026-11-28T12:00:00+00:00",
        "database": "cfpb_test",
        "curated_rows": 500_000,
        "runs_per_query": 3,
        "queries": {
            "q": {
                "no_index_median_ms": 300.0,
                "indexed_median_ms": 10.0,
                "speedup": 30.0,
                "indexed_docs_examined": 5_000,
            }
        },
    }

    megabyte = 1_048_576
    roomy = {
        **report,
        "wiredtiger_cache": {"maximum_bytes": 1024 * megabyte, "bytes_in_cache_after_run": megabyte},
    }
    assert "400.0 MB of uncompressed documents (39% of the cache)" in "\n".join(cache_note(roomy))
    assert len(cache_note(roomy)) == 4
    tight = {
        **report,
        "wiredtiger_cache": {"maximum_bytes": 512 * megabyte, "bytes_in_cache_after_run": megabyte},
    }
    assert "(78% of the cache)" in "\n".join(cache_note(tight))
    assert "change from run to run" in "\n".join(cache_note(tight))
    assert "## Cache and run-to-run variation" in render_markdown(tight)
    assert "| `q` | no index | COLLSCAN | - | 500,000 | 0 |" in markdown
    assert "| `q` | indexed | IXSCAN | `ix_state_date` | 5,000 | 5,000 |" in markdown
    assert "latest `date_received` 2026-11-27" in markdown
    assert "`ix_state_date` 4.0 MB" in markdown
    assert "| `complaints` | 500,000 | 400.0 MB | 50.0 MB | 4.2 s |" in markdown


# ------------------------------------------- dashboard pipelines and index restoration
def test_dashboard_pipeline_is_wrapped_unchanged() -> None:
    from database import benchmark_indexes
    from database.queries import QuerySpec, dashboard_month_by_state

    spec = dashboard_month_by_state("2024-12", "2026-11", ["CA", "FL"])
    query = benchmark_indexes.dashboard_query("dashboard_month_by_state", "d", "e", spec)
    assert query.collection == "agg_monthly_cube"
    assert query.pipeline == spec.pipeline
    assert query.criteria["state"] == {"$in": ["CA", "FL"]}

    with pytest.raises(ValueError, match=r"\[\$match, \$group\]"):
        benchmark_indexes.dashboard_query(
            "unfiltered", "d", "e", QuerySpec("agg_monthly_cube", [{"$group": {}}])
        )


class _Collection:
    def __init__(self, documents: list[dict[str, Any]]) -> None:
        self._documents = documents

    def find_one(self, *args: Any, **kwargs: Any) -> dict[str, Any] | None:
        return self._documents[0] if self._documents else None

    def aggregate(self, pipeline: list[dict[str, Any]]) -> list[dict[str, Any]]:
        limit = next((stage["$limit"] for stage in pipeline if "$limit" in stage), 1)
        return self._documents[:limit]


class _Database:
    """Just enough of a database for ``build_queries``: a freshness document and top values."""

    def __init__(self) -> None:
        self._freshness = _Collection([{"latest_date_received": datetime(2026, 11, 27, tzinfo=UTC)}])
        self._values = _Collection([{"_id": "CA", "complaints": 9}, {"_id": "FL", "complaints": 5}])

    def __getitem__(self, name: str) -> _Collection:
        return self._freshness if name == "platform_meta" else self._values


def test_benchmark_measures_the_dashboard_pipelines_on_every_aggregate_it_filters() -> None:
    from database import benchmark_indexes

    queries = benchmark_indexes.build_queries(_Database())  # type: ignore[arg-type]
    by_name = {query.name: query for query in queries}
    dashboard = [name for name in by_name if name.startswith("dashboard_")]
    assert dashboard == [
        "dashboard_month_by_state",
        "dashboard_issue_labels",
        "dashboard_company_volumes",
        "dashboard_company_profile",
        "dashboard_mixed_month_eras",
    ]
    assert {by_name[name].collection for name in dashboard} == {
        "agg_monthly_cube",
        "agg_issue_monthly",
        "agg_company_monthly",
        "complaints",
    }
    by_state = by_name["dashboard_month_by_state"]
    assert by_state.criteria == {
        "year_month": {"$gte": "2024-12", "$lte": "2026-11"},
        "state": {"$in": ["CA", "FL"]},
    }
    assert "Geography page" in by_state.description
    assert by_name["dashboard_mixed_month_eras"].criteria["date_received"] == _period("2017-04", "2017-04")
    drill_down = [query for name, query in by_name.items() if not name.startswith("dashboard_")]
    assert len(drill_down) == 7
    assert all("not a dashboard view" in query.description for query in drill_down[:-1])


@pytest.mark.parametrize("interruption", [KeyboardInterrupt, SystemExit, RuntimeError])
def test_indexes_are_restored_when_the_benchmark_is_interrupted(
    monkeypatch: pytest.MonkeyPatch, interruption: type[BaseException]
) -> None:
    """Ctrl+C, ``docker stop`` (SIGTERM becomes SystemExit) or a failed query: the indexes come back."""
    from database import benchmark_indexes

    events: list[str] = []

    def interrupted(db: Any, query: BenchmarkQuery, runs: int) -> dict[str, Any]:
        events.append(f"measure {query.name}")
        raise interruption()

    monkeypatch.setattr(benchmark_indexes, "build_queries", lambda db: [_query()])
    monkeypatch.setattr(
        benchmark_indexes, "drop_secondary_indexes", lambda db, name: events.append(f"drop {name}") or []
    )
    monkeypatch.setattr(benchmark_indexes, "measure", interrupted)
    monkeypatch.setattr(benchmark_indexes, "ensure_indexes", lambda db: events.append("restore") or {})

    with pytest.raises(interruption):
        benchmark_indexes.run_benchmark(object())  # type: ignore[arg-type]

    assert events == ["drop complaints", "measure q", "restore"]


def test_sigterm_leaves_through_the_finally_block() -> None:
    import signal

    from database import benchmark_indexes

    with pytest.raises(SystemExit) as stop:
        benchmark_indexes._exit_on_sigterm(signal.SIGTERM, None)
    assert stop.value.code == 143

"""The orchestrator: command line, step execution, failure handling and the status view."""

from __future__ import annotations

import inspect
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import pipeline
from scripts.pipeline import (
    EXIT_FAILED,
    EXIT_OK,
    EXIT_QUALITY_GATE,
    PipelineError,
    QualityGateError,
    Step,
    execute_steps,
    lake_status,
    parse_arguments,
    reconcile_layers,
    run_command,
    steps_for,
)
from tests.unit.database.curated_fixture import CURATION_RUN_ID, make_curated_rows, write_curated_lake

pytestmark = pytest.mark.unit


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Capture run documents instead of writing them to MongoDB, and never touch Spark."""
    documents: list[dict[str, Any]] = []
    monkeypatch.setattr(pipeline, "_record", lambda settings, document: documents.append(document) or True)
    monkeypatch.setattr(pipeline, "stop_spark", lambda: None)
    return documents


def _fail(message: str) -> dict[str, Any]:
    raise RuntimeError(message)


# -------------------------------------------------------------- command line
def test_historical_accepts_a_cache_file_or_the_sample_but_not_both() -> None:
    arguments = parse_arguments(["historical", "--cache-file", "data/cache/complaints.csv.zip"])
    assert arguments.cache_file == Path("data/cache/complaints.csv.zip")
    assert parse_arguments(["historical", "--sample"]).sample is True
    with pytest.raises(SystemExit):
        parse_arguments(["historical", "--sample", "--cache-file", "x.zip"])


def test_incremental_needs_both_bounds_in_order() -> None:
    arguments = parse_arguments(["incremental", "--from", "2026-11-01", "--to", "2026-11-05"])
    assert (arguments.date_from, arguments.date_to) == (date(2026, 11, 1), date(2026, 11, 5))
    assert parse_arguments(["incremental"]).date_from is None
    with pytest.raises(SystemExit):
        parse_arguments(["incremental", "--from", "2026-11-01"])
    with pytest.raises(SystemExit):
        parse_arguments(["incremental", "--from", "2026-11-05", "--to", "2026-11-01"])


def test_a_command_is_required_and_unknown_commands_are_rejected() -> None:
    with pytest.raises(SystemExit):
        parse_arguments([])
    with pytest.raises(SystemExit):
        parse_arguments(["reset"])


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        (["historical", "--sample"], ["ingest", "stage", "curate", "load"]),
        (["incremental"], ["collect", "curate", "load"]),
        (["curate"], ["curate"]),
        (["load", "--full-refresh"], ["load"]),
    ],
)
def test_steps_of_every_command(argv: list[str], expected: list[str]) -> None:
    arguments = parse_arguments(argv)
    assert [step.name for step in steps_for(arguments.command, arguments)] == expected


def test_status_has_no_steps() -> None:
    with pytest.raises(ValueError, match="no steps"):
        steps_for("status", parse_arguments(["status"]))


def test_step_arguments_reach_the_stage_functions(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, Any]] = []
    monkeypatch.setattr(
        pipeline, "ingest_historical", lambda cache, sample: calls.append(("ingest", (cache, sample))) or {}
    )
    monkeypatch.setattr(
        pipeline, "collect_incremental", lambda start, end: calls.append(("collect", (start, end))) or {}
    )
    monkeypatch.setattr(pipeline, "load_serving_layer", lambda refresh: calls.append(("load", refresh)) or {})
    historical = parse_arguments(["historical", "--cache-file", "a.zip"])
    steps_for("historical", historical)[0].action()
    incremental = parse_arguments(["incremental", "--from", "2026-11-01", "--to", "2026-11-02"])
    steps_for("incremental", incremental)[0].action()
    steps_for("load", parse_arguments(["load", "--full-refresh"]))[0].action()
    assert calls == [
        ("ingest", (Path("a.zip"), False)),
        ("collect", (date(2026, 11, 1), date(2026, 11, 2))),
        ("load", True),
    ]


# ----------------------------------------------------------------- execution
def test_steps_run_in_order_and_are_timed() -> None:
    order: list[str] = []
    steps = [
        Step("first", lambda: order.append("first") or {"rows": 1}),
        Step("second", lambda: order.append("second") or {"when": datetime(2026, 1, 1, tzinfo=UTC)}),
    ]
    records, failure = execute_steps(steps)
    assert failure is None
    assert order == ["first", "second"]
    assert [record.status for record in records] == ["success", "success"]
    assert all(record.duration_seconds >= 0 for record in records)
    assert records[0].summary == {"rows": 1}
    assert records[1].summary == {"when": "2026-01-01 00:00:00+00:00"}


def test_first_failure_stops_the_command_and_skips_the_rest() -> None:
    ran: list[str] = []
    steps = [
        Step("curate", lambda: _fail("spark died")),
        Step("load", lambda: ran.append("load") or {}),
    ]
    records, failure = execute_steps(steps)
    assert ran == []
    assert [(record.name, record.status) for record in records] == [("curate", "failed"), ("load", "skipped")]
    assert records[0].error == "RuntimeError: spark died"
    assert isinstance(failure, PipelineError)
    assert "step curate" in str(failure)
    assert isinstance(failure.__cause__, RuntimeError)


def test_successful_command_is_recorded_with_its_steps(recorded: list[dict[str, Any]]) -> None:
    load_summary = {
        "complaints": {"read": 5, "inserted": 5, "updated": 0, "unchanged": 0, "deleted": 0},
        "reconciliation": {"curated_rows": 5, "complaints_documents": 5, "balanced": True},
    }
    summary = run_command("load", [Step("load", lambda: load_summary)], arguments={"full_refresh": True})
    assert summary["status"] == "success"
    assert summary["steps"]["load"]["status"] == "success"
    assert summary["serving"]["inserted"] == 5
    assert summary["serving"]["balanced"] is True
    assert summary["error"] is None
    json.dumps(summary)

    running, document = recorded
    assert (running["status"], running["finished_at"], running["_id"]) == ("running", None, document["_id"])
    assert document["run_type"] == "pipeline_load"
    assert document["_id"] == summary["run_id"]
    assert document["status"] == "success"
    assert document["summary"]["arguments"] == {"full_refresh": True}
    assert document["summary"]["steps"][0]["summary"] == load_summary
    assert document["duration_seconds"] >= 0


def test_failed_command_is_recorded_then_raised(recorded: list[dict[str, Any]]) -> None:
    steps = [Step("curate", lambda: _fail("no staging")), Step("load", dict)]
    with pytest.raises(PipelineError) as raised:
        run_command("curate", steps)
    assert raised.value.summary["status"] == "failed"
    assert raised.value.summary["steps"] == {
        "curate": {"status": "failed", "seconds": raised.value.summary["steps"]["curate"]["seconds"]},
        "load": {"status": "skipped", "seconds": 0.0},
    }
    running, document = recorded
    assert (running["status"], running["finished_at"], running["_id"]) == ("running", None, document["_id"])
    assert document["status"] == "failed"
    assert "no staging" in document["error"]
    assert [step["status"] for step in document["summary"]["steps"]] == ["failed", "skipped"]


def test_exit_codes(recorded: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    monkeypatch.setattr(
        pipeline, "load_serving_layer", lambda full_refresh=False: {"complaints": {"read": 1}}
    )
    assert pipeline.main(["load"]) == EXIT_OK
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])["status"] == "success"

    monkeypatch.setattr(pipeline, "load_serving_layer", lambda full_refresh=False: _fail("mongo down"))
    assert pipeline.main(["load"]) == EXIT_FAILED
    failed = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert failed["status"] == "failed"
    assert "mongo down" in failed["error"]


def test_quality_gate_failure_has_its_own_exit_code_and_skips_the_load(
    recorded: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    loaded: list[bool] = []

    def gate() -> dict[str, Any]:
        raise QualityGateError("the quality gate failed (curated_rows_positive)")

    monkeypatch.setattr(pipeline, "curate", gate)
    monkeypatch.setattr(pipeline, "collect_incremental", lambda start, end: {"record_count": 3})
    monkeypatch.setattr(pipeline, "load_serving_layer", lambda full_refresh=False: loaded.append(True) or {})
    assert pipeline.main(["incremental"]) == EXIT_QUALITY_GATE
    assert loaded == []
    printed = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert printed["steps"]["collect"]["status"] == "success"
    assert printed["steps"]["curate"]["status"] == "failed"
    assert printed["steps"]["load"]["status"] == "skipped"
    assert printed["raw_records"] == 3


def test_curate_step_raises_when_nothing_was_published(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys
    import types

    job = types.ModuleType("processing.jobs.curate")
    job.run = lambda: {  # type: ignore[attr-defined]
        "published": False,
        "failed_checks": ["reconciliation_balanced"],
        "quality_report": "quality/run_id=x/quality_report.json",
    }
    jobs = types.ModuleType("processing.jobs")
    jobs.curate = job  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "processing.jobs", jobs)
    monkeypatch.setitem(sys.modules, "processing.jobs.curate", job)
    with pytest.raises(QualityGateError, match="reconciliation_balanced"):
        pipeline.curate()
    job.run = lambda: {"published": True, "curated_rows": 7}  # type: ignore[attr-defined]
    assert pipeline.curate() == {"published": True, "curated_rows": 7}


# ---------------------------------------------------------------- scheduler
@dataclass
class _Collection:
    started_at: datetime
    finished_at: datetime

    def summary(self) -> dict[str, Any]:
        return {"command": "incremental", "status": "success", "record_count": 12}


def test_post_ingestion_hook_takes_the_collection_result(
    recorded: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    assert list(inspect.signature(pipeline.run_post_ingestion).parameters) == ["collection"]
    monkeypatch.setattr(pipeline, "curate", lambda: {"published": True, "curated_rows": 12})
    monkeypatch.setattr(
        pipeline, "load_serving_layer", lambda full_refresh=False: {"complaints": {"read": 12}}
    )
    collection = _Collection(
        datetime(2026, 11, 28, 6, 0, tzinfo=UTC), datetime(2026, 11, 28, 6, 2, tzinfo=UTC)
    )
    summary = pipeline.run_post_ingestion(collection)
    assert list(summary["steps"]) == ["collect", "curate", "load"]
    assert summary["steps"]["collect"] == {"status": "reused", "seconds": 120.0}
    assert summary["raw_records"] == 12
    assert summary["curated_rows"] == 12
    running, document = recorded
    assert (running["status"], running["finished_at"], running["_id"]) == ("running", None, document["_id"])
    assert document["run_type"] == "pipeline_incremental"
    assert document["summary"]["arguments"] == {"trigger": "scheduler"}


def test_post_ingestion_hook_raises_when_a_step_fails(
    recorded: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pipeline, "curate", lambda: _fail("boom"))
    with pytest.raises(PipelineError, match="step curate"):
        pipeline.run_post_ingestion()
    assert [document["status"] for document in recorded] == ["running", "failed"]


# ------------------------------------------------------------------- status
def test_reconciliation_of_adjacent_layers() -> None:
    lake_view = {
        "raw_full_load": {"record_count": 1000, "in_scope_record_count": 30},
        "staging": {"parquet_rows": 30},
        "curated": {"parquet_rows": 31},
    }
    mongo_view = {"complaints": 31, "aggregates": {"agg_monthly_cube": {"complaints": 31}}}
    balanced = reconcile_layers(lake_view, mongo_view)
    assert balanced["raw_in_scope_equals_staged"] is True
    assert balanced["curated_equals_serving"] is True
    assert balanced["raw_archive_rows"] == 1000

    mongo_view["aggregates"]["agg_monthly_cube"]["complaints"] = 30
    assert reconcile_layers(lake_view, mongo_view)["curated_equals_serving"] is False


def test_reconciliation_is_undetermined_when_a_layer_is_absent() -> None:
    result = reconcile_layers({"raw_full_load": None, "staging": None, "curated": {"published": False}}, None)
    assert result["raw_in_scope_equals_staged"] is None
    assert result["curated_equals_serving"] is None
    assert result["mongo_complaints"] is None


def test_lake_status_reads_every_layer_of_a_local_lake(tmp_path: Path) -> None:
    rows = make_curated_rows(90)
    lake = write_curated_lake(tmp_path, rows)
    layout = lake.layout
    staging_prefix = layout.staging_full_load_prefix("2026-11-28")
    documents = {
        layout.full_load_manifest("2026-11-28"): {
            "run_id": "20261128T101700Z-aaaaaaaa",
            "ingest_finished_at": "2026-11-28T10:30:00+00:00",
            "record_count": 4430,
            "in_scope_record_count": 90,
        },
        f"{staging_prefix}_stage_manifest.json": {
            "staging_prefix": staging_prefix,
            "staged_at": "2026-11-28T10:40:00+00:00",
            "rows_read_total": 4430,
            "rows_in_scope": 90,
        },
        layout.api_run_manifest("2026-11-28", "20261128T120000Z-bbbbbbbb"): {
            "run_id": "20261128T120000Z-bbbbbbbb",
            "status": "success",
            "record_count": 12,
        },
        layout.high_water_mark(): {"date_received": "2026-11-27", "complaint_id": 123},
    }
    for key, content in documents.items():
        target = tmp_path / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(content), encoding="utf-8")
    staged = pa.table({"complaint_id": [str(row["complaint_id"]) for row in rows]})
    pq.write_table(staged, tmp_path / staging_prefix / "part-00000.parquet")

    view = lake_status(lake)
    assert view["raw_full_load"]["record_count"] == 4430
    assert view["raw_full_load"]["manifest_object"] == layout.full_load_manifest("2026-11-28")
    assert view["raw_api"] == {
        "runs": 1,
        "latest": {
            "run_id": "20261128T120000Z-bbbbbbbb",
            "status": "success",
            "finished_at": None,
            "record_count": 12,
            "unique_complaint_ids": None,
        },
    }
    assert view["staging"]["rows_in_scope"] == 90
    assert view["staging"]["parquet_rows"] == 90
    assert view["curated"]["published"] is True
    assert view["curated"]["curation_run_id"] == CURATION_RUN_ID
    assert view["curated"]["declared_rows"] == view["curated"]["parquet_rows"] == 90
    assert set(view["curated"]["aggregate_rows"]) == {
        "agg_monthly_cube",
        "agg_issue_monthly",
        "agg_company_monthly",
        "agg_state_summary",
    }
    assert view["high_water_mark"] == {"date_received": "2026-11-27", "complaint_id": 123}


def test_lake_status_of_an_empty_lake(tmp_path: Path) -> None:
    from database.lake import Lake

    view = lake_status(Lake.local(tmp_path.as_posix()))
    assert view["raw_full_load"] is None
    assert view["raw_api"] == {"runs": 0, "latest": None}
    assert view["staging"] is None
    assert view["curated"]["published"] is False
    assert "no complete curated dataset" in view["curated"]["reason"]
    assert view["high_water_mark"] is None

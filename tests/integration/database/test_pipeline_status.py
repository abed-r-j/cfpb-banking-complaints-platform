"""The status view, the pipeline lock and the run log against a real MongoDB."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pymongo.database import Database

from config.settings import Settings
from database.client import PIPELINE_LOCKS, PIPELINE_RUNS
from database.lake import Lake
from database.load import run
from database.run_log import (
    ABANDONED_ERROR,
    LOCK_TTL,
    acquire_pipeline_lock,
    build_run_document,
    mark_abandoned_runs,
    record_run,
    release_pipeline_lock,
)
from scripts import pipeline
from scripts.pipeline import PipelineLockedError, Step, mongo_status, reconcile_layers, run_command, status

pytestmark = pytest.mark.integration


@pytest.fixture
def scratch_settings(db: Database[dict[str, Any]], make_settings) -> Settings:
    """Settings that point at the scratch database of the test."""
    return make_settings(MONGO_DB=db.name)


def test_status_of_an_empty_database(scratch_settings: Settings, tmp_path) -> None:
    view = status(scratch_settings, Lake.local(tmp_path.as_posix()))
    assert view["mongo_error"] is None
    assert view["freshness"] is None
    assert view["high_water_mark"] is None
    assert view["mongo"]["complaints"] == 0
    assert view["mongo"]["aggregates"]["agg_monthly_cube"] == {"documents": 0, "complaints": 0}
    assert view["mongo"]["latest_runs"] == {}
    assert view["lake"]["curated"]["published"] is False
    assert view["reconciliation"]["curated_equals_serving"] is None
    assert view["environment"]["mongo_db"] == scratch_settings.mongo_db


def test_status_after_a_load_reconciles_curated_and_serving(
    db, lake: Lake, rows, scratch_settings: Settings
) -> None:
    summary = run(db=db, lake=lake)
    view = status(scratch_settings, lake)
    assert view["reconciliation"]["curated_rows"] == len(rows)
    assert view["reconciliation"]["mongo_complaints"] == len(rows)
    assert view["reconciliation"]["mongo_cube_complaints"] == len(rows)
    assert view["reconciliation"]["curated_equals_serving"] is True
    assert view["freshness"]["curated_rows"] == len(rows)
    assert view["freshness"]["load_run_id"] == summary["run_id"]
    assert "source_meta" not in view["freshness"]
    assert view["mongo"]["latest_runs"]["serving_load"]["run_id"] == summary["run_id"]
    assert view["mongo"]["latest_runs"]["serving_load"]["status"] == "success"

    db["complaints"].delete_one({"_id": rows[0]["complaint_id"]})
    drifted = reconcile_layers(view["lake"], mongo_status(scratch_settings))
    assert drifted["mongo_complaints"] == len(rows) - 1
    assert drifted["curated_equals_serving"] is False


# ------------------------------------------------------------- lock and run log
T0 = datetime(2026, 12, 4, 8, 0, 0, tzinfo=UTC)


def test_pipeline_lock_is_exclusive_expires_and_can_be_broken(db: Database[dict[str, Any]]) -> None:
    assert acquire_pipeline_lock(db, "run-a", "incremental", T0) is None

    holder = acquire_pipeline_lock(db, "run-b", "curate", T0 + timedelta(minutes=10))
    assert holder is not None
    assert (holder["holder"], holder["command"]) == ("run-a", "incremental")
    assert (holder["acquired_at"], holder["expires_at"]) == (T0, T0 + LOCK_TTL)
    assert release_pipeline_lock(db, "run-b") is False, "only the holder releases the lock"

    expired = T0 + LOCK_TTL + timedelta(seconds=1)
    assert acquire_pipeline_lock(db, "run-b", "curate", expired) is None, "an expired lock is free"
    assert acquire_pipeline_lock(db, "run-c", "load", expired) is not None
    assert acquire_pipeline_lock(db, "run-c", "load", expired, break_lock=True) is None

    assert release_pipeline_lock(db, "run-c") is True
    assert acquire_pipeline_lock(db, "run-d", "load", expired) is None, "a released lock is free"
    assert db[PIPELINE_LOCKS].count_documents({}) == 1
    assert db[PIPELINE_LOCKS].find_one({})["holder"] == "run-d"


def _stored_run(db: Database[dict[str, Any]], run_id: str, run_type: str, status_: str) -> None:
    finished = None if status_ == "running" else T0 + timedelta(minutes=5)
    record_run(
        db,
        build_run_document(
            run_id=run_id, run_type=run_type, status=status_, started_at=T0, finished_at=finished, summary={}
        ),
    )


def test_runs_left_running_by_a_killed_process_are_marked_abandoned(
    db: Database[dict[str, Any]], scratch_settings: Settings
) -> None:
    _stored_run(db, "killed-curate", "pipeline_curate", "running")
    _stored_run(db, "killed-load", "serving_load", "running")
    _stored_run(db, "finished", "pipeline_incremental", "success")
    _stored_run(db, "current", "pipeline_incremental", "running")
    _stored_run(db, "other-kind", "ingestion_incremental", "running")

    assert sorted(mark_abandoned_runs(db, "current")) == ["killed-curate", "killed-load"]

    stored = {document["_id"]: document for document in db[PIPELINE_RUNS].find({})}
    assert {name: document["status"] for name, document in stored.items()} == {
        "killed-curate": "abandoned",
        "killed-load": "abandoned",
        "finished": "success",
        "current": "running",
        "other-kind": "running",
    }
    assert stored["killed-curate"]["error"] == ABANDONED_ERROR
    assert stored["killed-curate"]["finished_at"] is None
    assert mark_abandoned_runs(db, "current") == []
    latest = mongo_status(scratch_settings)["latest_runs"]
    assert latest["pipeline_curate"]["status"] == "abandoned"


def test_second_command_is_refused_while_the_first_holds_the_lock(
    db: Database[dict[str, Any]], scratch_settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two orchestrator commands on one database: the inner one stops before its first step."""
    monkeypatch.setattr(pipeline, "stop_spark", lambda: None)
    _stored_run(db, "killed-earlier", "pipeline_curate", "running")
    inner_ran: list[str] = []
    outcome: dict[str, Any] = {}

    def outer_step() -> dict[str, Any]:
        with pytest.raises(
            PipelineLockedError, match="another pipeline run is in progress: curate"
        ) as refused:
            run_command(
                "load", [Step("load", lambda: inner_ran.append("load") or {})], settings=scratch_settings
            )
        outcome["message"] = str(refused.value)
        return {}

    summary = run_command("curate", [Step("curate", outer_step)], settings=scratch_settings)

    assert inner_ran == []
    assert summary["run_id"] in outcome["message"] and "--break-lock" in outcome["message"]
    assert db[PIPELINE_LOCKS].find_one({})["holder"] is None, "released at the end of the command"
    runs = {document["_id"]: document["status"] for document in db[PIPELINE_RUNS].find({})}
    assert runs == {"killed-earlier": "abandoned", summary["run_id"]: "success"}

    after = run_command("load", [Step("load", dict)], settings=scratch_settings)
    assert after["status"] == "success"

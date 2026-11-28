"""The ``pipeline_runs`` collection: one document per run of any pipeline stage.

Every document has the envelope that the ingestion jobs also write
(``ingestion/run_log.py``), so the status view and the dashboard can list runs
of different kinds together::

    {_id: <run_id>, run_id, run_type, status, started_at, finished_at,
     duration_seconds, manifest_object, summary: {...}, error}

``run_type`` is ``ingestion_historical`` or ``ingestion_incremental`` (written
by the ingestion jobs), ``serving_load`` (the MongoDB load) or
``pipeline_<command>`` (an orchestrator command with its timed steps). The
load and the orchestrator store their run as ``running`` when it starts and
replace it with ``success`` or ``failed`` when it ends.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pymongo.database import Database

from database.client import PIPELINE_RUNS, MongoDocument

STATUS_RUNNING = "running"
STATUS_SUCCESS = "success"
STATUS_FAILED = "failed"
RUN_TYPE_LOAD = "serving_load"
RUN_TYPE_PIPELINE_PREFIX = "pipeline_"


def utc_now() -> datetime:
    """Return the current UTC time with millisecond precision (what BSON stores)."""
    now = datetime.now(UTC)
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


def build_run_document(
    *,
    run_id: str,
    run_type: str,
    status: str,
    started_at: datetime,
    finished_at: datetime | None,
    summary: dict[str, Any],
    error: str | None = None,
    manifest_object: str | None = None,
) -> dict[str, Any]:
    """Return a ``pipeline_runs`` document with the common envelope.

    A run is first stored as ``running`` (no ``finished_at``) and replaced when
    it ends, so a process that was killed leaves a visible ``running`` record
    instead of no trace.
    """
    if status not in (STATUS_RUNNING, STATUS_SUCCESS, STATUS_FAILED):
        raise ValueError(f"unknown run status: {status!r}")
    if (finished_at is None) != (status == STATUS_RUNNING):
        raise ValueError("finished_at is required for a finished run and forbidden for a running one")
    duration = None if finished_at is None else round((finished_at - started_at).total_seconds(), 3)
    return {
        "_id": run_id,
        "run_id": run_id,
        "run_type": run_type,
        "status": status,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": duration,
        "manifest_object": manifest_object,
        "summary": summary,
        "error": error,
    }


def record_run(db: Database[MongoDocument], document: dict[str, Any]) -> None:
    """Store a run document (replacing a previous document of the same run)."""
    db[PIPELINE_RUNS].replace_one({"_id": document["_id"]}, document, upsert=True)


def latest_run(db: Database[MongoDocument], run_type: str) -> dict[str, Any] | None:
    """Return the most recent run of ``run_type``, or None."""
    return db[PIPELINE_RUNS].find_one({"run_type": run_type}, sort=[("started_at", -1)])

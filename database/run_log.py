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
replace it with ``success`` or ``failed`` when it ends. A process that is
killed cannot do that; the next orchestrator command that holds the pipeline
lock sets such leftovers to ``abandoned`` (:func:`mark_abandoned_runs`).

The pipeline lock is one document in ``pipeline_locks``
(:func:`acquire_pipeline_lock`): it keeps a scheduler cycle and a manual
command, or two manual commands, from curating and loading at the same time.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from pymongo.database import Database
from pymongo.errors import DuplicateKeyError

from database.client import PIPELINE_LOCKS, PIPELINE_RUNS, MongoDocument

STATUS_RUNNING = "running"
STATUS_SUCCESS = "success"
STATUS_FAILED = "failed"
STATUS_ABANDONED = "abandoned"
"""Set afterwards on a ``running`` document whose process was killed; never written by a live run."""
RUN_TYPE_LOAD = "serving_load"
RUN_TYPE_PIPELINE_PREFIX = "pipeline_"
ABANDONED_ERROR = "no final status was recorded: the process was killed or the machine stopped"

PIPELINE_LOCK_ID = "pipeline"
LOCK_TTL = timedelta(hours=2)
"""A lock older than this is treated as left behind by a killed run (the longest real run took 45 minutes)."""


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


def acquire_pipeline_lock(
    db: Database[MongoDocument],
    run_id: str,
    command: str,
    now: datetime,
    *,
    ttl: timedelta = LOCK_TTL,
    break_lock: bool = False,
) -> dict[str, Any] | None:
    """Take the pipeline lock for ``run_id``; return None on success, else the holder's document.

    The lock is free when no document exists, when it was released
    (``holder`` is null) or when it expired. The test-and-set is one atomic
    ``find_one_and_update`` with ``upsert``: when another run holds a valid
    lock the filter matches nothing, the upsert collides with the existing
    ``_id`` and the duplicate-key error means "held". ``break_lock`` takes the
    lock whoever holds it (for the run after a crash).
    """
    free: dict[str, Any] = {"$or": [{"holder": None}, {"expires_at": {"$lte": now}}]}
    criteria = {"_id": PIPELINE_LOCK_ID} if break_lock else {"_id": PIPELINE_LOCK_ID, **free}
    lock = {"holder": run_id, "command": command, "acquired_at": now, "expires_at": now + ttl}
    try:
        db[PIPELINE_LOCKS].find_one_and_update(criteria, {"$set": lock}, upsert=True)
    except DuplicateKeyError:
        return db[PIPELINE_LOCKS].find_one({"_id": PIPELINE_LOCK_ID}) or {"holder": "unknown"}
    return None


def release_pipeline_lock(db: Database[MongoDocument], run_id: str) -> bool:
    """Release the lock when ``run_id`` still holds it; return whether it did."""
    result = db[PIPELINE_LOCKS].update_one(
        {"_id": PIPELINE_LOCK_ID, "holder": run_id}, {"$set": {"holder": None, "released_at": utc_now()}}
    )
    return result.modified_count == 1


def mark_abandoned_runs(db: Database[MongoDocument], current_run_id: str) -> list[str]:
    """Set every other ``running`` orchestrator or load run to ``abandoned``; return their identifiers.

    Call it only while holding the pipeline lock: no other command can be
    alive then, so a document still ``running`` belongs to a process that was
    killed. Its ``finished_at`` stays null, because the end time is unknown.
    """
    criteria = {
        "status": STATUS_RUNNING,
        "_id": {"$ne": current_run_id},
        "$or": [{"run_type": {"$regex": f"^{RUN_TYPE_PIPELINE_PREFIX}"}}, {"run_type": RUN_TYPE_LOAD}],
    }
    run_ids = [document["_id"] for document in db[PIPELINE_RUNS].find(criteria, {"_id": 1})]
    if run_ids:
        db[PIPELINE_RUNS].update_many(
            {"_id": {"$in": run_ids}, "status": STATUS_RUNNING},
            {"$set": {"status": STATUS_ABANDONED, "error": ABANDONED_ERROR, "abandoned_at": utc_now()}},
        )
    return run_ids

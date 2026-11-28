"""Best-effort run log in the MongoDB collection ``pipeline_runs``.

The manifest in the lake is the source of truth for every ingestion run. The
MongoDB copy exists so the dashboard and the ``status`` command can list runs
without reading the lake; a failure to write it is logged and never fails the
run.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from config.logging import get_logger
from config.settings import Settings

COLLECTION = "pipeline_runs"
SERVER_SELECTION_TIMEOUT_MS = 3000

log = get_logger(__name__)


def build_run_document(
    *,
    run_id: str,
    run_type: str,
    status: str,
    started_at: datetime,
    finished_at: datetime,
    manifest_object: str | None,
    summary: dict[str, Any],
) -> dict[str, Any]:
    """Return the ``pipeline_runs`` document of one run (``_id`` is the run identifier)."""
    return {
        "_id": run_id,
        "run_id": run_id,
        "run_type": run_type,
        "status": status,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": round((finished_at - started_at).total_seconds(), 3),
        "manifest_object": manifest_object,
        "summary": summary,
    }


def record_run(settings: Settings, document: dict[str, Any]) -> bool:
    """Upsert ``document`` into ``pipeline_runs``; return False (and log) when MongoDB is unavailable."""
    try:
        with MongoClient(
            settings.mongo_uri, serverSelectionTimeoutMS=SERVER_SELECTION_TIMEOUT_MS, tz_aware=True
        ) as client:
            client[settings.mongo_db][COLLECTION].replace_one({"_id": document["_id"]}, document, upsert=True)
    except PyMongoError as error:
        log.warning(
            "run log not written to MongoDB (the lake manifest remains the source of truth)",
            extra={"error": f"{type(error).__name__}: {error}", "collection": COLLECTION},
        )
        return False
    return True

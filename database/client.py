"""MongoDB client factory and collection names of the serving layer.

Every module that talks to MongoDB goes through :func:`create_client` or
:func:`mongo_database`, so timeouts and time-zone handling are identical
everywhere. Dates are read back as timezone-aware UTC ``datetime`` objects.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC
from typing import Any

from pymongo import MongoClient
from pymongo.database import Database

from config.settings import Settings, get_settings

COMPLAINTS = "complaints"
AGG_MONTHLY_CUBE = "agg_monthly_cube"
AGG_ISSUE_MONTHLY = "agg_issue_monthly"
AGG_COMPANY_MONTHLY = "agg_company_monthly"
AGG_STATE_SUMMARY = "agg_state_summary"
PIPELINE_RUNS = "pipeline_runs"
QUALITY_REPORTS = "quality_reports"
PLATFORM_META = "platform_meta"
PIPELINE_LOCKS = "pipeline_locks"
"""One document: the lock that keeps two pipeline commands from running at the same time."""

AGGREGATE_COLLECTIONS: tuple[str, ...] = (
    AGG_MONTHLY_CUBE,
    AGG_ISSUE_MONTHLY,
    AGG_COMPANY_MONTHLY,
    AGG_STATE_SUMMARY,
)
"""Aggregate collections, rebuilt atomically on every load."""

FRESHNESS_DOCUMENT_ID = "freshness"
TEMPORARY_SUFFIX = "__tmp"

APP_NAME = "cfpb-complaints-platform"
SERVER_SELECTION_TIMEOUT_MS = 10_000
CONNECT_TIMEOUT_MS = 10_000
SOCKET_TIMEOUT_MS = 300_000

MongoDocument = dict[str, Any]


def create_client(settings: Settings | None = None) -> MongoClient[MongoDocument]:
    """Return a MongoDB client for the configured deployment.

    The client fails fast (10 s) when the server is unreachable, allows long
    bulk operations (5 min socket timeout), retries a write once on a
    transient network error and decodes BSON dates as aware UTC datetimes.
    """
    resolved = settings or get_settings()
    return MongoClient(
        resolved.mongo_uri,
        appname=APP_NAME,
        serverSelectionTimeoutMS=SERVER_SELECTION_TIMEOUT_MS,
        connectTimeoutMS=CONNECT_TIMEOUT_MS,
        socketTimeoutMS=SOCKET_TIMEOUT_MS,
        retryWrites=True,
        tz_aware=True,
        tzinfo=UTC,
    )


def get_db(
    client: MongoClient[MongoDocument] | None = None, settings: Settings | None = None
) -> Database[MongoDocument]:
    """Return the serving database (``MONGO_DB``), creating a client when none is given.

    A caller that passes no client owns the one created here and should close
    it through ``database.client``; short-lived scripts should prefer
    :func:`mongo_database`.
    """
    resolved = settings or get_settings()
    return (client or create_client(resolved))[resolved.mongo_db]


@contextmanager
def mongo_database(settings: Settings | None = None) -> Iterator[Database[MongoDocument]]:
    """Yield the serving database and close the client afterwards."""
    resolved = settings or get_settings()
    client = create_client(resolved)
    try:
        yield client[resolved.mongo_db]
    finally:
        client.close()


def temporary_name(collection: str) -> str:
    """Return the name of the staging collection used to rebuild ``collection`` atomically."""
    return f"{collection}{TEMPORARY_SUFFIX}"

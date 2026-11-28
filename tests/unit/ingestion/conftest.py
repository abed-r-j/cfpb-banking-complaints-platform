"""Fixtures of the ingestion unit tests: an in-memory object store and API response builders."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import UTC, datetime
from types import TracebackType
from typing import Any, Self

import pytest

from config.settings import Settings
from ingestion.api_client import CFPBClient
from ingestion.storage import ObjectExistsError, ObjectNotFoundError, StoredObject, dumps_json, sha256_hex

API_BASE = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
PRODUCTS = ("Checking or savings account", "Bank account or service")


class MemoryMultipartWriter:
    """In-memory stand-in of :class:`ingestion.storage.MultipartWriter`."""

    def __init__(self, store: InMemoryStorage, key: str) -> None:
        self._store = store
        self._key = key
        self._buffer = bytearray()
        self._result: StoredObject | None = None

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc_type is None:
            data = bytes(self._buffer)
            self._store.objects[self._key] = data
            self._result = StoredObject(self._key, len(data), hashlib.sha256(data).hexdigest())
        else:
            self._store.aborted.append(self._key)

    @property
    def result(self) -> StoredObject:
        assert self._result is not None, "upload not complete"
        return self._result

    def write(self, data: bytes) -> None:
        self._buffer += data


class InMemoryStorage:
    """Object store kept in a dictionary, with the same no-overwrite rule as the real one."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.aborted: list[str] = []

    def exists(self, key: str) -> bool:
        return key in self.objects

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        overwrite: bool = False,
    ) -> StoredObject:
        if key in self.objects and not overwrite:
            raise ObjectExistsError(key)
        self.objects[key] = data
        return StoredObject(key, len(data), sha256_hex(data))

    def put_json(self, key: str, document: Any, *, overwrite: bool = False) -> StoredObject:
        return self.put_bytes(key, dumps_json(document), overwrite=overwrite)

    def get_bytes(self, key: str) -> bytes:
        if key not in self.objects:
            raise ObjectNotFoundError(key)
        return self.objects[key]

    def get_json(self, key: str) -> Any:
        return json.loads(self.get_bytes(key))

    def list_keys(self, prefix: str) -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))

    def open_multipart(
        self, key: str, *, content_type: str = "application/octet-stream", part_size: int = 0
    ) -> MemoryMultipartWriter:
        if key in self.objects:
            raise ObjectExistsError(key)
        return MemoryMultipartWriter(self, key)


def make_hit(complaint_id: int, received: str) -> dict[str, Any]:
    """Return one API hit shaped like the live response (``received`` is an ISO UTC timestamp)."""
    epoch_ms = int(datetime.fromisoformat(received.replace("Z", "+00:00")).astimezone(UTC).timestamp() * 1000)
    return {
        "_index": "complaint-public-v1",
        "_id": str(complaint_id),
        "_score": None,
        "_source": {
            "product": "Checking or savings account",
            "date_sent_to_company": received,
            "issue": "Managing an account",
            "sub_product": "Checking account",
            "zip_code": "49525",
            "tags": None,
            "complaint_id": str(complaint_id),
            "timely": "Yes",
            "company_response": "Closed with explanation",
            "submitted_via": "Web",
            "company": "EXAMPLE BANK, N.A.",
            "date_received": received,
            "state": "MI",
            "company_public_response": None,
            "sub_issue": "Deposits and withdrawals",
        },
        "sort": [epoch_ms, str(complaint_id)],
    }


def make_body(hits: list[dict[str, Any]], total: int, **meta: Any) -> bytes:
    """Return a response body shaped like the live API (compact JSON, as served)."""
    payload = {
        "took": 12,
        "timed_out": False,
        "_shards": {"total": 5, "successful": 5, "skipped": 0, "failed": 0},
        "hits": {"total": {"value": total, "relation": "eq"}, "max_score": None, "hits": hits},
        "_meta": {
            "license": "CC0",
            "last_updated": "2026-11-28T12:00:00-05:00",
            "last_indexed": "2026-11-28T12:00:00-05:00",
            "total_record_count": 19514116,
            "is_data_stale": False,
            "has_data_issue": False,
            "break_points": {},
            **meta,
        },
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def cursor_of(hit: dict[str, Any]) -> str:
    """Return the ``search_after`` value that follows ``hit``."""
    return f"{hit['sort'][0]}_{hit['sort'][1]}"


@pytest.fixture
def storage() -> InMemoryStorage:
    """An empty in-memory object store."""
    return InMemoryStorage()


@pytest.fixture
def sleeps() -> list[float]:
    """Collects the waits requested by the client instead of sleeping."""
    return []


@pytest.fixture
def make_client(sleeps: list[float]) -> Callable[..., CFPBClient]:
    """Return a factory of clients that never sleep and use no jitter."""

    def factory(**overrides: Any) -> CFPBClient:
        options: dict[str, Any] = {
            "page_size": 2,
            "min_interval_seconds": 0.0,
            "max_retries": 3,
            "timeout_seconds": 5.0,
            "sleep": sleeps.append,
            "jitter": lambda: 0.0,
        }
        options.update(overrides)
        return CFPBClient(API_BASE, PRODUCTS, **options)

    return factory


@pytest.fixture
def unit_settings(make_settings: Callable[..., Settings]) -> Settings:
    """Settings for collector tests: tiny pages, no pause, two retries."""
    return make_settings(
        CFPB_API_BASE=API_BASE,
        API_PAGE_SIZE="2",
        API_MIN_INTERVAL_SECONDS="0",
        API_MAX_RETRIES="2",
        OVERLAP_DAYS="60",
        MAX_WINDOW_DAYS="31",
    )


@pytest.fixture(autouse=True)
def run_log_calls(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Replace the MongoDB run log with a recorder so unit tests need no database."""
    calls: list[dict[str, Any]] = []

    def recorder(settings: Settings, document: dict[str, Any]) -> bool:
        calls.append(document)
        return True

    monkeypatch.setattr("ingestion.incremental.record_run", recorder)
    monkeypatch.setattr("ingestion.historical_load.record_run", recorder)
    return calls

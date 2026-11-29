"""Unit tests of the incremental collector (HTTP mocked, object store in memory)."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import parse_qsl, urlsplit

import pytest
import responses
from responses.registries import OrderedRegistry

from config.run_ids import is_valid_run_id
from config.settings import Settings
from ingestion import incremental
from ingestion.api_client import CFPBClient
from ingestion.incremental import IncrementalResult, ScheduledWindowTooLongError
from ingestion.state import HighWaterMark, read_high_water_mark, write_high_water_mark
from ingestion.storage import sha256_hex
from tests.unit.ingestion.conftest import API_BASE, InMemoryStorage, cursor_of, make_body, make_hit

pytestmark = pytest.mark.unit

NOW = datetime(2026, 11, 28, 18, 0, 0, tzinfo=UTC)
D1, D2 = date(2026, 11, 20), date(2026, 11, 28)
HITS = [
    make_hit(31000005, "2026-11-20T08:00:00.000Z"),
    make_hit(31000001, "2026-11-21T09:30:00.000Z"),
    make_hit(31000009, "2026-11-22T23:59:59.000Z"),
    make_hit(31000002, "2026-11-25T00:00:00.000Z"),
    make_hit(31000004, "2026-11-27T20:22:58.000Z"),
]
PAGES = [make_body(HITS[0:2], total=5), make_body(HITS[2:4], total=5), make_body(HITS[4:5], total=5)]
STATE_KEY = "state/cfpb_api/high_water_mark.json"
CONTRACT_MANIFEST_FIELDS = {
    "run_id",
    "started_at",
    "finished_at",
    "status",
    "endpoint",
    "params",
    "windows",
    "pagination",
    "http_statuses",
    "retry_count",
    "raw_objects",
    "record_count",
    "unique_complaint_ids",
    "api_meta",
    "high_water_mark_before",
    "high_water_mark_after",
    "error",
}

Collector = Callable[..., IncrementalResult]


@pytest.fixture
def collect(unit_settings: Settings, storage: InMemoryStorage, sleeps: list[float]) -> Collector:
    """Run the collector against the in-memory store with a client that never sleeps."""

    def run(**options: Any) -> IncrementalResult:
        settings = options.pop("settings", unit_settings)
        client = CFPBClient.from_settings(settings, sleep=sleeps.append, jitter=lambda: 0.0)
        options.setdefault("now", NOW)
        return incremental.run(settings, storage=storage, client=client, **options)

    return run


def raw_keys(storage: InMemoryStorage) -> list[str]:
    return [key for key in storage.list_keys("raw/cfpb/api/") if "/response_" in key]


def manifest_of(storage: InMemoryStorage, result: IncrementalResult) -> dict[str, Any]:
    assert result.manifest_object is not None
    return storage.get_json(result.manifest_object)


def register_three_pages() -> None:
    for body in PAGES:
        responses.get(API_BASE, body=body)


# ----------------------------------------------------------------- success


@responses.activate(registry=OrderedRegistry)
def test_successful_run_stores_every_page_verbatim_and_advances_the_mark(
    collect: Collector, storage: InMemoryStorage
) -> None:
    register_three_pages()

    result = collect(date_from=D1, date_to=D2)

    assert result.status == "success"
    assert result.ok
    assert (result.pages, result.record_count, result.unique_complaint_ids) == (3, 5, 5)
    prefix = f"raw/cfpb/api/ingest_date=2026-11-28/run_id={result.run_id}/"
    assert raw_keys(storage) == [f"{prefix}response_0000{n}.json" for n in (1, 2, 3)]
    assert [storage.get_bytes(key) for key in raw_keys(storage)] == PAGES
    assert result.manifest_object == f"{prefix}run_manifest.json"
    assert read_high_water_mark(storage, incremental.get_settings().lake) == HighWaterMark(
        date(2026, 11, 27), 31000004, result.run_id, NOW
    )


@responses.activate(registry=OrderedRegistry)
def test_run_manifest_has_the_contract_schema(collect: Collector, storage: InMemoryStorage) -> None:
    register_three_pages()

    result = collect(date_from=D1, date_to=D2)
    manifest = manifest_of(storage, result)

    assert set(manifest) >= CONTRACT_MANIFEST_FIELDS
    assert is_valid_run_id(manifest["run_id"])
    assert manifest["status"] == "success"
    assert manifest["endpoint"] == API_BASE
    assert manifest["params"] == {
        "product": ["Checking or savings account", "Bank account or service"],
        "date_received_min": "2026-11-20",
        "date_received_max": "2026-11-28",
        "sort": "created_date_asc",
        "size": 2,
        "no_aggs": "true",
    }
    assert manifest["windows"] == [
        {
            "date_received_min": "2026-11-20",
            "date_received_max": "2026-11-28",
            "pages": 3,
            "records": 5,
            "expected_total": 5,
            "unique_complaint_ids": 5,
        }
    ]
    assert manifest["pagination"] == {"last_search_after": cursor_of(HITS[3]), "pages": 3}
    assert manifest["http_statuses"] == {"200": 3}
    assert manifest["retry_count"] == 0
    assert manifest["raw_objects"] == [
        {"key": key, "sha256": sha256_hex(body), "records": records}
        for key, body, records in zip(raw_keys(storage), PAGES, (2, 2, 1), strict=True)
    ]
    assert (manifest["record_count"], manifest["unique_complaint_ids"]) == (5, 5)
    assert manifest["api_meta"] == {
        "last_updated": "2026-11-28T12:00:00-05:00",
        "last_indexed": "2026-11-28T12:00:00-05:00",
        "total_record_count": 19514116,
        "is_data_stale": False,
        "has_data_issue": False,
    }
    assert manifest["high_water_mark_before"]["date_received"] == "2026-11-27"
    assert manifest["high_water_mark_after"] == {
        "date_received": "2026-11-27",
        "complaint_id": 31000004,
        "updated_by_run": result.run_id,
        "updated_at": "2026-11-28T18:00:00+00:00",
    }
    assert manifest["error"] is None
    assert manifest["warnings"] == []
    assert manifest == result.manifest


@responses.activate(registry=OrderedRegistry)
def test_run_is_recorded_in_the_run_log(collect: Collector, run_log_calls: list[dict[str, Any]]) -> None:
    register_three_pages()

    result = collect(date_from=D1, date_to=D2)

    assert len(run_log_calls) == 1
    document = run_log_calls[0]
    assert document["_id"] == result.run_id
    assert document["run_type"] == "ingestion_incremental"
    assert document["status"] == "success"
    assert document["manifest_object"] == result.manifest_object
    assert document["summary"]["record_count"] == 5


@responses.activate(registry=OrderedRegistry)
def test_more_records_than_announced_are_accepted(collect: Collector) -> None:
    responses.get(API_BASE, body=make_body(HITS[0:2], total=2))
    responses.get(API_BASE, body=make_body(HITS[2:3], total=3))

    result = collect(date_from=D1, date_to=D2)

    assert result.status == "success"
    assert result.manifest["windows"][0]["expected_total"] == 2
    assert result.unique_complaint_ids == 3


@responses.activate(registry=OrderedRegistry)
def test_long_window_is_read_as_consecutive_sub_windows(
    collect: Collector, storage: InMemoryStorage, make_settings: Callable[..., Settings]
) -> None:
    settings = make_settings(MAX_WINDOW_DAYS="5")
    responses.get(API_BASE, body=make_body(HITS[0:1], total=1))
    responses.get(API_BASE, body=make_body(HITS[4:5], total=1))

    result = collect(settings=settings, date_from=date(2026, 11, 19), date_to=D2)

    sent = [dict(parse_qsl(urlsplit(call.request.url).query)) for call in responses.calls]
    assert [(q["date_received_min"], q["date_received_max"]) for q in sent] == [
        ("2026-11-19", "2026-11-23"),
        ("2026-11-24", "2026-11-28"),
    ]
    assert all("search_after" not in q for q in sent)
    assert [key.rsplit("/", 1)[-1] for key in raw_keys(storage)] == [
        "response_00001.json",
        "response_00002.json",
    ]
    assert [w["records"] for w in result.manifest["windows"]] == [1, 1]
    assert result.record_count == 2


# ----------------------------------------------------------------- empty


@responses.activate
def test_empty_response_is_a_stored_successful_run(
    collect: Collector, storage: InMemoryStorage, api_empty_response_bytes: bytes
) -> None:
    responses.get(API_BASE, body=api_empty_response_bytes)
    stored = HighWaterMark(date(2026, 11, 27), 31000004, "20261127T000000Z-aaaaaaaa", NOW)
    write_high_water_mark(storage, incremental.get_settings().lake, stored)

    result = collect(date_from=date(2011, 1, 1), date_to=date(2011, 1, 2))

    assert result.status == "success_empty"
    assert result.ok
    assert (result.pages, result.record_count, result.unique_complaint_ids) == (1, 0, 0)
    assert [storage.get_bytes(key) for key in raw_keys(storage)] == [api_empty_response_bytes]
    manifest = manifest_of(storage, result)
    assert manifest["status"] == "success_empty"
    assert manifest["windows"][0]["expected_total"] == 0
    assert manifest["raw_objects"][0]["records"] == 0
    assert manifest["high_water_mark_after"] == stored.to_document()
    assert read_high_water_mark(storage, incremental.get_settings().lake) == stored


# ----------------------------------------------------------------- failure


@responses.activate(registry=OrderedRegistry)
def test_http_500_until_exhaustion_fails_the_run_and_keeps_raw_pages_and_mark(
    collect: Collector, storage: InMemoryStorage, sleeps: list[float]
) -> None:
    responses.get(API_BASE, body=PAGES[0])
    for _ in range(3):
        responses.get(API_BASE, status=500, body="upstream error")
    stored = HighWaterMark(date(2026, 11, 19), 30999999, "20261119T000000Z-bbbbbbbb", NOW)
    write_high_water_mark(storage, incremental.get_settings().lake, stored)
    state_before = storage.get_bytes(STATE_KEY)

    result = collect(date_from=D1, date_to=D2)

    assert result.status == "failed"
    assert not result.ok
    assert "500" in (result.error or "")
    assert len(responses.calls) == 4
    assert [storage.get_bytes(key) for key in raw_keys(storage)] == [PAGES[0]]
    assert storage.get_bytes(STATE_KEY) == state_before
    manifest = manifest_of(storage, result)
    assert manifest["status"] == "failed"
    assert manifest["error"] == result.error
    assert manifest["http_statuses"] == {"200": 1, "500": 3}
    assert manifest["retry_count"] == 2
    assert manifest["record_count"] == 2
    assert manifest["high_water_mark_after"] == stored.to_document()
    assert len(sleeps) == 2


@responses.activate
def test_failed_first_request_still_writes_a_manifest_and_no_mark(
    collect: Collector, storage: InMemoryStorage, run_log_calls: list[dict[str, Any]]
) -> None:
    responses.get(API_BASE, status=503)

    result = collect(date_from=D1, date_to=D2)

    assert result.status == "failed"
    assert raw_keys(storage) == []
    assert manifest_of(storage, result)["raw_objects"] == []
    assert manifest_of(storage, result)["high_water_mark_after"] is None
    assert not storage.exists(STATE_KEY)
    assert run_log_calls[0]["status"] == "failed"


@responses.activate(registry=OrderedRegistry)
def test_unparseable_page_is_stored_before_the_run_fails(
    collect: Collector, storage: InMemoryStorage
) -> None:
    broken = b'{"hits": {"total": {"value": 5}, "hits": [{"_source"'
    responses.get(API_BASE, body=PAGES[0])
    responses.get(API_BASE, body=broken)

    result = collect(date_from=D1, date_to=D2)

    assert result.status == "failed"
    assert [storage.get_bytes(key) for key in raw_keys(storage)] == [PAGES[0], broken]
    assert [item["records"] for item in manifest_of(storage, result)["raw_objects"]] == [2, None]
    assert not storage.exists(STATE_KEY)


@responses.activate(registry=OrderedRegistry)
def test_fewer_unique_ids_than_announced_fails_validation(
    collect: Collector, storage: InMemoryStorage
) -> None:
    responses.get(API_BASE, body=make_body(HITS[0:2], total=5))
    responses.get(API_BASE, body=make_body([HITS[1]], total=5))

    result = collect(date_from=D1, date_to=D2)

    assert result.status == "failed"
    assert "ValidationError" in (result.error or "")
    assert "collected 2 unique" in (result.error or "")
    assert (result.record_count, result.unique_complaint_ids) == (3, 2)
    assert len(raw_keys(storage)) == 2
    assert not storage.exists(STATE_KEY)


@responses.activate
def test_stale_data_flag_is_recorded_as_a_warning(collect: Collector) -> None:
    responses.get(API_BASE, body=make_body(HITS[0:1], total=1, is_data_stale=True, has_data_issue=True))

    result = collect(date_from=D1, date_to=D2)

    assert result.status == "success"
    assert result.manifest["warnings"] == [
        "the API reports is_data_stale=true",
        "the API reports has_data_issue=true",
    ]


# ----------------------------------------------------------------- replay and schedule


@responses.activate(registry=OrderedRegistry)
def test_replaying_a_window_repeats_the_counts_and_leaves_the_mark(
    collect: Collector, storage: InMemoryStorage
) -> None:
    register_three_pages()
    register_three_pages()

    first = collect(date_from=D1, date_to=D2)
    mark_after_first = storage.get_bytes(STATE_KEY)
    second = collect(date_from=D1, date_to=D2)

    assert first.run_id != second.run_id
    assert (second.status, second.pages, second.record_count, second.unique_complaint_ids) == (
        first.status,
        first.pages,
        first.record_count,
        first.unique_complaint_ids,
    )
    for result in (first, second):
        assert len(storage.list_keys(result.raw_prefix)) == 4
    assert [storage.get_bytes(key) for key in storage.list_keys(second.raw_prefix)[:3]] == PAGES
    assert storage.get_bytes(STATE_KEY) == mark_after_first
    assert second.high_water_mark_after == first.high_water_mark_after


@responses.activate
def test_replay_of_an_older_window_does_not_move_the_mark_backwards(
    collect: Collector, storage: InMemoryStorage
) -> None:
    responses.get(API_BASE, body=make_body([make_hit(29000000, "2026-10-02T10:00:00.000Z")], total=1))
    stored = HighWaterMark(date(2026, 11, 27), 31000004, "20261127T000000Z-aaaaaaaa", NOW)
    write_high_water_mark(storage, incremental.get_settings().lake, stored)

    result = collect(date_from=date(2026, 10, 1), date_to=date(2026, 10, 8))

    assert result.status == "success"
    assert result.record_count == 1
    assert result.high_water_mark_after == stored.to_document()
    assert read_high_water_mark(storage, incremental.get_settings().lake) == stored


ARCHIVE_MANIFEST = {
    "run_id": "20261128T170000Z-dddddddd",
    "ingest_started_at": "2026-11-28T17:00:00+00:00",
    "last_modified": "Sat, 28 Nov 2026 10:17:55 GMT",
}


@responses.activate(registry=OrderedRegistry)
def test_replay_older_than_the_initial_mark_stores_no_mark(
    collect: Collector, storage: InMemoryStorage, unit_settings: Settings
) -> None:
    """On a lake with an archive but no stored mark, an old replay must not become the mark.

    Otherwise the next scheduled run would start 60 days before the replayed
    window and request years of data.
    """
    storage.put_json(unit_settings.lake.full_load_manifest("2026-11-28"), ARCHIVE_MANIFEST)
    responses.get(API_BASE, body=make_body([make_hit(21000000, "2025-01-05T10:00:00.000Z")], total=1))
    responses.get(API_BASE, body=make_body([], total=0))
    responses.get(API_BASE, body=make_body([], total=0))

    replay = collect(date_from=date(2025, 1, 1), date_to=date(2025, 1, 7))

    assert (replay.status, replay.record_count) == ("success", 1)
    assert replay.high_water_mark_before["updated_by_run"].startswith("initial:full_load_last_modified")
    assert replay.high_water_mark_after is None
    assert read_high_water_mark(storage, unit_settings.lake) is None

    scheduled = collect()

    sent = [dict(parse_qsl(urlsplit(call.request.url).query)) for call in responses.calls[1:]]
    assert sent[0]["date_received_min"] == "2026-09-28", "initial mark 2026-11-27 minus 60 days"
    assert sent[-1]["date_received_max"] == "2026-11-28"
    assert scheduled.status == "success_empty"


@responses.activate
def test_recent_replay_without_a_stored_mark_still_advances_it(
    collect: Collector, storage: InMemoryStorage, unit_settings: Settings
) -> None:
    storage.put_json(unit_settings.lake.full_load_manifest("2026-11-28"), ARCHIVE_MANIFEST)
    responses.get(API_BASE, body=make_body(HITS[4:5], total=1))

    result = collect(date_from=D1, date_to=D2)

    assert read_high_water_mark(storage, unit_settings.lake) == HighWaterMark(
        date(2026, 11, 27), 31000004, result.run_id, NOW
    )


class ManifestWriteFails(InMemoryStorage):
    """An object store that fails when the run manifest is written."""

    def put_bytes(self, key: str, data: bytes, **options: Any) -> Any:
        if key.endswith("/run_manifest.json"):
            raise OSError("object store unavailable")
        return super().put_bytes(key, data, **options)


@responses.activate
def test_mark_is_not_advanced_when_the_run_manifest_cannot_be_written(
    unit_settings: Settings, sleeps: list[float]
) -> None:
    """The manifest makes the pages eligible for curation, so the mark must never be written before it."""
    storage = ManifestWriteFails()
    stored = HighWaterMark(date(2026, 11, 19), 30999999, "20261119T000000Z-bbbbbbbb", NOW)
    write_high_water_mark(storage, unit_settings.lake, stored)
    responses.get(API_BASE, body=make_body(HITS[4:5], total=1))
    client = CFPBClient.from_settings(unit_settings, sleep=sleeps.append, jitter=lambda: 0.0)

    with pytest.raises(OSError, match="object store unavailable"):
        incremental.run(unit_settings, date_from=D1, date_to=D2, storage=storage, client=client, now=NOW)

    assert read_high_water_mark(storage, unit_settings.lake) == stored
    assert len(raw_keys(storage)) == 1


@responses.activate
def test_scheduled_window_longer_than_the_limit_is_refused_before_any_request(
    collect: Collector, storage: InMemoryStorage, make_settings: Callable[..., Settings]
) -> None:
    settings = make_settings(MAX_SCHEDULED_WINDOW_DAYS="180")
    old = HighWaterMark(date(2025, 1, 7), 21000000, "20250107T000000Z-eeeeeeee", NOW)
    write_high_water_mark(storage, settings.lake, old)

    with pytest.raises(ScheduledWindowTooLongError, match="MAX_SCHEDULED_WINDOW_DAYS=180") as refusal:
        collect(settings=settings)

    assert "2024-11-08..2026-11-28" in str(refusal.value)
    assert len(responses.calls) == 0
    assert raw_keys(storage) == []
    assert read_high_water_mark(storage, settings.lake) == old

    responses.get(API_BASE, body=make_body([], total=0))
    bounded = collect(settings=settings, date_from=date(2025, 1, 8), date_to=date(2025, 1, 20))
    assert bounded.status == "success_empty", "a bounded replay is never refused"


@responses.activate
def test_scheduled_run_starts_overlap_days_before_the_mark(
    collect: Collector, storage: InMemoryStorage, make_settings: Callable[..., Settings]
) -> None:
    settings = make_settings(OVERLAP_DAYS="60", MAX_WINDOW_DAYS="100")
    responses.get(API_BASE, body=make_body(HITS[4:5], total=1))
    write_high_water_mark(
        storage, settings.lake, HighWaterMark(date(2026, 11, 20), 1, "20261120T000000Z-cccccccc", NOW)
    )

    result = collect(settings=settings)

    sent = dict(parse_qsl(urlsplit(responses.calls[0].request.url).query))
    assert (sent["date_received_min"], sent["date_received_max"]) == ("2026-09-21", "2026-11-28")
    assert result.manifest["replay"] is False
    assert result.high_water_mark_after["date_received"] == "2026-11-27"


@responses.activate
def test_first_scheduled_run_starts_from_the_full_load_manifest(
    collect: Collector, storage: InMemoryStorage, unit_settings: Settings
) -> None:
    responses.get(API_BASE, body=make_body([], total=0))
    storage.put_json(
        unit_settings.lake.full_load_manifest("2026-11-28"),
        {
            "run_id": "20261128T170000Z-dddddddd",
            "ingest_started_at": "2026-11-28T17:00:00+00:00",
            "last_modified": "Sat, 28 Nov 2026 10:17:55 GMT",
        },
    )

    result = collect()

    assert result.high_water_mark_before == {
        "date_received": "2026-11-27",
        "complaint_id": 0,
        "updated_by_run": "initial:full_load_last_modified:20261128T170000Z-dddddddd",
        "updated_at": "2026-11-28T18:00:00+00:00",
    }
    sent = [dict(parse_qsl(urlsplit(call.request.url).query)) for call in responses.calls]
    assert [(q["date_received_min"], q["date_received_max"]) for q in sent] == [
        ("2026-09-28", "2026-10-28"),
        ("2026-10-29", "2026-11-28"),
    ]
    assert result.status == "success_empty"
    assert not storage.exists(STATE_KEY)


@responses.activate
def test_dry_run_requests_and_writes_nothing(
    collect: Collector, storage: InMemoryStorage, run_log_calls: list[dict[str, Any]]
) -> None:
    result = collect(dry_run=True)

    assert result.status == "dry_run"
    assert result.manifest_object is None
    assert (result.window.start, result.window.end) == (date(2026, 9, 28), date(2026, 11, 28))
    assert len(responses.calls) == 0
    assert storage.objects == {}
    assert run_log_calls == []


def test_one_manual_bound_alone_is_rejected(collect: Collector) -> None:
    with pytest.raises(ValueError, match="together"):
        collect(date_from=D1)


# ----------------------------------------------------------------- command line


def test_main_prints_a_json_summary_and_returns_the_exit_code(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    unit_settings: Settings,
    storage: InMemoryStorage,
) -> None:
    captured: dict[str, Any] = {}
    real_run = incremental.run

    def fake_run(**options: Any) -> IncrementalResult:
        captured.update(options)
        client = CFPBClient.from_settings(unit_settings)
        with responses.RequestsMock() as mock:
            mock.get(API_BASE, status=400, body="bad request")
            return real_run(unit_settings, storage=storage, client=client, now=NOW, **options)

    monkeypatch.setattr(incremental, "run", fake_run)
    monkeypatch.setattr(incremental, "setup_logging", lambda: None)

    exit_code = incremental.main(["--from", "2026-11-20", "--to", "2026-11-28"])

    assert exit_code == 1
    assert captured == {"date_from": D1, "date_to": D2, "dry_run": False}
    summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert summary["command"] == "incremental"
    assert summary["status"] == "failed"
    assert summary["date_received_min"] == "2026-11-20"


@pytest.mark.parametrize(
    "argv", [["--from", "2026-11-20"], ["--from", "2026-11-28", "--to", "2026-11-20"], ["--to", "20/11/2026"]]
)
def test_main_rejects_inconsistent_arguments(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as stop:
        incremental.main(argv)

    assert stop.value.code == 2

"""Unit tests of the scheduler wiring, the run log and the storage helpers."""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from apscheduler.triggers.interval import IntervalTrigger

from config.settings import Settings
from ingestion import run_log, scheduler, tool_version
from ingestion.storage import (
    MIN_PART_SIZE_BYTES,
    MultipartWriter,
    ObjectExistsError,
    build_s3_client,
    dumps_json,
    iter_chunks,
    sha256_hex,
)

pytestmark = pytest.mark.unit


# ----------------------------------------------------------------- scheduler


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("true", True),
        ("TRUE", True),
        (" 1 ", True),
        ("yes", True),
        ("on", True),
        ("false", False),
        ("0", False),
        ("", False),
    ],
)
def test_run_on_start_reads_the_environment_flag(value: str, expected: bool) -> None:
    assert scheduler.run_on_start({"RUN_ON_START": value}) is expected


def test_run_on_start_defaults_to_false() -> None:
    assert scheduler.run_on_start({}) is False


def test_job_cannot_overlap_and_coalesces_missed_runs() -> None:
    built = scheduler.build_scheduler(every_hours=12, immediately=False)

    (job,) = built.get_jobs()
    assert job.id == "incremental_pipeline"
    assert job.func is scheduler.run_cycle
    assert job.max_instances == 1
    assert job.coalesce is True
    assert job.misfire_grace_time is None, "a cycle missed while the host slept must still run once"
    assert isinstance(job.trigger, IntervalTrigger)
    assert job.trigger.interval == timedelta(hours=12)
    assert not hasattr(job, "next_run_time")


def test_immediate_start_schedules_the_first_cycle_now() -> None:
    built = scheduler.build_scheduler(every_hours=6, immediately=True)

    (job,) = built.get_jobs()
    assert abs((job.next_run_time - datetime.now(UTC)).total_seconds()) < 5


def _result(ok: bool) -> Any:
    return SimpleNamespace(ok=ok, run_id="20261128T180000Z-0000aaaa", status="success" if ok else "failed")


def test_cycle_hands_the_collection_result_to_the_downstream_step(monkeypatch: pytest.MonkeyPatch) -> None:
    received: list[Any] = []
    result = _result(ok=True)
    monkeypatch.setattr(scheduler.incremental, "run", lambda: result)
    monkeypatch.setattr(scheduler, "load_post_ingestion", lambda: received.append)

    assert scheduler.run_cycle() is result
    assert received == [result]


def test_cycle_supports_a_downstream_step_without_parameters(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(scheduler.incremental, "run", lambda: _result(ok=True))
    monkeypatch.setattr(scheduler, "load_post_ingestion", lambda: lambda: calls.append("called"))

    scheduler.run_cycle()

    assert calls == ["called"]


def test_cycle_skips_the_downstream_step_after_a_failed_collection(monkeypatch: pytest.MonkeyPatch) -> None:
    received: list[Any] = []
    monkeypatch.setattr(scheduler.incremental, "run", lambda: _result(ok=False))
    monkeypatch.setattr(scheduler, "load_post_ingestion", lambda: received.append)

    assert scheduler.run_cycle().ok is False
    assert received == []


def test_cycle_tolerates_a_missing_downstream_step(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _result(ok=True)
    monkeypatch.setattr(scheduler.incremental, "run", lambda: result)
    monkeypatch.setattr(scheduler, "load_post_ingestion", lambda: None)

    assert scheduler.run_cycle() is result


def test_cycle_survives_a_crash_so_the_schedule_continues(monkeypatch: pytest.MonkeyPatch) -> None:
    def crash() -> None:
        raise RuntimeError("object store unavailable")

    monkeypatch.setattr(scheduler.incremental, "run", crash)

    assert scheduler.run_cycle() is None


def test_missing_pipeline_module_means_no_downstream_step(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(name: str) -> None:
        raise ModuleNotFoundError(f"No module named {name!r}", name=name)

    monkeypatch.setattr(scheduler.importlib, "import_module", missing)

    assert scheduler.load_post_ingestion() is None


def test_broken_import_inside_the_pipeline_module_is_not_hidden(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(name: str) -> None:
        raise ModuleNotFoundError("No module named 'processing.jobs'", name="processing.jobs")

    monkeypatch.setattr(scheduler.importlib, "import_module", broken)

    with pytest.raises(ModuleNotFoundError):
        scheduler.load_post_ingestion()


def test_pipeline_module_without_the_function_means_no_downstream_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(scheduler.importlib, "import_module", lambda name: SimpleNamespace())

    assert scheduler.load_post_ingestion() is None


# ----------------------------------------------------------------- run log


def test_run_document_is_keyed_by_run_id_and_keeps_native_dates() -> None:
    started = datetime(2026, 11, 28, 18, 0, 0, tzinfo=UTC)

    document = run_log.build_run_document(
        run_id="20261128T180000Z-0000aaaa",
        run_type="ingestion_incremental",
        status="success",
        started_at=started,
        finished_at=started + timedelta(seconds=12.5),
        manifest_object="raw/cfpb/api/x/run_manifest.json",
        summary={"record_count": 5},
    )

    assert document["_id"] == document["run_id"] == "20261128T180000Z-0000aaaa"
    assert document["started_at"] is started
    assert document["duration_seconds"] == 12.5
    assert document["summary"] == {"record_count": 5}


def test_run_log_failure_is_reported_not_raised(make_settings: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run_log, "SERVER_SELECTION_TIMEOUT_MS", 200)
    settings: Settings = make_settings(MONGO_URI="mongodb://127.0.0.1:9")

    assert run_log.record_run(settings, {"_id": "x", "run_id": "x"}) is False


# ----------------------------------------------------------------- storage helpers


def test_tool_version_comes_from_pyproject() -> None:
    assert tool_version() == "cfpb-complaints-platform/1.0.0"


def test_json_documents_are_stable_utf8_with_a_final_newline() -> None:
    data = dumps_json({"b": 1, "a": "é"})

    assert data.endswith(b"\n")
    assert json.loads(data) == {"b": 1, "a": "é"}
    assert "é".encode() in data
    assert data.index(b'"b"') < data.index(b'"a"')


def test_stream_is_read_in_bounded_chunks() -> None:
    assert list(iter_chunks(io.BytesIO(b"abcdefg"), chunk_size=3)) == [b"abc", b"def", b"g"]
    assert list(iter_chunks(io.BytesIO(b""), chunk_size=3)) == []


def test_sha256_hex_matches_a_known_digest() -> None:
    assert sha256_hex(b"") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def test_s3_client_targets_the_configured_endpoint_with_path_style(settings: Settings) -> None:
    client = build_s3_client(settings)

    assert client.meta.endpoint_url == settings.minio_endpoint
    assert client.meta.config.s3["addressing_style"] == "path"
    assert client.meta.config.signature_version == "s3v4"


def test_multipart_part_size_below_the_s3_minimum_is_rejected() -> None:
    with pytest.raises(ValueError, match="part_size"):
        MultipartWriter(client=None, bucket="b", key="k", content_type="x", part_size=MIN_PART_SIZE_BYTES - 1)  # type: ignore[arg-type]


def test_object_exists_error_names_the_key() -> None:
    assert "raw/x.json" in str(ObjectExistsError("raw/x.json"))

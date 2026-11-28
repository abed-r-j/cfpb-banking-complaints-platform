"""Unit tests for config.run_ids and config.logging."""

from __future__ import annotations

import io
import json
import logging
import sys
from datetime import UTC, datetime, timedelta, timezone

import pytest

from config.logging import JsonFormatter, get_run_id, run_context, set_run_id, setup_logging
from config.run_ids import RUN_ID_PATTERN, is_valid_run_id, new_run_id, run_id_started_at

pytestmark = pytest.mark.unit


def test_run_id_format_and_timestamp() -> None:
    moment = datetime(2026, 11, 28, 10, 17, 55, tzinfo=UTC)
    run_id = new_run_id(moment)
    assert RUN_ID_PATTERN.fullmatch(run_id)
    assert run_id.startswith("20261128T101755Z-")
    assert run_id_started_at(run_id) == moment
    assert is_valid_run_id(run_id)


def test_run_id_is_expressed_in_utc() -> None:
    beirut = timezone(timedelta(hours=2))
    assert new_run_id(datetime(2026, 11, 28, 1, 30, 0, tzinfo=beirut)).startswith("20261127T233000Z-")


def test_run_ids_are_unique_and_sort_by_time() -> None:
    moment = datetime(2026, 11, 28, 10, 0, 0, tzinfo=UTC)
    same_second = {new_run_id(moment) for _ in range(200)}
    assert len(same_second) == 200
    assert new_run_id(moment) < new_run_id(moment + timedelta(seconds=1))


def test_naive_datetime_is_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        new_run_id(datetime(2026, 11, 28, 10, 0, 0))


@pytest.mark.parametrize(
    "value",
    [
        "",
        "20261128T101755Z",
        "20261128T101755Z-3FA9C21B",
        "20261128T101755-3fa9c21b",
        "20261345T101755Z-3fa9c21b",
    ],
)
def test_invalid_run_ids(value: str) -> None:
    assert not is_valid_run_id(value)


def _format(
    record_kwargs: dict[str, object] | None = None, message: str = "page stored"
) -> dict[str, object]:
    record = logging.LogRecord("ingestion.api", logging.INFO, __file__, 1, message, (), None)
    for key, value in (record_kwargs or {}).items():
        setattr(record, key, value)
    return json.loads(JsonFormatter().format(record))


def test_json_line_has_the_core_keys_and_run_id() -> None:
    with run_context("20261128T101755Z-3fa9c21b"):
        payload = _format({"page": 3, "records": 1000})
    assert payload["level"] == "INFO"
    assert payload["logger"] == "ingestion.api"
    assert payload["message"] == "page stored"
    assert payload["run_id"] == "20261128T101755Z-3fa9c21b"
    assert (payload["page"], payload["records"]) == (3, 1000)
    assert datetime.fromisoformat(str(payload["ts"])).tzinfo is not None


def test_run_context_restores_the_previous_run_id() -> None:
    set_run_id("outer")
    with run_context("inner"):
        assert get_run_id() == "inner"
    assert get_run_id() == "outer"
    set_run_id(None)
    assert _format()["run_id"] is None


def test_non_serialisable_extras_and_exceptions_are_logged() -> None:
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        record = logging.LogRecord("x", logging.ERROR, __file__, 1, "failed", (), sys.exc_info())
    record.when = datetime(2026, 11, 28, tzinfo=UTC)
    payload = json.loads(JsonFormatter().format(record))
    assert "RuntimeError: boom" in payload["exception"]
    assert payload["when"].startswith("2026-11-28")


def test_setup_logging_emits_one_json_object_per_line(monkeypatch: pytest.MonkeyPatch) -> None:
    stream = io.StringIO()
    monkeypatch.setattr("sys.stdout", stream)
    root = logging.getLogger()
    previous_handlers, previous_level = list(root.handlers), root.level
    try:
        setup_logging()
        setup_logging()
        assert len(root.handlers) == 1
        with run_context("20261128T101755Z-3fa9c21b"):
            logging.getLogger("tests.logging").info("hello", extra={"n": 1})
    finally:
        root.handlers[:] = previous_handlers
        root.setLevel(previous_level)
    lines = stream.getvalue().splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0])["run_id"] == "20261128T101755Z-3fa9c21b"

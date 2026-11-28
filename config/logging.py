"""Structured JSON logging with a ``run_id`` on every line.

Usage::

    from config.logging import get_logger, run_context, setup_logging

    setup_logging()
    log = get_logger(__name__)
    with run_context(run_id):
        log.info("page stored", extra={"page": 3, "records": 1000})

Each record is one JSON object on stdout with the keys ``ts``, ``level``,
``logger``, ``message``, ``run_id`` and any ``extra`` fields.
"""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

_RUN_ID: ContextVar[str | None] = ContextVar("run_id", default=None)

_STANDARD_ATTRIBUTES: frozenset[str] = frozenset(
    {*logging.LogRecord("", 0, "", 0, "", (), None).__dict__, "message", "asctime", "taskName"}
)
_RESERVED_KEYS: frozenset[str] = frozenset({"ts", "level", "logger", "message", "run_id"})
_NOISY_LOGGERS: tuple[str, ...] = ("botocore", "boto3", "urllib3", "s3transfer", "py4j", "pymongo")


def set_run_id(run_id: str | None) -> None:
    """Attach ``run_id`` to every following log line of the current context."""
    _RUN_ID.set(run_id)


def get_run_id() -> str | None:
    """Return the run identifier bound to the current context, if any."""
    return _RUN_ID.get()


@contextmanager
def run_context(run_id: str) -> Iterator[str]:
    """Bind ``run_id`` for the duration of a ``with`` block, then restore the previous one."""
    token = _RUN_ID.set(run_id)
    try:
        yield run_id
    finally:
        _RUN_ID.reset(token)


class JsonFormatter(logging.Formatter):
    """Formats a log record as a single-line JSON object."""

    def format(self, record: logging.LogRecord) -> str:
        """Return ``record`` serialised as JSON."""
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "run_id": getattr(record, "run_id", None) or _RUN_ID.get(),
        }
        for key, value in record.__dict__.items():
            if key not in _STANDARD_ATTRIBUTES and key not in _RESERVED_KEYS:
                payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        if record.stack_info:
            payload["stack"] = self.formatStack(record.stack_info)
        return json.dumps(payload, default=str, ensure_ascii=False)


def setup_logging(level: int | str = logging.INFO) -> None:
    """Configure the root logger to emit JSON lines on stdout (idempotent)."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    for existing in list(root.handlers):
        root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(level)
    for name in _NOISY_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    """Return the logger called ``name``."""
    return logging.getLogger(name)

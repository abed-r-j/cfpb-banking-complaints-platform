"""Run identifiers shared by ingestion, curation and load runs.

Format: ``YYYYMMDDTHHMMSSZ-<8 hex>`` (UTC), e.g. ``20261128T101755Z-3fa9c21b``.
The timestamp prefix makes identifiers sort chronologically; the random suffix
keeps two runs started in the same second distinct.
"""

from __future__ import annotations

import re
import secrets
from datetime import UTC, datetime

RUN_ID_PATTERN: re.Pattern[str] = re.compile(r"^\d{8}T\d{6}Z-[0-9a-f]{8}$")
_TIMESTAMP_FORMAT = "%Y%m%dT%H%M%SZ"


def new_run_id(now: datetime | None = None) -> str:
    """Return a new run identifier for ``now`` (default: the current UTC time)."""
    moment = datetime.now(UTC) if now is None else now
    if moment.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return f"{moment.astimezone(UTC).strftime(_TIMESTAMP_FORMAT)}-{secrets.token_hex(4)}"


def is_valid_run_id(value: str) -> bool:
    """Return True when ``value`` has the run identifier format and a real timestamp."""
    if not RUN_ID_PATTERN.fullmatch(value):
        return False
    try:
        run_id_started_at(value)
    except ValueError:
        return False
    return True


def run_id_started_at(run_id: str) -> datetime:
    """Return the UTC timestamp encoded in ``run_id``."""
    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError(f"not a run identifier: {run_id!r}")
    return datetime.strptime(run_id.split("-", 1)[0], _TIMESTAMP_FORMAT).replace(tzinfo=UTC)

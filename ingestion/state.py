"""High-water mark of the incremental collector, kept in the lake.

Format (``state/cfpb_api/high_water_mark.json``)::

    {"date_received": "YYYY-MM-DD", "complaint_id": 123, "updated_by_run": "<run_id>", "updated_at": "..."}

The mark is the latest record successfully collected. It only ever moves
forward: :func:`advance_high_water_mark` ignores a candidate that is not
strictly later than the stored mark, so a replay of an old window is harmless.
When no mark is stored yet, the collector applies the same rule against the
initial mark (:func:`initial_high_water_mark`, passed as ``floor``): a replay
of a window older than the archive stores nothing.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any

from config.logging import get_logger
from config.settings import LakeLayout
from ingestion.storage import ObjectStore

log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class HighWaterMark:
    """The latest record successfully collected."""

    date_received: date
    complaint_id: int
    updated_by_run: str
    updated_at: datetime

    @property
    def position(self) -> tuple[date, int]:
        """Ordering key: later date first, then greater complaint identifier."""
        return (self.date_received, self.complaint_id)

    def to_document(self) -> dict[str, Any]:
        """Return the JSON document stored in the lake."""
        document = asdict(self)
        document["date_received"] = self.date_received.isoformat()
        document["updated_at"] = self.updated_at.astimezone(UTC).isoformat(timespec="seconds")
        return document

    @classmethod
    def from_document(cls, document: dict[str, Any]) -> HighWaterMark:
        """Build a mark from its stored JSON document (raises on a malformed document)."""
        return cls(
            date_received=date.fromisoformat(document["date_received"]),
            complaint_id=int(document["complaint_id"]),
            updated_by_run=str(document["updated_by_run"]),
            updated_at=datetime.fromisoformat(document["updated_at"]),
        )


def read_high_water_mark(storage: ObjectStore, layout: LakeLayout) -> HighWaterMark | None:
    """Return the stored mark, or None when no run has succeeded yet."""
    key = layout.high_water_mark()
    if not storage.exists(key):
        return None
    return HighWaterMark.from_document(storage.get_json(key))


def write_high_water_mark(storage: ObjectStore, layout: LakeLayout, mark: HighWaterMark) -> None:
    """Store ``mark`` (the only lake object that is replaced in place)."""
    storage.put_json(layout.high_water_mark(), mark.to_document(), overwrite=True)


def advance_high_water_mark(
    storage: ObjectStore, layout: LakeLayout, candidate: HighWaterMark, floor: HighWaterMark | None = None
) -> HighWaterMark | None:
    """Store ``candidate`` when it is strictly later than the mark in force; return the stored mark.

    The mark in force is the stored one, or ``floor`` (the initial mark of a
    lake without a stored mark) when nothing is stored. Returns None when
    nothing is stored and the candidate is not later than ``floor``.
    """
    current = read_high_water_mark(storage, layout)
    in_force = current or floor
    if in_force is not None and candidate.position <= in_force.position:
        log.info(
            "high-water mark kept (candidate is not later)",
            extra={"current": in_force.to_document(), "candidate": candidate.to_document()},
        )
        return current
    write_high_water_mark(storage, layout, candidate)
    log.info("high-water mark advanced", extra={"high_water_mark": candidate.to_document()})
    return candidate


def initial_high_water_mark(full_load_manifest: dict[str, Any] | None, now: datetime) -> HighWaterMark:
    """Return the starting mark used when none is stored.

    It is the day before the ``Last-Modified`` date of the newest full-load
    archive: the archive is rebuilt every morning, so its last day is partial.
    Without that header the build time of the CSV recorded inside the ZIP
    (``member_modified``) is used, and without any full load the day of ``now``.
    """
    reference = now.astimezone(UTC).date()
    source = "no_full_load"
    if full_load_manifest is not None:
        run_id = full_load_manifest.get("run_id")
        from_header = _http_date(full_load_manifest.get("last_modified"))
        if from_header is not None:
            reference, source = from_header, f"full_load_last_modified:{run_id}"
        elif full_load_manifest.get("member_modified"):
            reference = datetime.fromisoformat(full_load_manifest["member_modified"]).date()
            source = f"full_load_member_modified:{run_id}"
    return HighWaterMark(
        date_received=reference - timedelta(days=1),
        complaint_id=0,
        updated_by_run=f"initial:{source}",
        updated_at=now,
    )


def _http_date(value: str | None) -> date | None:
    """Return the UTC date of an HTTP date header such as ``Sat, 28 Nov 2026 10:17:55 GMT``."""
    if not value:
        return None
    try:
        moment = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC).date()

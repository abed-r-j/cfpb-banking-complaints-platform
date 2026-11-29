"""Incremental collection of in-scope complaints from the CFPB search API.

Usage::

    python -m ingestion.incremental                                  # scheduled window
    python -m ingestion.incremental --from 2026-11-20 --to 2026-11-28  # bounded replay
    python -m ingestion.incremental --dry-run                         # show the plan only

A scheduled run collects ``[high-water mark - OVERLAP_DAYS, today (UTC)]``,
because the API has no "updated since" filter and records keep changing for
weeks. A scheduled window longer than ``MAX_SCHEDULED_WINDOW_DAYS`` is refused
before any request (:class:`ScheduledWindowTooLongError`): it means the mark is
far too old, and the answer is a set of bounded replays, not one huge
collection. The window is cut into consecutive sub-windows of at most
``MAX_WINDOW_DAYS`` days that never share a boundary day (both API bounds are
inclusive). Every response body is stored verbatim before it is parsed and a
``run_manifest.json`` is written whatever the outcome of the collection. The
high-water mark advances only when the run ends as ``success`` or
``success_empty``, only after the manifest is stored (the manifest is what
makes the pages eligible for curation), and never to a position at or before
the mark in force, stored or initial.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

from config.logging import get_logger, run_context, setup_logging
from config.run_ids import new_run_id
from config.settings import Settings, get_settings
from ingestion import tool_version
from ingestion.api_client import CFPBClient, FatalAPIError, Page, RawPage
from ingestion.historical_load import latest_full_load_manifest
from ingestion.run_log import build_run_document, record_run
from ingestion.state import (
    HighWaterMark,
    advance_high_water_mark,
    initial_high_water_mark,
    read_high_water_mark,
)
from ingestion.storage import JSON_CONTENT_TYPE, LakeStorage, ObjectStore

STATUS_SUCCESS = "success"
STATUS_SUCCESS_EMPTY = "success_empty"
STATUS_FAILED = "failed"
STATUS_DRY_RUN = "dry_run"
RUN_TYPE = "ingestion_incremental"
META_KEYS = ("last_updated", "last_indexed", "total_record_count", "is_data_stale", "has_data_issue")

log = get_logger(__name__)


class ValidationError(Exception):
    """The records collected for a sub-window do not match what the API announced."""


class ScheduledWindowTooLongError(ValueError):
    """The scheduled window is longer than ``MAX_SCHEDULED_WINDOW_DAYS``; nothing was requested."""


@dataclass(frozen=True, slots=True)
class DateWindow:
    """A range of ``date_received`` days, both bounds inclusive."""

    start: date
    end: date

    def __post_init__(self) -> None:
        if self.start > self.end:
            raise ValueError(f"window start {self.start} is after its end {self.end}")

    @property
    def days(self) -> int:
        """Number of days covered."""
        return (self.end - self.start).days + 1


@dataclass(slots=True)
class WindowOutcome:
    """What was collected for one sub-window."""

    window: DateWindow
    pages: int = 0
    records: int = 0
    expected_total: int | None = None
    complaint_ids: set[int] = field(default_factory=set)

    def to_document(self) -> dict[str, Any]:
        """Return the ``windows`` entry of the run manifest."""
        return {
            "date_received_min": self.window.start.isoformat(),
            "date_received_max": self.window.end.isoformat(),
            "pages": self.pages,
            "records": self.records,
            "expected_total": self.expected_total,
            "unique_complaint_ids": len(self.complaint_ids),
        }


@dataclass(frozen=True, slots=True)
class IncrementalResult:
    """Outcome of one collection run, usable by ``scripts.pipeline`` and the scheduler."""

    run_id: str
    status: str
    started_at: datetime
    finished_at: datetime
    window: DateWindow
    record_count: int
    unique_complaint_ids: int
    pages: int
    raw_prefix: str
    manifest_object: str | None
    high_water_mark_before: dict[str, Any] | None
    high_water_mark_after: dict[str, Any] | None
    error: str | None
    manifest: dict[str, Any]

    @property
    def ok(self) -> bool:
        """True when the run did not fail."""
        return self.status != STATUS_FAILED

    def summary(self) -> dict[str, Any]:
        """Return the one-line summary printed by the command line."""
        return {
            "command": "incremental",
            "status": self.status,
            "run_id": self.run_id,
            "date_received_min": self.window.start.isoformat(),
            "date_received_max": self.window.end.isoformat(),
            "pages": self.pages,
            "record_count": self.record_count,
            "unique_complaint_ids": self.unique_complaint_ids,
            "retry_count": self.manifest.get("retry_count"),
            "raw_prefix": self.raw_prefix,
            "manifest_object": self.manifest_object,
            "high_water_mark_after": self.high_water_mark_after,
            "error": self.error,
        }


# --------------------------------------------------------------------------- pure helpers


def split_windows(start: date, end: date, max_days: int) -> list[DateWindow]:
    """Cut ``[start, end]`` into consecutive windows of at most ``max_days`` days.

    Bounds are inclusive on both sides, so each window starts the day after the
    previous one ends and no day is requested twice.
    """
    if max_days < 1:
        raise ValueError(f"max_days must be at least 1, got {max_days}")
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    windows = []
    cursor = start
    while cursor <= end:
        last = min(cursor + timedelta(days=max_days - 1), end)
        windows.append(DateWindow(cursor, last))
        cursor = last + timedelta(days=1)
    return windows


def scheduled_window(
    mark: HighWaterMark, today: date, overlap_days: int, max_days: int | None = None
) -> DateWindow:
    """Return the window of a scheduled run: from ``overlap_days`` before the mark until today.

    Raises :class:`ScheduledWindowTooLongError` when the window would span more
    than ``max_days`` days (no limit when ``max_days`` is None).
    """
    start = min(mark.date_received - timedelta(days=overlap_days), today)
    window = DateWindow(start, today)
    if max_days is not None and window.days > max_days:
        raise ScheduledWindowTooLongError(
            f"the scheduled window {window.start}..{window.end} spans {window.days} days, more than "
            f"MAX_SCHEDULED_WINDOW_DAYS={max_days}: the high-water mark ({mark.date_received}, set by "
            f"{mark.updated_by_run}) is too old. Catch up with bounded runs (--from/--to, oldest first; "
            "each one advances the mark), or raise MAX_SCHEDULED_WINDOW_DAYS for one run."
        )
    return window


def resolve_window(
    date_from: date | None,
    date_to: date | None,
    mark: HighWaterMark,
    today: date,
    overlap_days: int,
    max_scheduled_days: int | None = None,
) -> DateWindow:
    """Return the manual window when both bounds are given, else the (bounded) scheduled window."""
    if (date_from is None) != (date_to is None):
        raise ValueError("--from and --to must be given together")
    if date_from is not None and date_to is not None:
        return DateWindow(date_from, date_to)
    return scheduled_window(mark, today, overlap_days, max_scheduled_days)


def record_position(hit: dict[str, Any]) -> tuple[date, int]:
    """Return ``(date_received day, complaint_id)`` of one API hit."""
    source = hit["_source"]
    return (date.fromisoformat(source["date_received"][:10]), int(source["complaint_id"]))


def validate_window(outcome: WindowOutcome) -> None:
    """Check that a sub-window returned every record the API announced on its first page.

    More records than announced are accepted: complaints can be published
    while the pages are being read.
    """
    expected = outcome.expected_total or 0
    collected = len(outcome.complaint_ids)
    if collected < expected:
        raise ValidationError(
            f"window {outcome.window.start}..{outcome.window.end}: collected {collected} unique "
            f"complaint IDs but the API announced {expected}"
        )


def meta_warnings(api_meta: dict[str, Any]) -> list[str]:
    """Return the warnings raised by the ``_meta`` block of the API."""
    warnings = []
    if api_meta.get("is_data_stale"):
        warnings.append("the API reports is_data_stale=true")
    if api_meta.get("has_data_issue"):
        warnings.append("the API reports has_data_issue=true")
    return warnings


# --------------------------------------------------------------------------- collection


class _Collection:
    """Mutable state of one run: what was stored, counted and seen so far."""

    def __init__(self, storage: ObjectStore, settings: Settings, run_id: str, ingest_date: date) -> None:
        self.storage = storage
        self.layout = settings.lake
        self.run_id = run_id
        self.ingest_date = ingest_date
        self.windows: list[WindowOutcome] = []
        self.raw_objects: list[dict[str, Any]] = []
        self.api_meta: dict[str, Any] = {}
        self.latest: tuple[date, int] | None = None

    @property
    def pages(self) -> int:
        """Number of response bodies stored."""
        return len(self.raw_objects)

    @property
    def record_count(self) -> int:
        """Number of records received, duplicates included."""
        return sum(outcome.records for outcome in self.windows)

    @property
    def unique_ids(self) -> int:
        """Number of distinct complaint identifiers received."""
        return len(set().union(*(outcome.complaint_ids for outcome in self.windows)))

    def store_raw(self, raw: RawPage) -> None:
        """Write the body of ``raw`` to the lake, verbatim, before anything parses it."""
        key = self.layout.api_response(self.ingest_date, self.run_id, raw.number)
        stored = self.storage.put_bytes(key, raw.body, content_type=JSON_CONTENT_TYPE)
        self.raw_objects.append({"key": key, "sha256": stored.sha256, "records": None})

    def add_page(self, outcome: WindowOutcome, page: Page) -> None:
        """Account for one parsed page."""
        self.raw_objects[-1]["records"] = page.records
        if outcome.expected_total is None:
            outcome.expected_total = page.total
        outcome.pages += 1
        outcome.records += page.records
        for hit in page.hits:
            position = record_position(hit)
            outcome.complaint_ids.add(position[1])
            if self.latest is None or position > self.latest:
                self.latest = position
        if page.meta:
            self.api_meta = {key: page.meta.get(key) for key in META_KEYS}


def _collect(collection: _Collection, client: CFPBClient, windows: list[DateWindow]) -> None:
    """Read every sub-window page by page, storing, counting and validating as it goes."""
    for window in windows:
        outcome = WindowOutcome(window)
        collection.windows.append(outcome)
        pages = client.iter_pages(
            window.start,
            window.end,
            first_page_number=collection.pages + 1,
            before_parse=collection.store_raw,
        )
        for page in pages:
            collection.add_page(outcome, page)
            log.info(
                "page stored",
                extra={
                    "endpoint": client.base_url,
                    "date_received_min": window.start.isoformat(),
                    "date_received_max": window.end.isoformat(),
                    "page": page.raw.number,
                    "search_after": page.raw.search_after,
                    "next_search_after": page.next_search_after,
                    "http_status": page.raw.status_code,
                    "attempts": page.raw.attempts,
                    "elapsed_seconds": page.raw.elapsed_seconds,
                    "records": page.records,
                    "expected_total": outcome.expected_total,
                    "raw_object": collection.raw_objects[-1]["key"],
                    "retry_count": client.retry_count,
                },
            )
        validate_window(outcome)


def build_run_manifest(
    *,
    run_id: str,
    started_at: datetime,
    finished_at: datetime,
    status: str,
    client: CFPBClient,
    window: DateWindow,
    collection: _Collection,
    mark_before: HighWaterMark | None,
    mark_after: HighWaterMark | None,
    error: str | None,
    replay: bool,
) -> dict[str, Any]:
    """Return ``run_manifest.json``: the contract fields first, then the additional lineage fields."""
    return {
        "run_id": run_id,
        "started_at": started_at.isoformat(timespec="seconds"),
        "finished_at": finished_at.isoformat(timespec="seconds"),
        "status": status,
        "endpoint": client.base_url,
        "params": client.describe_params(window.start, window.end),
        "windows": [outcome.to_document() for outcome in collection.windows],
        "pagination": {"last_search_after": client.last_search_after, "pages": collection.pages},
        "http_statuses": dict(sorted(client.http_statuses.items())),
        "retry_count": client.retry_count,
        "raw_objects": collection.raw_objects,
        "record_count": collection.record_count,
        "unique_complaint_ids": collection.unique_ids,
        "api_meta": collection.api_meta,
        "high_water_mark_before": mark_before.to_document() if mark_before else None,
        "high_water_mark_after": mark_after.to_document() if mark_after else None,
        "error": error,
        "warnings": meta_warnings(collection.api_meta),
        "request_count": client.request_count,
        "replay": replay,
        "ingest_date": collection.ingest_date.isoformat(),
        "tool_version": tool_version(),
    }


def _final_status(collection: _Collection) -> str:
    """Return ``success_empty`` when the API answered but had no record in the window."""
    return STATUS_SUCCESS if collection.record_count else STATUS_SUCCESS_EMPTY


def _candidate_mark(
    collection: _Collection, run_id: str, finished_at: datetime, in_force: HighWaterMark
) -> HighWaterMark | None:
    """Return the mark this run may set, or None when it collected nothing later than ``in_force``.

    ``in_force`` is the stored mark, or the initial mark when none is stored,
    so a replay of an old window never produces a candidate. Nothing is written here.
    """
    if collection.latest is None or collection.latest <= in_force.position:
        return None
    return HighWaterMark(
        date_received=collection.latest[0],
        complaint_id=collection.latest[1],
        updated_by_run=run_id,
        updated_at=finished_at,
    )


def run(
    settings: Settings | None = None,
    *,
    date_from: date | None = None,
    date_to: date | None = None,
    dry_run: bool = False,
    storage: ObjectStore | None = None,
    client: CFPBClient | None = None,
    now: datetime | None = None,
) -> IncrementalResult:
    """Run one collection and return its outcome; a failed run is returned, not raised.

    ``date_from`` and ``date_to`` (both or neither) request a bounded replay.
    With ``dry_run`` the plan is logged and nothing is requested or written.
    """
    settings = settings or get_settings()
    storage = storage or LakeStorage.from_settings(settings)
    client = client or CFPBClient.from_settings(settings)
    started_at = now or datetime.now(UTC)
    today = started_at.astimezone(UTC).date()
    run_id = new_run_id(started_at)
    layout = settings.lake
    raw_prefix = layout.api_run_prefix(today, run_id)

    with run_context(run_id):
        stored_mark = read_high_water_mark(storage, layout)
        mark_before = stored_mark or initial_high_water_mark(
            latest_full_load_manifest(storage, layout), started_at
        )
        window = resolve_window(
            date_from,
            date_to,
            mark_before,
            today,
            settings.overlap_days,
            settings.max_scheduled_window_days,
        )
        windows = split_windows(window.start, window.end, settings.max_window_days)
        collection = _Collection(storage, settings, run_id, today)
        log.info(
            "incremental run started",
            extra={
                "started_at": started_at.isoformat(timespec="seconds"),
                "endpoint": client.base_url,
                "params": client.describe_params(window.start, window.end),
                "sub_windows": len(windows),
                "replay": date_from is not None,
                "dry_run": dry_run,
                "high_water_mark_before": mark_before.to_document(),
                "raw_prefix": raw_prefix,
            },
        )
        status, error, mark_after = STATUS_DRY_RUN, None, stored_mark
        if not dry_run:
            try:
                _collect(collection, client, windows)
                status = _final_status(collection)
            except (FatalAPIError, ValidationError) as failure:
                status, error = STATUS_FAILED, f"{type(failure).__name__}: {failure}"
                log.error("incremental run failed", extra={"error": error, "pages_kept": collection.pages})
            except Exception as failure:
                status, error = STATUS_FAILED, f"{type(failure).__name__}: {failure}"
                log.exception("incremental run failed unexpectedly", extra={"pages_kept": collection.pages})
        finished_at = datetime.now(UTC) if now is None else now
        candidate = None
        if status in (STATUS_SUCCESS, STATUS_SUCCESS_EMPTY):
            candidate = _candidate_mark(collection, run_id, finished_at, mark_before)
            mark_after = candidate or stored_mark
        manifest = build_run_manifest(
            run_id=run_id,
            started_at=started_at,
            finished_at=finished_at,
            status=status,
            client=client,
            window=window,
            collection=collection,
            mark_before=mark_before,
            mark_after=mark_after,
            error=error,
            replay=date_from is not None,
        )
        manifest_key = None if dry_run else layout.api_run_manifest(today, run_id)
        if manifest_key is not None:
            storage.put_json(manifest_key, manifest)
        if candidate is not None:
            # Last write of the run: the manifest above is what makes the pages
            # eligible for curation, so the mark never runs ahead of the data.
            advance_high_water_mark(storage, layout, candidate, floor=mark_before)
        result = IncrementalResult(
            run_id=run_id,
            status=status,
            started_at=started_at,
            finished_at=finished_at,
            window=window,
            record_count=collection.record_count,
            unique_complaint_ids=collection.unique_ids,
            pages=collection.pages,
            raw_prefix=raw_prefix,
            manifest_object=manifest_key,
            high_water_mark_before=manifest["high_water_mark_before"],
            high_water_mark_after=manifest["high_water_mark_after"],
            error=error,
            manifest=manifest,
        )
        log.info(
            "incremental run finished",
            extra={
                **result.summary(),
                "started_at": manifest["started_at"],
                "finished_at": manifest["finished_at"],
                "endpoint": client.base_url,
                "params": manifest["params"],
                "pagination": manifest["pagination"],
                "http_statuses": manifest["http_statuses"],
                "raw_objects": [item["key"] for item in collection.raw_objects],
                "warnings": manifest["warnings"],
            },
        )
        if not dry_run:
            record_run(
                settings,
                build_run_document(
                    run_id=run_id,
                    run_type=RUN_TYPE,
                    status=status,
                    started_at=started_at,
                    finished_at=finished_at,
                    manifest_object=manifest_key,
                    summary=result.summary(),
                ),
            )
        return result


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.incremental",
        description="Collect in-scope complaints from the CFPB API into the raw layer.",
    )
    parser.add_argument("--from", dest="date_from", type=date.fromisoformat, help="first day, YYYY-MM-DD")
    parser.add_argument("--to", dest="date_to", type=date.fromisoformat, help="last day, YYYY-MM-DD")
    parser.add_argument("--dry-run", action="store_true", help="log the plan, request and write nothing")
    args = parser.parse_args(argv)
    if (args.date_from is None) != (args.date_to is None):
        parser.error("--from and --to must be given together")
    if args.date_from is not None and args.date_from > args.date_to:
        parser.error("--from must not be after --to")
    return args


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; returns the process exit code (non-zero when the run failed)."""
    args = _parse_args(argv)
    setup_logging()
    try:
        result = run(date_from=args.date_from, date_to=args.date_to, dry_run=args.dry_run)
    except Exception:
        log.exception("incremental run crashed before a manifest could be written")
        print(json.dumps({"command": "incremental", "status": STATUS_FAILED}))
        return 1
    print(json.dumps(result.summary()))
    return 0 if result.ok else 1


if __name__ == "__main__":
    sys.exit(main())

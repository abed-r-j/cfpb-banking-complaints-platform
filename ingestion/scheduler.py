"""Periodic execution of the incremental pipeline (``python -m ingestion.scheduler``).

One job runs every ``COLLECT_EVERY_HOURS`` hours, counted from the start of
this process (the schedule is kept in memory, not persisted). ``max_instances=1``
keeps two collections from overlapping. ``coalesce=True`` with no misfire
limit folds the runs missed while the host slept into one, which runs as soon
as the process wakes up: a laptop that slept neither fires a burst of requests
nor skips the cycle.

Because the interval restarts with the process, a container that is restarted
more often than every ``COLLECT_EVERY_HOURS`` hours never reaches its first
cycle: set ``RUN_ON_START=true`` to run one cycle immediately at every start.

Each cycle collects from the API and then hands over to
``scripts.pipeline.run_post_ingestion`` (curation and serving-layer load) when
that function is available. That step takes the pipeline lock, so a cycle that
fires while a manual command is running stops after its collection and leaves
curation and the load to the next command or cycle.
"""

from __future__ import annotations

import importlib
import inspect
import os
import signal
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from types import FrameType
from typing import Any

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.interval import IntervalTrigger

from config.logging import get_logger, setup_logging
from config.settings import get_settings
from ingestion import incremental
from ingestion.incremental import IncrementalResult

JOB_ID = "incremental_pipeline"
RUN_ON_START_VARIABLE = "RUN_ON_START"
MISFIRE_GRACE_SECONDS: int | None = None
"""No limit: a cycle whose time passed while the host slept still runs once on wake-up."""
POST_INGESTION_MODULE = "scripts.pipeline"
POST_INGESTION_FUNCTION = "run_post_ingestion"
_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})

log = get_logger(__name__)


def run_on_start(environment: dict[str, str] | None = None) -> bool:
    """Return True when ``RUN_ON_START`` asks for an immediate first cycle."""
    values = os.environ if environment is None else environment
    return values.get(RUN_ON_START_VARIABLE, "").strip().lower() in _TRUE_VALUES


def load_post_ingestion() -> Callable[..., Any] | None:
    """Return ``scripts.pipeline.run_post_ingestion`` when it exists, else None."""
    try:
        module = importlib.import_module(POST_INGESTION_MODULE)
    except ModuleNotFoundError as error:
        if error.name not in {POST_INGESTION_MODULE, POST_INGESTION_MODULE.split(".", 1)[0]}:
            raise
        return None
    hook = getattr(module, POST_INGESTION_FUNCTION, None)
    return hook if callable(hook) else None


def call_post_ingestion(hook: Callable[..., Any], result: IncrementalResult) -> Any:
    """Call ``hook`` with the collection result when it accepts an argument, else without."""
    return hook(result) if inspect.signature(hook).parameters else hook()


def run_cycle() -> IncrementalResult | None:
    """Run one collection and the downstream steps; never raises, so the schedule keeps going."""
    try:
        result = incremental.run()
        if not result.ok:
            log.error("cycle stopped after a failed collection", extra={"collection_run_id": result.run_id})
            return result
        hook = load_post_ingestion()
        if hook is None:
            log.warning(
                "collection finished; no downstream step is available",
                extra={"expected": f"{POST_INGESTION_MODULE}.{POST_INGESTION_FUNCTION}"},
            )
        else:
            call_post_ingestion(hook, result)
            log.info("cycle finished", extra={"collection_run_id": result.run_id, "status": result.status})
        return result
    except Exception:
        log.exception("cycle crashed; the next one runs on schedule")
        return None


def build_scheduler(every_hours: int, immediately: bool) -> BlockingScheduler:
    """Return a scheduler with the single pipeline job configured."""
    scheduler = BlockingScheduler(timezone=UTC)
    options: dict[str, Any] = {"next_run_time": datetime.now(UTC)} if immediately else {}
    scheduler.add_job(
        run_cycle,
        trigger=IntervalTrigger(hours=every_hours, timezone=UTC),
        id=JOB_ID,
        name="incremental collection, curation and load",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=MISFIRE_GRACE_SECONDS,
        **options,
    )
    return scheduler


def _stop_on_sigterm(signum: int, frame: FrameType | None) -> None:
    """Turn ``docker stop`` into a normal interpreter exit."""
    raise SystemExit(0)


def main() -> int:
    """Start the blocking scheduler; returns when it is stopped."""
    setup_logging()
    settings = get_settings()
    immediately = run_on_start()
    scheduler = build_scheduler(settings.collect_every_hours, immediately)
    signal.signal(signal.SIGTERM, _stop_on_sigterm)
    log.info(
        "scheduler started",
        extra={"every_hours": settings.collect_every_hours, "run_on_start": immediately, "job": JOB_ID},
    )
    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        log.info("scheduler stopping")
    finally:
        if scheduler.running:
            scheduler.shutdown(wait=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())

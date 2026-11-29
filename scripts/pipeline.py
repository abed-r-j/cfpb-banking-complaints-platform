"""Pipeline orchestrator: one command per end-to-end flow.

    python -m scripts.pipeline historical [--cache-file PATH | --sample [--replace-full-dataset]]
    python -m scripts.pipeline incremental [--from YYYY-MM-DD --to YYYY-MM-DD]
    python -m scripts.pipeline curate
    python -m scripts.pipeline load [--full-refresh]
    python -m scripts.pipeline status [--pretty]
    python -m scripts.pipeline demo-bad-records

``historical`` ingests the bulk archive into the raw layer, stages its in-scope
rows, curates and loads MongoDB. ``incremental`` collects from the API, curates
and loads; the scheduler runs the same steps through
:func:`run_post_ingestion`. Steps run in order and the first failure stops the
command. Every step is timed, the run is stored in ``pipeline_runs``
(``run_type`` ``pipeline_<command>``) and a one-line JSON summary is printed.

``historical --sample`` is refused when the raw layer already holds a real
archive (the sample would replace the full dataset in every layer) unless
``--replace-full-dataset`` is given.

One command at a time: a command takes a lock document in MongoDB
(``pipeline_locks``) before its first step and releases it at the end. A second
command, or a scheduler cycle, started meanwhile stops before Spark starts with
"another pipeline run is in progress". The lock expires after
``database.run_log.LOCK_TTL``; ``--break-lock`` takes it over after a crash.
A command that holds the lock marks older ``running`` run documents as
``abandoned``: their process was killed before it could write a final status.

Exit codes: 0 success, 1 failure, 2 the quality gate refused to publish (the
previously published dataset and the serving layer are untouched).

``status`` is read-only and records nothing: it prints the freshness, the
high-water mark and the row counts of every layer side by side (raw manifest,
staging, curated Parquet, MongoDB), which is the count-reconciliation view.

``demo-bad-records`` is a demonstration, not a pipeline flow: it curates
``tests/fixtures/bad_records.csv`` in a temporary local directory
(``scripts.demo_bad_records``) and prints the rejected rows with their reasons.
It reads and writes neither the lake nor MongoDB.

The stage modules are imported lazily, inside the step that needs them, so
``load`` and ``status`` start without importing Spark.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from pymongo.errors import PyMongoError

from config.logging import get_logger, run_context, setup_logging
from config.run_ids import new_run_id
from config.settings import Settings, get_settings
from database.client import (
    AGG_MONTHLY_CUBE,
    AGGREGATE_COLLECTIONS,
    COMPLAINTS,
    FRESHNESS_DOCUMENT_ID,
    PIPELINE_RUNS,
    PLATFORM_META,
    mongo_database,
)
from database.lake import (
    Lake,
    NotPublishedError,
    count_parquet_rows,
    latest_api_run_manifest,
    latest_full_load_manifest,
    latest_stage_manifest,
    resolve_curated_location,
)
from database.run_log import (
    RUN_TYPE_PIPELINE_PREFIX,
    STATUS_FAILED,
    STATUS_RUNNING,
    STATUS_SUCCESS,
    acquire_pipeline_lock,
    build_run_document,
    mark_abandoned_runs,
    record_run,
    release_pipeline_lock,
    utc_now,
)

log = get_logger(__name__)

EXIT_OK, EXIT_FAILED, EXIT_QUALITY_GATE = 0, 1, 2
STEP_SKIPPED = "skipped"
STEP_REUSED = "reused"

_STAGE_SUMMARY_KEYS: tuple[str, ...] = (
    "status",
    "stage_run_id",
    "staging_prefix",
    "rows_read_total",
    "rows_in_scope",
    "rows_out_of_scope",
    "rows_malformed",
    "staged_rows",
    "duration_seconds",
)
_FULL_LOAD_STATUS_KEYS: tuple[str, ...] = (
    "manifest_object",
    "run_id",
    "ingest_finished_at",
    "last_modified",
    "archive_sha256",
    "record_count",
    "in_scope_record_count",
)
_API_STATUS_KEYS: tuple[str, ...] = (
    "run_id",
    "status",
    "finished_at",
    "record_count",
    "unique_complaint_ids",
)


class PipelineError(RuntimeError):
    """A pipeline step failed; ``summary`` holds the one-line summary of the failed command."""

    exit_code = EXIT_FAILED
    summary: dict[str, Any] | None = None


class QualityGateError(PipelineError):
    """Curation ran but a ``fail`` quality check stopped the publication."""

    exit_code = EXIT_QUALITY_GATE


class PipelineLockedError(PipelineError):
    """Another pipeline command holds the lock; nothing was started."""


@dataclass(frozen=True)
class Step:
    """A named unit of work that returns a JSON-serialisable summary."""

    name: str
    action: Callable[[], dict[str, Any]]


@dataclass
class StepRecord:
    """What happened to one step."""

    name: str
    status: str
    duration_seconds: float
    summary: dict[str, Any] = field(default_factory=dict)
    error: str | None = None

    def as_document(self) -> dict[str, Any]:
        """Return the record as stored in ``pipeline_runs``."""
        return {
            "name": self.name,
            "status": self.status,
            "duration_seconds": self.duration_seconds,
            "summary": self.summary,
            "error": self.error,
        }


# --------------------------------------------------------------------- steps
def ingest_historical(
    cache_file: Path | None = None, sample: bool = False, replace_full_dataset: bool = False
) -> dict[str, Any]:
    """Ingest the bulk archive (download, cached file or committed sample) into the raw layer.

    The sample is refused when the raw layer already holds a real archive,
    unless ``replace_full_dataset`` is true; the refusal fails the command
    before anything is written.
    """
    from ingestion import historical_load

    return historical_load.run(
        cache_file=cache_file, sample=sample, replace_full_dataset=replace_full_dataset
    ).summary()


def collect_incremental(date_from: date | None = None, date_to: date | None = None) -> dict[str, Any]:
    """Collect from the API into the raw layer; a failed collection raises."""
    from ingestion import incremental

    result = incremental.run(date_from=date_from, date_to=date_to)
    if not result.ok:
        raise PipelineError(f"the API collection failed: {result.error}")
    return result.summary()


def stage_full_load() -> dict[str, Any]:
    """Stage the in-scope rows of the newest archive (skipped when already staged)."""
    from processing.jobs import stage_full_load as job

    result = job.run()
    return {key: result.get(key) for key in _STAGE_SUMMARY_KEYS}


def curate() -> dict[str, Any]:
    """Rebuild the curated dataset and aggregates; a failed quality gate raises."""
    from processing.jobs import curate as job

    summary = job.run()
    if not summary.get("published"):
        raise QualityGateError(
            f"the quality gate failed ({', '.join(summary.get('failed_checks') or [])}); "
            f"nothing was published, see {summary.get('quality_report')}"
        )
    return summary


def load_serving_layer(full_refresh: bool = False) -> dict[str, Any]:
    """Load the published curated dataset into MongoDB."""
    from database import load

    return load.run(full_refresh=full_refresh)


def stop_spark() -> None:
    """Stop the Spark session of this process, if one was started, to release its memory."""
    if "pyspark" not in sys.modules:
        return
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is not None:
        session.stop()


def steps_for(command: str, arguments: argparse.Namespace) -> list[Step]:
    """Return the ordered steps of ``command``."""
    full_refresh = bool(getattr(arguments, "full_refresh", False))
    load_step = Step("load", lambda: load_serving_layer(full_refresh))
    if command == "historical":
        replace_full = bool(getattr(arguments, "replace_full_dataset", False))
        return [
            Step("ingest", lambda: ingest_historical(arguments.cache_file, arguments.sample, replace_full)),
            Step("stage", stage_full_load),
            Step("curate", curate),
            load_step,
        ]
    if command == "incremental":
        return [
            Step("collect", lambda: collect_incremental(arguments.date_from, arguments.date_to)),
            Step("curate", curate),
            load_step,
        ]
    if command == "curate":
        return [Step("curate", curate)]
    if command == "load":
        return [load_step]
    raise ValueError(f"no steps are defined for command {command!r}")


# ------------------------------------------------------------------ execution
def json_safe(summary: dict[str, Any]) -> dict[str, Any]:
    """Return ``summary`` with every value reduced to a JSON type (dates become strings)."""
    return json.loads(json.dumps(summary, default=str))


def execute_steps(steps: list[Step]) -> tuple[list[StepRecord], PipelineError | None]:
    """Run ``steps`` in order; stop at the first failure and mark the rest as skipped."""
    records: list[StepRecord] = []
    failure: PipelineError | None = None
    for step in steps:
        if failure is not None:
            records.append(StepRecord(step.name, STEP_SKIPPED, 0.0))
            continue
        started = time.perf_counter()
        log.info("step started", extra={"step": step.name})
        try:
            summary = step.action()
        except Exception as exc:
            seconds = round(time.perf_counter() - started, 3)
            error = f"{type(exc).__name__}: {exc}"
            if isinstance(exc, PipelineError):
                failure = exc
            else:
                failure = PipelineError(f"step {step.name}: {error}")
                failure.__cause__ = exc
            records.append(StepRecord(step.name, STATUS_FAILED, seconds, error=error))
            log.exception("step failed", extra={"step": step.name, "seconds": seconds})
            continue
        seconds = round(time.perf_counter() - started, 3)
        records.append(StepRecord(step.name, STATUS_SUCCESS, seconds, summary=json_safe(summary)))
        log.info("step finished", extra={"step": step.name, "seconds": seconds})
    return records, failure


def _record(settings: Settings, document: dict[str, Any]) -> bool:
    """Store the run document; a MongoDB outage is logged and does not fail the command."""
    try:
        with mongo_database(settings) as db:
            record_run(db, document)
    except PyMongoError as exc:
        log.warning("run not recorded in pipeline_runs", extra={"error": f"{type(exc).__name__}: {exc}"})
        return False
    return True


def _take_lock(settings: Settings, run_id: str, command: str, break_lock: bool) -> bool:
    """Take the pipeline lock and tidy the run log; return True when this run holds the lock.

    Raises :class:`PipelineLockedError` when another command holds a lock that
    has not expired. A MongoDB outage is logged and does not stop the command
    (the run log is best effort; the lake manifests remain the source of truth).
    """
    try:
        with mongo_database(settings) as db:
            holder = acquire_pipeline_lock(db, run_id, command, utc_now(), break_lock=break_lock)
            if holder is not None:
                raise PipelineLockedError(
                    f"another pipeline run is in progress: {holder.get('command')} "
                    f"(run {holder.get('holder')}, started {_iso(holder.get('acquired_at'))}, lock expires "
                    f"{_iso(holder.get('expires_at'))}). Wait for it to finish; if that run was killed, "
                    "repeat this command with --break-lock."
                )
            abandoned = mark_abandoned_runs(db, run_id)
            if abandoned:
                log.warning("older runs without a final status marked abandoned", extra={"runs": abandoned})
    except PyMongoError as exc:
        log.warning("pipeline lock not taken", extra={"error": f"{type(exc).__name__}: {exc}"})
        return False
    return True


def _release_lock(settings: Settings, run_id: str) -> None:
    """Release the pipeline lock of ``run_id``; a MongoDB outage is logged only."""
    try:
        with mongo_database(settings) as db:
            release_pipeline_lock(db, run_id)
    except PyMongoError as exc:
        log.warning("pipeline lock not released", extra={"error": f"{type(exc).__name__}: {exc}"})


def one_line_summary(
    command: str, run_id: str, status: str, seconds: float, records: list[StepRecord], error: str | None
) -> dict[str, Any]:
    """Return the summary printed at the end of a command (headline numbers of every step)."""
    headline: dict[str, Any] = {}
    for record in records:
        summary = record.summary
        if record.name == "load" and summary:
            headline["serving"] = {**summary.get("complaints", {}), **summary.get("reconciliation", {})}
        if record.name == "curate" and summary:
            headline["curated_rows"] = summary.get("curated_rows")
            headline["quality_status"] = summary.get("quality_status")
        if record.name in {"ingest", "collect"} and summary:
            headline["raw_records"] = summary.get("record_count")
        if record.name == "stage" and summary:
            headline["staged_rows"] = summary.get("rows_in_scope")
    return {
        "command": command,
        "run_id": run_id,
        "status": status,
        "duration_seconds": seconds,
        "steps": {
            record.name: {"status": record.status, "seconds": record.duration_seconds} for record in records
        },
        **headline,
        "error": error,
    }


def run_command(
    command: str,
    steps: list[Step],
    *,
    settings: Settings | None = None,
    arguments: dict[str, Any] | None = None,
    completed: list[StepRecord] | None = None,
    break_lock: bool = False,
) -> dict[str, Any]:
    """Run the steps of ``command``, store the run and return its one-line summary.

    ``completed`` holds steps that already ran outside this call (the
    scheduler's collection); they are recorded with the run. Raises
    :class:`PipelineError` after the run document is written when a step failed,
    and :class:`PipelineLockedError` before anything runs when another command
    holds the pipeline lock (``break_lock`` takes the lock over).
    """
    resolved = settings or get_settings()
    run_id = new_run_id()
    started_at = utc_now()
    clock = time.perf_counter()
    run_type = f"{RUN_TYPE_PIPELINE_PREFIX}{command}"
    planned = [*(record.name for record in completed or []), *(step.name for step in steps)]

    def document(status: str, records: list[StepRecord], error: str | None) -> dict[str, Any]:
        return build_run_document(
            run_id=run_id,
            run_type=run_type,
            status=status,
            started_at=started_at,
            finished_at=None if status == STATUS_RUNNING else utc_now(),
            summary={
                "command": command,
                "arguments": arguments or {},
                "planned_steps": planned,
                "steps": [record.as_document() for record in records],
            },
            error=error,
        )

    with run_context(run_id):
        log.info("pipeline command started", extra={"command": command, "arguments": arguments or {}})
        locked = _take_lock(resolved, run_id, command, break_lock)
        try:
            _record(resolved, document(STATUS_RUNNING, list(completed or []), None))
            try:
                records, failure = execute_steps(steps)
            finally:
                stop_spark()
            records = [*(completed or []), *records]
            status = STATUS_SUCCESS if failure is None else STATUS_FAILED
            error = None if failure is None else str(failure)
            seconds = round(time.perf_counter() - clock, 3)
            summary = one_line_summary(command, run_id, status, seconds, records, error)
            _record(resolved, document(status, records, error))
        finally:
            if locked:
                _release_lock(resolved, run_id)
        log.info("pipeline command finished", extra=summary)
    if failure is not None:
        failure.summary = summary
        raise failure
    return summary


def run_post_ingestion(collection: Any | None = None) -> dict[str, Any]:
    """Curate and load after an API collection; this is what the scheduler calls.

    ``collection`` is the ``IncrementalResult`` of the collection that just
    finished (recorded as the first step of the run). Raises
    :class:`PipelineError` when curation or the load fails.
    """
    completed: list[StepRecord] = []
    if collection is not None:
        seconds = round((collection.finished_at - collection.started_at).total_seconds(), 3)
        completed.append(StepRecord("collect", STEP_REUSED, seconds, summary=json_safe(collection.summary())))
    steps = [Step("curate", curate), Step("load", load_serving_layer)]
    return run_command("incremental", steps, arguments={"trigger": "scheduler"}, completed=completed)


# --------------------------------------------------------------------- status
def _iso(value: Any) -> Any:
    return value.isoformat() if hasattr(value, "isoformat") else value


def lake_status(lake: Lake) -> dict[str, Any]:
    """Return what the lake holds in every layer (manifests and Parquet row counts)."""
    layout = lake.layout
    full_load = latest_full_load_manifest(lake)
    api_keys = [key for key in lake.list_keys(layout.api_root_prefix()) if key.endswith("/run_manifest.json")]
    api_latest = latest_api_run_manifest(lake)
    stage = latest_stage_manifest(lake)
    staged_prefix = None if stage is None else stage.get("staging_prefix")
    curated: dict[str, Any] = {"published": False}
    try:
        location = resolve_curated_location(lake)
    except NotPublishedError as exc:
        curated["reason"] = str(exc)
    else:
        curated = {
            "published": True,
            "curation_run_id": location.curation_run_id,
            "published_at": location.pointer.get("published_at"),
            "quality_status": location.pointer.get("quality_status"),
            "mapping_version": location.mapping_version,
            "declared_rows": location.declared_rows,
            "parquet_rows": count_parquet_rows(lake, location.complaints_prefix, hive_partitioned=True),
            "aggregate_rows": {
                name: count_parquet_rows(lake, location.aggregate_prefix(name))
                for name in AGGREGATE_COLLECTIONS
            },
        }
    return {
        "raw_full_load": None
        if full_load is None
        else {key: full_load.get(key) for key in _FULL_LOAD_STATUS_KEYS},
        "raw_api": {
            "runs": len(api_keys),
            "latest": None if api_latest is None else {key: api_latest.get(key) for key in _API_STATUS_KEYS},
        },
        "staging": None
        if stage is None
        else {
            "staging_prefix": staged_prefix,
            "staged_at": stage.get("staged_at"),
            "rows_read_total": stage.get("rows_read_total"),
            "rows_in_scope": stage.get("rows_in_scope"),
            "parquet_rows": None if staged_prefix is None else count_parquet_rows(lake, staged_prefix),
        },
        "curated": curated,
        "high_water_mark": lake.read_json(layout.high_water_mark()),
    }


def mongo_status(settings: Settings) -> dict[str, Any]:
    """Return the document counts, the freshness document and the latest run of every type."""
    from database.load import sum_measure

    with mongo_database(settings) as db:
        freshness = db[PLATFORM_META].find_one({"_id": FRESHNESS_DOCUMENT_ID}, {"_id": 0, "source_meta": 0})
        latest_runs = db[PIPELINE_RUNS].aggregate(
            [
                {"$sort": {"started_at": -1}},
                {
                    "$group": {
                        "_id": "$run_type",
                        "run_id": {"$first": "$run_id"},
                        "status": {"$first": "$status"},
                        "started_at": {"$first": "$started_at"},
                        "duration_seconds": {"$first": "$duration_seconds"},
                    }
                },
                {"$sort": {"_id": 1}},
            ]
        )
        return {
            "complaints": db[COMPLAINTS].count_documents({}, hint="_id_"),
            "aggregates": {
                name: {"documents": db[name].count_documents({}), "complaints": sum_measure(db[name])}
                for name in AGGREGATE_COLLECTIONS
            },
            "freshness": None
            if freshness is None
            else {key: _iso(value) for key, value in freshness.items()},
            "latest_runs": {
                run["_id"]: {key: _iso(value) for key, value in run.items() if key != "_id"}
                for run in latest_runs
            },
        }


def reconcile_layers(lake_view: dict[str, Any], mongo_view: dict[str, Any] | None) -> dict[str, Any]:
    """Compare the row counts of adjacent layers; ``None`` means a layer is absent.

    * ``raw_in_scope_equals_staged``: in-scope rows counted by the ingestion
      while streaming the CSV == rows in the staged Parquet.
    * ``curated_equals_serving``: curated Parquet rows == ``complaints``
      documents == sum of ``agg_monthly_cube.complaints``.

    Raw to curated is not an equality (API rows are added, rejected rows and
    duplicates are removed); that balance is in the quality report.
    """
    raw = lake_view.get("raw_full_load") or {}
    staging = lake_view.get("staging") or {}
    curated = lake_view.get("curated") or {}
    counts = {
        "raw_archive_rows": raw.get("record_count"),
        "raw_in_scope_rows": raw.get("in_scope_record_count"),
        "staged_rows": staging.get("parquet_rows"),
        "curated_rows": curated.get("parquet_rows"),
        "mongo_complaints": None if mongo_view is None else mongo_view.get("complaints"),
        "mongo_cube_complaints": None
        if mongo_view is None
        else (mongo_view.get("aggregates") or {}).get(AGG_MONTHLY_CUBE, {}).get("complaints"),
    }

    def all_equal(*names: str) -> bool | None:
        values = [counts[name] for name in names]
        return None if any(value is None for value in values) else len(set(values)) == 1

    return {
        **counts,
        "raw_in_scope_equals_staged": all_equal("raw_in_scope_rows", "staged_rows"),
        "curated_equals_serving": all_equal("curated_rows", "mongo_complaints", "mongo_cube_complaints"),
    }


def status(settings: Settings | None = None, lake: Lake | None = None) -> dict[str, Any]:
    """Return the status view: freshness, high-water mark and the counts of every layer."""
    resolved = settings or get_settings()
    lake_view = lake_status(lake or Lake.from_settings(resolved))
    mongo_view: dict[str, Any] | None
    mongo_error = None
    try:
        mongo_view = mongo_status(resolved)
    except PyMongoError as exc:
        mongo_view, mongo_error = None, f"{type(exc).__name__}: {exc}"
    return {
        "command": "status",
        "generated_at": utc_now().isoformat(),
        "environment": {
            "cfpb_env": resolved.cfpb_env,
            "lake_bucket": resolved.lake_bucket,
            "mongo_db": resolved.mongo_db,
            "option": resolved.option_number,
        },
        "freshness": None if mongo_view is None else mongo_view.pop("freshness"),
        "high_water_mark": lake_view.pop("high_water_mark"),
        "reconciliation": reconcile_layers(lake_view, mongo_view),
        "lake": lake_view,
        "mongo": mongo_view,
        "mongo_error": mongo_error,
    }


# ----------------------------------------------------------------------- CLI
def build_parser() -> argparse.ArgumentParser:
    """Return the command-line parser."""
    parser = argparse.ArgumentParser(prog="python -m scripts.pipeline", description="Pipeline orchestrator.")
    commands = parser.add_subparsers(dest="command", required=True)

    historical = commands.add_parser("historical", help="archive to raw, stage, curate, load")
    source = historical.add_mutually_exclusive_group()
    source.add_argument("--cache-file", type=Path, help="reuse an archive that is already on disk")
    source.add_argument("--sample", action="store_true", help="ingest the committed sample archive")
    historical.add_argument(
        "--replace-full-dataset",
        action="store_true",
        help="with --sample: replace a full dataset by the sample on purpose (refused otherwise)",
    )

    incremental = commands.add_parser("incremental", help="collect from the API, curate, load")
    incremental.add_argument(
        "--from", dest="date_from", type=date.fromisoformat, help="first day, YYYY-MM-DD"
    )
    incremental.add_argument("--to", dest="date_to", type=date.fromisoformat, help="last day, YYYY-MM-DD")

    curate_parser = commands.add_parser(
        "curate", help="rebuild the curated dataset and aggregates from the raw layer"
    )

    load = commands.add_parser("load", help="load the curated dataset into MongoDB")
    load.add_argument("--full-refresh", action="store_true", help="rewrite every document")

    for flow in (historical, incremental, curate_parser, load):
        flow.add_argument(
            "--break-lock",
            action="store_true",
            help="take over the pipeline lock left by a run that was killed",
        )

    status_parser = commands.add_parser("status", help="freshness, high-water mark, counts per layer")
    status_parser.add_argument("--pretty", action="store_true", help="indent the JSON output")

    commands.add_parser(
        "demo-bad-records",
        help="curate tests/fixtures/bad_records.csv locally and print the rejected rows (lake untouched)",
    )
    return parser


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse and validate the command line."""
    parser = build_parser()
    arguments = parser.parse_args(argv)
    if arguments.command == "historical" and arguments.replace_full_dataset and not arguments.sample:
        parser.error("--replace-full-dataset only applies to --sample")
    if arguments.command == "incremental":
        if (arguments.date_from is None) != (arguments.date_to is None):
            parser.error("--from and --to must be given together")
        if arguments.date_from is not None and arguments.date_from > arguments.date_to:
            parser.error("--from must not be after --to")
    return arguments


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; returns the process exit code."""
    arguments = parse_arguments(argv)
    if arguments.command == "demo-bad-records":
        # Not a pipeline flow: no run log, no lock, and no job logging between the printed tables.
        from scripts import demo_bad_records

        return demo_bad_records.main([])
    setup_logging()
    if arguments.command == "status":
        print(json.dumps(status(), indent=2 if arguments.pretty else None, default=str))
        return EXIT_OK
    public_arguments = {
        key: str(value) if isinstance(value, Path | date) else value
        for key, value in vars(arguments).items()
        if key != "command" and value not in (None, False)
    }
    try:
        summary = run_command(
            arguments.command,
            steps_for(arguments.command, arguments),
            arguments=public_arguments,
            break_lock=bool(getattr(arguments, "break_lock", False)),
        )
    except PipelineError as failure:
        fallback = {"command": arguments.command, "status": STATUS_FAILED, "error": str(failure)}
        print(json.dumps(failure.summary or fallback, default=str))
        return failure.exit_code
    print(json.dumps(summary, default=str))
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())

"""Load the published curated dataset and its aggregates into MongoDB.

``python -m database.load [--batch-size N] [--full-refresh]``

The load is idempotent and safe to repeat:

1. The four aggregate datasets are staged in ``<name>__tmp`` collections and
   checked against the curated row count *before* anything served changes.
2. Complaints are streamed from Parquet in record batches. For every batch the
   stored ``(record_hash, mapping_version)`` pairs are fetched by ``_id``; only
   new and changed documents are written, with unordered bulk upserts keyed on
   ``_id``. Documents whose identifier left the curated set are deleted.
3. The staged aggregates replace the live ones with ``renameCollection``
   (``dropTarget``), which is atomic per collection.
4. Reconciliation: curated Parquet rows == ``complaints`` documents ==
   sum of ``agg_monthly_cube.complaints``. A mismatch fails the run.
5. The freshness document, the quality report and a ``pipeline_runs`` record
   are written.

Why fetch the stored hashes instead of sending every document: an unchanged
complaint then costs one index lookup and about 100 bytes on the wire instead
of a full document and a replace; ``database/schema.md`` records the measured
difference on the real dataset (``--full-refresh`` is the blind-replace path).

No Spark session is needed: Parquet is read with pyarrow straight from the
object store.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pads
from pymongo import ReplaceOne
from pymongo.collection import Collection
from pymongo.database import Database

from config.logging import get_logger, run_context, setup_logging
from config.run_ids import new_run_id
from config.settings import Settings, get_settings, load_taxonomy_mapping
from database.client import (
    AGG_MONTHLY_CUBE,
    AGGREGATE_COLLECTIONS,
    COMPLAINTS,
    FRESHNESS_DOCUMENT_ID,
    PLATFORM_META,
    QUALITY_REPORTS,
    MongoDocument,
    create_client,
    temporary_name,
)
from database.documents import (
    MAPPING_VERSION_FIELD,
    RECORD_HASH_FIELD,
    aggregate_document,
    chunked,
    complaint_document,
    document_version,
    find_duplicate_ids,
    ids_to_delete,
    plan_batch,
    to_bson_datetime,
)
from database.indexes import create_collection_indexes, ensure_indexes, specs_for
from database.lake import (
    CuratedLocation,
    Lake,
    NotPublishedError,
    current_pointer_key,
    latest_api_run_manifest,
    latest_full_load_manifest,
    resolve_curated_location,
)
from database.run_log import (
    RUN_TYPE_LOAD,
    STATUS_FAILED,
    STATUS_RUNNING,
    STATUS_SUCCESS,
    build_run_document,
    record_run,
    utc_now,
)

log = get_logger(__name__)

DEFAULT_BATCH_SIZE = 5_000
DELETE_CHUNK_SIZE = 10_000
ID_INDEX = "_id_"
"""Name of the primary-key index; exact counts and id scans are hinted to it (no document fetch)."""
MEASURE_COMPLAINTS = "complaints"
_TRACKED_MAXIMA: tuple[str, ...] = ("date_received", "ingested_at", "curated_at")
_FULL_LOAD_META_KEYS: tuple[str, ...] = (
    "run_id",
    "source_url",
    "etag",
    "last_modified",
    "ingest_finished_at",
    "archive_sha256",
    "record_count",
)


class LoadError(RuntimeError):
    """The load cannot proceed (missing or inconsistent input)."""


class ReconciliationError(LoadError):
    """Row counts of the curated dataset, ``complaints`` and the cube disagree."""


@dataclass
class ComplaintLoadResult:
    """Counts and freshness values gathered while loading ``complaints``."""

    read: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    deleted: int = 0
    maxima: dict[str, datetime] = field(default_factory=dict)
    curation_run_ids: set[str] = field(default_factory=set)

    def counts(self) -> dict[str, int]:
        """Return the five document counts."""
        return {
            "read": self.read,
            "inserted": self.inserted,
            "updated": self.updated,
            "unchanged": self.unchanged,
            "deleted": self.deleted,
        }


@dataclass
class Timer:
    """Wall-clock seconds per named phase."""

    seconds: dict[str, float] = field(default_factory=dict)

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        """Measure the ``with`` block and store it under ``name``."""
        started = time.perf_counter()
        try:
            yield
        finally:
            self.seconds[name] = round(time.perf_counter() - started, 3)


# ---------------------------------------------------------------- complaints
def _existing_versions(
    collection: Collection[MongoDocument], ids: list[int]
) -> dict[int, tuple[str | None, str | None]]:
    cursor = collection.find({"_id": {"$in": ids}}, {RECORD_HASH_FIELD: 1, MAPPING_VERSION_FIELD: 1})
    return {int(stored["_id"]): document_version(stored) for stored in cursor}


def _batch_versions(batch: pa.RecordBatch, mapping_version: str) -> list[tuple[str | None, str | None]]:
    """Return the ``(record_hash, mapping_version)`` of every row of ``batch``."""
    names = batch.schema.names
    if RECORD_HASH_FIELD not in names:
        raise LoadError(f"the curated dataset has no {RECORD_HASH_FIELD} column")
    hashes = batch.column(RECORD_HASH_FIELD).to_pylist()
    if MAPPING_VERSION_FIELD in names:
        versions = [value or mapping_version for value in batch.column(MAPPING_VERSION_FIELD).to_pylist()]
    else:
        versions = [mapping_version] * batch.num_rows
    return list(zip(hashes, versions, strict=True))


def _track_batch(batch: pa.RecordBatch, result: ComplaintLoadResult) -> None:
    """Fold the freshness maxima and curation run ids of ``batch`` into ``result``."""
    names = set(batch.schema.names)
    for name in _TRACKED_MAXIMA:
        if name not in names:
            continue
        value = pc.max(batch.column(name)).as_py()
        if value is None:
            continue
        current = result.maxima.get(name)
        candidate = to_bson_datetime(value)
        if candidate is not None and (current is None or candidate > current):
            result.maxima[name] = candidate
    if "curation_run_id" in names:
        result.curation_run_ids.update(
            value for value in pc.unique(batch.column("curation_run_id")).to_pylist() if value
        )


def load_complaints(
    collection: Collection[MongoDocument],
    dataset: pads.Dataset,
    *,
    mapping_version: str,
    batch_size: int = DEFAULT_BATCH_SIZE,
    full_refresh: bool = False,
) -> tuple[ComplaintLoadResult, np.ndarray]:
    """Upsert the curated rows into ``collection`` and return the counts and all curated ids.

    Only new documents and documents whose ``record_hash`` or
    ``mapping_version`` changed are written (``full_refresh`` rewrites all).
    The decision uses two columns of the batch, so unchanged rows are never
    turned into Python documents. Writes are unordered bulk upserts keyed on
    ``_id``, so a repeated or interrupted load converges to the same state.
    """
    result = ComplaintLoadResult()
    id_chunks: list[np.ndarray] = []
    for batch in dataset.to_batches(batch_size=batch_size):
        if batch.num_rows == 0:
            continue
        ids = batch.column("complaint_id").to_pylist()
        plan = plan_batch(
            ids,
            _batch_versions(batch, mapping_version),
            _existing_versions(collection, ids),
            full_refresh=full_refresh,
        )
        rewritten_identical = 0
        if plan.writes:
            rows = batch.filter(pa.array(plan.write, type=pa.bool_())).to_pylist()
            documents = [complaint_document(row, mapping_version) for row in rows]
            outcome = collection.bulk_write(
                [ReplaceOne({"_id": document["_id"]}, document, upsert=True) for document in documents],
                ordered=False,
            )
            result.inserted += outcome.upserted_count
            result.updated += outcome.modified_count
            rewritten_identical = outcome.matched_count - outcome.modified_count
        result.unchanged += plan.unchanged + rewritten_identical
        result.read += batch.num_rows
        id_chunks.append(np.asarray(ids, dtype=np.int64))
        _track_batch(batch, result)
    curated_ids = np.concatenate(id_chunks) if id_chunks else np.empty(0, dtype=np.int64)
    return result, curated_ids


def delete_absent_complaints(collection: Collection[MongoDocument], curated_ids: np.ndarray) -> int:
    """Delete the documents whose ``_id`` is not in ``curated_ids`` and return how many.

    The stored identifiers are read from the ``_id`` index alone (hinted,
    covered), so the documents themselves are not fetched.
    """
    stored_ids = (stored["_id"] for stored in collection.find({}, {"_id": 1}).hint(ID_INDEX))
    absent = ids_to_delete(stored_ids, curated_ids)
    deleted = 0
    for chunk in chunked(absent, DELETE_CHUNK_SIZE):
        deleted += collection.delete_many({"_id": {"$in": list(chunk)}}).deleted_count
    return deleted


# ---------------------------------------------------------------- aggregates
def stage_aggregate(
    db: Database[MongoDocument], name: str, dataset: pads.Dataset, *, batch_size: int = DEFAULT_BATCH_SIZE
) -> int:
    """Write an aggregate dataset to ``<name>__tmp`` (with its indexes) and return the row count."""
    staging_name = temporary_name(name)
    db.drop_collection(staging_name)
    staging = db.create_collection(staging_name)
    rows = 0
    for batch in dataset.to_batches(batch_size=batch_size):
        if batch.num_rows == 0:
            continue
        staging.insert_many([aggregate_document(row) for row in batch.to_pylist()], ordered=False)
        rows += batch.num_rows
    create_collection_indexes(staging, specs_for(name))
    return rows


def publish_aggregate(db: Database[MongoDocument], name: str) -> None:
    """Atomically replace the live aggregate with its staged version."""
    db[temporary_name(name)].rename(name, dropTarget=True)


def drop_staged_aggregates(db: Database[MongoDocument]) -> None:
    """Remove any ``__tmp`` collection left by an interrupted load."""
    for name in AGGREGATE_COLLECTIONS:
        db.drop_collection(temporary_name(name))


def sum_measure(collection: Collection[MongoDocument], measure: str = MEASURE_COMPLAINTS) -> int:
    """Return the sum of ``measure`` over ``collection`` (0 when it is empty)."""
    rows = list(collection.aggregate([{"$group": {"_id": None, "total": {"$sum": f"${measure}"}}}]))
    return int(rows[0]["total"]) if rows else 0


# ------------------------------------------------------------- reconciliation
def assert_reconciled(curated_rows: int, complaint_documents: int, cube_complaints: int) -> None:
    """Raise :class:`ReconciliationError` unless the three counts are equal."""
    if not curated_rows == complaint_documents == cube_complaints:
        raise ReconciliationError(
            "serving layer does not reconcile with the curated dataset: "
            f"curated_rows={curated_rows}, complaints_documents={complaint_documents}, "
            f"agg_monthly_cube_complaints={cube_complaints}"
        )


# ------------------------------------------------------------------ metadata
def _source_meta(lake: Lake) -> dict[str, Any]:
    full_load = latest_full_load_manifest(lake)
    api_run = latest_api_run_manifest(lake)
    return {
        "full_load": {key: full_load.get(key) for key in _FULL_LOAD_META_KEYS} if full_load else None,
        "api": (
            {
                "run_id": api_run.get("run_id"),
                "finished_at": api_run.get("finished_at"),
                "status": api_run.get("status"),
                "record_count": api_run.get("record_count"),
                "api_meta": api_run.get("api_meta"),
            }
            if api_run
            else None
        ),
    }


def _curation_run_id(location: CuratedLocation, result: ComplaintLoadResult) -> str | None:
    if location.curation_run_id:
        return location.curation_run_id
    return max(result.curation_run_ids) if result.curation_run_ids else None


def store_quality_report(
    db: Database[MongoDocument],
    lake: Lake,
    location: CuratedLocation,
    curation_run_id: str | None,
    loaded_at: datetime,
) -> str | None:
    """Copy the quality report of the served curation run to ``quality_reports``; return its status."""
    if curation_run_id is None:
        return None
    key = location.quality_report_key or lake.layout.quality_report(curation_run_id)
    report = lake.read_json(key)
    if report is None:
        log.warning("quality report not found in the lake", extra={"quality_report": key})
        return None
    document = {**report, "_id": curation_run_id, "run_id": curation_run_id, "loaded_at": loaded_at}
    db[QUALITY_REPORTS].replace_one({"_id": curation_run_id}, document, upsert=True)
    return report.get("status")


def store_freshness(db: Database[MongoDocument], document: dict[str, Any]) -> None:
    """Upsert the single ``platform_meta`` freshness document."""
    db[PLATFORM_META].replace_one(
        {"_id": FRESHNESS_DOCUMENT_ID}, {"_id": FRESHNESS_DOCUMENT_ID, **document}, upsert=True
    )


# ----------------------------------------------------------------------- run
@dataclass
class LoadSummary:
    """Outcome of one load, as stored in ``pipeline_runs`` and printed by the CLI."""

    curation_run_id: str | None = None
    mapping_version: str | None = None
    full_refresh: bool = False
    batch_size: int = DEFAULT_BATCH_SIZE
    curated_rows: int = 0
    complaints: dict[str, int] = field(default_factory=dict)
    aggregates: dict[str, int] = field(default_factory=dict)
    aggregate_complaint_sums: dict[str, int] = field(default_factory=dict)
    reconciliation: dict[str, Any] = field(default_factory=dict)
    quality_status: str | None = None
    timings_seconds: dict[str, float] = field(default_factory=dict)


def _load(
    db: Database[MongoDocument],
    lake: Lake,
    summary: LoadSummary,
    timer: Timer,
    *,
    run_id: str,
) -> None:
    try:
        location = resolve_curated_location(lake)
    except NotPublishedError as exc:
        raise LoadError(str(exc)) from exc
    summary.curation_run_id = location.curation_run_id
    summary.mapping_version = location.mapping_version or str(load_taxonomy_mapping()["mapping_version"])
    complaints_dataset = lake.dataset(location.complaints_prefix, hive_partitioned=True)
    summary.curated_rows = complaints_dataset.count_rows()
    if summary.curated_rows == 0:
        raise LoadError("the curated dataset is empty; refusing to empty the serving layer")
    if location.declared_rows is not None and location.declared_rows != summary.curated_rows:
        raise LoadError(
            f"the curation job published {location.declared_rows} rows but the Parquet files hold "
            f"{summary.curated_rows}"
        )
    summary.reconciliation = {"curated_rows": summary.curated_rows, "balanced": False}

    with timer.phase("stage_aggregates"):
        for name in AGGREGATE_COLLECTIONS:
            prefix = location.aggregate_prefix(name)
            if not lake.exists(prefix):
                raise LoadError(f"aggregate dataset missing: {lake.path(prefix)}")
            summary.aggregates[name] = stage_aggregate(
                db, name, lake.dataset(prefix), batch_size=summary.batch_size
            )
        staged_cube = sum_measure(db[temporary_name(AGG_MONTHLY_CUBE)])
    if staged_cube != summary.curated_rows:
        raise ReconciliationError(
            f"staged agg_monthly_cube sums to {staged_cube} complaints but the curated dataset has "
            f"{summary.curated_rows} rows; nothing was changed in the serving layer"
        )

    with timer.phase("ensure_indexes"):
        ensure_indexes(db)
    with timer.phase("upsert_complaints"):
        result, curated_ids = load_complaints(
            db[COMPLAINTS],
            complaints_dataset,
            mapping_version=str(summary.mapping_version),
            batch_size=summary.batch_size,
            full_refresh=summary.full_refresh,
        )
    duplicates = find_duplicate_ids(curated_ids)
    if duplicates:
        raise LoadError(f"curated dataset holds duplicate complaint ids, e.g. {duplicates[:5]}")
    with timer.phase("delete_absent"):
        result.deleted = delete_absent_complaints(db[COMPLAINTS], curated_ids)
    summary.complaints = result.counts()

    with timer.phase("publish_aggregates"):
        for name in AGGREGATE_COLLECTIONS:
            publish_aggregate(db, name)

    with timer.phase("reconcile"):
        documents = db[COMPLAINTS].count_documents({}, hint=ID_INDEX)
        summary.aggregate_complaint_sums = {name: sum_measure(db[name]) for name in AGGREGATE_COLLECTIONS}
        cube = summary.aggregate_complaint_sums[AGG_MONTHLY_CUBE]
        summary.reconciliation = {
            "curated_rows": summary.curated_rows,
            "complaints_documents": documents,
            "agg_monthly_cube_complaints": cube,
            "balanced": summary.curated_rows == documents == cube,
        }
        assert_reconciled(summary.curated_rows, documents, cube)

    still_published = lake.read_json(current_pointer_key(lake.layout)) or {}
    if still_published.get("curation_run_id") != location.pointer.get("curation_run_id"):
        raise LoadError(
            "the curated dataset was republished while it was being loaded "
            f"({location.curation_run_id} -> {still_published.get('curation_run_id')}); run the load again"
        )

    with timer.phase("metadata"):
        refreshed_at = utc_now()
        summary.curation_run_id = _curation_run_id(location, result)
        summary.quality_status = store_quality_report(
            db, lake, location, summary.curation_run_id, refreshed_at
        )
        store_freshness(
            db,
            {
                "latest_date_received": result.maxima.get("date_received"),
                "latest_ingestion_at": result.maxima.get("ingested_at"),
                "latest_curation_at": result.maxima.get("curated_at"),
                "latest_serving_refresh_at": refreshed_at,
                "curated_rows": summary.curated_rows,
                "curation_run_id": summary.curation_run_id,
                "load_run_id": run_id,
                "mapping_version": summary.mapping_version,
                "quality_status": summary.quality_status,
                "source_meta": _source_meta(lake),
            },
        )


def run(
    settings: Settings | None = None,
    *,
    run_id: str | None = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    full_refresh: bool = False,
    lake: Lake | None = None,
    db: Database[MongoDocument] | None = None,
) -> dict[str, Any]:
    """Load the published curated dataset into MongoDB and return the run summary.

    Raises :class:`LoadError` (or its subclass :class:`ReconciliationError`)
    when the load fails; a ``pipeline_runs`` document is written either way.
    """
    if batch_size < 1:
        raise ValueError(f"batch_size must be positive, got {batch_size}")
    resolved = settings or get_settings()
    load_run_id = run_id or new_run_id()
    client = None if db is not None else create_client(resolved)
    database = db if db is not None else client[resolved.mongo_db]  # type: ignore[index]
    source = lake or Lake.from_settings(resolved)
    summary = LoadSummary(full_refresh=full_refresh, batch_size=batch_size)
    timer = Timer()
    started_at = utc_now()
    status, error = STATUS_SUCCESS, None

    def run_document(run_status: str) -> dict[str, Any]:
        return build_run_document(
            run_id=load_run_id,
            run_type=RUN_TYPE_LOAD,
            status=run_status,
            started_at=started_at,
            finished_at=None if run_status == STATUS_RUNNING else utc_now(),
            summary=asdict(summary),
            error=error,
        )

    with run_context(load_run_id):
        log.info("load started", extra={"database": database.name, "lake_root": source.root})
        try:
            record_run(database, run_document(STATUS_RUNNING))
            with timer.phase("total"):
                _load(database, source, summary, timer, run_id=load_run_id)
        except Exception as exc:
            status, error = STATUS_FAILED, f"{type(exc).__name__}: {exc}"
            log.error("load failed", extra={"error": error})
            raise
        finally:
            summary.timings_seconds = timer.seconds
            try:
                drop_staged_aggregates(database)
                record_run(database, run_document(status))
            finally:
                if client is not None:
                    client.close()
        log.info("load finished", extra={"summary": asdict(summary)})
    return {"run_id": load_run_id, "status": status, **asdict(summary)}


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; prints a one-line JSON summary."""
    parser = argparse.ArgumentParser(description="Load the curated dataset and aggregates into MongoDB.")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help="rows per bulk write")
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="rewrite every document instead of only new and changed ones",
    )
    arguments = parser.parse_args(argv)
    setup_logging()
    try:
        summary = run(batch_size=arguments.batch_size, full_refresh=arguments.full_refresh)
    except Exception as exc:
        print(
            json.dumps({"command": "load", "status": STATUS_FAILED, "error": f"{type(exc).__name__}: {exc}"})
        )
        return 1
    print(json.dumps({"command": "load", **summary}, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())

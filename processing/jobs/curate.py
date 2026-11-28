"""Build the curated dataset and its aggregates from the raw layer.

    python -m processing.jobs.curate [--run-id RUN_ID] [--as-of YYYY-MM-DD]

Curation is a pure function of the raw layer:

1. inputs: the staged in-scope rows of the newest archive
   (``processing.jobs.stage_full_load``) plus every stored API response of the
   runs that finished successfully (failed runs and runs without a manifest
   are skipped and listed in the report);
2. rules: scope filter, normalisation, typing, rejection, harmonisation
   (``processing.transforms``), then one row per ``complaint_id``;
3. quality gate: rejected rows go to ``quality/run_id=<id>/rejected/`` and the
   report to ``quality/run_id=<id>/quality_report.json``. If a ``fail`` check
   fires, the job stops here with a non-zero exit code and the published
   dataset is left untouched;
4. publication: the curated Parquet (partitioned by ``year``/``month``) and
   the four aggregates are first written to local scratch space and verified;
   only then is the published copy in the lake replaced.
   ``curated/complaints/option=N/_CURRENT.json`` is removed first and written
   last, so its presence marks a complete, consistent dataset, and everything
   an earlier run published is deleted before the new files are uploaded, so
   no stale partition can survive. Readers must check the pointer first.

Running the job twice on the same raw inputs gives the same rows and the same
``record_hash`` values; only ``curation_run_id`` and ``curated_at`` differ.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from config.logging import get_logger, run_context, setup_logging
from config.run_ids import new_run_id
from config.settings import LakeLayout, Settings, get_settings, load_quality_thresholds
from processing.inputs import (
    STAGE_MANIFEST_NAME,
    ApiRun,
    FullLoadIngest,
    discover_api_runs,
    find_latest_full_load,
    input_fingerprint,
)
from processing.lake_store import LakeStore, open_lake_store
from processing.quality import STATUS_FAIL, STATUS_WARN, build_quality_report, build_reconciliation
from processing.reference import CurationRules, load_curation_rules, load_state_population
from processing.schemas import (
    API_RESPONSE_SCHEMA,
    COMMON_SOURCE_SCHEMA,
    CURATED_COLUMNS,
    CURATED_PARTITION_COLUMNS,
    LINEAGE_FIELDS,
    SOURCE_FIELDS,
    SOURCE_SYSTEM_API,
    SOURCE_SYSTEM_FULL_CSV,
    STAGING_SCHEMA,
    validate_api_source_keys,
)
from processing.spark_session import SPARK_LOCAL_DIR

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

CURRENT_POINTER_NAME = "_CURRENT.json"
EXIT_OK, EXIT_ERROR, EXIT_QUALITY_GATE = 0, 1, 2
RULE_PARTITIONS = 16
"""Tasks that apply the rules in parallel (the staged Parquet has only a few files)."""
REJECTED_COLUMNS: tuple[str, ...] = (
    "complaint_id_raw",
    "date_received_raw",
    "date_sent_to_company_raw",
    "product",
    "sub_product",
    "issue",
    "sub_issue",
    "company",
    "company_public_response",
    "state_raw",
    "zip_code",
    "tags",
    "submitted_via",
    "company_response_raw",
    "timely_raw",
    "reject_reasons",
    *LINEAGE_FIELDS,
    "record_hash",
)


class CurationInputError(RuntimeError):
    """The raw or staging layer is not in a state that can be curated."""


class PhaseTimer:
    """Measures and logs how long each phase of the job takes."""

    def __init__(self) -> None:
        self.seconds: dict[str, float] = {}

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        """Time the enclosed block and log it under ``name``."""
        started = time.monotonic()
        try:
            yield
        finally:
            self.seconds[name] = round(time.monotonic() - started, 1)
            log.info("phase finished", extra={"phase": name, "seconds": self.seconds[name]})


def make_scratch_directory(run_id: str) -> Path:
    """Create the local directory a run works in before anything is published.

    It lives on Spark's scratch volume when that exists (the containers mount
    one at ``/tmp/spark``) and in the system temporary directory otherwise.
    Spark runs in local mode, so the driver and the tasks see the same disk.
    """
    volume = Path(SPARK_LOCAL_DIR)
    root = volume if volume.is_dir() and os.access(volume, os.W_OK) else Path(tempfile.gettempdir())
    return Path(tempfile.mkdtemp(prefix=f"curate-{run_id}-", dir=root))


def local_uri(path: Path) -> str:
    """Return the ``file://`` URI of a local path (not percent-encoded: Hadoop reads it literally)."""
    return f"file://{path.as_posix()}"


def current_pointer_key(layout: LakeLayout) -> str:
    """Key of the document that marks the published curated dataset as complete."""
    return f"{layout.curated_complaints_prefix()}{CURRENT_POINTER_NAME}"


# ----------------------------------------------------------------------------- inputs
def load_stage_manifest(store: LakeStore, layout: LakeLayout, ingest: FullLoadIngest) -> dict[str, Any]:
    """Return the stage manifest of ``ingest``; raise when that archive is not staged."""
    key = f"{layout.staging_full_load_prefix(ingest.ingest_date)}{STAGE_MANIFEST_NAME}"
    if not store.exists(key):
        raise CurationInputError(
            f"the newest archive ({ingest.manifest_key}) is not staged; "
            "run: python -m processing.jobs.stage_full_load"
        )
    manifest = store.read_json(key)
    if manifest.get("source_manifest") != ingest.manifest_key or (
        manifest.get("archive_sha256") != ingest.archive_sha256
    ):
        raise CurationInputError(
            f"{key} describes another archive than {ingest.manifest_key}; "
            "run: python -m processing.jobs.stage_full_load"
        )
    return manifest


def read_staged_rows(
    spark: SparkSession, store: LakeStore, layout: LakeLayout, ingest: FullLoadIngest | None
) -> DataFrame:
    """Return the staged rows of the newest archive in the common source schema."""
    from processing.transforms import with_lineage

    if ingest is None:
        return spark.createDataFrame([], COMMON_SOURCE_SCHEMA)
    staged = spark.read.schema(STAGING_SCHEMA).parquet(
        store.uri(layout.staging_full_load_prefix(ingest.ingest_date))
    )
    return with_lineage(
        staged,
        source_system=SOURCE_SYSTEM_FULL_CSV,
        source_object=ingest.extracted_key,
        ingest_run_id=ingest.run_id,
        ingested_at=ingest.ingested_at,
    ).select(*SOURCE_FIELDS, *LINEAGE_FIELDS)


def read_api_rows(
    spark: SparkSession, store: LakeStore, runs: list[ApiRun]
) -> tuple[DataFrame, dict[str, int]]:
    """Return the hits of every included API run and the number of hits parsed per run.

    Raises :class:`CurationInputError` when a stored page is not a search
    response and ``SchemaDriftError`` when a record has unexpected keys.
    """
    from pyspark.sql import functions as F

    from processing.transforms import API_OBJECT_PATTERN, api_hits_to_source, api_source_key_sets

    included = [run for run in runs if run.included]
    keys = [key for run in included for key in run.response_keys]
    if not keys:
        return spark.createDataFrame([], COMMON_SOURCE_SCHEMA), {}
    responses = (
        spark.read.schema(API_RESPONSE_SCHEMA)
        .option("multiLine", True)
        .option("mode", "PERMISSIVE")
        .json([store.uri(key) for key in keys])
        .withColumn("object_uri", F.col("_metadata.file_path"))
    )
    pages = responses.select(
        F.regexp_extract("object_uri", API_OBJECT_PATTERN, 1).alias("key"),
        F.col("hits.hits").isNull().alias("unreadable"),
        F.coalesce(F.size("hits.hits"), F.lit(0)).alias("records"),
    ).collect()
    unreadable = sorted(page["key"] for page in pages if page["unreadable"])
    missing = sorted(set(keys) - {page["key"] for page in pages})
    if unreadable or missing:
        raise CurationInputError(
            "stored API pages are not search responses: "
            f"unreadable={unreadable[:5]}, not parsed={missing[:5]}"
        )
    for row in api_source_key_sets(responses).collect():
        validate_api_source_keys(row["keys"])
    parsed_per_run = {run.prefix: 0 for run in included}
    for page in pages:
        parsed_per_run[page["key"].rsplit("/", 1)[0] + "/"] += int(page["records"])
    run_rows = [(run.prefix, run.run_id, run.ingested_at) for run in included]
    run_frame = spark.createDataFrame(
        run_rows, "run_prefix string, ingest_run_id string, ingested_at timestamp"
    )
    return api_hits_to_source(responses, run_frame), parsed_per_run


def describe_inputs(
    ingest: FullLoadIngest | None,
    stage_manifest: dict[str, Any] | None,
    runs: list[ApiRun],
    parsed_per_run: dict[str, int],
    fingerprint: str,
) -> dict[str, Any]:
    """Return the ``inputs`` block of the quality report."""
    full_load = None
    if ingest is not None and stage_manifest is not None:
        full_load = {
            "manifest": ingest.manifest_key,
            "extracted_object": ingest.extracted_key,
            "archive_sha256": ingest.archive_sha256,
            "ingest_date": ingest.ingest_date,
            "ingest_run_id": ingest.run_id,
            "ingested_at": None if ingest.ingested_at is None else ingest.ingested_at.isoformat(),
            "source_last_modified": ingest.manifest.get("last_modified"),
            "source_etag": ingest.manifest.get("etag"),
            "record_count": ingest.record_count,
            "staging_prefix": stage_manifest.get("staging_prefix"),
            "staged_rows": stage_manifest.get("staged_rows"),
        }
    api_runs = [{**run.summary(), "records_parsed": parsed_per_run.get(run.prefix)} for run in runs]
    return {
        "fingerprint": fingerprint,
        "full_load": full_load,
        "api_runs": api_runs,
        "api_runs_included": sum(1 for run in runs if run.included),
        "api_runs_skipped": sum(1 for run in runs if not run.included),
        "api_pages_included": sum(len(run.response_keys) for run in runs if run.included),
    }


def count_by_source_and_scope(flagged: DataFrame) -> dict[tuple[str, bool], int]:
    """Return ``{(source_system, in_scope): rows}`` for the union of all inputs."""
    rows = flagged.groupBy("source_system", "in_scope").count().collect()
    return {(row["source_system"], bool(row["in_scope"])): int(row["count"]) for row in rows}


# ------------------------------------------------------------------------ publication
def write_curated(curated: DataFrame, uri: str) -> None:
    """Write the curated rows partitioned by ``year``/``month`` (one sorted file per month).

    The month directory is zero-padded (``month=03``) as in the lake layout;
    readers still get an integer because Spark infers partition types.
    """
    from pyspark.sql import functions as F

    year, month = CURATED_PARTITION_COLUMNS
    (
        curated.repartition(year, month)
        .sortWithinPartitions(year, month, "complaint_id")
        .withColumn(month, F.format_string("%02d", F.col(month)))
        .write.mode("overwrite")
        .partitionBy(year, month)
        .parquet(uri)
    )


def publish(
    store: LakeStore, layout: LakeLayout, scratch: Path, aggregate_names: list[str], pointer: dict[str, Any]
) -> None:
    """Swap the freshly written datasets in and mark them complete.

    The pointer is removed first and written last: a reader that finds it sees
    a complete dataset, and everything an earlier run published is deleted
    before the new files are uploaded, so no stale partition can remain.
    """
    pointer_key = current_pointer_key(layout)
    store.delete_key(pointer_key)
    store.delete_prefix(layout.curated_complaints_prefix())
    store.upload_directory(scratch / "complaints", layout.curated_complaints_prefix())
    store.delete_prefix(layout.curated_aggregates_root_prefix())
    for name in aggregate_names:
        store.upload_directory(scratch / "aggregates" / name, layout.curated_aggregate_prefix(name))
    store.write_json(pointer_key, pointer)


def write_outputs(
    spark: SparkSession,
    store: LakeStore,
    layout: LakeLayout,
    curated: DataFrame,
    builders: dict[str, Callable[[DataFrame], DataFrame]],
    *,
    scratch: Path,
    expected_rows: int,
    pointer: dict[str, Any],
) -> dict[str, Any]:
    """Write the curated dataset and the aggregates to ``scratch``, verify them, then publish.

    Returns the ``counts`` block of the pointer. The caller removes ``scratch``.
    """
    complaints_uri = local_uri(scratch / "complaints")
    write_curated(curated, complaints_uri)
    written = spark.read.parquet(complaints_uri).count()
    if written != expected_rows:
        raise RuntimeError(f"wrote {written} curated rows, expected {expected_rows}")
    aggregate_rows: dict[str, int] = {}
    for name, build in builders.items():
        target = local_uri(scratch / "aggregates" / name)
        build(curated).coalesce(1).write.mode("overwrite").parquet(target)
        aggregate_rows[name] = spark.read.parquet(target).count()
    counts = {
        "curated_rows": written,
        "partitions": curated.select(*CURATED_PARTITION_COLUMNS).distinct().count(),
        "aggregates": aggregate_rows,
    }
    publish(
        store,
        layout,
        scratch,
        list(builders),
        {**pointer, "published_at": datetime.now(UTC).isoformat(), "counts": counts},
    )
    return counts


# -------------------------------------------------------------------------------- job
def run(
    settings: Settings | None = None,
    *,
    run_id: str | None = None,
    as_of: date | None = None,
    spark: SparkSession | None = None,
    store: LakeStore | None = None,
    rules: CurationRules | None = None,
    thresholds: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Curate the raw layer and return a summary of the run.

    The summary has ``published`` (false when the quality gate failed; the
    previously published dataset is then untouched), ``quality_status``,
    ``quality_report`` (lake key), the reconciliation block and the counts.
    ``as_of`` is the UTC date used for the future-date rule and for freshness
    (default: today). Raises :class:`CurationInputError` when the newest
    archive is not staged or a stored API page cannot be read.
    """
    from pyspark.sql import functions as F

    from processing.aggregates import aggregate_builders
    from processing.quality_metrics import (
        collect_consistency,
        collect_curated_metrics,
        collect_duplicates,
        collect_rejections,
        collect_validity_flags,
    )
    from processing.spark_session import get_spark
    from processing.transforms import (
        DEDUP_KEPT,
        DEDUP_REJECTED,
        apply_curation_rules,
        deduplicate,
        select_curated,
        with_scope_flag,
    )

    settings = settings or get_settings()
    store = store or open_lake_store(settings)
    layout = settings.lake
    rules = rules or load_curation_rules()
    thresholds = thresholds or load_quality_thresholds()
    run_id = run_id or new_run_id()
    generated_at = datetime.now(UTC)
    as_of = as_of or generated_at.date()
    started = time.monotonic()

    with run_context(run_id):
        ingest = find_latest_full_load(store, layout)
        stage_manifest = None if ingest is None else load_stage_manifest(store, layout, ingest)
        runs = discover_api_runs(store, layout)
        fingerprint = input_fingerprint(ingest, runs, rules.mapping_version)
        log.info(
            "inputs discovered",
            extra={
                "full_load": None if ingest is None else ingest.manifest_key,
                "api_runs_included": sum(1 for item in runs if item.included),
                "api_runs_skipped": sum(1 for item in runs if not item.included),
                "fingerprint": fingerprint,
            },
        )

        spark = spark or get_spark("curate", settings)
        timer = PhaseTimer()
        with timer.phase("read_inputs"):
            staged = read_staged_rows(spark, store, layout, ingest)
            api_rows, parsed_per_run = read_api_rows(spark, store, runs)
            flagged = with_scope_flag(staged.unionByName(api_rows), rules.products_in_scope)
            scope_counts = count_by_source_and_scope(flagged)
        full_in_scope = scope_counts.get((SOURCE_SYSTEM_FULL_CSV, True), 0)
        full_rows_staged = full_in_scope + scope_counts.get((SOURCE_SYSTEM_FULL_CSV, False), 0)
        api_in_scope = scope_counts.get((SOURCE_SYSTEM_API, True), 0)
        api_rows_total = api_in_scope + scope_counts.get((SOURCE_SYSTEM_API, False), 0)
        if stage_manifest is not None and full_rows_staged != int(stage_manifest["staged_rows"]):
            raise CurationInputError(
                f"staging holds {full_rows_staged} rows but its manifest says "
                f"{stage_manifest['staged_rows']}; run stage_full_load --force"
            )

        scratch = make_scratch_directory(run_id)
        try:
            # Rules and deduplication run once, in one job, and the annotated rows
            # are written to local scratch space. Every later step (metrics, quarantine,
            # curated dataset, aggregates) is then a plain Parquet scan that reads
            # only the columns it needs: nothing is cached in the driver and the
            # long chain of rules is neither re-planned nor re-run.
            annotated_uri = local_uri(scratch / "annotated")
            with timer.phase("apply_rules_and_deduplicate"):
                in_scope = flagged.where(F.col("in_scope")).repartition(RULE_PARTITIONS, "complaint_id")
                deduplicate(apply_curation_rules(in_scope, rules, as_of=as_of)).write.mode(
                    "overwrite"
                ).parquet(annotated_uri)
            annotated = spark.read.parquet(annotated_uri)
            rejected = annotated.where(F.col("dedup_status") == DEDUP_REJECTED)
            enriched = annotated.where(F.col("dedup_status") == DEDUP_KEPT)
            max_examples = int(thresholds.get("max_examples_per_rule", 5))
            with timer.phase("measure_quality"):
                curated_metrics = collect_curated_metrics(enriched, rules)
                duplicates = collect_duplicates(annotated)
                rejections = collect_rejections(rejected, rules, max_examples)
                validity_flags = collect_validity_flags(enriched, max_examples)
                consistency = collect_consistency(enriched)
            reconciliation = build_reconciliation(
                raw_full_rows_total=0 if stage_manifest is None else int(stage_manifest["rows_read_total"]),
                raw_full_rows_in_scope=full_in_scope,
                raw_api_rows=api_rows_total,
                raw_api_rows_in_scope=api_in_scope,
                rejected=rejections["rejected_rows"],
                exact_duplicates_removed=duplicates["exact_duplicates_removed"],
                conflicting_duplicates_removed=duplicates["conflicting_duplicates_removed"],
                curated_rows=curated_metrics["curated_rows"],
            )
            report = build_quality_report(
                run_id=run_id,
                generated_at=generated_at,
                as_of=as_of,
                inputs=describe_inputs(ingest, stage_manifest, runs, parsed_per_run, fingerprint),
                reconciliation=reconciliation,
                curated=curated_metrics,
                duplicates=duplicates,
                rejections=rejections,
                validity_flags=validity_flags,
                consistency=consistency,
                thresholds=thresholds,
                mapping_version=rules.mapping_version,
            )

            rejected_prefix = layout.quality_rejected_prefix(run_id)
            quarantine = rejected.select(*REJECTED_COLUMNS).withColumn("curation_run_id", F.lit(run_id))
            report_key = layout.quality_report(run_id)
            with timer.phase("write_quality_outputs"):
                quarantine.coalesce(1).write.mode("overwrite").parquet(store.uri(rejected_prefix))
                store.write_json(report_key, report)
            checks = report["checks"]
            summary: dict[str, Any] = {
                "job": "curate",
                "run_id": run_id,
                "quality_status": report["status"],
                "quality_report": report_key,
                "rejected_prefix": rejected_prefix,
                "reconciliation": reconciliation,
                "failed_checks": [check["name"] for check in checks if check["status"] == STATUS_FAIL],
                "warned_checks": [check["name"] for check in checks if check["status"] == STATUS_WARN],
                "input_fingerprint": fingerprint,
                "published": False,
            }
            if report["status"] == STATUS_FAIL:
                log.error(
                    "quality gate failed; nothing published",
                    extra={"failed_checks": summary["failed_checks"]},
                )
            else:
                pointer = {
                    "curation_run_id": run_id,
                    "curated_at": generated_at.isoformat(),
                    "as_of_date": as_of.isoformat(),
                    "quality_status": report["status"],
                    "quality_report": report_key,
                    "mapping_version": rules.mapping_version,
                    "input_fingerprint": fingerprint,
                    "inputs": report["inputs"],
                    "latest_date_received": report["freshness"]["latest_date_received"],
                    "latest_ingested_at": report["freshness"]["latest_ingested_at"],
                    "curated_prefix": layout.curated_complaints_prefix(),
                    "aggregates_prefix": layout.curated_aggregates_root_prefix(),
                    "partition_columns": list(CURATED_PARTITION_COLUMNS),
                    "columns": list(CURATED_COLUMNS),
                }
                with timer.phase("write_and_publish"):
                    counts = write_outputs(
                        spark,
                        store,
                        layout,
                        select_curated(enriched, curation_run_id=run_id, curated_at=generated_at),
                        aggregate_builders(rules.company_response_std_values, load_state_population()),
                        scratch=scratch,
                        expected_rows=curated_metrics["curated_rows"],
                        pointer=pointer,
                    )
                summary.update(
                    published=True,
                    current_pointer=current_pointer_key(layout),
                    curated_rows=counts["curated_rows"],
                    partitions=counts["partitions"],
                    aggregate_rows=counts["aggregates"],
                )
                log.info("curated dataset published", extra={"curated_rows": counts["curated_rows"]})
            summary["phase_seconds"] = timer.seconds
            summary["duration_seconds"] = round(time.monotonic() - started, 1)
            return summary
        finally:
            shutil.rmtree(scratch, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; prints a one-line JSON summary.

    Exit code 0: published. 2: a ``fail`` quality check fired, nothing published. 1: error.
    """
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--run-id", help="identifier of this curation run (default: a new one)")
    parser.add_argument("--as-of", type=date.fromisoformat, help="UTC run date, YYYY-MM-DD (default: today)")
    arguments = parser.parse_args(argv)
    setup_logging()
    try:
        summary = run(run_id=arguments.run_id, as_of=arguments.as_of)
    except Exception:
        log.exception("curate failed")
        return EXIT_ERROR
    print(json.dumps(summary, default=str))
    return EXIT_OK if summary["published"] else EXIT_QUALITY_GATE


if __name__ == "__main__":
    sys.exit(main())

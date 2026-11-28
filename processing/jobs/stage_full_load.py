"""Stage the newest full-load archive: keep its in-scope rows as Parquet.

    python -m processing.jobs.stage_full_load [--force]

The job finds the newest full-load manifest in the lake, validates the header
of the extracted CSV, reads the file with an explicit all-string schema, counts
the rows of every product, and writes the rows whose ``Product`` is in scope
(``config/scope.yaml``) to ``staging/full_load_scoped/option=N/ingest_date=D/``
with a ``_stage_manifest.json`` next to them. Values are not modified; only the
column names change to the common snake_case names.

Why the CSV is read without ``multiLine``
-----------------------------------------
``multiLine`` makes Spark read the whole 5.9 GB file in one task. It is only
needed when a quoted field contains a line break. The profile of the archive
(``docs/evidence/full_archive_profile.json``, produced with a real CSV parser)
found none in 19,514,116 rows, so the file is read line by line in parallel
64 MB splits. That decision is verified on every run instead of trusted: the
number of rows Spark reads must equal the ``record_count`` that the ingestion
counted with a CSV parser, and no row may have a wrong number of fields. If
either test fails (a future archive with an embedded line break), the job
reads the file again with ``multiLine`` and applies the same tests.

Memory: the scan streams through 64 MB splits and only the in-scope rows
(about 2.6 % of the archive) are shuffled, so the job fits a 4 GB driver.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from config.logging import get_logger, run_context, setup_logging
from config.run_ids import new_run_id
from config.settings import REPO_ROOT, Settings, get_settings, in_scope_products
from processing.inputs import STAGE_MANIFEST_NAME, FullLoadIngest, find_latest_full_load
from processing.lake_store import LakeStore, open_lake_store
from processing.schemas import (
    CORRUPT_RECORD_COLUMN,
    CSV_READ_SCHEMA,
    SOURCE_FIELDS,
    parse_csv_header_line,
    validate_csv_header,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

ARCHIVE_PROFILE_FILE: Path = REPO_ROOT / "docs" / "evidence" / "full_archive_profile.json"
STAGE_OUTPUT_FILES = 4
_HEADER_PROBE_BYTES = 8192
_NULL_PRODUCT_LABEL = "(null)"
STATUS_STAGED, STATUS_SKIPPED = "staged", "skipped"


class StageError(RuntimeError):
    """The archive could not be staged (missing input or failed verification)."""


def profile_says_single_line_rows(
    archive_sha256: str | None, profile_file: Path = ARCHIVE_PROFILE_FILE
) -> bool:
    """Return True when the archive profile covers this exact archive and found no embedded line break."""
    if archive_sha256 is None or not profile_file.is_file():
        return False
    profile = json.loads(profile_file.read_text(encoding="utf-8"))
    same_archive = profile.get("archive", {}).get("sha256") == archive_sha256
    return same_archive and profile.get("spark_multiline_required") is False


def read_csv_header(store: LakeStore, key: str) -> list[str]:
    """Return the column names in the first line of the CSV stored at ``key``."""
    head = store.read_bytes(key, max_bytes=_HEADER_PROBE_BYTES).decode("utf-8-sig", errors="replace")
    return parse_csv_header_line(head.split("\n", 1)[0])


def read_source_csv(spark: SparkSession, uri: str, *, multi_line: bool) -> DataFrame:
    """Read the bulk CSV with the explicit schema (RFC 4180 quoting, nothing inferred).

    Rows with a wrong number of fields keep their raw text in the corrupt-record column.
    """
    return (
        spark.read.schema(CSV_READ_SCHEMA)
        .option("header", True)
        .option("enforceSchema", True)
        .option("quote", '"')
        .option("escape", '"')
        .option("multiLine", multi_line)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COLUMN)
        .option("encoding", "UTF-8")
        .option("lineSep", "\n")
        .csv(uri)
    )


def count_rows_per_product(frame: DataFrame) -> tuple[dict[str, int], int]:
    """Scan the CSV once; return ``({product: rows}, rows with a wrong field count)``."""
    from pyspark.sql import functions as F

    rows = (
        frame.groupBy(F.col("Product").alias("product"))
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.when(F.col(CORRUPT_RECORD_COLUMN).isNotNull(), 1).otherwise(0)).alias("malformed"),
        )
        .collect()
    )
    per_product = {
        (_NULL_PRODUCT_LABEL if row["product"] is None else row["product"]): int(row["rows"]) for row in rows
    }
    return per_product, sum(int(row["malformed"]) for row in rows)


def scan_is_consistent(total_rows: int, malformed_rows: int, expected_rows: int | None) -> bool:
    """Return True when the scan found no malformed row and the expected number of rows."""
    return malformed_rows == 0 and (expected_rows is None or total_rows == expected_rows)


def _already_staged(store: LakeStore, manifest_key: str, ingest: FullLoadIngest) -> dict[str, Any] | None:
    """Return the existing stage manifest when it belongs to the same archive."""
    if not store.exists(manifest_key):
        return None
    existing = store.read_json(manifest_key)
    same_archive = (
        ingest.archive_sha256 is not None and existing.get("archive_sha256") == ingest.archive_sha256
    )
    return existing if same_archive and existing.get("source_manifest") == ingest.manifest_key else None


def run(
    settings: Settings | None = None,
    *,
    force: bool = False,
    spark: SparkSession | None = None,
    store: LakeStore | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Stage the newest archive and return the stage manifest plus ``status``.

    ``status`` is ``staged`` or ``skipped`` (the archive, identified by its
    SHA-256, is already staged and ``force`` is false). Raises
    :class:`StageError` when no archive exists or a verification fails and
    ``processing.schemas.SchemaDriftError`` when the CSV header changed.
    """
    from pyspark.sql import functions as F

    from processing.spark_session import get_spark
    from processing.transforms import csv_to_source_fields

    settings = settings or get_settings()
    store = store or open_lake_store(settings)
    layout = settings.lake
    run_id = run_id or new_run_id()
    with run_context(run_id):
        ingest = find_latest_full_load(store, layout)
        if ingest is None:
            raise StageError(
                f"no full-load manifest under {layout.full_load_root_prefix()}; run the historical load"
            )
        staging_prefix = layout.staging_full_load_prefix(ingest.ingest_date)
        stage_manifest_key = f"{staging_prefix}{STAGE_MANIFEST_NAME}"
        existing = _already_staged(store, stage_manifest_key, ingest)
        if existing is not None and not force:
            log.info("archive already staged", extra={"staging_prefix": staging_prefix})
            return {**existing, "status": STATUS_SKIPPED}

        if not store.exists(ingest.extracted_key):
            raise StageError(f"manifest {ingest.manifest_key} exists but {ingest.extracted_key} does not")
        validate_csv_header(read_csv_header(store, ingest.extracted_key))
        if ingest.manifest.get("csv_header") is not None:
            validate_csv_header(ingest.manifest["csv_header"])

        spark = spark or get_spark("stage_full_load", settings)
        started = time.monotonic()
        products = in_scope_products()
        profiled = profile_says_single_line_rows(ingest.archive_sha256)
        multi_line = False
        source = read_source_csv(spark, store.uri(ingest.extracted_key), multi_line=multi_line)
        per_product, malformed = count_rows_per_product(source)
        total = sum(per_product.values())
        if not scan_is_consistent(total, malformed, ingest.record_count):
            log.warning(
                "line-by-line read is inconsistent; reading again with multiLine",
                extra={"rows_read": total, "rows_expected": ingest.record_count, "malformed_rows": malformed},
            )
            multi_line = True
            source = read_source_csv(spark, store.uri(ingest.extracted_key), multi_line=multi_line)
            per_product, malformed = count_rows_per_product(source)
            total = sum(per_product.values())
            if not scan_is_consistent(total, malformed, ingest.record_count):
                raise StageError(
                    f"the CSV does not match its manifest: {total} rows read, "
                    f"{ingest.record_count} expected, "
                    f"{malformed} rows with a wrong field count"
                )
        in_scope = sum(per_product.get(product, 0) for product in products)
        scan_seconds = time.monotonic() - started
        log.info(
            "archive scanned",
            extra={
                "rows_read": total,
                "rows_in_scope": in_scope,
                "seconds": round(scan_seconds, 1),
                "multi_line": multi_line,
            },
        )

        staged = csv_to_source_fields(source.where(F.col("Product").isin(*products))).select(*SOURCE_FIELDS)
        store.delete_key(stage_manifest_key)
        staged.repartition(STAGE_OUTPUT_FILES).write.mode("overwrite").parquet(store.uri(staging_prefix))
        written = spark.read.parquet(store.uri(staging_prefix)).count()
        if written != in_scope:
            raise StageError(f"staged {written} rows but counted {in_scope} in-scope rows in the CSV")

        manifest: dict[str, Any] = {
            "stage_run_id": run_id,
            "staged_at": datetime.now(UTC).isoformat(),
            "source_manifest": ingest.manifest_key,
            "source_object": ingest.extracted_key,
            "archive_sha256": ingest.archive_sha256,
            "ingest_date": ingest.ingest_date,
            "ingest_run_id": ingest.run_id,
            "staging_prefix": staging_prefix,
            "scope_rule": {"column": "Product", "labels": list(products)},
            "rows_read_total": total,
            "rows_expected_from_manifest": ingest.record_count,
            "rows_in_scope": in_scope,
            "rows_out_of_scope": total - in_scope,
            "rows_malformed": malformed,
            "rows_per_product": per_product,
            "rows_in_scope_per_product": {product: per_product.get(product, 0) for product in products},
            "staged_rows": written,
            "csv_reader": {
                "multi_line": multi_line,
                "archive_profile_confirms_single_line_rows": profiled,
                "verified_against_manifest_record_count": ingest.record_count is not None,
            },
            "duration_seconds": round(time.monotonic() - started, 1),
            "scan_seconds": round(scan_seconds, 1),
            "spark_version": spark.version,
        }
        store.write_json(stage_manifest_key, manifest)
        log.info(
            "archive staged",
            extra={
                "staging_prefix": staging_prefix,
                "staged_rows": written,
                "seconds": manifest["duration_seconds"],
            },
        )
        return {**manifest, "status": STATUS_STAGED}


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; prints a one-line JSON summary."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument(
        "--force", action="store_true", help="stage again even when this archive is already staged"
    )
    arguments = parser.parse_args(argv)
    setup_logging()
    try:
        result = run(force=arguments.force)
    except Exception:
        log.exception("stage_full_load failed")
        return 1
    summary_keys = (
        "status",
        "stage_run_id",
        "staging_prefix",
        "rows_read_total",
        "rows_in_scope",
        "rows_out_of_scope",
        "rows_malformed",
        "duration_seconds",
    )
    print(json.dumps({"job": "stage_full_load", **{key: result.get(key) for key in summary_keys}}))
    return 0


if __name__ == "__main__":
    sys.exit(main())

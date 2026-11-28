"""Stage and curate the committed sample through MinIO and the S3A connector.

Each module run works in its own bucket (``cfpb-lake-it-<hex>-test``), created
and removed here, so it can neither see nor disturb the objects of any other
test that uses the shared test bucket.
"""

from __future__ import annotations

import json
import logging
import secrets
import zipfile
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest

pyspark = pytest.importorskip("pyspark", reason="needs the Spark image (cfpb-platform-spark)")

from pyspark.sql import SparkSession  # noqa: E402

from config.settings import ARCHIVE_MEMBER_NAME, Settings, get_settings  # noqa: E402
from processing.jobs import curate, stage_full_load  # noqa: E402
from processing.lake_store import S3LakeStore  # noqa: E402
from processing.schemas import CURATED_COLUMNS, SOURCE_FIELDS  # noqa: E402
from processing.spark_session import get_spark  # noqa: E402
from tests.unit.processing.lake_seed import (  # noqa: E402
    api_response_bytes,
    read_csv_dicts,
    seed_api_run,
    seed_full_load,
)

pytestmark = pytest.mark.integration

AS_OF = date(2026, 11, 28)
FIRST_RUN, SECOND_RUN, CLI_RUN = (
    "20261128T120000Z-aaaaaaaa",
    "20261128T130000Z-bbbbbbbb",
    "20261128T140000Z-cccccccc",
)
API_RUN = "20261128T180202Z-1c1c1c1c"
REVISED_RECORDS = 3


@pytest.fixture(scope="module")
def bucket_settings() -> Iterator[Settings]:
    """Settings bound to a bucket that exists only for this module."""
    patch = pytest.MonkeyPatch()
    patch.setenv("LAKE_BUCKET", f"cfpb-lake-it-{secrets.token_hex(4)}-test")
    get_settings.cache_clear()
    settings = get_settings()
    store = S3LakeStore(settings)
    store._client.create_bucket(Bucket=settings.lake_bucket)
    try:
        yield settings
    finally:
        store.delete_prefix("")
        store._client.delete_bucket(Bucket=settings.lake_bucket)
        patch.undo()
        get_settings.cache_clear()


@pytest.fixture(scope="module")
def spark(bucket_settings: Settings) -> Iterator[SparkSession]:
    """A Spark session wired to MinIO through S3A."""
    session = get_spark("processing-integration-tests", bucket_settings)
    yield session
    session.stop()


def _as_api_source(row: dict[str, str], **changes: str | None) -> dict[str, str | None]:
    """Return a sample CSV row the way the API serves it (timestamps, null for empty)."""
    source: dict[str, str | None] = {
        field: (row[header] or None) for header, field in zip(row, SOURCE_FIELDS, strict=True)
    }
    source["date_received"] = f"{row['Date received']}T12:00:00.000Z"
    if row["Date sent to company"]:
        source["date_sent_to_company"] = f"{row['Date sent to company']}T12:00:00.000Z"
    return {**source, **changes}


@pytest.fixture(scope="module")
def lake(
    bucket_settings: Settings, spark: SparkSession, sample_zip_path: Path, sample_csv_path: Path
) -> dict[str, Any]:
    """Seed the raw layer as the ingestion does, then stage and curate twice."""
    store, layout = S3LakeStore(bucket_settings), bucket_settings.lake
    with zipfile.ZipFile(sample_zip_path) as archive:
        extracted = archive.read(ARCHIVE_MEMBER_NAME)
    store.write_bytes(layout.full_load_archive("2026-11-28"), sample_zip_path.read_bytes(), "application/zip")
    seed_full_load(store, layout, extracted)

    in_progress = [
        row
        for row in read_csv_dicts(sample_csv_path)
        if row["Company response to consumer"] == "In progress"
        and row["Product"] == "Checking or savings account"
    ]
    revised = [
        _as_api_source(row, company_response="Closed with explanation")
        for row in in_progress[:REVISED_RECORDS]
    ]
    unchanged = [_as_api_source(row) for row in in_progress[REVISED_RECORDS : REVISED_RECORDS + 2]]
    seed_api_run(
        store,
        layout,
        [api_response_bytes(revised + unchanged)],
        run_id=API_RUN,
        started_at=datetime(2026, 11, 28, 18, 2, 2, tzinfo=UTC),
    )

    stage = stage_full_load.run(bucket_settings, spark=spark, store=store)
    stage_again = stage_full_load.run(bucket_settings, spark=spark, store=store)
    first = curate.run(bucket_settings, run_id=FIRST_RUN, as_of=AS_OF, spark=spark, store=store)
    first_rows = spark.read.parquet(store.uri(layout.curated_complaints_prefix())).collect()
    second = curate.run(bucket_settings, run_id=SECOND_RUN, as_of=AS_OF, spark=spark, store=store)
    return {
        "store": store,
        "layout": layout,
        "stage": stage,
        "stage_again": stage_again,
        "first": first,
        "second": second,
        "first_rows": {row["complaint_id"]: row for row in first_rows},
        "revised_ids": [int(source["complaint_id"]) for source in revised],
        "unchanged_ids": [int(source["complaint_id"]) for source in unchanged],
    }


def test_sample_is_staged_once_from_the_object_store(
    lake: dict[str, Any], sample_manifest: dict[str, Any]
) -> None:
    stage = lake["stage"]
    assert (stage["status"], lake["stage_again"]["status"]) == ("staged", "skipped")
    assert stage["rows_read_total"] == sample_manifest["total_rows"]
    assert stage["rows_in_scope"] == stage["staged_rows"] == sample_manifest["in_scope_rows"]
    assert stage["rows_per_product"] == sample_manifest["rows_per_product"]
    assert stage["csv_reader"]["multi_line"] is False
    keys = lake["store"].list_keys(lake["layout"].staging_full_load_prefix("2026-11-28"))
    assert any(key.endswith("_stage_manifest.json") for key in keys)
    assert sum(1 for key in keys if key.endswith(".parquet")) == stage_full_load.STAGE_OUTPUT_FILES


def test_curated_dataset_reconciles_and_api_revisions_win(
    lake: dict[str, Any], sample_manifest: dict[str, Any]
) -> None:
    report = lake["store"].read_json(lake["first"]["quality_report"])
    reconciliation = report["reconciliation"]
    assert reconciliation["raw_full_rows_total"] == sample_manifest["total_rows"]
    assert reconciliation["raw_full_rows_in_scope"] == sample_manifest["in_scope_rows"]
    assert reconciliation["raw_api_rows"] == REVISED_RECORDS + 2
    assert reconciliation["rejected"] == 0
    assert reconciliation["exact_duplicates_removed"] == 2
    assert reconciliation["conflicting_duplicates_removed"] == REVISED_RECORDS
    assert reconciliation["curated_rows"] == sample_manifest["in_scope_rows"]
    assert reconciliation["balanced"] is True
    assert report["uniqueness"]["conflicting_versions_by_differing_field"] == {
        "company_response": REVISED_RECORDS
    }
    rows = lake["first_rows"]
    assert len(rows) == sample_manifest["in_scope_rows"]
    for complaint_id in lake["revised_ids"]:
        assert (rows[complaint_id]["source_system"], rows[complaint_id]["company_response_std"]) == (
            "api",
            "Closed with explanation",
        )
        assert rows[complaint_id]["ingest_run_id"] == API_RUN
    for complaint_id in lake["unchanged_ids"]:
        assert (rows[complaint_id]["source_system"], rows[complaint_id]["company_response_std"]) == (
            "api",
            "In progress",
        )
    assert report["status"] == "warn"
    assert lake["first"]["failed_checks"] == []


def test_published_layout_pointer_and_aggregates(lake: dict[str, Any], spark: SparkSession) -> None:
    store, layout = lake["store"], lake["layout"]
    pointer = store.read_json(curate.current_pointer_key(layout))
    assert pointer["curation_run_id"] == SECOND_RUN
    assert pointer["columns"] == list(CURATED_COLUMNS)
    assert pointer["inputs"]["api_runs_included"] == 1
    keys = store.list_keys(layout.curated_complaints_prefix())
    data_keys = [key for key in keys if key.endswith(".parquet")]
    assert len(data_keys) == pointer["counts"]["partitions"]
    assert store.list_keys(layout.curated_complaints_partition_prefix(2012, 3))
    assert all("/year=20" in key and "/month=" in key for key in data_keys)
    assert {key.split("/month=")[1][:2] for key in data_keys} <= {f"{month:02d}" for month in range(1, 13)}
    curated = spark.read.parquet(store.uri(layout.curated_complaints_prefix()))
    assert set(curated.columns) == set(CURATED_COLUMNS)
    assert dict(curated.dtypes)["month"] == "int"
    assert curated.count() == pointer["counts"]["curated_rows"]
    for name, rows in pointer["counts"]["aggregates"].items():
        aggregate = spark.read.parquet(store.uri(layout.curated_aggregate_prefix(name)))
        assert aggregate.count() == rows
        assert aggregate.agg({"complaints": "sum"}).first()[0] == pointer["counts"]["curated_rows"]
    rejected = spark.read.parquet(store.uri(lake["second"]["rejected_prefix"]))
    assert rejected.count() == 0


def test_second_run_on_the_same_raw_layer_is_identical(lake: dict[str, Any], spark: SparkSession) -> None:
    second_rows = spark.read.parquet(lake["store"].uri(lake["layout"].curated_complaints_prefix())).collect()
    second = {row["complaint_id"]: row for row in second_rows}
    first = lake["first_rows"]
    assert sorted(first) == sorted(second)
    stamps = {"curation_run_id", "curated_at"}
    for complaint_id, row in first.items():
        before = {name: value for name, value in row.asDict().items() if name not in stamps}
        after = {name: value for name, value in second[complaint_id].asDict().items() if name not in stamps}
        assert before == after
    assert lake["first"]["input_fingerprint"] == lake["second"]["input_fingerprint"]
    assert lake["first"]["reconciliation"] == lake["second"]["reconciliation"]


def test_command_line_entry_points_print_a_summary(
    lake: dict[str, Any], capsys: pytest.CaptureFixture[str], make_settings: Callable[..., Settings]
) -> None:
    make_settings(LAKE_BUCKET=lake["store"].uri("").removeprefix("s3a://").rstrip("/"))
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    try:
        assert stage_full_load.main([]) == 0
        stage_summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
        assert curate.main(["--run-id", CLI_RUN, "--as-of", AS_OF.isoformat()]) == curate.EXIT_OK
        curate_summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    finally:
        root.handlers[:] = handlers
        root.setLevel(level)
    assert (stage_summary["job"], stage_summary["status"]) == ("stage_full_load", "skipped")
    assert (curate_summary["run_id"], curate_summary["published"]) == (CLI_RUN, True)
    assert curate_summary["reconciliation"]["balanced"] is True
    assert lake["store"].read_json(curate.current_pointer_key(lake["layout"]))["curation_run_id"] == CLI_RUN

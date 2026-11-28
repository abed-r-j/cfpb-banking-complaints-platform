"""The two jobs end to end on a lake kept in a local directory (no service needed)."""

from __future__ import annotations

import copy
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from config.settings import SOURCE_CSV_HEADER, Settings, get_settings, load_quality_thresholds
from processing.inputs import STAGE_MANIFEST_NAME
from processing.jobs import curate, stage_full_load
from processing.lake_store import LocalLakeStore
from processing.reference import CurationRules
from processing.schemas import CURATED_COLUMNS, CURATED_SCHEMA, SOURCE_FIELDS, SchemaDriftError
from processing.transforms import reject_reason_description
from tests.unit.processing.lake_seed import (
    api_response_bytes,
    csv_bytes,
    read_csv_dicts,
    seed_api_run,
    seed_full_load,
)

pytestmark = pytest.mark.unit

AS_OF = date(2026, 11, 28)
FIRST_RUN, SECOND_RUN = "20261128T120000Z-aaaaaaaa", "20261128T130000Z-bbbbbbbb"
STAMPS = {"curation_run_id", "curated_at"}


@pytest.fixture(scope="module")
def job_settings() -> Settings:
    get_settings.cache_clear()
    return get_settings()


@pytest.fixture(scope="module")
def lenient_thresholds() -> dict[str, Any]:
    """The real thresholds, except that any share of rejected rows is tolerated.

    ``bad_records.csv`` is one third defective on purpose; with the real
    threshold the gate (correctly) refuses to publish it.
    """
    thresholds = copy.deepcopy(load_quality_thresholds())
    for check in thresholds["fail"]:
        if check["name"] == "rejected_share":
            check["threshold"] = 1.0
    return thresholds


def _curated_rows(spark: SparkSession, store: LocalLakeStore, settings: Settings) -> dict[int, Any]:
    rows = spark.read.parquet(store.uri(settings.lake.curated_complaints_prefix())).collect()
    return {row["complaint_id"]: row for row in rows}


def _source_row(complaint_id: int, **fields: str) -> dict[str, str]:
    """A valid CSV row (keyed by header name); ``fields`` override by common field name."""
    by_field = {
        "date_received": "2026-10-20",
        "product": "Checking or savings account",
        "sub_product": "Checking account",
        "issue": "Managing an account",
        "sub_issue": "Deposits and withdrawals",
        "company": "EXAMPLE BANK, N.A.",
        "state": "NY",
        "zip_code": "10001",
        "submitted_via": "Web",
        "date_sent_to_company": "2026-10-21",
        "company_response": "Closed with explanation",
        "timely": "Yes",
        "complaint_id": str(complaint_id),
        **fields,
    }
    return {
        header: by_field.get(field, "")
        for header, field in zip(SOURCE_CSV_HEADER, SOURCE_FIELDS, strict=True)
    }


def _api_source(complaint_id: int, **fields: str | None) -> dict[str, str | None]:
    """The API ``_source`` of the same valid record (timestamps instead of dates, null instead of empty)."""
    return {
        "date_received": "2026-10-20T14:03:11.000Z",
        "product": "Checking or savings account",
        "sub_product": "Checking account",
        "issue": "Managing an account",
        "sub_issue": "Deposits and withdrawals",
        "company_public_response": None,
        "company": "EXAMPLE BANK, N.A.",
        "state": "NY",
        "zip_code": "10001",
        "tags": None,
        "submitted_via": "Web",
        "date_sent_to_company": "2026-10-21T09:00:00.000Z",
        "company_response": "Closed with explanation",
        "timely": "Yes",
        "complaint_id": str(complaint_id),
        **fields,
    }


# ----------------------------------------------------------- bad records, curated twice
@pytest.fixture(scope="module")
def bad_records(
    spark: SparkSession,
    job_settings: Settings,
    lenient_thresholds: dict[str, Any],
    bad_records_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> dict[str, Any]:
    """Stage ``tests/fixtures/bad_records.csv`` and curate it twice on a local lake."""
    store = LocalLakeStore(tmp_path_factory.mktemp("bad_records_lake"))
    seed_full_load(store, job_settings.lake, bad_records_path.read_bytes())
    stage = stage_full_load.run(job_settings, spark=spark, store=store)
    options = {"as_of": AS_OF, "spark": spark, "store": store, "thresholds": lenient_thresholds}
    first = curate.run(job_settings, run_id=FIRST_RUN, **options)
    first_rows = _curated_rows(spark, store, job_settings)
    first_pointer = store.read_json(curate.current_pointer_key(job_settings.lake))
    second = curate.run(job_settings, run_id=SECOND_RUN, **options)
    return {
        "store": store,
        "stage": stage,
        "first": first,
        "second": second,
        "first_rows": first_rows,
        "second_rows": _curated_rows(spark, store, job_settings),
        "first_pointer": first_pointer,
        "second_pointer": store.read_json(curate.current_pointer_key(job_settings.lake)),
        "report": store.read_json(first["quality_report"]),
        "rejected": spark.read.parquet(store.uri(first["rejected_prefix"])).collect(),
    }


def test_stage_counts_every_row_and_keeps_only_the_scope(
    bad_records: dict[str, Any],
    bad_records_expected: dict[str, Any],
    spark: SparkSession,
    job_settings: Settings,
) -> None:
    stage = bad_records["stage"]
    assert stage["status"] == "staged"
    assert stage["rows_read_total"] == bad_records_expected["data_rows"]
    assert stage["rows_in_scope"] == stage["staged_rows"] == bad_records_expected["in_scope_rows"]
    assert stage["rows_out_of_scope"] == bad_records_expected["out_of_scope_rows"]
    assert stage["rows_malformed"] == 0
    assert stage["rows_per_product"]["Mortgage"] == 1
    assert stage["csv_reader"]["multi_line"] is False
    staged = spark.read.parquet(
        bad_records["store"].uri(job_settings.lake.staging_full_load_prefix("2026-11-28"))
    )
    assert tuple(staged.columns) == SOURCE_FIELDS
    assert {row["product"] for row in staged.select("product").distinct().collect()} == {
        "Checking or savings account",
        "Bank account or service",
    }
    assert staged.where("state = ' ca '").count() == 1


def test_bad_records_reconcile_exactly(
    bad_records: dict[str, Any], bad_records_expected: dict[str, Any]
) -> None:
    reconciliation = bad_records["report"]["reconciliation"]
    assert reconciliation["raw_full_rows_total"] == bad_records_expected["data_rows"]
    assert reconciliation["raw_full_rows_in_scope"] == bad_records_expected["in_scope_rows"]
    assert reconciliation["out_of_scope"] == bad_records_expected["out_of_scope_rows"]
    assert reconciliation["rejected"] == bad_records_expected["rejected_rows"]
    assert reconciliation["exact_duplicates_removed"] == bad_records_expected["exact_duplicates_removed"]
    assert (
        reconciliation["conflicting_duplicates_removed"]
        == bad_records_expected["conflicting_duplicates_removed"]
    )
    assert reconciliation["curated_rows"] == bad_records_expected["curated_rows"]
    assert reconciliation["balanced"] is True


def test_bad_records_curated_ids_and_schema(
    bad_records: dict[str, Any],
    bad_records_expected: dict[str, Any],
    spark: SparkSession,
    job_settings: Settings,
) -> None:
    assert sorted(bad_records["first_rows"]) == bad_records_expected["curated_complaint_ids"]
    frame = spark.read.parquet(bad_records["store"].uri(job_settings.lake.curated_complaints_prefix()))
    assert set(frame.columns) == set(CURATED_COLUMNS)
    types = {field.name: field.dataType for field in frame.schema.fields}
    assert {field.name: field.dataType for field in CURATED_SCHEMA.fields} == types


def test_each_bad_record_is_rejected_for_the_documented_reason(
    bad_records: dict[str, Any], bad_records_expected: dict[str, Any], rules: CurationRules
) -> None:
    actual = {
        (row["complaint_id_raw"], reject_reason_description(reason, rules))
        for row in bad_records["rejected"]
        for reason in row["reject_reasons"]
    }
    assert actual == {(item["complaint_id"], item["reason"]) for item in bad_records_expected["rejected"]}
    assert all(len(row["reject_reasons"]) == 1 for row in bad_records["rejected"])
    assert {row["curation_run_id"] for row in bad_records["rejected"]} == {FIRST_RUN}
    validity = bad_records["report"]["validity"]
    assert validity["unparseable_date_received"]["examples"][0]["date_received_raw"] == "2026-13-45"
    assert validity["date_received_in_future"]["count"] == 1


def test_kept_bad_records_carry_the_documented_flags(
    bad_records: dict[str, Any], bad_records_expected: dict[str, Any]
) -> None:
    rows, flags = bad_records["first_rows"], bad_records_expected["flags"]
    assert [i for i, r in rows.items() if r["referral_interval_flag"] == "negative"] == flags[
        "negative_interval_ids"
    ]
    assert rows[9000000008]["days_to_referral"] == -9
    assert [i for i, r in rows.items() if r["timely_response"] is None] == flags["invalid_timely_ids"]
    assert rows[9000000009]["timely_src"] == "Maybe"
    assert [i for i, r in rows.items() if r["state_category"] == "invalid"] == flags["invalid_state_ids"]
    invalid_state = rows[9000000010]
    assert (invalid_state["state"], invalid_state["state_src"], invalid_state["zip_quality"]) == (
        None,
        "ZZ",
        "masked_all",
    )
    padded = rows[9000000011]
    assert (padded["state"], padded["state_src"], padded["state_category"]) == ("CA", " ca ", "state")
    assert padded["timely_response"] is False
    unmapped = rows[9000000013]
    assert (unmapped["sub_product_src"], unmapped["sub_product_std"]) == ("Money market account", "Unknown")
    legacy = rows[9000000015]
    assert legacy["date_sent_to_company"] is None
    assert legacy["referral_interval_flag"] == "missing_date"
    assert (legacy["timely_response"], legacy["timely_src"]) == (True, "yes")
    assert legacy["ambiguous_legacy"] is True
    assert (legacy["tag_older_american"], legacy["tag_servicemember"]) == (True, True)
    assert legacy["state_category"] == "territory"
    assert legacy["company_response_std"] == "Closed (legacy, relief)"
    assert (legacy["taxonomy_era"], legacy["issue_group_std"]) == (
        "legacy_pre_2017-04",
        "Payments and third-party charges",
    )
    assert (legacy["year"], legacy["month"], legacy["year_month"]) == (2016, 8, "2016-08")


def test_report_lists_the_flags_and_the_unmapped_pair(bad_records: dict[str, Any]) -> None:
    report = bad_records["report"]
    assert report["consistency"]["unmapped_sub_product_pairs"] == [
        {"product_src": "Checking or savings account", "sub_product_src": "Money market account", "rows": 1}
    ]
    assert report["validity"]["unparseable_date_sent_to_company"]["examples"] == [
        {"complaint_id": "9000000015", "date_sent_to_company_raw": "not-a-date"}
    ]
    assert report["validity"]["negative_referral_interval"]["count"] == 1
    assert report["validity"]["invalid_state"]["examples"] == [
        {"complaint_id": "9000000010", "state_src": "ZZ"}
    ]
    checks = {check["name"]: check["status"] for check in report["checks"]}
    assert (
        checks["unmapped_labels"]
        == checks["negative_interval_share"]
        == checks["invalid_timely_share"]
        == "warn"
    )
    assert checks["reconciliation_not_balanced"] == checks["duplicate_curated_ids"] == "pass"
    assert report["status"] == "warn"
    assert report["inputs"]["full_load"]["record_count"] == 17


def test_duplicates_are_reported_and_resolved(bad_records: dict[str, Any]) -> None:
    uniqueness = bad_records["report"]["uniqueness"]
    assert uniqueness["complaint_ids_with_several_versions"] == 2
    assert uniqueness["conflicting_versions_by_differing_field"] == {
        "company_public_response": 1,
        "company_response": 1,
    }
    assert uniqueness["duplicate_curated_ids"] == 0
    assert bad_records["first_rows"][9000000002]["company_response_src"] in {
        "In progress",
        "Closed with explanation",
    }


def test_a_second_run_gives_identical_rows_and_hashes(bad_records: dict[str, Any]) -> None:
    first, second = bad_records["first_rows"], bad_records["second_rows"]
    assert sorted(first) == sorted(second)
    for complaint_id, row in first.items():
        before = {name: value for name, value in row.asDict().items() if name not in STAMPS}
        after = {name: value for name, value in second[complaint_id].asDict().items() if name not in STAMPS}
        assert before == after
    assert {row["curation_run_id"] for row in first.values()} == {FIRST_RUN}
    assert {row["curation_run_id"] for row in second.values()} == {SECOND_RUN}
    assert bad_records["first"]["input_fingerprint"] == bad_records["second"]["input_fingerprint"]
    assert bad_records["first"]["reconciliation"] == bad_records["second"]["reconciliation"]


def test_publication_writes_partitions_aggregates_and_the_pointer(
    bad_records: dict[str, Any], job_settings: Settings, spark: SparkSession
) -> None:
    store, layout, pointer = bad_records["store"], job_settings.lake, bad_records["second_pointer"]
    assert bad_records["second"]["published"] is True
    assert (bad_records["first_pointer"]["curation_run_id"], pointer["curation_run_id"]) == (
        FIRST_RUN,
        SECOND_RUN,
    )
    assert pointer["counts"]["curated_rows"] == 8
    assert pointer["input_fingerprint"] == bad_records["second"]["input_fingerprint"]
    assert pointer["columns"] == list(CURATED_COLUMNS)
    assert store.list_keys(layout.curated_complaints_partition_prefix(2016, 8))
    assert store.list_keys(layout.curated_complaints_partition_prefix(2026, 10))
    for name, rows in pointer["counts"]["aggregates"].items():
        frame = spark.read.parquet(store.uri(layout.curated_aggregate_prefix(name)))
        assert frame.count() == rows
        assert frame.agg({"complaints": "sum"}).first()[0] == 8


# ----------------------------------------------------------------------- quality gate
def test_quality_gate_blocks_publication_and_keeps_the_previous_dataset(
    spark: SparkSession, job_settings: Settings, bad_records_path: Path, tmp_path: Path
) -> None:
    store, layout = LocalLakeStore(tmp_path), job_settings.lake
    good = csv_bytes(
        [_source_row(1, date_received="2026-09-15"), _source_row(2), _source_row(3, product="Mortgage")]
    )
    seed_full_load(
        store, layout, good, ingest_date="2026-11-27", started_at=datetime(2026, 11, 27, 10, tzinfo=UTC)
    )
    stage_full_load.run(job_settings, spark=spark, store=store)
    published = curate.run(job_settings, run_id=FIRST_RUN, as_of=AS_OF, spark=spark, store=store)
    assert (published["published"], published["curated_rows"], published["partitions"]) == (True, 2, 2)
    assert published["failed_checks"] == []

    seed_full_load(store, layout, bad_records_path.read_bytes(), ingest_date="2026-11-28")
    stage_full_load.run(job_settings, spark=spark, store=store)
    blocked = curate.run(job_settings, run_id=SECOND_RUN, as_of=AS_OF, spark=spark, store=store)

    assert blocked["published"] is False
    assert blocked["quality_status"] == "fail"
    assert blocked["failed_checks"] == ["rejected_share"]
    report = store.read_json(blocked["quality_report"])
    assert report["status"] == "fail"
    assert report["reconciliation"]["rejected"] == 6
    assert spark.read.parquet(store.uri(blocked["rejected_prefix"])).count() == 6
    assert store.read_json(curate.current_pointer_key(layout))["curation_run_id"] == FIRST_RUN
    assert sorted(_curated_rows(spark, store, job_settings)) == [1, 2]


def test_republication_leaves_no_stale_partition(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    store, layout = LocalLakeStore(tmp_path), job_settings.lake
    first = csv_bytes(
        [_source_row(1, date_received="2026-09-15"), _source_row(2, date_received="2026-10-20")]
    )
    seed_full_load(
        store, layout, first, ingest_date="2026-11-27", started_at=datetime(2026, 11, 27, 10, tzinfo=UTC)
    )
    stage_full_load.run(job_settings, spark=spark, store=store)
    curate.run(job_settings, run_id=FIRST_RUN, as_of=AS_OF, spark=spark, store=store)
    assert store.list_keys(layout.curated_complaints_partition_prefix(2026, 9))

    second = csv_bytes(
        [_source_row(2, date_received="2026-10-20"), _source_row(4, date_received="2026-11-02")]
    )
    seed_full_load(store, layout, second, ingest_date="2026-11-28")
    stage_full_load.run(job_settings, spark=spark, store=store)
    summary = curate.run(job_settings, run_id=SECOND_RUN, as_of=AS_OF, spark=spark, store=store)

    assert summary["partitions"] == 2
    assert not store.list_keys(layout.curated_complaints_partition_prefix(2026, 9))
    assert sorted(_curated_rows(spark, store, job_settings)) == [2, 4]
    partitions = {
        key.split("/")[3] + "/" + key.split("/")[4]
        for key in store.list_keys(layout.curated_complaints_prefix())
        if key.endswith(".parquet")
    }
    assert partitions == {"year=2026/month=10", "year=2026/month=11"}


# ------------------------------------------------------------------- API + archive union
def test_api_runs_are_unioned_and_unsuccessful_runs_are_skipped(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    store, layout = LocalLakeStore(tmp_path), job_settings.lake
    archive = csv_bytes(
        [
            _source_row(1, company_response="In progress"),
            _source_row(2),
            _source_row(3, company_response="In progress"),
        ]
    )
    seed_full_load(store, layout, archive)
    stage_full_load.run(job_settings, spark=spark, store=store)
    seed_api_run(
        store,
        layout,
        [api_response_bytes([_api_source(1), _api_source(2)]), api_response_bytes([_api_source(5)])],
        run_id="20261128T110000Z-11111111",
        started_at=datetime(2026, 11, 28, 11, tzinfo=UTC),
    )
    seed_api_run(  # older than the archive: must not override it
        store,
        layout,
        [api_response_bytes([_api_source(3, company_response="Closed with monetary relief")])],
        run_id="20261120T110000Z-22222222",
        ingest_date="2026-11-20",
        started_at=datetime(2026, 11, 20, 11, tzinfo=UTC),
    )
    seed_api_run(
        store,
        layout,
        [api_response_bytes([_api_source(6)])],
        run_id="20261128T113000Z-33333333",
        started_at=datetime(2026, 11, 28, 11, 30, tzinfo=UTC),
        status="failed",
    )
    seed_api_run(
        store,
        layout,
        [api_response_bytes([_api_source(7)])],
        run_id="20261128T114000Z-44444444",
        started_at=datetime(2026, 11, 28, 11, 40, tzinfo=UTC),
        status=None,
    )
    seed_api_run(
        store,
        layout,
        [api_response_bytes([])],
        run_id="20261128T115000Z-55555555",
        started_at=datetime(2026, 11, 28, 11, 50, tzinfo=UTC),
        status="success_empty",
    )

    summary = curate.run(job_settings, run_id=FIRST_RUN, as_of=AS_OF, spark=spark, store=store)
    rows = _curated_rows(spark, store, job_settings)
    report = store.read_json(summary["quality_report"])

    assert sorted(rows) == [1, 2, 3, 5]
    assert (rows[1]["source_system"], rows[1]["company_response_src"]) == ("api", "Closed with explanation")
    assert rows[1]["ingest_run_id"] == "20261128T110000Z-11111111"
    assert rows[1]["source_object"] == layout.api_response("2026-11-28", "20261128T110000Z-11111111", 1)
    assert rows[2]["source_system"] == "api"
    assert (rows[3]["source_system"], rows[3]["company_response_src"]) == ("full_csv", "In progress")
    assert rows[3]["source_object"] == layout.full_load_extracted("2026-11-28")
    assert rows[5]["source_object"] == layout.api_response("2026-11-28", "20261128T110000Z-11111111", 2)
    assert str(rows[5]["date_received"]) == "2026-10-20"

    reconciliation = report["reconciliation"]
    assert (reconciliation["raw_full_rows_in_scope"], reconciliation["raw_api_rows"]) == (3, 4)
    assert (reconciliation["exact_duplicates_removed"], reconciliation["conflicting_duplicates_removed"]) == (
        1,
        2,
    )
    assert (reconciliation["curated_rows"], reconciliation["balanced"]) == (4, True)
    assert report["uniqueness"]["conflicting_versions_by_differing_field"] == {"company_response": 2}
    inputs = report["inputs"]
    assert (inputs["api_runs_included"], inputs["api_runs_skipped"], inputs["api_pages_included"]) == (
        3,
        2,
        4,
    )
    by_run = {run["run_id"]: run for run in inputs["api_runs"]}
    assert by_run["20261128T113000Z-33333333"]["status"] == "failed"
    assert by_run["20261128T114000Z-44444444"]["status"] == "no_manifest"
    assert by_run["20261128T110000Z-11111111"]["records_parsed"] == 3
    assert by_run["20261128T115000Z-55555555"]["records_parsed"] == 0
    assert report["distribution"]["rows_by_source_system"] == {"api": 3, "full_csv": 1}


def test_real_api_page_is_curated_without_any_archive(
    spark: SparkSession,
    job_settings: Settings,
    tmp_path: Path,
    api_page_sample_bytes: bytes,
    api_page_sample: dict[str, Any],
    api_empty_response_bytes: bytes,
) -> None:
    store, layout = LocalLakeStore(tmp_path), job_settings.lake
    seed_api_run(
        store,
        layout,
        [api_page_sample_bytes, api_empty_response_bytes],
        run_id="20261128T110000Z-11111111",
        started_at=datetime(2026, 11, 28, 11, tzinfo=UTC),
    )
    summary = curate.run(job_settings, run_id=FIRST_RUN, as_of=AS_OF, spark=spark, store=store)
    rows = _curated_rows(spark, store, job_settings)
    expected = {
        int(hit["_source"]["complaint_id"]): hit["_source"] for hit in api_page_sample["hits"]["hits"]
    }
    assert sorted(rows) == sorted(expected)
    for complaint_id, source in expected.items():
        assert str(rows[complaint_id]["date_received"]) == source["date_received"][:10]
        assert rows[complaint_id]["company"] == source["company"]
        assert rows[complaint_id]["source_system"] == "api"
    assert summary["reconciliation"]["raw_full_rows_total"] == 0
    assert summary["warned_checks"] == ["freshness_days", "taxonomy_anomaly_share"]
    assert rows[3262046]["taxonomy_anomaly"] is True


def test_api_schema_drift_stops_the_curation(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    store = LocalLakeStore(tmp_path)
    drifted = {**_api_source(1), "has_narrative": "true"}
    seed_api_run(
        store,
        job_settings.lake,
        [api_response_bytes([drifted])],
        run_id="20261128T110000Z-11111111",
        started_at=datetime(2026, 11, 28, 11, tzinfo=UTC),
    )
    with pytest.raises(SchemaDriftError, match="has_narrative"):
        curate.run(job_settings, run_id=FIRST_RUN, as_of=AS_OF, spark=spark, store=store)
    assert not store.exists(curate.current_pointer_key(job_settings.lake))


def test_unreadable_api_page_stops_the_curation(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    store = LocalLakeStore(tmp_path)
    seed_api_run(
        store,
        job_settings.lake,
        [b"<html>Access Denied</html>"],
        run_id="20261128T110000Z-11111111",
        started_at=datetime(2026, 11, 28, 11, tzinfo=UTC),
    )
    with pytest.raises(curate.CurationInputError, match="not search responses"):
        curate.run(job_settings, run_id=FIRST_RUN, as_of=AS_OF, spark=spark, store=store)


# ---------------------------------------------------------------------- stage behaviour
def test_stage_is_skipped_for_an_archive_already_staged(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    store = LocalLakeStore(tmp_path)
    seed_full_load(store, job_settings.lake, csv_bytes([_source_row(1), _source_row(2, product="Mortgage")]))
    first = stage_full_load.run(job_settings, spark=spark, store=store)
    again = stage_full_load.run(job_settings, spark=spark, store=store)
    forced = stage_full_load.run(job_settings, spark=spark, store=store, force=True)
    assert (first["status"], again["status"], forced["status"]) == ("staged", "skipped", "staged")
    assert again["stage_run_id"] == first["stage_run_id"] != forced["stage_run_id"]
    assert (forced["rows_read_total"], forced["rows_in_scope"]) == (2, 1)


def test_stage_fails_fast_on_a_changed_header(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    store = LocalLakeStore(tmp_path)
    header = tuple("Consumer consent provided?" if name == "Tags" else name for name in SOURCE_CSV_HEADER)
    seed_full_load(store, job_settings.lake, csv_bytes([dict.fromkeys(header, "x")], header=header))
    with pytest.raises(SchemaDriftError, match=r"missing: \['Tags'\]"):
        stage_full_load.run(job_settings, spark=spark, store=store)
    assert not store.list_keys(job_settings.lake.staging_full_load_root_prefix())


def test_stage_detects_a_csv_that_does_not_match_its_manifest(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    store = LocalLakeStore(tmp_path)
    seed_full_load(store, job_settings.lake, csv_bytes([_source_row(1), _source_row(2)]), record_count=3)
    with pytest.raises(stage_full_load.StageError, match="2 rows read, 3 expected"):
        stage_full_load.run(job_settings, spark=spark, store=store)
    assert not store.exists(
        f"{job_settings.lake.staging_full_load_prefix('2026-11-28')}{STAGE_MANIFEST_NAME}"
    )


def test_stage_falls_back_to_multiline_for_an_embedded_line_break(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    store = LocalLakeStore(tmp_path)
    rows = [
        _source_row(1, company='BANK OF "QUOTES", N.A.'),
        _source_row(2, company_public_response="line one\nline two"),
    ]
    seed_full_load(store, job_settings.lake, csv_bytes(rows))
    stage = stage_full_load.run(job_settings, spark=spark, store=store)
    assert stage["csv_reader"]["multi_line"] is True
    assert (stage["rows_read_total"], stage["rows_in_scope"], stage["rows_malformed"]) == (2, 2, 0)
    staged = {
        row["complaint_id"]: row
        for row in spark.read.parquet(
            store.uri(job_settings.lake.staging_full_load_prefix("2026-11-28"))
        ).collect()
    }
    assert staged["1"]["company"] == 'BANK OF "QUOTES", N.A.'
    assert staged["2"]["company_public_response"] == "line one\nline two"


def test_curate_refuses_an_archive_that_is_not_staged(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    store = LocalLakeStore(tmp_path)
    seed_full_load(store, job_settings.lake, csv_bytes([_source_row(1)]))
    with pytest.raises(curate.CurationInputError, match="not staged"):
        curate.run(job_settings, run_id=FIRST_RUN, as_of=AS_OF, spark=spark, store=store)


def test_stage_without_any_archive_is_an_error(
    spark: SparkSession, job_settings: Settings, tmp_path: Path
) -> None:
    with pytest.raises(stage_full_load.StageError, match="no full-load manifest"):
        stage_full_load.run(job_settings, spark=spark, store=LocalLakeStore(tmp_path))


# ------------------------------------------------------------------------- real sample
@pytest.fixture(scope="module")
def sample_run(
    spark: SparkSession,
    job_settings: Settings,
    sample_csv_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> dict[str, Any]:
    """Stage and curate the committed sample of real complaints with the real thresholds."""
    store = LocalLakeStore(tmp_path_factory.mktemp("sample_lake"))
    seed_full_load(store, job_settings.lake, sample_csv_path.read_bytes())
    stage = stage_full_load.run(job_settings, spark=spark, store=store)
    summary = curate.run(job_settings, run_id=FIRST_RUN, as_of=AS_OF, spark=spark, store=store)
    return {
        "stage": stage,
        "summary": summary,
        "report": store.read_json(summary["quality_report"]),
        "rows": _curated_rows(spark, store, job_settings),
        "store": store,
    }


def test_sample_reconciles_with_its_manifest(
    sample_run: dict[str, Any], sample_manifest: dict[str, Any]
) -> None:
    stage, reconciliation = sample_run["stage"], sample_run["report"]["reconciliation"]
    assert stage["rows_read_total"] == sample_manifest["total_rows"]
    assert stage["rows_in_scope"] == sample_manifest["in_scope_rows"]
    assert stage["rows_per_product"] == sample_manifest["rows_per_product"]
    assert reconciliation["out_of_scope"] == sample_manifest["out_of_scope_rows"]
    assert (reconciliation["rejected"], reconciliation["duplicates_removed"]) == (0, 0)
    assert reconciliation["curated_rows"] == len(sample_run["rows"]) == sample_manifest["in_scope_rows"]
    assert reconciliation["balanced"] is True
    assert sample_run["summary"]["published"] is True
    assert sample_run["summary"]["failed_checks"] == []


def test_sample_edge_cases_are_all_detected(
    sample_run: dict[str, Any], sample_manifest: dict[str, Any], sample_csv_path: Path
) -> None:
    rows, special = list(sample_run["rows"].values()), sample_manifest["special_cases"]

    def count(predicate: Any) -> int:
        return sum(1 for row in rows if predicate(row))

    assert count(lambda r: r["referral_interval_flag"] == "negative") == special["negative_referral_interval"]
    assert count(lambda r: r["state_category"] == "missing") == special["missing_state"]
    assert count(lambda r: r["ambiguous_legacy"]) == special["legacy_ambiguous_sub_product"]
    assert count(lambda r: r["sub_product_src"] is None) == special["empty_sub_product"]
    assert count(lambda r: r["issue_group_std"] == "Unmapped") == special["empty_issue"]
    assert count(lambda r: r["timely_response"] is False) == special["not_timely"]
    assert count(lambda r: r["company_response_std"] == "In progress") == special["in_progress"]
    zip_quality = {
        name: count(lambda r, name=name: r["zip_quality"] == name)
        for name in sample_manifest["in_scope_zip_quality"]
    }
    assert zip_quality == sample_manifest["in_scope_zip_quality"]
    non_states = sample_manifest["in_scope_non_state_codes"]
    assert (
        count(lambda r: r["state_category"] == "invalid")
        == non_states["UNITED STATES MINOR OUTLYING ISLANDS"]
    )
    assert (
        count(lambda r: r["state_category"] == "military")
        == non_states["AE"] + non_states["AP"] + non_states["AA"]
    )
    per_product = sample_manifest["rows_per_product"]
    assert count(lambda r: r["taxonomy_era"] == "current") == per_product["Checking or savings account"]
    assert (
        count(lambda r: r["taxonomy_era"] == "legacy_pre_2017-04") == per_product["Bank account or service"]
    )
    source = {int(row["Complaint ID"]): row for row in read_csv_dicts(sample_csv_path)}
    for complaint_id, row in sample_run["rows"].items():
        assert str(row["date_received"]) == source[complaint_id]["Date received"]
        assert row["company"] == source[complaint_id]["Company"].strip()
        assert (row["product_src"], row["zip_code"]) == (
            source[complaint_id]["Product"],
            source[complaint_id]["ZIP code"] or None,
        )


def test_sample_quality_report_warns_on_the_known_anomalies(sample_run: dict[str, Any]) -> None:
    report = sample_run["report"]
    checks = {check["name"]: check for check in report["checks"]}
    assert report["status"] == "warn"
    assert checks["unmapped_labels"]["observed"] == 1
    assert report["consistency"]["unmapped_issue_combinations"] == [
        {"product_src": "Checking or savings account", "issue_src": None, "sub_issue_src": None, "rows": 5}
    ]
    assert report["consistency"]["unmapped_sub_product_pairs"] == []
    assert report["completeness"]["complaint_id"]["null_count"] == 0
    assert report["completeness"]["sub_issue_src"]["not_applicable"] >= 1_362
    assert checks["duplicate_curated_ids"]["observed"] == 0

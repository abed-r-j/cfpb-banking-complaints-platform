"""The MongoDB load against a real server: idempotence, change detection, atomic aggregates."""

from __future__ import annotations

import json
import secrets
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.fs as pafs
import pytest
from pymongo.database import Database
from pymongo.errors import DuplicateKeyError

from config.settings import LakeLayout, Settings
from database.client import (
    AGG_MONTHLY_CUBE,
    AGGREGATE_COLLECTIONS,
    COMPLAINTS,
    FRESHNESS_DOCUMENT_ID,
    PIPELINE_RUNS,
    PLATFORM_META,
    QUALITY_REPORTS,
    TEMPORARY_SUFFIX,
)
from database.indexes import INDEX_SPECS, specs_for
from database.lake import Lake, current_pointer_key
from database.load import LoadError, ReconciliationError, run
from tests.unit.database.curated_fixture import (
    AGGREGATE_BUILDERS,
    CURATED_AT,
    CURATION_RUN_ID,
    INGESTED_AT,
    MAPPING_VERSION,
    change_response,
    monthly_cube,
    write_curated_lake,
)

pytestmark = pytest.mark.integration

CUBE_DIMENSIONS = (
    "year_month",
    "sub_product_std",
    "state",
    "submitted_via",
    "issue_group_std",
    "company_response_std",
)


def _snapshot(db: Database[dict[str, Any]]) -> dict[int, dict[str, Any]]:
    return {document["_id"]: document for document in db[COMPLAINTS].find({})}


def test_first_load_inserts_every_curated_row(db, lake: Lake, rows: list[dict[str, Any]]) -> None:
    summary = run(db=db, lake=lake)
    assert summary["status"] == "success"
    assert summary["complaints"] == {
        "read": len(rows),
        "inserted": len(rows),
        "updated": 0,
        "unchanged": 0,
        "deleted": 0,
    }
    assert summary["reconciliation"] == {
        "curated_rows": len(rows),
        "complaints_documents": len(rows),
        "agg_monthly_cube_complaints": len(rows),
        "balanced": True,
    }
    assert summary["aggregates"] == {name: len(builder(rows)) for name, builder in AGGREGATE_BUILDERS.items()}
    assert db[COMPLAINTS].count_documents({}) == len(rows)


def test_second_load_changes_nothing(db, lake: Lake, rows: list[dict[str, Any]]) -> None:
    run(db=db, lake=lake)
    before = _snapshot(db)
    summary = run(db=db, lake=lake)
    assert summary["complaints"] == {
        "read": len(rows),
        "inserted": 0,
        "updated": 0,
        "unchanged": len(rows),
        "deleted": 0,
    }
    assert _snapshot(db) == before
    for name in AGGREGATE_COLLECTIONS:
        assert db[name].count_documents({}) == summary["aggregates"][name]


def test_documents_store_native_dates_at_utc_midnight_and_int64_ids(
    db, lake: Lake, rows: list[dict[str, Any]]
) -> None:
    run(db=db, lake=lake)
    row = rows[0]
    document = db[COMPLAINTS].find_one({"_id": row["complaint_id"]})
    received = row["date_received"]
    assert document["date_received"] == datetime(received.year, received.month, received.day, tzinfo=UTC)
    assert document["ingested_at"] == INGESTED_AT
    assert document["curated_at"] == CURATED_AT
    assert document["year"] == received.year
    assert document["month"] == received.month
    assert document["mapping_version"] == MAPPING_VERSION
    assert document["complaint_id"] == document["_id"] == row["complaint_id"]
    total = len(rows)
    assert db[COMPLAINTS].count_documents({"_id": {"$type": "long"}}) == total
    assert db[COMPLAINTS].count_documents({"complaint_id": {"$type": "long"}}) == total
    assert db[COMPLAINTS].count_documents({"date_received": {"$type": "date"}}) == total
    not_midnight = {
        "$expr": {
            "$ne": [{"$dateToString": {"date": "$date_received", "format": "%H:%M:%S.%L"}}, "00:00:00.000"]
        }
    }
    assert db[COMPLAINTS].count_documents(not_midnight) == 0
    assert db[COMPLAINTS].count_documents({"state": None}) == sum(1 for r in rows if r["state"] is None)


def test_unique_index_rejects_a_second_document_with_the_same_complaint_id(db, lake: Lake, rows) -> None:
    run(db=db, lake=lake)
    existing = rows[0]["complaint_id"]
    with pytest.raises(DuplicateKeyError):
        db[COMPLAINTS].insert_one({"_id": -1, "complaint_id": existing})
    with pytest.raises(DuplicateKeyError):
        db[COMPLAINTS].insert_one({"_id": existing, "complaint_id": -1})
    assert db[COMPLAINTS].count_documents({}) == len(rows)


def test_changed_record_hash_updates_exactly_one_document(db, tmp_path: Path, lake: Lake, rows) -> None:
    run(db=db, lake=lake)
    before = _snapshot(db)
    target = rows[7]
    new_response = "Closed with non-monetary relief"
    revised = [change_response(row, new_response) if row is target else row for row in rows]
    summary = run(db=db, lake=write_curated_lake(tmp_path, revised))
    assert summary["complaints"] == {
        "read": len(rows),
        "inserted": 0,
        "updated": 1,
        "unchanged": len(rows) - 1,
        "deleted": 0,
    }
    after = _snapshot(db)
    changed = [identifier for identifier in after if after[identifier] != before[identifier]]
    assert changed == [target["complaint_id"]]
    assert after[target["complaint_id"]]["company_response_std"] == new_response
    assert after[target["complaint_id"]]["record_hash"] != before[target["complaint_id"]]["record_hash"]
    assert db[AGG_MONTHLY_CUBE].count_documents({"company_response_std": new_response}) == 1


def test_row_removed_from_the_curated_set_is_deleted(db, tmp_path: Path, lake: Lake, rows) -> None:
    run(db=db, lake=lake)
    removed = [rows[3]["complaint_id"], rows[250]["complaint_id"]]
    remaining = [row for row in rows if row["complaint_id"] not in removed]
    summary = run(db=db, lake=write_curated_lake(tmp_path, remaining))
    assert summary["complaints"] == {
        "read": len(remaining),
        "inserted": 0,
        "updated": 0,
        "unchanged": len(remaining),
        "deleted": 2,
    }
    assert db[COMPLAINTS].count_documents({"_id": {"$in": removed}}) == 0
    assert db[COMPLAINTS].count_documents({}) == len(remaining)
    assert summary["reconciliation"]["balanced"] is True


def test_new_mapping_version_rewrites_every_document(db, tmp_path: Path, lake: Lake, rows) -> None:
    run(db=db, lake=lake)
    summary = run(db=db, lake=write_curated_lake(tmp_path, rows, mapping_version="9.9.9"))
    assert summary["mapping_version"] == "9.9.9"
    assert summary["complaints"]["updated"] == len(rows)
    assert summary["complaints"]["unchanged"] == 0
    assert db[COMPLAINTS].count_documents({"mapping_version": "9.9.9"}) == len(rows)


def test_full_refresh_reports_identical_documents_as_unchanged(db, lake: Lake, rows) -> None:
    run(db=db, lake=lake)
    summary = run(db=db, lake=lake, full_refresh=True)
    assert summary["full_refresh"] is True
    assert summary["complaints"]["inserted"] == 0
    assert summary["complaints"]["updated"] + summary["complaints"]["unchanged"] == len(rows)
    assert db[COMPLAINTS].count_documents({}) == len(rows)


def test_small_batches_give_the_same_result(db, lake: Lake, rows) -> None:
    summary = run(db=db, lake=lake, batch_size=7)
    assert summary["complaints"]["inserted"] == len(rows)
    assert summary["reconciliation"]["balanced"] is True


def test_aggregates_equal_a_recomputation_from_the_complaints(db, lake: Lake, rows) -> None:
    run(db=db, lake=lake)
    recomputed = db[COMPLAINTS].aggregate(
        [
            {
                "$group": {
                    "_id": {name: f"${name}" for name in CUBE_DIMENSIONS},
                    "complaints": {"$sum": 1},
                    "timely_yes": {"$sum": {"$cond": [{"$eq": ["$timely_response", True]}, 1, 0]}},
                    "timely_no": {"$sum": {"$cond": [{"$eq": ["$timely_response", False]}, 1, 0]}},
                    "timely_invalid": {"$sum": {"$cond": [{"$eq": ["$timely_response", None]}, 1, 0]}},
                    "interval_n": {"$sum": {"$cond": [{"$eq": ["$referral_interval_flag", "ok"]}, 1, 0]}},
                    "interval_sum_days": {
                        "$sum": {
                            "$cond": [{"$eq": ["$referral_interval_flag", "ok"]}, "$days_to_referral", 0]
                        }
                    },
                    "tag_older_american": {"$sum": {"$cond": ["$tag_older_american", 1, 0]}},
                    "tag_servicemember": {"$sum": {"$cond": ["$tag_servicemember", 1, 0]}},
                }
            }
        ]
    )
    measures = (
        "complaints",
        "timely_yes",
        "timely_no",
        "timely_invalid",
        "interval_n",
        "interval_sum_days",
        "tag_older_american",
        "tag_servicemember",
    )

    def key(document: dict[str, Any]) -> tuple[Any, ...]:
        return tuple(document.get(name) for name in CUBE_DIMENSIONS)

    from_complaints = {key(doc["_id"]): tuple(doc[m] for m in measures) for doc in recomputed}
    from_cube = {key(doc): tuple(doc[m] for m in measures) for doc in db[AGG_MONTHLY_CUBE].find({})}
    assert from_cube == from_complaints
    assert len(from_cube) == len(monthly_cube(rows))

    by_state_year = {
        (doc["_id"]["state"], doc["_id"]["year"]): doc["complaints"]
        for doc in db[COMPLAINTS].aggregate(
            [{"$group": {"_id": {"state": "$state", "year": "$year"}, "complaints": {"$sum": 1}}}]
        )
    }
    stored = {(doc["state"], doc["year"]): doc["complaints"] for doc in db["agg_state_summary"].find({})}
    assert stored == by_state_year


def test_load_leaves_no_temporary_collection_and_indexes_every_aggregate(db, lake: Lake) -> None:
    run(db=db, lake=lake)
    run(db=db, lake=lake)
    names = db.list_collection_names()
    assert not [name for name in names if name.endswith(TEMPORARY_SUFFIX)]
    assert set(AGGREGATE_COLLECTIONS) <= set(names)
    for spec in INDEX_SPECS:
        assert spec.name in db[spec.collection].index_information(), f"{spec.collection}.{spec.name}"
    for name in AGGREGATE_COLLECTIONS:
        assert len(db[name].index_information()) == len(specs_for(name)) + 1


def test_inconsistent_aggregates_fail_before_the_serving_layer_changes(
    db, tmp_path: Path, lake: Lake, rows
) -> None:
    run(db=db, lake=lake)
    before = _snapshot(db)
    cube_before = db[AGG_MONTHLY_CUBE].count_documents({})
    broken_cube = monthly_cube(rows[:-10])
    extended = [*rows, *[{**row, "complaint_id": row["complaint_id"] + 10_000} for row in rows[:5]]]
    broken = write_curated_lake(tmp_path, extended, aggregates={"agg_monthly_cube": broken_cube})
    with pytest.raises(ReconciliationError, match="nothing was changed"):
        run(db=db, lake=broken)
    assert _snapshot(db) == before
    assert db[AGG_MONTHLY_CUBE].count_documents({}) == cube_before
    assert not [name for name in db.list_collection_names() if name.endswith(TEMPORARY_SUFFIX)]
    failed = db[PIPELINE_RUNS].find_one({"status": "failed"})
    assert failed["run_type"] == "serving_load"
    assert "ReconciliationError" in failed["error"]


def test_unpublished_empty_or_truncated_dataset_never_changes_the_serving_layer(
    db, tmp_path: Path, lake: Lake, rows
) -> None:
    run(db=db, lake=lake)
    before = _snapshot(db)
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    with pytest.raises(LoadError, match="no complete curated dataset"):
        run(db=db, lake=Lake.local(empty_dir.as_posix()))
    with pytest.raises(LoadError, match="no complete curated dataset"):
        run(db=db, lake=write_curated_lake(tmp_path, rows[:50], with_pointer=False))
    with pytest.raises(LoadError, match="published 400 rows but the Parquet files hold 390"):
        run(db=db, lake=write_curated_lake(tmp_path, rows[:390], declared_rows=400))
    with pytest.raises(LoadError, match="empty"):
        run(db=db, lake=write_curated_lake(tmp_path, []))
    assert _snapshot(db) == before
    assert db[PIPELINE_RUNS].count_documents({"status": "failed"}) == 4


def test_freshness_quality_report_and_run_log_are_written(db, lake: Lake, rows) -> None:
    summary = run(db=db, lake=lake, run_id="20261128T120000Z-0a0b0c0d")
    freshness = db[PLATFORM_META].find_one({"_id": FRESHNESS_DOCUMENT_ID})
    latest = max(row["date_received"] for row in rows)
    assert freshness["latest_date_received"] == datetime(latest.year, latest.month, latest.day, tzinfo=UTC)
    assert freshness["latest_ingestion_at"] == INGESTED_AT
    assert freshness["latest_curation_at"] == CURATED_AT
    assert freshness["curated_rows"] == len(rows)
    assert freshness["curation_run_id"] == CURATION_RUN_ID
    assert freshness["load_run_id"] == "20261128T120000Z-0a0b0c0d"
    assert freshness["quality_status"] == "pass"
    assert freshness["source_meta"] == {"full_load": None, "api": None}
    assert isinstance(freshness["latest_serving_refresh_at"], datetime)
    assert db[PLATFORM_META].count_documents({}) == 1

    report = db[QUALITY_REPORTS].find_one({"_id": CURATION_RUN_ID})
    assert report["status"] == "pass"
    assert report["reconciliation"]["curated_rows"] == len(rows)

    logged = db[PIPELINE_RUNS].find_one({"_id": "20261128T120000Z-0a0b0c0d"})
    assert logged["run_type"] == "serving_load"
    assert logged["status"] == "success"
    assert logged["summary"]["complaints"] == summary["complaints"]
    assert logged["summary"]["aggregates"] == summary["aggregates"]
    assert logged["summary"]["reconciliation"]["balanced"] is True
    assert logged["summary"]["curation_run_id"] == CURATION_RUN_ID
    phases = {"stage_aggregates", "upsert_complaints", "delete_absent", "publish_aggregates", "total"}
    assert set(logged["summary"]["timings_seconds"]) >= phases
    assert logged["finished_at"] >= logged["started_at"]


def test_representative_queries_use_an_index_scan_after_the_load(db, lake: Lake, rows) -> None:
    run(db=db, lake=lake)
    criteria = {
        "state": "CA",
        "date_received": {"$gte": datetime(2016, 1, 1, tzinfo=UTC), "$lt": datetime(2017, 1, 1, tzinfo=UTC)},
    }
    explained = db.command("explain", {"find": COMPLAINTS, "filter": criteria}, verbosity="executionStats")

    def stages(plan: dict[str, Any]) -> list[dict[str, Any]]:
        children = [plan[key] for key in ("inputStage", "queryPlan") if key in plan]
        children += plan.get("inputStages", [])
        return [plan, *[stage for child in children for stage in stages(child)]]

    plan_stages = stages(explained["queryPlanner"]["winningPlan"])
    index_scans = [stage for stage in plan_stages if stage.get("stage") == "IXSCAN"]
    assert index_scans and index_scans[0]["indexName"] == "ix_state_date"
    assert not [stage for stage in plan_stages if stage.get("stage") == "COLLSCAN"]
    expected = sum(1 for row in rows if row["state"] == "CA" and row["date_received"].year == 2016)
    stats = explained["executionStats"]
    assert stats["nReturned"] == expected
    assert stats["totalDocsExamined"] == expected
    assert stats["totalKeysExamined"] == expected


def test_load_reads_parquet_from_the_object_store(db, tmp_path: Path, rows, settings: Settings) -> None:
    option = 900_000 + secrets.randbelow(100_000)
    local = write_curated_lake(tmp_path, rows)
    store = Lake.from_settings(settings)
    remote = Lake(
        filesystem=store.filesystem,
        root=store.root,
        layout=LakeLayout(bucket=settings.lake_bucket, option=option),
    )
    local_layout = local.layout
    copies = {
        local_layout.curated_complaints_prefix(): remote.layout.curated_complaints_prefix(),
        local_layout.curated_aggregates_root_prefix(): remote.layout.curated_aggregates_root_prefix(),
    }
    try:
        for source, target in copies.items():
            pafs.copy_files(
                local.path(source),
                remote.path(target),
                source_filesystem=local.filesystem,
                destination_filesystem=remote.filesystem,
            )
        pointer = {
            **(local.read_json(current_pointer_key(local_layout)) or {}),
            "curated_prefix": remote.layout.curated_complaints_prefix(),
            "aggregates_prefix": remote.layout.curated_aggregates_root_prefix(),
            "quality_report": None,
        }
        with remote.filesystem.open_output_stream(remote.path(current_pointer_key(remote.layout))) as out:
            out.write(json.dumps(pointer).encode("utf-8"))
        summary = run(db=db, lake=remote)
        assert summary["complaints"]["inserted"] == len(rows)
        assert summary["reconciliation"]["balanced"] is True
    finally:
        for target in copies.values():
            remote.filesystem.delete_dir(remote.path(target))

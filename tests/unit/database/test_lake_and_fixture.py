"""Lake access on a local directory and consistency of the synthetic curated fixture."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from config.settings import LakeLayout
from database.lake import (
    Lake,
    NotPublishedError,
    count_parquet_rows,
    current_pointer_key,
    latest_api_run_manifest,
    latest_full_load_manifest,
    latest_stage_manifest,
    resolve_curated_location,
)
from database.load import ReconciliationError, assert_reconciled
from tests.unit.database.curated_fixture import (
    AGGREGATE_BUILDERS,
    CURATION_RUN_ID,
    FIRST_COMPLAINT_ID,
    change_response,
    make_curated_rows,
    monthly_cube,
    write_curated_lake,
)

pytestmark = pytest.mark.unit


def test_fixture_rows_are_deterministic_and_unique() -> None:
    rows = make_curated_rows(120)
    assert rows == make_curated_rows(120)
    assert [row["complaint_id"] for row in rows] == list(range(FIRST_COMPLAINT_ID, FIRST_COMPLAINT_ID + 120))
    assert len({row["record_hash"] for row in rows}) == 120


def test_fixture_aggregates_sum_to_the_row_count() -> None:
    rows = make_curated_rows(300)
    for name, builder in AGGREGATE_BUILDERS.items():
        assert sum(entry["complaints"] for entry in builder(rows)) == 300, name
    cube = monthly_cube(rows)
    assert sum(e["timely_yes"] + e["timely_no"] + e["timely_invalid"] for e in cube) == 300
    assert sum(e["interval_n"] + e["interval_negative"] + e["interval_missing"] for e in cube) == 300


def test_changing_a_response_changes_the_record_hash_only_for_that_row() -> None:
    row = make_curated_rows(1)[0]
    revised = change_response(row, "Closed with non-monetary relief")
    assert revised["record_hash"] != row["record_hash"]
    assert revised["complaint_id"] == row["complaint_id"]


def test_local_lake_reads_partitioned_parquet_and_ignores_marker_files(tmp_path: Path) -> None:
    rows = make_curated_rows(150)
    lake = write_curated_lake(tmp_path, rows)
    location = resolve_curated_location(lake)
    assert location.complaints_prefix == "curated/complaints/option=2/"
    assert location.aggregates_prefix == "curated/aggregates/option=2/"
    assert location.curation_run_id == CURATION_RUN_ID
    assert location.mapping_version == "1.0.0"
    assert location.declared_rows == 150
    assert location.quality_report_key == f"quality/run_id={CURATION_RUN_ID}/quality_report.json"

    dataset = lake.dataset(location.complaints_prefix, hive_partitioned=True)
    table = dataset.to_table()
    assert table.num_rows == 150
    assert {"year", "month", "complaint_id", "date_received"} <= set(table.schema.names)
    by_id = {row["complaint_id"]: row for row in table.to_pylist()}
    for row in rows:
        assert by_id[row["complaint_id"]]["year"] == row["year"]
        assert by_id[row["complaint_id"]]["month"] == row["month"]
        assert by_id[row["complaint_id"]]["date_received"] == row["date_received"]
    assert count_parquet_rows(lake, location.complaints_prefix, hive_partitioned=True) == 150
    assert count_parquet_rows(lake, location.aggregate_prefix("agg_monthly_cube")) == len(monthly_cube(rows))


def test_pointer_can_redirect_to_a_versioned_prefix(tmp_path: Path) -> None:
    lake = write_curated_lake(tmp_path, make_curated_rows(10))
    pointer = tmp_path / current_pointer_key(lake.layout)
    pointer.write_text(
        json.dumps({"curated_prefix": "curated/v2/complaints", "aggregates_prefix": "curated/v2/aggs/"}),
        encoding="utf-8",
    )
    location = resolve_curated_location(lake)
    assert location.complaints_prefix == "curated/v2/complaints/"
    assert location.aggregate_prefix("agg_state_summary") == "curated/v2/aggs/agg_state_summary/"
    assert location.curation_run_id is None
    assert location.declared_rows is None


def test_dataset_without_pointer_is_not_published(tmp_path: Path) -> None:
    lake = write_curated_lake(tmp_path, make_curated_rows(10), with_pointer=False)
    with pytest.raises(NotPublishedError, match="no complete curated dataset"):
        resolve_curated_location(lake)


def test_missing_objects_are_reported_as_absent(tmp_path: Path) -> None:
    lake = Lake.local(tmp_path.as_posix())
    assert lake.read_json("state/cfpb_api/high_water_mark.json") is None
    assert lake.list_keys("raw/cfpb/api/") == []
    assert not lake.exists("curated/complaints/option=2/")
    assert count_parquet_rows(lake, "curated/complaints/option=2/") is None
    assert latest_full_load_manifest(lake) is None
    assert latest_api_run_manifest(lake) is None
    assert latest_stage_manifest(lake) is None


def test_latest_manifests_are_selected_by_time(tmp_path: Path) -> None:
    lake = Lake.local(tmp_path.as_posix())
    layout: LakeLayout = lake.layout
    full = {
        layout.full_load_manifest("2026-11-27"): {
            "ingest_finished_at": "2026-11-27T10:30:00Z",
            "record_count": 1,
        },
        layout.full_load_manifest("2026-11-28"): {
            "ingest_finished_at": "2026-11-28T10:30:00Z",
            "record_count": 2,
        },
    }
    api = {
        layout.api_run_manifest("2026-11-28", "20261128T060000Z-aaaaaaaa"): {"run_id": "early"},
        layout.api_run_manifest("2026-11-28", "20261128T180000Z-00000000"): {"run_id": "late"},
    }
    for key, content in {**full, **api}.items():
        target = tmp_path / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(content), encoding="utf-8")
    newest = latest_full_load_manifest(lake)
    assert newest["record_count"] == 2
    assert newest["manifest_object"] == layout.full_load_manifest("2026-11-28")
    assert latest_api_run_manifest(lake)["run_id"] == "late"


def test_reconciliation_requires_three_equal_counts() -> None:
    assert_reconciled(10, 10, 10)
    with pytest.raises(ReconciliationError, match="complaints_documents=9"):
        assert_reconciled(10, 9, 10)
    with pytest.raises(ReconciliationError, match="agg_monthly_cube_complaints=11"):
        assert_reconciled(10, 10, 11)

"""The status view against a real MongoDB: an empty database and a loaded one."""

from __future__ import annotations

from typing import Any

import pytest
from pymongo.database import Database

from config.settings import Settings
from database.lake import Lake
from database.load import run
from scripts.pipeline import mongo_status, reconcile_layers, status

pytestmark = pytest.mark.integration


@pytest.fixture
def scratch_settings(db: Database[dict[str, Any]], make_settings) -> Settings:
    """Settings that point at the scratch database of the test."""
    return make_settings(MONGO_DB=db.name)


def test_status_of_an_empty_database(scratch_settings: Settings, tmp_path) -> None:
    view = status(scratch_settings, Lake.local(tmp_path.as_posix()))
    assert view["mongo_error"] is None
    assert view["freshness"] is None
    assert view["high_water_mark"] is None
    assert view["mongo"]["complaints"] == 0
    assert view["mongo"]["aggregates"]["agg_monthly_cube"] == {"documents": 0, "complaints": 0}
    assert view["mongo"]["latest_runs"] == {}
    assert view["lake"]["curated"]["published"] is False
    assert view["reconciliation"]["curated_equals_serving"] is None
    assert view["environment"]["mongo_db"] == scratch_settings.mongo_db


def test_status_after_a_load_reconciles_curated_and_serving(
    db, lake: Lake, rows, scratch_settings: Settings
) -> None:
    summary = run(db=db, lake=lake)
    view = status(scratch_settings, lake)
    assert view["reconciliation"]["curated_rows"] == len(rows)
    assert view["reconciliation"]["mongo_complaints"] == len(rows)
    assert view["reconciliation"]["mongo_cube_complaints"] == len(rows)
    assert view["reconciliation"]["curated_equals_serving"] is True
    assert view["freshness"]["curated_rows"] == len(rows)
    assert view["freshness"]["load_run_id"] == summary["run_id"]
    assert "source_meta" not in view["freshness"]
    assert view["mongo"]["latest_runs"]["serving_load"]["run_id"] == summary["run_id"]
    assert view["mongo"]["latest_runs"]["serving_load"]["status"] == "success"

    db["complaints"].delete_one({"_id": rows[0]["complaint_id"]})
    drifted = reconcile_layers(view["lake"], mongo_status(scratch_settings))
    assert drifted["mongo_complaints"] == len(rows) - 1
    assert drifted["curated_equals_serving"] is False

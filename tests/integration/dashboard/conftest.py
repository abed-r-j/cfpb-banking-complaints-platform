"""Fixtures of the dashboard integration tests.

The dashboard is run in-process (``streamlit.testing.v1.AppTest``) against a
scratch database ``cfpb_<hex>_test`` that is loaded by the production load
from a synthetic curated dataset and dropped afterwards. ``MONGO_DB`` is
pointed at it for the duration of the module, so the application reads it
through its normal configuration. The real ``cfpb`` database is never touched.
"""

from __future__ import annotations

import secrets
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pymongo.database import Database
from streamlit.testing.v1 import AppTest

from config.settings import get_settings
from dashboard import data_access
from database.client import PIPELINE_RUNS, QUALITY_REPORTS, create_client
from database.load import run as load_serving_layer
from tests.unit.database.curated_fixture import CURATION_RUN_ID, make_curated_rows, write_curated_lake

ROW_COUNT = 600
APP = str(Path(__file__).resolve().parents[3] / "dashboard" / "app.py")
HIGH_WATER_MARK = {
    "date_received": "2018-12-30",
    "complaint_id": 9_000_000_600,
    "updated_by_run": "20260101T080000Z-0000beef",
    "updated_at": "2026-01-01T08:00:05+00:00",
}
QUALITY_CHECKS = [
    {
        "name": "duplicate_curated_ids",
        "dimension": "uniqueness",
        "severity": "fail",
        "operator": ">",
        "threshold": 0,
        "observed": 0,
        "status": "pass",
        "unit": "rows",
        "description": "Complaint IDs that occur more than once in the curated dataset.",
    },
    {
        "name": "freshness_days",
        "dimension": "freshness",
        "severity": "warn",
        "operator": ">",
        "threshold": 7,
        "observed": 2924,
        "status": "warn",
        "unit": "days",
        "description": "Age in days of the latest date_received in the curated dataset.",
    },
]


UNMAPPED_ISSUE = {
    "product_src": "Checking or savings account",
    "issue_src": "An issue the mapping has never seen",
    "sub_issue_src": None,
    "rows": 3,
}
QUALITY_SECTIONS = {
    "checks": QUALITY_CHECKS,
    "completeness": {
        "company": {"applicable_rows": 600, "not_applicable": 0, "null_count": 0, "null_pct": 0.0},
        "state_src": {"applicable_rows": 600, "not_applicable": 0, "null_count": 120, "null_pct": 20.0},
        "sub_issue_src": {
            "applicable_rows": 400,
            "not_applicable": 200,
            "null_count": 4,
            "null_pct": 1.0,
            "note": "not_applicable = null sub-issue on a legacy complaint",
        },
    },
    "consistency": {
        "rows_with_unmapped_issue": 3,
        "unmapped_issue_combinations": [UNMAPPED_ISSUE],
        "unmapped_sub_product_pairs": [],
    },
}


@dataclass(frozen=True)
class Seeded:
    """The scratch database and the rows it was loaded from."""

    db: Database[dict[str, Any]]
    rows: list[dict[str, Any]]

    @property
    def source(self) -> data_access.Source:
        """The data source of the dashboard, with the current refresh token."""
        freshness = data_access.read_freshness(data_access.configured_source())
        assert freshness is not None
        return data_access.configured_source(freshness.token)


@pytest.fixture(scope="module")
def scratch_database_name() -> Iterator[str]:
    """Point ``MONGO_DB`` at a database that exists only for this module."""
    patch = pytest.MonkeyPatch()
    name = f"cfpb_{secrets.token_hex(4)}_test"
    patch.setenv("MONGO_DB", name)
    get_settings.cache_clear()
    try:
        yield name
    finally:
        patch.undo()
        get_settings.cache_clear()


@pytest.fixture(scope="module")
def seeded(scratch_database_name: str, tmp_path_factory: pytest.TempPathFactory) -> Iterator[Seeded]:
    """A scratch database loaded by the production load, plus a run log and quality checks."""
    settings = get_settings()
    assert settings.is_test and settings.mongo_db == scratch_database_name
    rows = make_curated_rows(ROW_COUNT)
    client = create_client(settings)
    database = client[scratch_database_name]
    try:
        lake = write_curated_lake(tmp_path_factory.mktemp("lake"), rows)
        load_serving_layer(db=database, lake=lake)
        database[QUALITY_REPORTS].update_one({"_id": CURATION_RUN_ID}, {"$set": QUALITY_SECTIONS})
        database[PIPELINE_RUNS].insert_one(
            {
                "_id": HIGH_WATER_MARK["updated_by_run"],
                "run_id": HIGH_WATER_MARK["updated_by_run"],
                "run_type": "ingestion_incremental",
                "status": "success",
                "started_at": datetime(2026, 1, 1, 8, 0, tzinfo=UTC),
                "finished_at": datetime(2026, 1, 1, 8, 0, 5, tzinfo=UTC),
                "duration_seconds": 5.0,
                "manifest_object": None,
                "summary": {"record_count": 12, "high_water_mark_after": HIGH_WATER_MARK},
                "error": None,
            }
        )
        yield Seeded(database, rows)
    finally:
        client.drop_database(scratch_database_name)
        client.close()


@pytest.fixture
def open_page(seeded: Seeded) -> Callable[..., AppTest]:
    """Return a function that runs one dashboard page, optionally with a sidebar selection.

    ``open_page("issues", filter_states=["CA"])`` sets session-state keys
    (``filter_month_from``, ``filter_month_to``, ``filter_sub_products``,
    ``filter_states``, ``filter_channels``, ``filter_issue_groups``) before the run.
    """

    def run(page: str = "overview", **session_state: Any) -> AppTest:
        at = AppTest.from_file(APP, default_timeout=90)
        for key, value in session_state.items():
            at.session_state[key] = value
        at.run()  # the entry script registers the pages; only then can a page be selected
        if page != "overview":
            at.switch_page(f"views/{page}.py").run()
        return at

    return run

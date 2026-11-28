"""The whole platform on the committed sample: archive in, dashboard numbers out.

``scripts.pipeline`` runs its ``historical --sample`` command exactly as an
operator would (ingestion to the raw layer, staging, curation with the quality
gate, MongoDB load), in a bucket and a database that exist only for this
module. The dashboard's data access and the dashboard itself are then run on
the result, and every layer must report the same number of complaints.

Needs MinIO, MongoDB and the Spark image; one Spark job, about a minute.
"""

from __future__ import annotations

import argparse
import secrets
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

pyspark = pytest.importorskip("pyspark", reason="needs the Spark image (cfpb-platform-spark)")

from streamlit.testing.v1 import AppTest  # noqa: E402

from config.settings import get_settings  # noqa: E402
from dashboard import data_access  # noqa: E402
from database.client import (  # noqa: E402
    AGGREGATE_COLLECTIONS,
    COMPLAINTS,
    PIPELINE_RUNS,
    QUALITY_REPORTS,
    create_client,
)
from processing.lake_store import S3LakeStore  # noqa: E402
from scripts import pipeline  # noqa: E402

pytestmark = pytest.mark.e2e

APP = str(Path(__file__).resolve().parents[2] / "dashboard" / "app.py")


@pytest.fixture(scope="module")
def platform() -> Iterator[dict[str, Any]]:
    """Run ``historical --sample`` once in a private bucket and database; clean up afterwards."""
    suffix = secrets.token_hex(4)
    patch = pytest.MonkeyPatch()
    patch.setenv("LAKE_BUCKET", f"cfpb-lake-e2e-{suffix}-test")
    patch.setenv("MONGO_DB", f"cfpb_e2e_{suffix}_test")
    get_settings.cache_clear()
    settings = get_settings()
    assert settings.is_test
    store = S3LakeStore(settings)
    store._client.create_bucket(Bucket=settings.lake_bucket)
    client = create_client(settings)
    try:
        arguments = argparse.Namespace(command="historical", cache_file=None, sample=True, full_refresh=False)
        started = time.perf_counter()
        summary = pipeline.run_command(
            "historical", pipeline.steps_for("historical", arguments), arguments={"sample": True}
        )
        yield {
            "summary": summary,
            "seconds": round(time.perf_counter() - started, 1),
            "db": client[settings.mongo_db],
            "store": store,
            "settings": settings,
        }
    finally:
        store.delete_prefix("")
        store._client.delete_bucket(Bucket=settings.lake_bucket)
        client.drop_database(settings.mongo_db)
        client.close()
        patch.undo()
        get_settings.cache_clear()


@pytest.fixture
def source(platform: dict[str, Any]) -> data_access.Source:
    """The dashboard's data source for the database the pipeline just loaded."""
    freshness = data_access.read_freshness(data_access.configured_source())
    assert freshness is not None, "the load must publish the freshness document"
    return data_access.configured_source(freshness.token)


def test_every_step_succeeds_and_the_layers_reconcile(
    platform: dict[str, Any], sample_manifest: dict[str, Any]
) -> None:
    summary, db = platform["summary"], platform["db"]
    assert summary["status"] == "success", summary
    assert {name: step["status"] for name, step in summary["steps"].items()} == {
        "ingest": "success",
        "stage": "success",
        "curate": "success",
        "load": "success",
    }
    assert summary["raw_records"] == sample_manifest["total_rows"]
    assert summary["staged_rows"] == sample_manifest["in_scope_rows"]

    report = db[QUALITY_REPORTS].find_one(sort=[("generated_at", -1)])
    numbers = report["reconciliation"]
    assert numbers["balanced"] is True
    assert numbers["raw_full_rows_total"] == sample_manifest["total_rows"]
    assert numbers["in_scope_inputs"] == sample_manifest["in_scope_rows"]
    curated = numbers["in_scope_inputs"] - numbers["rejected"] - numbers["duplicates_removed"]
    assert summary["curated_rows"] == curated == numbers["curated_rows"] > 0
    assert summary["serving"]["balanced"] is True
    assert db[COMPLAINTS].count_documents({}) == curated

    run = db[PIPELINE_RUNS].find_one({"run_type": "pipeline_historical"})
    assert run["status"] == "success" and run["_id"] == summary["run_id"]
    assert platform["store"].exists(platform["settings"].lake.curated_complaints_prefix() + "_CURRENT.json")


def test_dashboard_data_access_returns_the_curated_row_count(
    platform: dict[str, Any], source: data_access.Source, sample_manifest: dict[str, Any]
) -> None:
    """Sample archive in, dashboard totals out: the same number at every step."""
    curated = platform["summary"]["curated_rows"]
    everything = data_access.Filters()
    freshness = data_access.read_freshness(source)
    assert freshness.curated_rows == curated
    assert freshness.latest_date_received.isoformat() == sample_manifest["in_scope_date_received_max"]

    totals = data_access.collection_totals(source)
    assert set(totals) == {COMPLAINTS, *AGGREGATE_COLLECTIONS}
    assert set(totals.values()) == {curated}

    by_month = data_access.cube_frame(source, everything, ("year_month", "sub_product_std"))
    assert int(by_month["complaints"].sum()) == curated
    options = data_access.filter_options(source)
    assert options.months[0] == sample_manifest["in_scope_date_received_min"][:7]
    assert options.months[-1] == sample_manifest["in_scope_date_received_max"][:7]
    assert int(data_access.issue_frame(source, everything, ("taxonomy_era",))["complaints"].sum()) == curated
    assert int(data_access.company_frame(source, everything, ("company",))["complaints"].sum()) == curated

    era_groups, _mixed = data_access.era_issue_groups(source, everything)
    assert int(era_groups["complaints"].sum()) == curated
    per_product = sample_manifest["rows_per_product"]
    per_era = era_groups.groupby("taxonomy_era")["complaints"].sum().to_dict()
    report = platform["db"][QUALITY_REPORTS].find_one(sort=[("generated_at", -1)])["reconciliation"]
    if report["rejected"] == 0 and report["duplicates_removed"] == 0:
        assert per_era == {
            "current": per_product["Checking or savings account"],
            "legacy_pre_2017-04": per_product["Bank account or service"],
        }

    one_state = data_access.Filters(month_from=options.months[0], month_to=options.months[-1], states=("CA",))
    california = platform["db"][COMPLAINTS].count_documents({"state": "CA"})
    assert int(data_access.cube_frame(source, one_state, ("year_month",))["complaints"].sum()) == california


def test_dashboard_pages_show_the_pipeline_result(platform: dict[str, Any]) -> None:
    curated = platform["summary"]["curated_rows"]
    at = AppTest.from_file(APP, default_timeout=120).run()
    assert not at.exception and not at.error
    tiles = {metric.label: metric.value for metric in at.metric}
    assert tiles["Complaints in the selection"] == f"{curated:,}"
    for page in ("issues", "geography", "responses", "quality", "about"):
        at.switch_page(f"views/{page}.py").run()
        assert not at.exception, page
        assert not at.error, page
    at.switch_page("views/quality.py").run()
    tiles = {metric.label: metric.value for metric in at.metric}
    assert tiles["Quality status"] in {"PASS", "WARN"}
    assert int(tiles["Failures"]) == 0

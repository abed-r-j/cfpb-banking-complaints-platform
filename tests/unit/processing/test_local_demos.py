"""The two local commands built on the curation rules: the bad-record demonstration and the curated sample.

Both run the real rules in a local Spark session on committed files and touch
neither the lake nor MongoDB.
"""

from __future__ import annotations

import csv
import io
import re
from typing import Any

import pytest
from pyspark.sql import SparkSession

from processing.schemas import CURATED_COLUMNS
from scripts import demo_bad_records, make_curated_sample

pytestmark = pytest.mark.unit


@pytest.fixture(scope="module")
def demo(spark: SparkSession) -> dict[str, Any]:
    return demo_bad_records.run_demo(spark=spark)


def test_demo_reproduces_the_documented_outcome_of_the_bad_records(
    demo: dict[str, Any], bad_records_expected: dict[str, Any]
) -> None:
    assert demo_bad_records.differences_from_expected(demo, bad_records_expected) == []
    numbers = demo["reconciliation"]
    assert numbers["balanced"] is True
    assert (demo["rows_read"], numbers["out_of_scope"], numbers["rejected"]) == (17, 1, 6)
    assert numbers["duplicates_removed"] == 2
    assert demo["curated_rows"] == numbers["curated_rows"] == 8
    assert demo["rejected_by_reason"] == {
        "missing complaint_id": 1,
        "non-numeric complaint_id": 1,
        "missing date_received": 1,
        "unparseable date_received": 1,
        "date_received in the future": 1,
        "date_received before 2011-07-21": 1,
    }
    assert demo["duplicates"]["exact_duplicates_removed"] == 1
    assert demo["duplicates"]["conflicting_duplicates_removed"] == 1
    assert set(demo["duplicates"]["conflicting_versions_by_differing_field"]) == {
        "company_public_response",
        "company_response",
    }


def test_demo_shows_the_real_gate_refusing_to_publish(demo: dict[str, Any]) -> None:
    """With the real thresholds, 6 rejected rows out of 16 stop the publication."""
    assert demo["quality_status"] == "fail"
    assert demo["published"] is False
    (failed,) = demo["failed_checks"]
    assert failed["name"] == "rejected_share"
    assert failed["observed"] == pytest.approx(6 / 16)
    assert failed["observed"] > failed["threshold"]


def test_demo_output_lists_every_rejected_row_with_its_reason(
    demo: dict[str, Any], bad_records_expected: dict[str, Any]
) -> None:
    text = demo_bad_records.render(demo, [])
    for item in bad_records_expected["rejected"]:
        line = next(
            line for line in text.splitlines() if line.strip().startswith(item["complaint_id"] or "(missing)")
        )
        assert item["reason"] in line
    assert re.search(r"curated rows\s+8$", text, flags=re.MULTILINE)
    assert "Quality gate: FAIL" in text
    assert "failed check rejected_share" in text
    assert "Matches tests/fixtures/bad_records_expected.json: yes" in text
    assert "Lake and MongoDB untouched" in text

    wrong = demo_bad_records.differences_from_expected(demo, {**bad_records_expected, "curated_rows": 9})
    assert wrong == ["curated_rows: expected 9, got 8"]
    assert "bad_records_expected.json: NO" in demo_bad_records.render(demo, wrong)


def test_demo_never_opens_the_lake_or_the_database(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The command must be safe to run next to the published dataset."""
    from database import client as database_client
    from processing import lake_store

    def forbidden(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("the demonstration must not touch the lake or MongoDB")

    monkeypatch.setattr(lake_store, "S3LakeStore", forbidden)
    monkeypatch.setattr(lake_store, "open_lake_store", forbidden)
    monkeypatch.setattr(database_client, "create_client", forbidden)
    monkeypatch.setattr("processing.jobs.curate.open_lake_store", forbidden)
    monkeypatch.setattr("processing.jobs.stage_full_load.open_lake_store", forbidden)

    assert demo_bad_records.run_demo(spark=spark)["curated_rows"] == 8


# ------------------------------------------------------------------ curated sample
@pytest.fixture(scope="module")
def curated_text(spark: SparkSession) -> str:
    return make_curated_sample.curated_sample_csv(spark)


def test_committed_curated_sample_is_what_the_rules_produce(curated_text: str) -> None:
    committed = make_curated_sample.CURATED_SAMPLE.read_bytes().decode("utf-8")
    assert committed == curated_text, "run: python -m scripts.make_curated_sample (see data/sample/README.md)"


def test_curated_sample_has_the_curated_schema_and_200_distinct_complaints(curated_text: str) -> None:
    rows = list(csv.DictReader(io.StringIO(curated_text, newline="")))
    assert len(rows) == make_curated_sample.SAMPLE_ROWS == 200
    assert tuple(rows[0]) == CURATED_COLUMNS
    identifiers = [int(row["complaint_id"]) for row in rows]
    assert identifiers == sorted(set(identifiers))
    assert {row["curation_run_id"] for row in rows} == {make_curated_sample.CURATION_RUN_ID}
    assert {row["source_object"] for row in rows} == {make_curated_sample.SOURCE_OBJECT}
    assert {row["curated_at"] for row in rows} == {"2026-11-28 00:00:00"}
    assert {row["taxonomy_era"] for row in rows} == {"current", "legacy_pre_2017-04"}
    assert all(len(row["record_hash"]) == 64 for row in rows)
    assert all(row["timely_response"] in {"true", "false", ""} for row in rows)
    assert all(row["date_received"][:4] == row["year"] for row in rows)


def test_curated_sample_is_deterministic(spark: SparkSession, curated_text: str) -> None:
    assert make_curated_sample.curated_sample_csv(spark) == curated_text

"""Fixtures of the processing tests: one local SparkSession and row builders."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from typing import Any

import pytest

pyspark = pytest.importorskip("pyspark", reason="needs the Spark image (cfpb-platform-spark)")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from config.settings import get_settings  # noqa: E402
from processing.reference import CurationRules, load_curation_rules  # noqa: E402
from processing.schemas import COMMON_SOURCE_SCHEMA  # noqa: E402
from processing.spark_session import get_spark  # noqa: E402

AS_OF = date(2026, 11, 28)
DEFAULT_INGESTED_AT = datetime(2026, 11, 28, 10, 17, 55, tzinfo=UTC)

VALID_ROW: dict[str, str | None] = {
    "date_received": "2024-03-04",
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
    "date_sent_to_company": "2024-03-05",
    "company_response": "Closed with explanation",
    "timely": "Yes",
    "complaint_id": "9000000100",
}
"""A synthetic row that passes every rule; tests override single fields."""


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """One small local SparkSession for the whole test session (no object store)."""
    session = get_spark("processing-tests", get_settings(), local_test=True)
    yield session
    session.stop()


@pytest.fixture(scope="session")
def rules() -> CurationRules:
    """The curation rules as configured in ``config/``."""
    return load_curation_rules()


@pytest.fixture(scope="session")
def make_source(spark: SparkSession) -> Callable[..., DataFrame]:
    """Return a factory of common-source DataFrames.

    Each positional argument is a dictionary of overrides applied to
    ``VALID_ROW``; lineage keys (``source_system``, ``source_object``,
    ``ingest_run_id``, ``ingested_at``) may be overridden too. By default
    ``source_object`` is ``row-NNNN``, the position of the row.
    """

    def factory(*overrides: dict[str, Any]) -> DataFrame:
        rows = []
        for number, override in enumerate(overrides or ({},)):
            row: dict[str, Any] = {
                **VALID_ROW,
                "complaint_id": str(9000000100 + number),
                "source_system": "full_csv",
                "source_object": f"row-{number:04d}",
                "ingest_run_id": "20261128T101755Z-0a0a0a0a",
                "ingested_at": DEFAULT_INGESTED_AT,
                **override,
            }
            rows.append(tuple(row[name] for name in COMMON_SOURCE_SCHEMA.fieldNames()))
        return spark.createDataFrame(rows, COMMON_SOURCE_SCHEMA)

    return factory


@pytest.fixture(scope="session")
def curate_rows(make_source: Callable[..., DataFrame], rules: CurationRules) -> Callable[..., list[Any]]:
    """Return a function that applies every row-level rule and collects the rows in input order."""
    from processing.transforms import apply_curation_rules

    def curate(*overrides: dict[str, Any]) -> list[Any]:
        frame = apply_curation_rules(make_source(*overrides), rules, as_of=AS_OF)
        return sorted(frame.collect(), key=lambda row: row["source_object"])

    return curate

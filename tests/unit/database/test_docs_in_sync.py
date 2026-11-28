"""The written documentation of the serving layer matches the code."""

from __future__ import annotations

from pathlib import Path

import pytest

from database.client import AGGREGATE_COLLECTIONS, COMPLAINTS, PIPELINE_RUNS, PLATFORM_META, QUALITY_REPORTS
from database.indexes import INDEX_SPECS, index_table_markdown
from database.queries import QUERIES

pytestmark = pytest.mark.unit

DATABASE_DIR = Path(__file__).resolve().parents[3] / "database"


def test_schema_document_contains_the_current_index_table() -> None:
    schema = (DATABASE_DIR / "schema.md").read_text(encoding="utf-8")
    for line in index_table_markdown().splitlines():
        assert line in schema, f"database/schema.md is missing the index row: {line}"
    assert len(INDEX_SPECS) == index_table_markdown().count("\n") - 1


def test_schema_document_describes_every_collection() -> None:
    schema = (DATABASE_DIR / "schema.md").read_text(encoding="utf-8")
    for name in (COMPLAINTS, *AGGREGATE_COLLECTIONS, PIPELINE_RUNS, QUALITY_REPORTS, PLATFORM_META):
        assert f"`{name}`" in schema, name


def test_example_page_covers_every_named_query() -> None:
    examples = (DATABASE_DIR / "example_queries.md").read_text(encoding="utf-8")
    for name in QUERIES:
        assert f"## `{name}`" in examples, f"regenerate database/example_queries.md: {name} is missing"

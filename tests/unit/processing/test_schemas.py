"""Schema definitions and schema-drift detection."""

from __future__ import annotations

import pytest
from pyspark.sql.types import StringType

from config.settings import SOURCE_CSV_HEADER
from processing.schemas import (
    COMMON_SOURCE_SCHEMA,
    CORRUPT_RECORD_COLUMN,
    CSV_READ_SCHEMA,
    CSV_SOURCE_SCHEMA,
    CSV_TO_SOURCE_FIELD,
    CURATED_COLUMNS,
    SOURCE_FIELDS,
    STAGING_SCHEMA,
    SchemaDriftError,
    parse_csv_header_line,
    validate_api_source_keys,
    validate_csv_header,
)

pytestmark = pytest.mark.unit

HEADER_LINE = (
    "Date received,Product,Sub-product,Issue,Sub-issue,Company public response,Company,State,ZIP code,Tags,"
    "Submitted via,Date sent to company,Company response to consumer,Timely response?,Complaint ID"
)


def test_csv_schema_is_the_exact_header_as_strings() -> None:
    assert tuple(CSV_SOURCE_SCHEMA.fieldNames()) == SOURCE_CSV_HEADER
    assert len(CSV_SOURCE_SCHEMA.fields) == 15
    assert all(isinstance(field.dataType, StringType) for field in CSV_SOURCE_SCHEMA.fields)
    assert CSV_READ_SCHEMA.fieldNames() == [*SOURCE_CSV_HEADER, CORRUPT_RECORD_COLUMN]


def test_common_field_names_follow_the_csv_order_and_the_api_keys(api_page_sample: dict) -> None:
    assert set(CSV_TO_SOURCE_FIELD) == set(SOURCE_CSV_HEADER)
    assert SOURCE_FIELDS[0] == "date_received"
    assert SOURCE_FIELDS[-1] == "complaint_id"
    assert tuple(STAGING_SCHEMA.fieldNames()) == SOURCE_FIELDS
    assert COMMON_SOURCE_SCHEMA.fieldNames()[:15] == list(SOURCE_FIELDS)
    for hit in api_page_sample["hits"]["hits"]:
        assert set(hit["_source"]) == set(SOURCE_FIELDS)


def test_curated_columns_cover_the_contract() -> None:
    assert len(CURATED_COLUMNS) == len(set(CURATED_COLUMNS)) == 41
    assert CURATED_COLUMNS[0] == "complaint_id"
    assert {"record_hash", "curation_run_id", "curated_at", "zip_quality", "zip3"} <= set(CURATED_COLUMNS)


def test_header_line_is_parsed_with_quotes_and_bom() -> None:
    assert tuple(parse_csv_header_line(HEADER_LINE + "\n")) == SOURCE_CSV_HEADER
    assert tuple(parse_csv_header_line("﻿" + HEADER_LINE + "\r\n")) == SOURCE_CSV_HEADER
    assert parse_csv_header_line('"a,b",c') == ["a,b", "c"]


def test_expected_header_is_accepted() -> None:
    validate_csv_header(list(SOURCE_CSV_HEADER))
    validate_csv_header(parse_csv_header_line(HEADER_LINE))


def test_missing_column_is_reported_by_name() -> None:
    header = [name for name in SOURCE_CSV_HEADER if name != "Tags"]
    with pytest.raises(SchemaDriftError, match=r"missing: \['Tags'\]"):
        validate_csv_header(header)


def test_new_column_is_reported_by_name() -> None:
    with pytest.raises(SchemaDriftError, match=r"unexpected: \['Consumer complaint narrative'\]"):
        validate_csv_header([*SOURCE_CSV_HEADER, "Consumer complaint narrative"])


def test_renamed_column_is_reported_as_missing_and_unexpected() -> None:
    header = ["ZIP" if name == "ZIP code" else name for name in SOURCE_CSV_HEADER]
    with pytest.raises(SchemaDriftError, match=r"missing: \['ZIP code'\]; unexpected: \['ZIP'\]"):
        validate_csv_header(header)


def test_reordered_header_is_rejected() -> None:
    header = list(SOURCE_CSV_HEADER)
    header[0], header[1] = header[1], header[0]
    with pytest.raises(SchemaDriftError, match="different order"):
        validate_csv_header(header)


def test_header_names_are_case_sensitive() -> None:
    with pytest.raises(SchemaDriftError):
        validate_csv_header([name.lower() for name in SOURCE_CSV_HEADER])


def test_api_keys_are_accepted_in_any_order() -> None:
    validate_api_source_keys(reversed(SOURCE_FIELDS))


def test_api_key_drift_is_reported() -> None:
    with pytest.raises(SchemaDriftError, match=r"unexpected: \['has_narrative'\]"):
        validate_api_source_keys([*SOURCE_FIELDS, "has_narrative"])
    with pytest.raises(SchemaDriftError, match=r"missing: \['timely'\]"):
        validate_api_source_keys([name for name in SOURCE_FIELDS if name != "timely"])

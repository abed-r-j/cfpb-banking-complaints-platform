"""Explicit schemas of every dataset the processing layer reads or writes.

Nothing is inferred: the source CSV and the API responses are read with the
schemas below, and their column names are validated first so that a change in
the source (schema drift) stops the job with a clear message instead of
silently shifting or dropping columns.
"""

from __future__ import annotations

import csv
from collections.abc import Iterable, Sequence

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from config.settings import SOURCE_CSV_HEADER

CSV_TO_SOURCE_FIELD: dict[str, str] = {
    "Date received": "date_received",
    "Product": "product",
    "Sub-product": "sub_product",
    "Issue": "issue",
    "Sub-issue": "sub_issue",
    "Company public response": "company_public_response",
    "Company": "company",
    "State": "state",
    "ZIP code": "zip_code",
    "Tags": "tags",
    "Submitted via": "submitted_via",
    "Date sent to company": "date_sent_to_company",
    "Company response to consumer": "company_response",
    "Timely response?": "timely",
    "Complaint ID": "complaint_id",
}
"""CSV header name to common field name (the API ``_source`` keys)."""

SOURCE_FIELDS: tuple[str, ...] = tuple(CSV_TO_SOURCE_FIELD[name] for name in SOURCE_CSV_HEADER)
"""The 15 source fields in CSV column order, under their common snake_case names."""

LINEAGE_FIELDS: tuple[str, ...] = ("source_system", "source_object", "ingest_run_id", "ingested_at")

CORRUPT_RECORD_COLUMN = "_corrupt_record"
SOURCE_SYSTEM_FULL_CSV = "full_csv"
SOURCE_SYSTEM_API = "api"


class SchemaDriftError(ValueError):
    """The source no longer has the columns this platform was built for."""


CSV_SOURCE_SCHEMA = StructType([StructField(name, StringType(), True) for name in SOURCE_CSV_HEADER])
"""The bulk CSV as published: 15 string columns under the exact header names."""

CSV_READ_SCHEMA = StructType(
    [*CSV_SOURCE_SCHEMA.fields, StructField(CORRUPT_RECORD_COLUMN, StringType(), True)]
)
"""Schema used to read the CSV; the extra column receives rows with a wrong field count."""

STAGING_SCHEMA = StructType([StructField(name, StringType(), True) for name in SOURCE_FIELDS])
"""Staged in-scope rows: the 15 source columns, unmodified values, snake_case names."""

API_RESPONSE_SCHEMA = StructType(
    [
        StructField(
            "hits",
            StructType(
                [
                    StructField("total", StructType([StructField("value", LongType(), True)]), True),
                    StructField(
                        "hits",
                        ArrayType(
                            StructType(
                                [
                                    StructField("_id", StringType(), True),
                                    # A map keeps the key names of every record, which
                                    # is what the drift check inspects.
                                    StructField("_source", MapType(StringType(), StringType(), True), True),
                                ]
                            ),
                            True,
                        ),
                        True,
                    ),
                ]
            ),
            True,
        )
    ]
)
"""The part of a stored API response body that curation reads."""

COMMON_SOURCE_SCHEMA = StructType(
    [
        *STAGING_SCHEMA.fields,
        StructField("source_system", StringType(), False),
        StructField("source_object", StringType(), True),
        StructField("ingest_run_id", StringType(), True),
        StructField("ingested_at", TimestampType(), True),
    ]
)
"""One schema for CSV rows and API hits: 15 raw string fields plus lineage."""

CURATED_SCHEMA = StructType(
    [
        StructField("complaint_id", LongType(), False),
        StructField("date_received", DateType(), False),
        StructField("date_sent_to_company", DateType(), True),
        StructField("year", IntegerType(), False),
        StructField("month", IntegerType(), False),
        StructField("year_month", StringType(), False),
        StructField("product_src", StringType(), True),
        StructField("sub_product_src", StringType(), True),
        StructField("issue_src", StringType(), True),
        StructField("sub_issue_src", StringType(), True),
        StructField("product_std", StringType(), False),
        StructField("sub_product_std", StringType(), False),
        StructField("issue_group_std", StringType(), False),
        StructField("taxonomy_era", StringType(), False),
        StructField("taxonomy_anomaly", BooleanType(), False),
        StructField("ambiguous_legacy", BooleanType(), False),
        StructField("company", StringType(), True),
        StructField("company_public_response", StringType(), True),
        StructField("company_response_src", StringType(), True),
        StructField("company_response_std", StringType(), False),
        StructField("timely_response", BooleanType(), True),
        StructField("timely_src", StringType(), True),
        StructField("state", StringType(), True),
        StructField("state_src", StringType(), True),
        StructField("state_category", StringType(), False),
        StructField("zip_code", StringType(), True),
        StructField("zip_quality", StringType(), False),
        StructField("zip3", StringType(), True),
        StructField("tags_src", StringType(), True),
        StructField("tag_older_american", BooleanType(), False),
        StructField("tag_servicemember", BooleanType(), False),
        StructField("submitted_via", StringType(), False),
        StructField("days_to_referral", IntegerType(), True),
        StructField("referral_interval_flag", StringType(), False),
        StructField("source_system", StringType(), False),
        StructField("source_object", StringType(), True),
        StructField("ingest_run_id", StringType(), True),
        StructField("ingested_at", TimestampType(), True),
        StructField("record_hash", StringType(), False),
        StructField("curation_run_id", StringType(), False),
        StructField("curated_at", TimestampType(), False),
    ]
)
"""The curated dataset (platform contract, section 6), in column order."""

CURATED_COLUMNS: tuple[str, ...] = tuple(CURATED_SCHEMA.fieldNames())
CURATED_PARTITION_COLUMNS: tuple[str, ...] = ("year", "month")


def parse_csv_header_line(line: str) -> list[str]:
    """Return the column names of a CSV header line (RFC 4180 quoting, optional BOM)."""
    cleaned = line.lstrip("﻿").rstrip("\r\n")
    rows = list(csv.reader([cleaned]))
    return rows[0] if rows else []


def _describe_difference(expected: Sequence[str], actual: Sequence[str]) -> str:
    missing = [name for name in expected if name not in actual]
    unexpected = [name for name in actual if name not in expected]
    parts: list[str] = []
    if missing:
        parts.append(f"missing: {missing}")
    if unexpected:
        parts.append(f"unexpected: {unexpected}")
    if not parts:
        parts.append(f"same names in a different order: {list(actual)}")
    return "; ".join(parts)


def validate_csv_header(header: Sequence[str]) -> None:
    """Raise :class:`SchemaDriftError` unless ``header`` is exactly the expected CSV header.

    Names and order must both match: the file is read positionally, so a
    reordered header would put values in the wrong columns.
    """
    actual = [name.strip() for name in header]
    if tuple(actual) != SOURCE_CSV_HEADER:
        raise SchemaDriftError(
            "the CSV header differs from the expected 15 columns "
            f"({_describe_difference(SOURCE_CSV_HEADER, actual)}); "
            "update config.settings.SOURCE_CSV_HEADER and processing/schemas.py if the source changed"
        )


def validate_api_source_keys(keys: Iterable[str]) -> None:
    """Raise :class:`SchemaDriftError` unless ``keys`` is exactly the expected ``_source`` key set."""
    actual = sorted(set(keys))
    if set(actual) != set(SOURCE_FIELDS):
        raise SchemaDriftError(
            "an API record has a different set of _source keys than expected "
            f"({_describe_difference(sorted(SOURCE_FIELDS), actual)}); "
            "update processing/schemas.py if the API changed"
        )

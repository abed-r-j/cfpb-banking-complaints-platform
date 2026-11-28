"""Row-level rules: sources, scope, normalisation, typing, rejection and simple domains.

Spark start-up dominates the cost of a tiny job, so the parametrised cases of
this module are registered in one list and curated in a single Spark action
(fixture ``results``); each test then checks its own row.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.settings import in_scope_products
from processing.reference import CurationRules
from processing.schemas import API_RESPONSE_SCHEMA, COMMON_SOURCE_SCHEMA, CSV_SOURCE_SCHEMA, SOURCE_FIELDS
from processing.transforms import (
    REJECT_REASONS,
    api_hits_to_source,
    api_source_key_sets,
    csv_to_source_fields,
    normalise_source_fields,
    reject_reason_description,
    with_lineage,
    with_scope_flag,
)

pytestmark = pytest.mark.unit

RUN_PREFIX = "raw/cfpb/api/ingest_date=2026-11-28/run_id=20261128T110000Z-1b1b1b1b/"

_OVERRIDES: list[dict[str, Any]] = []


def _register(*overrides: dict[str, Any]) -> list[int]:
    """Queue rows for the shared curation run and return their positions."""
    start = len(_OVERRIDES)
    _OVERRIDES.extend(overrides)
    return list(range(start, len(_OVERRIDES)))


def _cases(field: str, cases: list[tuple[Any, ...]]) -> list[Any]:
    """Register one row per case (the first element is the value of ``field``) and build pytest params."""
    positions = _register(*[{field: case[0]} for case in cases])
    return [
        pytest.param(position, *case, id=repr(case[0]))
        for position, case in zip(positions, cases, strict=True)
    ]


@pytest.fixture(scope="module")
def results(curate_rows: Callable[..., list[Any]]) -> list[Any]:
    """Every registered row after all row-level rules, in registration order."""
    return curate_rows(*_OVERRIDES)


# ----------------------------------------------------------------------------- sources
def test_csv_columns_are_renamed_without_touching_values(spark: SparkSession) -> None:
    values = tuple(f" value {index} " for index in range(15))
    frame = csv_to_source_fields(spark.createDataFrame([values], CSV_SOURCE_SCHEMA))
    assert tuple(frame.columns) == SOURCE_FIELDS
    assert tuple(frame.first()) == values


def test_lineage_is_attached_to_every_row(spark: SparkSession) -> None:
    frame = spark.createDataFrame([("1",), ("2",)], "complaint_id string")
    started = datetime(2026, 11, 28, 10, 17, 55, tzinfo=UTC)
    rows = with_lineage(
        frame, source_system="full_csv", source_object="raw/x.csv", ingest_run_id="run-1", ingested_at=started
    ).collect()
    assert {row["source_system"] for row in rows} == {"full_csv"}
    assert {row["source_object"] for row in rows} == {"raw/x.csv"}
    assert {row["ingest_run_id"] for row in rows} == {"run-1"}
    assert {row["ingested_at"].replace(tzinfo=UTC) for row in rows} == {started}


def _api_frames(spark: SparkSession, tmp_path: Path, body: bytes) -> tuple[DataFrame, DataFrame]:
    page = tmp_path / RUN_PREFIX / "response_00001.json"
    page.parent.mkdir(parents=True)
    page.write_bytes(body)
    responses = (
        spark.read.schema(API_RESPONSE_SCHEMA)
        .option("multiLine", True)
        .json(f"file://{page.as_posix()}")
        .withColumn("object_uri", F.col("_metadata.file_path"))
    )
    runs = spark.createDataFrame(
        [(RUN_PREFIX, "20261128T110000Z-1b1b1b1b", datetime(2026, 11, 28, 11, 0, tzinfo=UTC))],
        "run_prefix string, ingest_run_id string, ingested_at timestamp",
    )
    return responses, runs


def test_real_api_page_becomes_common_source_rows(
    spark: SparkSession, tmp_path: Path, api_page_sample_bytes: bytes, api_page_sample: dict[str, Any]
) -> None:
    responses, runs = _api_frames(spark, tmp_path, api_page_sample_bytes)
    frame = api_hits_to_source(responses, runs)
    assert frame.columns == COMMON_SOURCE_SCHEMA.fieldNames()
    rows = {row["complaint_id"]: row for row in frame.collect()}
    hits = api_page_sample["hits"]["hits"]
    assert len(rows) == len(hits) == 5
    for hit in hits:
        row = rows[hit["_source"]["complaint_id"]]
        assert {name: row[name] for name in SOURCE_FIELDS} == hit["_source"]
        assert row["source_system"] == "api"
        assert row["source_object"] == f"{RUN_PREFIX}response_00001.json"
        assert row["ingest_run_id"] == "20261128T110000Z-1b1b1b1b"
        assert row["ingested_at"].replace(tzinfo=UTC) == datetime(2026, 11, 28, 11, 0, tzinfo=UTC)
    key_sets = [row["keys"] for row in api_source_key_sets(responses).collect()]
    assert key_sets == [sorted(SOURCE_FIELDS)]


def test_empty_api_response_gives_no_rows(
    spark: SparkSession, tmp_path: Path, api_empty_response_bytes: bytes
) -> None:
    responses, runs = _api_frames(spark, tmp_path, api_empty_response_bytes)
    assert api_hits_to_source(responses, runs).count() == 0
    assert api_source_key_sets(responses).count() == 0


# ------------------------------------------------------------------------------- scope
SCOPE_CASES: list[tuple[str | None, str, bool]] = [
    ("Checking or savings account", "2012-03-01", True),
    ("Bank account or service", "2026-01-01", True),
    ("checking or savings account", "2024-03-04", False),
    ("CHECKING OR SAVINGS ACCOUNT", "2024-03-04", False),
    ("Checking or savings account ", "2024-03-04", False),
    ("Checking or savings accounts", "2024-03-04", False),
    ("Credit card or prepaid card", "2024-03-04", False),
    ("Prepaid card", "2016-03-04", False),
    ("Money transfer, virtual currency, or money service", "2024-03-04", False),
    ("Mortgage", "2017-04-21", False),
    (None, "2024-03-04", False),
]


@pytest.fixture(scope="module")
def scope_flags(make_source: Callable[..., DataFrame]) -> list[bool]:
    frame = make_source(
        *[{"product": product, "date_received": received} for product, received, _ in SCOPE_CASES]
    )
    rows = with_scope_flag(frame, in_scope_products()).orderBy("source_object").collect()
    return [row["in_scope"] for row in rows]


@pytest.mark.parametrize("position", range(len(SCOPE_CASES)), ids=[repr(case[0]) for case in SCOPE_CASES])
def test_scope_is_an_exact_case_sensitive_label_match_whatever_the_date(
    scope_flags: list[bool], position: int
) -> None:
    assert scope_flags[position] is SCOPE_CASES[position][2]


# ----------------------------------------------------------------------- normalisation
NULL_TOKENS = ["", "   ", "None", "N/A", " N/A ", "\tNone\n"]


def test_null_tokens_become_null_in_every_field(
    make_source: Callable[..., DataFrame], rules: CurationRules
) -> None:
    frame = make_source(*[dict.fromkeys(SOURCE_FIELDS, token) for token in NULL_TOKENS])
    rows = normalise_source_fields(frame, rules.null_tokens).collect()
    assert len(rows) == len(NULL_TOKENS)
    assert all(row[name] is None for row in rows for name in SOURCE_FIELDS)


def test_values_are_trimmed_and_raw_text_is_kept(
    make_source: Callable[..., DataFrame], rules: CurationRules
) -> None:
    frame = make_source(
        {"company": "  Example Bank, N.A. ", "issue": "none", "sub_issue": "n/a", "tags": "NONE"},
        {"state": " ca ", "timely": "yes ", "company_response": "N/A", "date_received": " "},
        {"date_received": "2026-10-08T09:17:11.000Z", "date_sent_to_company": "2026-10-25T23:59:59.999Z"},
        {"date_received": "2026-10-08T09:17:11", "date_sent_to_company": "2026-10-25 17:22:02"},
    )
    text, raw, stamp, other = (
        normalise_source_fields(frame, rules.null_tokens).orderBy("source_object").collect()
    )
    assert text["company"] == "Example Bank, N.A."
    assert (text["issue"], text["sub_issue"], text["tags"]) == ("none", "n/a", "NONE")
    assert (raw["state"], raw["state_raw"]) == ("ca", " ca ")
    assert (raw["timely"], raw["timely_raw"]) == ("yes", "yes ")
    assert (raw["company_response"], raw["company_response_raw"]) == (None, "N/A")
    assert (raw["date_received"], raw["date_received_raw"]) == (None, None)
    assert (stamp["date_received"], stamp["date_sent_to_company"]) == ("2026-10-08", "2026-10-25")
    assert stamp["date_received_raw"] == "2026-10-08T09:17:11.000Z"
    assert (other["date_received"], other["date_sent_to_company"]) == (
        "2026-10-08T09:17:11",
        "2026-10-25 17:22:02",
    )


# -------------------------------------------------------------------------------- hash
HASH_ROWS = _register(
    {
        "complaint_id": "30972116",
        "date_received": "2026-10-08",
        "date_sent_to_company": "2026-10-25",
        "tags": "",
        "company_public_response": "",
        "company": " Example Bank ",
    },
    {
        "complaint_id": "30972116",
        "date_received": "2026-10-08T09:17:11.000Z",
        "date_sent_to_company": "2026-10-25T17:22:02.000Z",
        "tags": None,
        "company_public_response": None,
        "company": "Example Bank",
        "source_system": "api",
    },
    {"complaint_id": "1", "issue": "a", "sub_issue": None},
    {"complaint_id": "1", "issue": None, "sub_issue": "a"},
    {"complaint_id": "1", "issue": "a", "sub_issue": "None"},
    {"complaint_id": "1", "company_response": "In progress"},
    {"complaint_id": "1", "company_response": "Closed with explanation"},
)


def test_record_hash_is_sha256_of_the_15_normalised_fields(results: list[Any]) -> None:
    normalised = {
        "date_received": "2026-10-08",
        "product": "Checking or savings account",
        "sub_product": "Checking account",
        "issue": "Managing an account",
        "sub_issue": "Deposits and withdrawals",
        "company_public_response": None,
        "company": "Example Bank",
        "state": "NY",
        "zip_code": "10001",
        "tags": None,
        "submitted_via": "Web",
        "date_sent_to_company": "2026-10-25",
        "company_response": "Closed with explanation",
        "timely": "Yes",
        "complaint_id": "30972116",
    }
    text = "\x1f".join("\x00" if normalised[name] is None else normalised[name] for name in SOURCE_FIELDS)
    assert results[HASH_ROWS[0]]["record_hash"] == hashlib.sha256(text.encode("utf-8")).hexdigest()


def test_csv_row_and_api_hit_of_the_same_record_have_the_same_hash(results: list[Any]) -> None:
    from_csv, from_api = results[HASH_ROWS[0]], results[HASH_ROWS[1]]
    assert from_csv["record_hash"] == from_api["record_hash"]
    assert from_csv["date_received"] == from_api["date_received"] == date(2026, 10, 8)
    assert (from_csv["source_system"], from_api["source_system"]) == ("full_csv", "api")


def test_hash_tells_null_from_text_and_one_field_from_another(results: list[Any]) -> None:
    hashes = [results[position]["record_hash"] for position in HASH_ROWS[2:]]
    assert hashes[0] == hashes[2]
    assert len({hashes[0], hashes[1], hashes[3], hashes[4]}) == 4


# --------------------------------------------------------------------- identifier/dates
ID_CASES: list[tuple[Any, ...]] = [
    ("30972116", 30972116, None),
    (" 30972116 ", 30972116, None),
    ("0000123", 123, None),
    ("9223372036854775807", 9223372036854775807, None),
    ("9223372036854775808", None, "non_numeric_complaint_id"),
    ("ABC123", None, "non_numeric_complaint_id"),
    ("12.0", None, "non_numeric_complaint_id"),
    ("-5", None, "non_numeric_complaint_id"),
    ("1e5", None, "non_numeric_complaint_id"),
    ("", None, "missing_complaint_id"),
    (None, None, "missing_complaint_id"),
    ("N/A", None, "missing_complaint_id"),
]


@pytest.mark.parametrize(("position", "raw", "expected", "reason"), _cases("complaint_id", ID_CASES))
def test_complaint_id_must_be_a_plain_integer(
    results: list[Any], position: int, raw: str | None, expected: int | None, reason: str | None
) -> None:
    row = results[position]
    assert row["complaint_id"] == expected
    assert row["reject_reasons"] == ([] if reason is None else [reason])


DATE_CASES: list[tuple[Any, ...]] = [
    ("2024-02-29", date(2024, 2, 29), []),
    ("2011-07-21", date(2011, 7, 21), []),
    ("2026-11-28", date(2026, 11, 28), []),
    ("2026-10-08T09:17:11.000Z", date(2026, 10, 8), []),
    ("2026-11-29", date(2026, 11, 29), ["date_received_in_future"]),
    ("2099-01-01", date(2099, 1, 1), ["date_received_in_future"]),
    ("2011-07-20", date(2011, 7, 20), ["date_received_before_cfpb_opened"]),
    ("2026-13-45", None, ["unparseable_date_received"]),
    ("2023-02-29", None, ["unparseable_date_received"]),
    ("03/04/2024", None, ["unparseable_date_received"]),
    ("2024-3-4", None, ["unparseable_date_received"]),
    ("20240304", None, ["unparseable_date_received"]),
    ("not-a-date", None, ["unparseable_date_received"]),
    ("2024-03-04 10:00:00", None, ["unparseable_date_received"]),
    ("", None, ["missing_date_received"]),
    (None, None, ["missing_date_received"]),
]


@pytest.mark.parametrize(("position", "raw", "expected", "reasons"), _cases("date_received", DATE_CASES))
def test_date_received_is_parsed_strictly_and_bounded(
    results: list[Any], position: int, raw: str | None, expected: date | None, reasons: list[str]
) -> None:
    row = results[position]
    assert row["date_received"] == expected
    assert row["reject_reasons"] == reasons


SEVERAL_REASONS = _register({"complaint_id": "x1", "date_received": "tomorrow"})


def test_several_rejection_reasons_are_all_reported(results: list[Any]) -> None:
    assert results[SEVERAL_REASONS[0]]["reject_reasons"] == [
        "non_numeric_complaint_id",
        "unparseable_date_received",
    ]


def test_every_reason_code_has_a_description(rules: CurationRules) -> None:
    descriptions = [reject_reason_description(reason, rules) for reason in REJECT_REASONS]
    assert len(set(descriptions)) == len(REJECT_REASONS) == 6
    assert "date_received before 2011-07-21" in descriptions


TIME_PARTS = _register({"date_received": "2017-04-21"}, {"date_received": "2012-12-31"})


def test_time_parts_come_from_date_received(results: list[Any]) -> None:
    first, second = (results[position] for position in TIME_PARTS)
    assert (first["year"], first["month"], first["year_month"]) == (2017, 4, "2017-04")
    assert (second["year"], second["month"], second["year_month"]) == (2012, 12, "2012-12")


INTERVAL_CASES: list[tuple[str, str | None, int | None, str]] = [
    ("2024-05-10", "2024-05-10", 0, "ok"),
    ("2024-05-10", "2024-05-13", 3, "ok"),
    ("2024-02-28", "2024-03-01", 2, "ok"),
    ("2024-05-10", "2024-05-01", -9, "negative"),
    ("2024-05-10", "2024-05-09T23:00:00.000Z", -1, "negative"),
    ("2024-05-10", None, None, "missing_date"),
    ("2024-05-10", "not-a-date", None, "missing_date"),
    ("2024-05-10", "2024-02-30", None, "missing_date"),
]
INTERVAL_ROWS = _register(
    *[{"date_received": received, "date_sent_to_company": sent} for received, sent, _, _ in INTERVAL_CASES]
)


@pytest.mark.parametrize("case", range(len(INTERVAL_CASES)), ids=[f"{c[0]}->{c[1]}" for c in INTERVAL_CASES])
def test_referral_interval_and_flag(results: list[Any], case: int) -> None:
    _, sent, days, flag = INTERVAL_CASES[case]
    row = results[INTERVAL_ROWS[case]]
    assert (row["days_to_referral"], row["referral_interval_flag"]) == (days, flag)
    assert row["reject_reasons"] == []
    assert row["date_sent_invalid"] is (sent in {"not-a-date", "2024-02-30"})


# ----------------------------------------------------------------------- simple domains
def _verbatim(raw: str | None) -> str | None:
    return raw if raw and raw.strip() else None


TIMELY_CASES: list[tuple[Any, ...]] = [
    ("Yes", True),
    ("No", False),
    ("yes", True),
    ("NO", False),
    (" Yes ", True),
    ("Maybe", None),
    ("Y", None),
    ("true", None),
    ("", None),
    (None, None),
]


@pytest.mark.parametrize(("position", "raw", "expected"), _cases("timely", TIMELY_CASES))
def test_timely_response_is_yes_or_no_only(
    results: list[Any], position: int, raw: str | None, expected: bool | None
) -> None:
    row = results[position]
    assert row["timely_response"] is expected
    assert row["timely_src"] == _verbatim(raw)


STATE_CASES: list[tuple[Any, ...]] = [
    ("NY", "NY", "state"),
    (" ca ", "CA", "state"),
    ("dc", "DC", "dc"),
    ("PR", "PR", "territory"),
    ("GU", "GU", "territory"),
    ("AE", "AE", "military"),
    ("AP", "AP", "military"),
    ("FM", "FM", "other"),
    ("PW", "PW", "other"),
    ("ZZ", None, "invalid"),
    ("New York", None, "invalid"),
    ("UNITED STATES MINOR OUTLYING ISLANDS", None, "invalid"),
    ("", None, "missing"),
    ("None", None, "missing"),
    (None, None, "missing"),
]


@pytest.mark.parametrize(("position", "raw", "state", "category"), _cases("state", STATE_CASES))
def test_state_is_validated_against_the_reference_codes(
    results: list[Any], position: int, raw: str | None, state: str | None, category: str
) -> None:
    row = results[position]
    assert (row["state"], row["state_category"]) == (state, category)
    assert row["state_src"] == _verbatim(raw)


ZIP_CASES: list[tuple[Any, ...]] = [
    ("10001", "full", "100"),
    ("07305", "full", "073"),
    ("750XX", "masked3", "750"),
    ("XXXXX", "masked_all", None),
    (None, "missing", None),
    ("", "missing", None),
    ("3250-", "invalid", None),
    ("89!01", "invalid", None),
    ("*0104", "invalid", None),
    ("1234", "invalid", None),
    ("12345-6789", "invalid", None),
    ("750xx", "invalid", None),
]


@pytest.mark.parametrize(("position", "raw", "quality", "zip3"), _cases("zip_code", ZIP_CASES))
def test_zip_quality(
    results: list[Any], position: int, raw: str | None, quality: str, zip3: str | None
) -> None:
    row = results[position]
    assert (row["zip_quality"], row["zip3"]) == (quality, zip3)
    assert row["zip_code"] == (raw or None)


TAG_CASES: list[tuple[Any, ...]] = [
    (None, False, False),
    ("Older American", True, False),
    ("Servicemember", False, True),
    ("Older American, Servicemember", True, True),
    ("Servicemember, Older American", True, True),
    ("Older Americans", False, False),
]


@pytest.mark.parametrize(("position", "raw", "older", "service"), _cases("tags", TAG_CASES))
def test_tags_are_split_into_flags(
    results: list[Any], position: int, raw: str | None, older: bool, service: bool
) -> None:
    row = results[position]
    assert (row["tags_src"], row["tag_older_american"], row["tag_servicemember"]) == (raw, older, service)


RESPONSE_CASES: list[tuple[Any, ...]] = [
    ("Closed with explanation", "Closed with explanation"),
    ("Closed with monetary relief", "Closed with monetary relief"),
    ("Closed with non-monetary relief", "Closed with non-monetary relief"),
    ("Closed with relief", "Closed (legacy, relief)"),
    ("Closed without relief", "Closed (legacy, no relief)"),
    ("Closed", "Closed (legacy, unspecified)"),
    ("In progress", "In progress"),
    ("Untimely response", "Untimely response"),
    ("closed", "Unknown"),
    ("Something new", "Unknown"),
    (None, "Unknown"),
]


@pytest.mark.parametrize(("position", "raw", "expected"), _cases("company_response", RESPONSE_CASES))
def test_company_response_is_mapped_to_nine_categories(
    results: list[Any], rules: CurationRules, position: int, raw: str | None, expected: str
) -> None:
    row = results[position]
    assert (row["company_response_std"], row["company_response_src"]) == (expected, raw)
    assert expected in rules.company_response_std_values


OPTIONAL_FIELDS = [name for name in SOURCE_FIELDS if name not in {"complaint_id", "date_received", "product"}]
MISSING_VALUES = _register(
    {"submitted_via": None}, {"submitted_via": "Postal mail"}, dict.fromkeys(OPTIONAL_FIELDS)
)


def test_missing_submitted_via_becomes_unknown(results: list[Any]) -> None:
    first, second = results[MISSING_VALUES[0]], results[MISSING_VALUES[1]]
    assert (first["submitted_via"], second["submitted_via"]) == ("Unknown", "Postal mail")


def test_missing_values_never_reject_a_row_that_has_an_id_and_a_date(results: list[Any]) -> None:
    row = results[MISSING_VALUES[2]]
    assert row["reject_reasons"] == []
    assert row["sub_product_std"] == "Unknown"
    assert row["issue_group_std"] == "Unmapped"
    assert row["company"] is None
    assert row["state_category"] == "missing"
    assert row["zip_quality"] == "missing"
    assert row["referral_interval_flag"] == "missing_date"
    assert row["timely_response"] is None
    assert row["submitted_via"] == "Unknown"

"""Date conversion, document building and batch diffing."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone

import bson
import numpy as np
import pytest
from bson.codec_options import CodecOptions
from bson.int64 import Int64

from database.documents import (
    BatchPlan,
    aggregate_document,
    chunked,
    complaint_document,
    document_version,
    find_duplicate_ids,
    ids_to_delete,
    plan_batch,
    to_bson_datetime,
)

pytestmark = pytest.mark.unit


def test_calendar_date_becomes_midnight_utc() -> None:
    assert to_bson_datetime(date(2026, 11, 27)) == datetime(2026, 11, 27, 0, 0, 0, tzinfo=UTC)


def test_none_stays_none() -> None:
    assert to_bson_datetime(None) is None


def test_naive_datetime_is_read_as_utc() -> None:
    assert to_bson_datetime(datetime(2026, 1, 2, 3, 4, 5)) == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


def test_aware_datetime_is_converted_to_utc() -> None:
    beirut = timezone(timedelta(hours=2))
    converted = to_bson_datetime(datetime(2026, 1, 2, 1, 30, tzinfo=beirut))
    assert converted == datetime(2026, 1, 1, 23, 30, tzinfo=UTC)
    assert converted.utcoffset() == timedelta(0)


def test_microseconds_are_truncated_to_bson_precision() -> None:
    converted = to_bson_datetime(datetime(2026, 1, 2, 3, 4, 5, 123999, tzinfo=UTC))
    assert converted.microsecond == 123000


@pytest.mark.parametrize("day", [date(2012, 3, 1), date(2016, 2, 29), date(2026, 12, 31)])
def test_date_survives_a_bson_round_trip_unchanged(day: date) -> None:
    encoded = bson.encode({"date_received": to_bson_datetime(day)})
    decoded = bson.decode(encoded, codec_options=CodecOptions(tz_aware=True, tzinfo=UTC))
    assert decoded["date_received"] == datetime(day.year, day.month, day.day, tzinfo=UTC)


def test_complaint_document_uses_the_complaint_id_as_int64_id() -> None:
    row = {"complaint_id": 1234567, "date_received": date(2020, 5, 17), "state": None, "record_hash": "abc"}
    document = complaint_document(row, "1.0.0")
    assert document["_id"] == 1234567
    assert isinstance(document["_id"], Int64)
    assert isinstance(document["complaint_id"], Int64)
    assert document["date_received"] == datetime(2020, 5, 17, tzinfo=UTC)
    assert document["state"] is None
    assert document["mapping_version"] == "1.0.0"
    assert next(iter(document)) == "_id"


def test_complaint_document_keeps_a_mapping_version_written_by_curation() -> None:
    document = complaint_document({"complaint_id": 1, "mapping_version": "0.9.0"}, "1.0.0")
    assert document["mapping_version"] == "0.9.0"


def test_complaint_document_rejects_a_row_without_identifier() -> None:
    with pytest.raises(ValueError, match="complaint_id"):
        complaint_document({"date_received": date(2020, 1, 1)}, "1.0.0")


def test_aggregate_document_converts_numpy_scalars_and_dates() -> None:
    document = aggregate_document(
        {"complaints": np.int64(7), "rate": np.float64(0.5), "day": date(2020, 1, 1)}
    )
    assert document == {"complaints": 7, "rate": 0.5, "day": datetime(2020, 1, 1, tzinfo=UTC)}
    assert type(document["complaints"]) is int


CURRENT = "1.0.0"


def test_plan_batch_separates_new_changed_and_unchanged_rows() -> None:
    ids = [1, 2, 3, 4]
    versions = [("a", CURRENT), ("b2", CURRENT), ("c", CURRENT), ("d", CURRENT)]
    existing = {1: ("a", CURRENT), 2: ("b", CURRENT), 3: ("c", "0.9.0")}
    plan = plan_batch(ids, versions, existing)
    assert plan.write == [False, True, True, True]
    assert (plan.new, plan.changed, plan.unchanged) == (1, 2, 1)
    assert plan.writes == 3


def test_plan_batch_writes_nothing_when_everything_is_stored() -> None:
    versions = [("a", CURRENT), ("b", CURRENT)]
    plan = plan_batch([1, 2], versions, {1: ("a", CURRENT), 2: ("b", CURRENT)})
    assert plan == BatchPlan(write=[False, False], new=0, changed=0, unchanged=2)
    assert plan.writes == 0


def test_plan_batch_full_refresh_rewrites_stored_rows() -> None:
    versions = [("a", CURRENT), ("b", CURRENT)]
    plan = plan_batch([1, 2], versions, {1: ("a", CURRENT)}, full_refresh=True)
    assert plan.write == [True, True]
    assert (plan.new, plan.changed, plan.unchanged) == (1, 1, 0)


def test_plan_batch_accepts_int64_identifiers_and_rejects_ragged_input() -> None:
    plan = plan_batch([Int64(7)], [("a", CURRENT)], {7: ("a", CURRENT)})
    assert plan.unchanged == 1
    with pytest.raises(ValueError, match="2 identifiers for 1 versions"):
        plan_batch([1, 2], [("a", CURRENT)], {})


def test_plan_batch_treats_a_missing_stored_hash_as_a_change() -> None:
    plan = plan_batch([1], [("a", CURRENT)], {1: (None, None)})
    assert (plan.new, plan.changed) == (0, 1)


def test_document_version_reads_hash_and_mapping_version() -> None:
    assert document_version({"record_hash": "h", "mapping_version": "1.0.0"}) == ("h", "1.0.0")
    assert document_version({}) == (None, None)


def test_ids_to_delete_returns_stored_ids_absent_from_the_curated_set() -> None:
    curated = np.array([5, 1, 3], dtype=np.int64)
    assert ids_to_delete(iter([1, 2, 3, 4, 5, 9]), curated) == [2, 4, 9]
    assert ids_to_delete(iter([]), curated) == []
    assert ids_to_delete(iter([1, 3]), curated) == []


def test_find_duplicate_ids() -> None:
    assert find_duplicate_ids(np.array([3, 1, 3, 2, 1, 1], dtype=np.int64)) == [1, 3]
    assert find_duplicate_ids(np.array([], dtype=np.int64)) == []


def test_chunked_splits_without_losing_items() -> None:
    assert [list(chunk) for chunk in chunked([1, 2, 3, 4, 5], 2)] == [[1, 2], [3, 4], [5]]
    assert list(chunked([], 3)) == []
    with pytest.raises(ValueError, match="positive"):
        list(chunked([1], 0))

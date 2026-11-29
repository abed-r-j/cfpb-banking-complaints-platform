"""Unit tests of the window arithmetic and of the high-water mark."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from itertools import pairwise

import pytest

from config.settings import LakeLayout
from ingestion.incremental import (
    DateWindow,
    ScheduledWindowTooLongError,
    resolve_window,
    scheduled_window,
    split_windows,
)
from ingestion.state import (
    HighWaterMark,
    advance_high_water_mark,
    initial_high_water_mark,
    read_high_water_mark,
    write_high_water_mark,
)
from tests.unit.ingestion.conftest import InMemoryStorage

pytestmark = pytest.mark.unit

LAYOUT = LakeLayout(bucket="cfpb-lake-test", option=2)
NOW = datetime(2026, 11, 28, 18, 0, 0, tzinfo=UTC)


def mark(day: str, complaint_id: int, run: str = "20261128T180000Z-0000aaaa") -> HighWaterMark:
    return HighWaterMark(date.fromisoformat(day), complaint_id, run, NOW)


# ----------------------------------------------------------------- windows


def test_single_day_is_one_window() -> None:
    day = date(2026, 11, 28)

    assert split_windows(day, day, 31) == [DateWindow(day, day)]


def test_range_equal_to_the_limit_is_one_window() -> None:
    windows = split_windows(date(2026, 10, 1), date(2026, 10, 31), 31)

    assert windows == [DateWindow(date(2026, 10, 1), date(2026, 10, 31))]
    assert windows[0].days == 31


def test_one_day_over_the_limit_gives_a_second_one_day_window() -> None:
    windows = split_windows(date(2026, 10, 1), date(2026, 11, 1), 31)

    assert windows == [
        DateWindow(date(2026, 10, 1), date(2026, 10, 31)),
        DateWindow(date(2026, 11, 1), date(2026, 11, 1)),
    ]


@pytest.mark.parametrize("max_days", [1, 2, 7, 31, 90])
def test_windows_cover_every_day_once_with_no_shared_boundary(max_days: int) -> None:
    start, end = date(2026, 8, 29), date(2026, 11, 28)

    windows = split_windows(start, end, max_days)

    assert windows[0].start == start
    assert windows[-1].end == end
    assert all(window.days <= max_days for window in windows)
    assert sum(window.days for window in windows) == (end - start).days + 1
    for previous, following in pairwise(windows):
        assert following.start == previous.end + timedelta(days=1)


def test_windows_cross_a_leap_day() -> None:
    windows = split_windows(date(2024, 2, 27), date(2024, 3, 2), 2)

    assert [(w.start.isoformat(), w.end.isoformat()) for w in windows] == [
        ("2024-02-27", "2024-02-28"),
        ("2024-02-29", "2024-03-01"),
        ("2024-03-02", "2024-03-02"),
    ]


def test_split_windows_rejects_bad_input() -> None:
    with pytest.raises(ValueError, match="after"):
        split_windows(date(2026, 11, 2), date(2026, 11, 1), 31)
    with pytest.raises(ValueError, match="max_days"):
        split_windows(date(2026, 11, 1), date(2026, 11, 2), 0)


def test_date_window_rejects_an_inverted_range() -> None:
    with pytest.raises(ValueError, match="after"):
        DateWindow(date(2026, 11, 2), date(2026, 11, 1))


def test_scheduled_window_goes_back_by_the_overlap_and_ends_today() -> None:
    window = scheduled_window(mark("2026-11-27", 1), date(2026, 11, 28), overlap_days=60)

    assert window == DateWindow(date(2026, 9, 28), date(2026, 11, 28))
    assert window.days == 62


def test_scheduled_window_never_starts_after_today() -> None:
    window = scheduled_window(mark("2026-12-05", 1), date(2026, 11, 28), overlap_days=0)

    assert window == DateWindow(date(2026, 11, 28), date(2026, 11, 28))


def test_manual_bounds_override_the_schedule_and_must_come_together() -> None:
    today = date(2026, 11, 28)

    manual = resolve_window(date(2026, 11, 20), date(2026, 11, 22), mark("2026-11-27", 1), today, 60)

    assert manual == DateWindow(date(2026, 11, 20), date(2026, 11, 22))
    with pytest.raises(ValueError, match="together"):
        resolve_window(date(2026, 11, 20), None, mark("2026-11-27", 1), today, 60)


# ----------------------------------------------------------------- high-water mark


def test_mark_round_trips_through_the_lake_in_the_contract_format(storage: InMemoryStorage) -> None:
    assert read_high_water_mark(storage, LAYOUT) is None

    write_high_water_mark(storage, LAYOUT, mark("2026-11-27", 31000001))

    assert storage.get_json("state/cfpb_api/high_water_mark.json") == {
        "date_received": "2026-11-27",
        "complaint_id": 31000001,
        "updated_by_run": "20261128T180000Z-0000aaaa",
        "updated_at": "2026-11-28T18:00:00+00:00",
    }
    assert read_high_water_mark(storage, LAYOUT) == mark("2026-11-27", 31000001)


def test_mark_advances_to_a_later_date_or_a_greater_id_on_the_same_date(storage: InMemoryStorage) -> None:
    write_high_water_mark(storage, LAYOUT, mark("2026-11-20", 500))

    assert advance_high_water_mark(storage, LAYOUT, mark("2026-11-20", 501)).complaint_id == 501
    assert advance_high_water_mark(storage, LAYOUT, mark("2026-11-21", 7)).position == (date(2026, 11, 21), 7)
    assert read_high_water_mark(storage, LAYOUT) == mark("2026-11-21", 7)


@pytest.mark.parametrize(
    ("day", "complaint_id"), [("2026-11-19", 999), ("2026-11-20", 499), ("2026-11-20", 500)]
)
def test_mark_never_moves_backwards(storage: InMemoryStorage, day: str, complaint_id: int) -> None:
    stored = mark("2026-11-20", 500, run="20261120T000000Z-11111111")
    write_high_water_mark(storage, LAYOUT, stored)

    kept = advance_high_water_mark(storage, LAYOUT, mark(day, complaint_id))

    assert kept == stored
    assert read_high_water_mark(storage, LAYOUT) == stored


def test_first_mark_is_stored_when_none_exists(storage: InMemoryStorage) -> None:
    assert advance_high_water_mark(storage, LAYOUT, mark("2026-11-20", 1)) == mark("2026-11-20", 1)


def test_malformed_mark_is_an_error_not_a_silent_reset(storage: InMemoryStorage) -> None:
    storage.put_json(LAYOUT.high_water_mark(), {"date_received": "28/11/2026"})

    with pytest.raises((KeyError, ValueError)):
        read_high_water_mark(storage, LAYOUT)


def test_initial_mark_is_the_day_before_the_archive_last_modified() -> None:
    manifest = {
        "run_id": "r1",
        "last_modified": "Sat, 28 Nov 2026 10:17:55 GMT",
        "member_modified": "2020-01-01T00:00:00",
    }

    initial = initial_high_water_mark(manifest, NOW)

    assert initial.date_received == date(2026, 11, 27)
    assert initial.complaint_id == 0
    assert initial.updated_by_run == "initial:full_load_last_modified:r1"


def test_initial_mark_falls_back_to_the_member_build_time() -> None:
    manifest = {"run_id": "r1", "last_modified": None, "member_modified": "2026-11-25T10:16:02"}

    initial = initial_high_water_mark(manifest, NOW)

    assert initial.date_received == date(2026, 11, 24)
    assert initial.updated_by_run == "initial:full_load_member_modified:r1"


def test_initial_mark_without_any_full_load_is_yesterday() -> None:
    initial = initial_high_water_mark(None, NOW)

    assert initial.date_received == date(2026, 11, 27)
    assert initial.updated_by_run == "initial:no_full_load"


# ----------------------------------------------------------------- bounds added after the review


def test_scheduled_window_is_bounded() -> None:
    today = date(2026, 11, 28)
    recent = mark("2026-11-27", 1)

    assert scheduled_window(recent, today, 60, max_days=180) == DateWindow(date(2026, 9, 28), today)
    assert scheduled_window(mark("2026-08-01", 1), today, 60, max_days=180).days == 180
    with pytest.raises(ScheduledWindowTooLongError, match="spans 181 days"):
        scheduled_window(mark("2026-07-31", 1), today, 60, max_days=180)
    assert scheduled_window(mark("2020-01-01", 1), today, 60).days > 180, "no limit unless one is given"
    assert resolve_window(date(2011, 1, 1), date(2011, 12, 31), recent, today, 60, 180).days == 365


def test_candidate_not_later_than_the_floor_is_not_stored_on_an_empty_lake() -> None:
    storage = InMemoryStorage()
    floor = mark("2026-11-27", 0, run="initial:full_load_last_modified:x")

    assert advance_high_water_mark(storage, LAYOUT, mark("2025-01-07", 5), floor=floor) is None
    assert read_high_water_mark(storage, LAYOUT) is None

    later = mark("2026-11-27", 31000004)
    assert advance_high_water_mark(storage, LAYOUT, later, floor=floor) == later
    assert read_high_water_mark(storage, LAYOUT) == later
    assert advance_high_water_mark(storage, LAYOUT, mark("2026-11-20", 9), floor=floor) == later

"""Unit tests for the committed sample, the fixtures and the sampling helpers."""

from __future__ import annotations

import csv
import io
import zipfile
from pathlib import Path
from typing import Any

import pytest

from config.settings import ARCHIVE_MEMBER_NAME, in_scope_products
from scripts.make_sample import (
    BottomK,
    LineRecorder,
    has_negative_interval,
    is_iso_day,
    row_score,
    zip_quality,
)

pytestmark = pytest.mark.unit


def _read_rows(path: Path) -> list[list[str]]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.reader(handle))


def test_sample_has_the_source_header_and_the_manifest_counts(
    sample_csv_path: Path, sample_manifest: dict[str, Any], source_csv_header: tuple[str, ...]
) -> None:
    header, *rows = _read_rows(sample_csv_path)
    assert tuple(header) == source_csv_header
    assert all(len(row) == len(source_csv_header) for row in rows)
    in_scope = [row for row in rows if row[1] in in_scope_products()]
    assert len(rows) == sample_manifest["total_rows"]
    assert len(in_scope) == sample_manifest["in_scope_rows"]
    assert len(rows) - len(in_scope) == sample_manifest["out_of_scope_rows"]
    assert len({row[14] for row in rows}) == len(rows)


def test_sample_covers_the_required_cases(sample_csv_path: Path, sample_manifest: dict[str, Any]) -> None:
    rows = [row for row in _read_rows(sample_csv_path)[1:] if row[1] in in_scope_products()]
    years_by_product: dict[str, set[str]] = {}
    for row in rows:
        years_by_product.setdefault(row[1], set()).add(row[0][:4])
    assert years_by_product["Bank account or service"] == {str(year) for year in range(2012, 2018)}
    assert years_by_product["Checking or savings account"] == {str(year) for year in range(2017, 2027)}
    special = sample_manifest["special_cases"]
    for case in (
        "anomalous_credit_reporting_issue",
        "legacy_ambiguous_sub_product",
        "missing_state",
        "missing_zip",
        "not_timely",
        "in_progress",
        "negative_referral_interval",
    ):
        assert special[case] > 0, case
    assert {"masked3", "masked_all", "full", "missing"} <= set(sample_manifest["in_scope_zip_quality"])
    assert {"PR", "GU", "AE", "AP", "AA", "FM"} <= set(sample_manifest["in_scope_non_state_codes"])
    assert sample_manifest["out_of_scope_rows"] >= 400


def test_sample_zip_holds_the_same_bytes_under_the_archive_member_name(
    sample_csv_path: Path, sample_zip_path: Path
) -> None:
    with zipfile.ZipFile(sample_zip_path) as bundle:
        assert bundle.namelist() == [ARCHIVE_MEMBER_NAME]
        assert bundle.read(ARCHIVE_MEMBER_NAME) == sample_csv_path.read_bytes()


def test_bad_records_fixture_matches_its_expected_outcome(
    bad_records_path: Path, bad_records_expected: dict[str, Any], source_csv_header: tuple[str, ...]
) -> None:
    header, *rows = _read_rows(bad_records_path)
    assert tuple(header) == source_csv_header
    assert all(len(row) == 15 for row in rows)
    assert len(rows) == bad_records_expected["data_rows"]
    in_scope = [row for row in rows if row[1] in in_scope_products()]
    assert len(in_scope) == bad_records_expected["in_scope_rows"]
    assert len(rows) - len(in_scope) == bad_records_expected["out_of_scope_rows"]
    expected = bad_records_expected
    assert (
        expected["in_scope_rows"]
        - expected["rejected_rows"]
        - expected["exact_duplicates_removed"]
        - expected["conflicting_duplicates_removed"]
        == expected["curated_rows"]
        == len(expected["curated_complaint_ids"])
    )
    assert len(expected["rejected"]) == expected["rejected_rows"]


def test_api_page_fixture_is_a_real_page(api_page_sample: dict[str, Any]) -> None:
    hits = api_page_sample["hits"]["hits"]
    assert len(hits) == 5
    assert api_page_sample["hits"]["total"]["value"] > len(hits)
    assert api_page_sample["_meta"]["license"] == "CC0"
    expected_keys = {
        "complaint_id",
        "date_received",
        "date_sent_to_company",
        "product",
        "sub_product",
        "issue",
        "sub_issue",
        "company",
        "company_public_response",
        "company_response",
        "state",
        "zip_code",
        "tags",
        "submitted_via",
        "timely",
    }
    for hit in hits:
        assert set(hit["_source"]) == expected_keys
        assert hit["_source"]["product"] == "Checking or savings account"
        assert hit["_id"] == hit["_source"]["complaint_id"]
        assert len(hit["sort"]) == 2
    received = [hit["_source"]["date_received"] for hit in hits]
    assert received == sorted(received)
    assert all("2019-06-03" <= value[:10] <= "2019-06-05" for value in received)


def test_api_empty_fixture_has_no_hits(api_empty_response: dict[str, Any]) -> None:
    assert api_empty_response["hits"]["total"]["value"] == 0
    assert api_empty_response["hits"]["hits"] == []
    assert "_meta" in api_empty_response


@pytest.mark.parametrize(
    ("value", "expected"),
    [("10001", "full"), ("07305", "full"), ("902XX", "masked3"), ("XXXXX", "masked_all"), ("", "missing")]
    + [(value, "invalid") for value in ("1234", "9021X", "ABCDE", "123456", "12 45")],
)
def test_zip_quality(value: str, expected: str) -> None:
    assert zip_quality(value) == expected


def test_is_iso_day_and_negative_interval() -> None:
    assert is_iso_day("2026-11-28")
    assert not is_iso_day("2026-11-2")
    assert not is_iso_day("28/11/2026")
    row = [""] * 15
    row[0], row[11] = "2024-05-10", "2024-05-01"
    assert has_negative_interval(row)
    row[11] = "2024-05-10"
    assert not has_negative_interval(row)
    row[11] = ""
    assert not has_negative_interval(row)


def test_row_score_is_deterministic_and_seed_dependent() -> None:
    assert row_score(1, "123") == row_score(1, "123")
    assert row_score(1, "123") != row_score(2, "123")
    assert row_score(1, "123") != row_score(1, "124")


def test_bottom_k_keeps_the_smallest_scores_in_any_order() -> None:
    scores = {row: row_score(7, str(row)) for row in range(1, 501)}
    expected = set(sorted(scores, key=scores.__getitem__)[:10])
    for order in (sorted(scores), sorted(scores, reverse=True)):
        reservoir = BottomK(10)
        accepted = {row for row in order if reservoir.offer(scores[row], row)}
        assert set(reservoir.row_numbers()) == expected
        assert expected <= accepted


def test_line_recorder_returns_the_raw_text_of_each_record() -> None:
    text = 'a,b\n1,"x, y"\n2,"line one\nline two"\n'
    recorder = LineRecorder(io.StringIO(text, newline=""))
    reader = csv.reader(recorder)
    records = []
    for row in reader:
        records.append((row, *recorder.take()))
    assert records == [
        (["a", "b"], "a,b\n", 1),
        (["1", "x, y"], '1,"x, y"\n', 1),
        (["2", "line one\nline two"], '2,"line one\nline two"\n', 2),
    ]
    assert "".join(raw for _, raw, _ in records) == text

"""Deduplication rule, curated projection and the four aggregates."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.aggregates import (
    AGG_COMPANY_MONTHLY,
    AGG_ISSUE_MONTHLY,
    AGG_MONTHLY_CUBE,
    AGG_STATE_SUMMARY,
    aggregate_builders,
    response_measure_name,
)
from processing.quality_metrics import (
    collect_consistency,
    collect_curated_metrics,
    collect_duplicates,
    collect_rejections,
    collect_validity_flags,
)
from processing.reference import CurationRules, PopulationRow
from processing.schemas import CURATED_COLUMNS
from processing.transforms import apply_curation_rules, deduplicate, is_rejected, select_curated

pytestmark = pytest.mark.unit

AS_OF = datetime(2026, 11, 28, tzinfo=UTC).date()
OLD, NEW = datetime(2026, 11, 20, 8, 0, tzinfo=UTC), datetime(2026, 11, 28, 10, 0, tzinfo=UTC)
CSV, API = "full_csv", "api"
OPEN, CLOSED = "In progress", "Closed with explanation"


def _version(complaint_id: int, system: str, at: datetime, response: str, obj: str) -> dict[str, Any]:
    return {
        "complaint_id": str(complaint_id),
        "source_system": system,
        "ingested_at": at,
        "company_response": response,
        "source_object": obj,
    }


VERSIONS: list[dict[str, Any]] = [
    # 1: the same content twice from the same source -> one exact duplicate.
    _version(1, CSV, NEW, CLOSED, "a"),
    _version(1, CSV, NEW, CLOSED, "a"),
    # 2: different content, same time and source -> the greatest record_hash wins.
    _version(2, CSV, NEW, OPEN, "a"),
    _version(2, CSV, NEW, CLOSED, "a"),
    # 3: the API fetched the record after the archive -> the API version wins.
    _version(3, CSV, OLD, OPEN, "a"),
    _version(3, API, NEW, CLOSED, "b"),
    # 4: the archive is newer than the API run -> the archive wins (time beats source).
    _version(4, CSV, NEW, CLOSED, "a"),
    _version(4, API, OLD, OPEN, "b"),
    # 5: same time, different content -> api beats full_csv.
    _version(5, CSV, NEW, CLOSED, "a"),
    _version(5, API, NEW, OPEN, "b"),
    # 6: same time, same content in both sources -> api kept, the other is an exact duplicate.
    _version(6, CSV, NEW, CLOSED, "a"),
    _version(6, API, NEW, CLOSED, "b"),
    # 7: two identical old versions and a newer different one -> two conflicting duplicates.
    _version(7, API, OLD, OPEN, "b"),
    _version(7, CSV, OLD, OPEN, "a"),
    _version(7, API, NEW, CLOSED, "c"),
    # 8: newest, an identical older copy and a different oldest -> one exact, one conflicting.
    _version(8, API, NEW, CLOSED, "c"),
    _version(8, CSV, OLD, CLOSED, "a"),
    _version(8, API, datetime(2026, 11, 1, tzinfo=UTC), OPEN, "b"),
    # 9: a single version.
    _version(9, CSV, NEW, CLOSED, "a"),
]


@pytest.fixture(scope="module")
def deduplicated(make_source: Callable[..., DataFrame], rules: CurationRules) -> DataFrame:
    frame = deduplicate(apply_curation_rules(make_source(*VERSIONS), rules, as_of=AS_OF))
    return frame.cache()


@pytest.fixture(scope="module")
def versions(deduplicated: DataFrame) -> dict[int, list[Any]]:
    grouped: dict[int, list[Any]] = {}
    for row in deduplicated.collect():
        grouped.setdefault(row["complaint_id"], []).append(row)
    return grouped


def _kept(rows: list[Any]) -> Any:
    (kept,) = [row for row in rows if row["dedup_status"] == "kept"]
    return kept


def _statuses(rows: list[Any]) -> list[str]:
    return sorted(row["dedup_status"] for row in rows)


def test_exactly_one_version_is_kept_per_complaint(versions: dict[int, list[Any]]) -> None:
    assert sorted(versions) == list(range(1, 10))
    assert all(_statuses(rows).count("kept") == 1 for rows in versions.values())
    assert all(row["versions"] == len(rows) for rows in versions.values() for row in rows)


def test_exact_duplicate_is_counted_as_exact(versions: dict[int, list[Any]]) -> None:
    assert _statuses(versions[1]) == ["exact_duplicate", "kept"]


def test_conflict_with_full_tie_is_broken_by_the_greatest_hash(versions: dict[int, list[Any]]) -> None:
    assert _statuses(versions[2]) == ["conflicting_duplicate", "kept"]
    assert _kept(versions[2])["record_hash"] == max(row["record_hash"] for row in versions[2])


def test_latest_ingestion_wins_whatever_the_source(versions: dict[int, list[Any]]) -> None:
    assert (_kept(versions[3])["source_system"], _kept(versions[3])["company_response_src"]) == (API, CLOSED)
    assert (_kept(versions[4])["source_system"], _kept(versions[4])["company_response_src"]) == (CSV, CLOSED)
    assert _statuses(versions[3]) == _statuses(versions[4]) == ["conflicting_duplicate", "kept"]


def test_api_wins_over_csv_on_the_same_ingestion_time(versions: dict[int, list[Any]]) -> None:
    assert (_kept(versions[5])["source_system"], _kept(versions[5])["company_response_src"]) == (API, OPEN)
    assert _statuses(versions[5]) == ["conflicting_duplicate", "kept"]
    assert _kept(versions[6])["source_system"] == API
    assert _statuses(versions[6]) == ["exact_duplicate", "kept"]


def test_duplicates_are_classified_against_the_kept_version(versions: dict[int, list[Any]]) -> None:
    assert _statuses(versions[7]) == ["conflicting_duplicate", "conflicting_duplicate", "kept"]
    assert _kept(versions[7])["source_object"] == "c"
    assert _statuses(versions[8]) == ["conflicting_duplicate", "exact_duplicate", "kept"]
    assert _statuses(versions[9]) == ["kept"]


def test_duplicate_metrics_count_exact_and_conflicting_separately(deduplicated: DataFrame) -> None:
    metrics = collect_duplicates(deduplicated)
    assert metrics["exact_duplicates_removed"] == 3
    assert metrics["conflicting_duplicates_removed"] == 7
    assert metrics["complaint_ids_with_several_versions"] == 8
    assert metrics["conflicting_versions_by_differing_field"] == {"company_response": 7}
    assert deduplicated.count() - 3 - 7 == 9


def test_deduplication_is_deterministic_under_reordering(
    make_source: Callable[..., DataFrame], rules: CurationRules, versions: dict[int, list[Any]]
) -> None:
    reordered = deduplicate(apply_curation_rules(make_source(*reversed(VERSIONS)), rules, as_of=AS_OF))
    kept = {row["complaint_id"]: row for row in reordered.where(F.col("dedup_status") == "kept").collect()}
    for complaint_id, rows in versions.items():
        expected = _kept(rows)
        assert kept[complaint_id]["record_hash"] == expected["record_hash"]
        assert kept[complaint_id]["source_system"] == expected["source_system"]


def test_conflict_in_a_field_the_rules_overwrite_is_reported_under_that_field(
    make_source: Callable[..., DataFrame], rules: CurationRules
) -> None:
    """Versions are compared on the hashed text, not on the validated value.

    ``ca`` and ``CA`` both validate to ``CA``, a missing channel becomes
    ``Unknown`` and an unparseable date becomes null: compared after the rules,
    these conflicting versions would show no differing field at all.
    """
    frame = make_source(
        {"complaint_id": "30", "ingested_at": OLD, "state": "ca", "source_object": "a"},
        {"complaint_id": "30", "ingested_at": NEW, "state": "CA", "source_object": "b"},
        {"complaint_id": "31", "ingested_at": OLD, "submitted_via": None, "source_object": "a"},
        {
            "complaint_id": "31",
            "ingested_at": NEW,
            "submitted_via": rules.unknown_submitted_via,
            "source_object": "b",
        },
        {
            "complaint_id": "32",
            "ingested_at": OLD,
            "date_sent_to_company": "not-a-date",
            "source_object": "a",
        },
        {"complaint_id": "32", "ingested_at": NEW, "date_sent_to_company": None, "source_object": "b"},
    )
    metrics = collect_duplicates(deduplicate(apply_curation_rules(frame, rules, as_of=AS_OF)))
    assert metrics["conflicting_duplicates_removed"] == 3
    assert metrics["conflicting_versions_by_differing_field"] == {
        "state": 1,
        "submitted_via": 1,
        "date_sent_to_company": 1,
    }


def test_rejected_versions_never_compete(make_source: Callable[..., DataFrame], rules: CurationRules) -> None:
    frame = make_source(
        {"complaint_id": "20", "ingested_at": OLD, "source_object": "valid"},
        {"complaint_id": "20", "ingested_at": NEW, "date_received": "2099-01-01", "source_object": "future"},
        {
            "complaint_id": "21",
            "ingested_at": NEW,
            "date_received": "garbage",
            "source_object": "only-version",
        },
        {"complaint_id": None, "source_object": "no-id-1"},
        {"complaint_id": None, "source_object": "no-id-2"},
    )
    rows = {
        row["source_object"]: row
        for row in deduplicate(apply_curation_rules(frame, rules, as_of=AS_OF)).collect()
    }
    assert {name: row["dedup_status"] for name, row in rows.items()} == {
        "valid": "kept",
        "future": "rejected",
        "only-version": "rejected",
        "no-id-1": "rejected",
        "no-id-2": "rejected",
    }
    assert (rows["valid"]["versions"], rows["future"]["versions"], rows["only-version"]["versions"]) == (
        1,
        1,
        0,
    )


# -------------------------------------------------------------------------- aggregates
def _complaint(received: str, sent: str | None = "same day", **fields: Any) -> dict[str, Any]:
    """A complaint received on ``received`` and, unless told otherwise, referred the same day."""
    return {
        "date_received": received,
        "date_sent_to_company": received if sent == "same day" else sent,
        **fields,
    }


CURATED_INPUT: list[dict[str, Any]] = [
    _complaint("2024-03-04", "2024-03-06", state="NY", timely="Yes", tags="Older American"),
    _complaint("2024-03-20", "2024-03-21", state="NY", timely="No", tags="Older American, Servicemember"),
    _complaint("2024-03-21", "2024-03-11", state="NY", timely="Maybe"),
    _complaint("2024-03-22", None, state="NY", timely="Yes", company_response="In progress"),
    _complaint("2024-04-02", state="CA", company="OTHER BANK", issue="Opening an account", sub_issue=None),
    _complaint("2026-02-02", state="CA", company="OTHER BANK"),
    _complaint("2026-02-03", state="PR"),
    _complaint("2026-02-04", state="GU"),
    _complaint("2026-02-05", state=None),
    _complaint("2026-02-06", state="ZZ"),
    _complaint(
        "2012-03-01",
        state="CA",
        product="Bank account or service",
        sub_product="Checking account",
        issue="Deposits and withdrawals",
        sub_issue=None,
        company_response="Closed with relief",
    ),
    _complaint("not-a-date", state="CA"),
]
POPULATION = (
    PopulationRow("NY", 2024, 20_000_000),
    PopulationRow("NY", 2025, 20_100_000),
    PopulationRow("CA", 2012, 38_000_000),
    PopulationRow("CA", 2024, 39_000_000),
    PopulationRow("CA", 2025, 40_000_000),
    PopulationRow("PR", 2012, 3_600_000),
    PopulationRow("PR", 2025, 3_200_000),
)
CURATED_AT = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def enriched(make_source: Callable[..., DataFrame], rules: CurationRules) -> DataFrame:
    ruled = apply_curation_rules(make_source(*CURATED_INPUT), rules, as_of=AS_OF)
    return deduplicate(ruled.where(~is_rejected())).where(F.col("dedup_status") == "kept").cache()


@pytest.fixture(scope="module")
def curated(enriched: DataFrame) -> DataFrame:
    return select_curated(
        enriched, curation_run_id="20261128T120000Z-aaaaaaaa", curated_at=CURATED_AT
    ).cache()


@pytest.fixture(scope="module")
def aggregates(curated: DataFrame, rules: CurationRules) -> dict[str, list[Any]]:
    builders = aggregate_builders(rules.company_response_std_values, POPULATION)
    return {name: build(curated).collect() for name, build in builders.items()}


def test_curated_projection_has_the_contract_columns_and_stamps(curated: DataFrame) -> None:
    assert tuple(curated.columns) == CURATED_COLUMNS
    rows = curated.collect()
    assert len(rows) == 11
    assert {row["curation_run_id"] for row in rows} == {"20261128T120000Z-aaaaaaaa"}
    assert {row["curated_at"].replace(tzinfo=UTC) for row in rows} == {CURATED_AT}
    assert all(len(row["record_hash"]) == 64 for row in rows)


def test_every_aggregate_sums_back_to_the_curated_row_count(
    aggregates: dict[str, list[Any]], curated: DataFrame
) -> None:
    assert set(aggregates) == {AGG_MONTHLY_CUBE, AGG_ISSUE_MONTHLY, AGG_COMPANY_MONTHLY, AGG_STATE_SUMMARY}
    total = curated.count()
    assert {
        name: sum(row["complaints"] for row in rows) for name, rows in aggregates.items()
    } == dict.fromkeys(aggregates, total)


def test_monthly_cube_measures(aggregates: dict[str, list[Any]]) -> None:
    cube = aggregates[AGG_MONTHLY_CUBE]
    assert set(cube[0].asDict()) == {
        "year_month",
        "sub_product_std",
        "state",
        "submitted_via",
        "issue_group_std",
        "company_response_std",
        "complaints",
        "timely_yes",
        "timely_no",
        "timely_invalid",
        "interval_n",
        "interval_sum_days",
        "interval_negative",
        "interval_missing",
        "tag_older_american",
        "tag_servicemember",
    }
    march = [row for row in cube if row["year_month"] == "2024-03" and row["state"] == "NY"]
    closed = next(row for row in march if row["company_response_std"] == "Closed with explanation")
    assert (closed["complaints"], closed["timely_yes"], closed["timely_no"], closed["timely_invalid"]) == (
        3,
        1,
        1,
        1,
    )
    assert (closed["interval_n"], closed["interval_sum_days"], closed["interval_negative"]) == (2, 3, 1)
    assert (closed["tag_older_american"], closed["tag_servicemember"]) == (2, 1)
    in_progress = next(row for row in march if row["company_response_std"] == "In progress")
    assert (in_progress["complaints"], in_progress["interval_n"], in_progress["interval_missing"]) == (
        1,
        0,
        1,
    )
    for row in cube:
        assert row["interval_n"] + row["interval_negative"] + row["interval_missing"] == row["complaints"]
        assert row["timely_yes"] + row["timely_no"] + row["timely_invalid"] == row["complaints"]


def test_issue_monthly_keeps_source_labels_and_null_sub_issues(aggregates: dict[str, list[Any]]) -> None:
    rows = {
        (r["year_month"], r["taxonomy_era"], r["issue_src"], r["sub_issue_src"]): r["complaints"]
        for r in aggregates[AGG_ISSUE_MONTHLY]
    }
    assert rows[("2024-03", "current", "Managing an account", "Deposits and withdrawals")] == 4
    assert rows[("2024-04", "current", "Opening an account", None)] == 1
    assert rows[("2012-03", "legacy_pre_2017-04", "Deposits and withdrawals", None)] == 1


def test_company_monthly_has_one_measure_per_response_category(
    aggregates: dict[str, list[Any]], rules: CurationRules
) -> None:
    measures = [response_measure_name(value) for value in rules.company_response_std_values]
    assert measures[:2] == ["response_closed_with_explanation", "response_closed_with_monetary_relief"]
    assert "response_closed_legacy_no_relief" in measures
    rows = aggregates[AGG_COMPANY_MONTHLY]
    assert all(sum(row[name] for name in measures) == row["complaints"] for row in rows)
    march = next(r for r in rows if r["year_month"] == "2024-03" and r["company"] == "EXAMPLE BANK, N.A.")
    assert (
        march["complaints"],
        march["response_in_progress"],
        march["response_closed_with_explanation"],
    ) == (4, 1, 3)
    legacy = next(r for r in rows if r["year_month"] == "2012-03")
    assert legacy["response_closed_legacy_relief"] == 1


def test_state_summary_rates_and_population_years(aggregates: dict[str, list[Any]]) -> None:
    rows = {(row["state"], row["year"]): row for row in aggregates[AGG_STATE_SUMMARY]}
    new_york = rows[("NY", 2024)]
    assert (new_york["complaints"], new_york["population"], new_york["population_year"]) == (
        4,
        20_000_000,
        2024,
    )
    assert new_york["complaints_per_100k"] == pytest.approx(0.02)
    california = rows[("CA", 2026)]
    assert (california["population"], california["population_year"]) == (40_000_000, 2025)
    assert california["complaints_per_100k"] == pytest.approx(0.0025)
    assert rows[("CA", 2012)]["population"] == 38_000_000
    assert (rows[("PR", 2026)]["population"], rows[("PR", 2026)]["population_year"]) == (3_200_000, 2025)
    guam = rows[("GU", 2026)]
    assert (guam["complaints"], guam["population"], guam["complaints_per_100k"]) == (1, None, None)
    assert (rows[(None, 2026)]["complaints"], rows[(None, 2026)]["population"]) == (2, None)


# --------------------------------------------------------------------- quality metrics
def test_curated_metrics_feed_the_report(enriched: DataFrame, rules: CurationRules) -> None:
    metrics = collect_curated_metrics(enriched, rules)
    assert metrics["curated_rows"] == metrics["distinct_complaint_ids"] == 11
    assert (metrics["null_complaint_id"], metrics["null_date_received"]) == (0, 0)
    assert (metrics["state_missing"], metrics["timely_invalid"], metrics["negative_intervals"]) == (1, 1, 1)
    assert metrics["earliest_date_received"].isoformat() == "2012-03-01"
    assert metrics["latest_date_received"].isoformat() == "2026-02-06"
    assert metrics["completeness"]["sub_issue_src"] == {"null_count": 1, "not_applicable": 1}
    assert metrics["completeness"]["date_sent_to_company"]["null_count"] == 1
    assert metrics["rows_by_taxonomy_era"] == {"current": 10, "legacy_pre_2017-04": 1}


def test_validity_flags_come_with_examples(enriched: DataFrame) -> None:
    flags = collect_validity_flags(enriched, max_examples=5)
    assert flags["negative_referral_interval"]["count"] == 1
    assert flags["negative_referral_interval"]["examples"][0]["days_to_referral"] == "-10"
    assert flags["invalid_state"] == {
        "count": 1,
        "examples": [{"complaint_id": "9000000109", "state_src": "ZZ"}],
    }
    assert flags["invalid_timely_response"]["examples"] == [
        {"complaint_id": "9000000102", "timely_src": "Maybe"}
    ]
    assert flags["missing_date_sent_to_company"]["count"] == 1
    assert flags["invalid_zip_code"] == {"count": 0, "examples": []}


def test_rejections_and_consistency_metrics(
    make_source: Callable[..., DataFrame], rules: CurationRules, enriched: DataFrame
) -> None:
    ruled = apply_curation_rules(make_source(*CURATED_INPUT), rules, as_of=AS_OF)
    rejections = collect_rejections(ruled.where(is_rejected()), rules, max_examples=5)
    assert rejections["rejected_rows"] == 1
    unparseable = rejections["by_reason"]["unparseable_date_received"]
    assert unparseable["count"] == 1
    assert unparseable["examples"][0]["date_received_raw"] == "not-a-date"
    assert rejections["by_reason"]["missing_complaint_id"] == {
        "description": "missing complaint_id",
        "count": 0,
        "examples": [],
    }
    consistency = collect_consistency(enriched)
    assert consistency["unmapped_label_combinations"] == 0
    assert consistency["taxonomy_anomaly_rows"] == 0

"""The named queries and the index benchmark on a loaded scratch database."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any

import pytest
from pymongo.database import Database

from database.benchmark_indexes import PHASE_WITH, PHASE_WITHOUT, run_benchmark, write_report
from database.client import AGGREGATE_COLLECTIONS, COMPLAINTS
from database.indexes import INDEX_SPECS
from database.lake import Lake
from database.load import run
from database.queries import (
    COMPANY_SHARE_CAVEAT,
    EXAMPLE_PARAMETERS,
    QUERIES,
    render_examples,
    run_query,
    to_json,
)
from tests.unit.database.curated_fixture import POPULATION

pytestmark = pytest.mark.integration


@pytest.fixture
def loaded(db: Database[dict[str, Any]], lake: Lake) -> Database[dict[str, Any]]:
    """The scratch database after one load of the synthetic curated dataset."""
    run(db=db, lake=lake)
    return db


@pytest.mark.parametrize("name", sorted(QUERIES))
def test_every_named_query_runs_on_the_server(loaded, name: str) -> None:
    parameters = {"year": 2016} if name == "state_complaints_per_100k" else {}
    documents = run_query(loaded, name, **parameters)
    assert documents, f"{name} returned nothing"
    json.loads(to_json(documents))


def test_monthly_trend_matches_a_recomputation_with_year_over_year(loaded, rows) -> None:
    per_month = Counter(row["year_month"] for row in rows)
    trend = run_query(loaded, "monthly_trend_yoy")
    assert [entry["year_month"] for entry in trend] == sorted(per_month)
    for entry in trend:
        year, month = entry["year_month"].split("-")
        previous = per_month.get(f"{int(year) - 1:04d}-{month}")
        assert entry["complaints"] == per_month[entry["year_month"]]
        assert entry["complaints_previous_year"] == previous
        if previous:
            expected = round((entry["complaints"] - previous) / previous, 4)
            assert entry["yoy_change"] == pytest.approx(expected, abs=1e-4)
        else:
            assert entry["yoy_change"] is None

    bounded = run_query(loaded, "monthly_trend_yoy", date_from="2017-01", date_to="2017-12")
    assert [entry["year_month"] for entry in bounded] == [f"2017-{month:02d}" for month in range(1, 13)]
    assert all(
        entry["complaints_previous_year"] == per_month[f"2016-{entry['year_month'][5:]}"] for entry in bounded
    )


def test_timely_rate_is_yes_over_yes_plus_no(loaded, rows) -> None:
    by_year = {entry["year"]: entry for entry in run_query(loaded, "timely_response_rate")}
    for year in sorted({row["year"] for row in rows}):
        members = [row for row in rows if row["year"] == year]
        yes = sum(1 for row in members if row["timely_response"] is True)
        no = sum(1 for row in members if row["timely_response"] is False)
        invalid = sum(1 for row in members if row["timely_response"] is None)
        entry = by_year[year]
        assert (entry["timely_yes"], entry["timely_no"], entry["timely_invalid"]) == (yes, no, invalid)
        assert entry["complaints"] == yes + no + invalid
        assert entry["timely_rate"] == pytest.approx(round(yes / (yes + no), 4))
    assert sum(entry["timely_invalid"] for entry in by_year.values()) > 0


def test_issue_mix_shares_sum_to_one_per_sub_product(loaded, rows) -> None:
    mix = run_query(loaded, "issue_mix_by_sub_product")
    totals: Counter[str] = Counter()
    for entry in mix:
        totals[entry["sub_product_std"]] += entry["complaints"]
        assert entry["share_of_sub_product"] == pytest.approx(
            entry["complaints"] / entry["sub_product_complaints"], abs=1e-4
        )
    assert totals == Counter(row["sub_product_std"] for row in rows)


def test_sub_issue_breakdown_never_mixes_eras(loaded, rows) -> None:
    legacy = run_query(loaded, "sub_issue_breakdown", taxonomy_era="legacy_pre_2017-04")
    assert {entry["sub_issue_src"] for entry in legacy} == {None}
    assert sum(entry["complaints"] for entry in legacy) == sum(
        1 for row in rows if row["taxonomy_era"] == "legacy_pre_2017-04"
    )
    current = run_query(loaded, "sub_issue_breakdown", taxonomy_era="current", top=3)
    assert len(current) == 3
    assert current == sorted(current, key=lambda entry: -entry["complaints"])


def test_response_distribution_shares_are_within_an_era(loaded, rows) -> None:
    distribution = run_query(loaded, "response_distribution_by_era")
    for era in ("legacy_pre_2017-04", "current"):
        entries = [entry for entry in distribution if entry["taxonomy_era"] == era]
        assert sum(entry["complaints"] for entry in entries) == sum(
            1 for row in rows if row["taxonomy_era"] == era
        )
        assert sum(entry["share_of_era"] for entry in entries) == pytest.approx(1.0, abs=1e-3)


def test_interval_distribution_separates_negative_and_missing(loaded, rows) -> None:
    (result,) = run_query(loaded, "referral_interval_distribution")
    flags = {entry["_id"]: entry["complaints"] for entry in result["flags"]}
    assert flags == dict(Counter(row["referral_interval_flag"] for row in rows))
    valid = [row["days_to_referral"] for row in rows if row["referral_interval_flag"] == "ok"]
    assert sum(bucket["complaints"] for bucket in result["buckets"]) == len(valid)
    by_bucket = {bucket["_id"]: bucket["complaints"] for bucket in result["buckets"]}
    assert by_bucket[0] == sum(1 for days in valid if days == 0)
    assert by_bucket[8] == sum(1 for days in valid if 8 <= days < 15)
    (summary,) = result["summary"]
    assert summary["complaints"] == len(valid)
    assert summary["mean_days"] == pytest.approx(round(sum(valid) / len(valid), 2))
    assert summary["max_days"] == max(valid)

    (one_month,) = run_query(loaded, "referral_interval_distribution", date_from="2016-06", date_to="2016-06")
    assert sum(entry["complaints"] for entry in one_month["flags"]) == sum(
        1 for row in rows if row["year_month"] == "2016-06"
    )


def test_state_rates_use_the_population_and_keep_states_without_one(loaded, rows) -> None:
    per_state = Counter(row["state"] for row in rows if row["year"] == 2016)
    listed = {entry["state"]: entry for entry in run_query(loaded, "state_complaints_per_100k", year=2016)}
    assert set(listed) == set(per_state)
    for state, complaints in per_state.items():
        entry = listed[state]
        assert entry["complaints"] == complaints
        if state is None:
            assert entry["complaints_per_100k"] is None
        else:
            assert entry["complaints_per_100k"] == pytest.approx(
                complaints * 100_000 / POPULATION[state], abs=1e-4
            )
    assert len(run_query(loaded, "state_complaints_per_100k", year=2016, top=2)) == 2


def test_top_companies_are_volume_shares_with_the_caveat(loaded, rows) -> None:
    per_company = Counter(row["company"] for row in rows)
    top = run_query(loaded, "top_companies_by_share", top=3)
    assert [entry["company"] for entry in top] == [
        company for company, _ in sorted(per_company.items(), key=lambda item: (-item[1], item[0]))[:3]
    ]
    for entry in top:
        assert entry["complaints"] == per_company[entry["company"]]
        assert entry["share_of_complaints"] == pytest.approx(entry["complaints"] / len(rows), abs=1e-4)
        assert entry["caveat"] == COMPANY_SHARE_CAVEAT


def test_channel_and_tag_queries_match_a_recomputation(loaded, rows) -> None:
    channels = run_query(loaded, "channel_shift_over_time", date_from="2016-01", date_to="2016-12")
    expected = Counter(row["submitted_via"] for row in rows if row["year"] == 2016)
    assert {entry["submitted_via"]: entry["complaints"] for entry in channels} == dict(expected)
    assert sum(entry["share_of_year"] for entry in channels) == pytest.approx(1.0, abs=1e-3)

    tags = {entry["year"]: entry for entry in run_query(loaded, "tag_segments")}
    for year, entry in tags.items():
        members = [row for row in rows if row["year"] == year]
        assert entry["tag_older_american"] == sum(1 for row in members if row["tag_older_american"])
        assert entry["tag_servicemember"] == sum(1 for row in members if row["tag_servicemember"])
        assert entry["share_older_american"] == pytest.approx(
            entry["tag_older_american"] / len(members), abs=1e-4
        )


def test_example_page_documents_every_query_with_its_real_output(loaded, rows) -> None:
    page = render_examples(loaded)
    assert set(EXAMPLE_PARAMETERS) == set(QUERIES)
    for name in QUERIES:
        assert f"## `{name}`" in page
    assert page.count("```javascript") == len(QUERIES)
    assert f"{len(rows)} complaints" in page
    assert "db.agg_monthly_cube.aggregate(" in page


def test_benchmark_compares_both_phases_and_restores_the_indexes(loaded, tmp_path: Path, rows) -> None:
    report = run_benchmark(loaded, runs=2)
    assert len(report["queries"]) >= 5
    assert report["curated_rows"] == len(rows)
    for query in report["queries"]:
        without, with_indexes = query[PHASE_WITHOUT], query[PHASE_WITH]
        assert without["explain"]["access_stage"] == "COLLSCAN", query["name"]
        assert without["explain"]["index_name"] is None
        assert with_indexes["explain"]["index_name"] is not None, query["name"]
        assert with_indexes["explain"]["access_stage"] != "COLLSCAN"
        assert with_indexes["explain"]["total_docs_examined"] <= without["explain"]["total_docs_examined"]
        assert without["timing"]["result_complaints"] == with_indexes["timing"]["result_complaints"]
        assert without["timing"]["runs"] == 2
        assert query["verdict"]
    by_name = {query["name"]: query for query in report["queries"]}
    assert by_name["state_monthly_trend"][PHASE_WITH]["explain"]["index_name"] == "ix_state_date"
    assert by_name["company_profile"][PHASE_WITH]["explain"]["index_name"] == "ix_company_date"
    assert by_name["state_period_count"][PHASE_WITH]["explain"]["total_docs_examined"] == 0
    assert by_name["cube_state_period"][PHASE_WITH]["explain"]["index_name"] == "ix_month_state"

    for spec in INDEX_SPECS:
        if spec.collection in {COMPLAINTS, *AGGREGATE_COLLECTIONS}:
            assert spec.name in loaded[spec.collection].index_information()

    json_path, markdown_path = write_report(report, tmp_path / "evidence")
    stored = json.loads(json_path.read_text(encoding="utf-8"))
    assert [query["name"] for query in stored["queries"]] == list(by_name)
    assert "| Query | Phase |" in markdown_path.read_text(encoding="utf-8")

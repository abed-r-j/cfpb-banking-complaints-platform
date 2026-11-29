"""Pure parts of ``dashboard.data_access``: match documents, pipelines and frame shaping."""

from __future__ import annotations

from collections import Counter
from datetime import UTC, date, datetime

import pandas as pd
import pytest
from bson import json_util

from dashboard import data_access as da
from dashboard.data_access import Filters
from database import indexes
from database.client import AGG_COMPANY_MONTHLY, AGG_ISSUE_MONTHLY, AGG_MONTHLY_CUBE, COMPLAINTS
from tests.unit.database.curated_fixture import make_curated_rows

pytestmark = pytest.mark.unit

EVERY_FILTER = Filters(
    month_from="2024-01",
    month_to="2024-12",
    sub_products=("Checking account", "Savings account"),
    states=("CA", da.MISSING_STATE),
    channels=("Web",),
    issue_groups=("Low funds / overdraft",),
)


# ------------------------------------------------------------------ $match
def test_period_match_is_inclusive_and_empty_when_unbounded() -> None:
    assert da.period_match("2024-01", "2024-12") == {"year_month": {"$gte": "2024-01", "$lte": "2024-12"}}
    assert da.period_match("2024-01", None) == {"year_month": {"$gte": "2024-01"}}
    assert da.period_match(None, "2024-12") == {"year_month": {"$lte": "2024-12"}}
    assert da.period_match(None, None) == {}


def test_cube_match_pushes_all_five_filters_down() -> None:
    match = da.cube_match(EVERY_FILTER)
    assert match == {
        "year_month": {"$gte": "2024-01", "$lte": "2024-12"},
        "state": {"$in": ["CA", None]},
        "sub_product_std": {"$in": ["Checking account", "Savings account"]},
        "submitted_via": {"$in": ["Web"]},
        "issue_group_std": {"$in": ["Low funds / overdraft"]},
    }


def test_cube_match_starts_with_the_keys_of_its_index() -> None:
    (spec,) = (spec for spec in indexes.specs_for(AGG_MONTHLY_CUBE) if spec.name == "ix_month_state")
    assert tuple(da.cube_match(EVERY_FILTER))[:2] == tuple(name for name, _ in spec.keys)


def test_no_filter_means_no_match_stage() -> None:
    assert da.cube_match(Filters()) == {}
    assert da.cube_pipeline(Filters(), ["year_month"]) == [
        {"$group": {"_id": {"year_month": "$year_month"}, "complaints": {"$sum": "$complaints"}}}
    ]


def test_issue_match_only_knows_the_period_and_the_sub_product() -> None:
    match = da.issue_match(EVERY_FILTER, taxonomy_era="current")
    assert match == {
        "year_month": {"$gte": "2024-01", "$lte": "2024-12"},
        "sub_product_std": {"$in": ["Checking account", "Savings account"]},
        "taxonomy_era": "current",
    }
    (spec,) = indexes.specs_for(AGG_ISSUE_MONTHLY)
    assert tuple(match)[:2] == tuple(name for name, _ in spec.keys)


def test_company_match_puts_the_company_first_for_the_profile_index() -> None:
    profile = da.company_match(EVERY_FILTER, company="EXAMPLE BANK")
    assert tuple(profile)[:2] == ("company", "year_month")
    assert profile["company"] == "EXAMPLE BANK"
    assert "state" not in profile and "submitted_via" not in profile and "issue_group_std" not in profile
    by_names = {spec.name: spec.keys for spec in indexes.specs_for(AGG_COMPANY_MONTHLY)}
    assert tuple(name for name, _ in by_names["ix_company_month"]) == ("company", "year_month")
    assert next(iter(da.company_match(EVERY_FILTER))) == "year_month"


def test_complaints_month_match_turns_months_into_date_ranges() -> None:
    one = da.complaints_month_match(Filters(states=("CA",)), ["2017-04"])
    assert one == {
        "date_received": {
            "$gte": datetime(2017, 4, 1, tzinfo=UTC),
            "$lt": datetime(2017, 5, 1, tzinfo=UTC),
        },
        "state": {"$in": ["CA"]},
    }
    two = da.complaints_month_match(EVERY_FILTER, ["2017-12", "2017-04", "2017-12"])
    assert [clause["date_received"]["$gte"].month for clause in two["$or"]] == [4, 12]
    assert two["$or"][1]["date_received"]["$lt"] == datetime(2018, 1, 1, tzinfo=UTC)
    assert set(two) == {"$or", "state", "sub_product_std", "submitted_via", "issue_group_std"}
    with pytest.raises(ValueError, match="at least one month"):
        da.complaints_month_match(Filters(), [])


# --------------------------------------------------------------- pipelines
def test_group_pipeline_matches_then_groups_and_sums_every_measure() -> None:
    pipeline = da.cube_pipeline(EVERY_FILTER, ["year_month", "state"], ["complaints", "timely_yes"])
    assert [next(iter(stage)) for stage in pipeline] == ["$match", "$group"]
    assert pipeline[0]["$match"] == da.cube_match(EVERY_FILTER)
    assert pipeline[1]["$group"] == {
        "_id": {"year_month": "$year_month", "state": "$state"},
        "complaints": {"$sum": "$complaints"},
        "timely_yes": {"$sum": "$timely_yes"},
    }


def test_pipelines_refuse_unknown_fields_and_empty_measures() -> None:
    with pytest.raises(ValueError, match="unknown cube dimension"):
        da.cube_pipeline(Filters(), ["company"])
    with pytest.raises(ValueError, match="unknown cube measure"):
        da.cube_pipeline(Filters(), ["state"], ["narrative"])
    with pytest.raises(ValueError, match="unknown issue dimension"):
        da.issue_pipeline(Filters(), ["state"])
    with pytest.raises(ValueError, match="unknown company dimension"):
        da.company_pipeline(Filters(), ["state"])
    with pytest.raises(ValueError, match="at least one measure"):
        da.group_pipeline({}, ["state"], [])


def test_no_pipeline_returns_individual_complaints() -> None:
    """Every pipeline ends in a ``$group``: only aggregates leave the server."""
    pipelines = [
        da.cube_pipeline(EVERY_FILTER, list(da.CUBE_DIMENSIONS), list(da.CUBE_MEASURES)),
        da.issue_pipeline(EVERY_FILTER, list(da.ISSUE_DIMENSIONS)),
        da.company_pipeline(EVERY_FILTER, ["company"], list(da.COMPANY_TIMELY_MEASURES), "EXAMPLE BANK"),
        da.mixed_month_pipeline(EVERY_FILTER, ["2017-04"]),
    ]
    for pipeline in pipelines:
        assert "$group" in pipeline[-1]
        assert not any("complaint_id" in json_util.dumps(stage) for stage in pipeline)


def test_mixed_month_pipeline_counts_era_by_issue_group_and_survives_the_cache_key() -> None:
    pipeline = da.mixed_month_pipeline(Filters(channels=("Web",)), ["2017-04"])
    assert pipeline[1]["$group"]["_id"] == {
        "taxonomy_era": "$taxonomy_era",
        "issue_group_std": "$issue_group_std",
    }
    assert pipeline[1]["$group"]["complaints"] == {"$sum": 1}
    restored = json_util.loads(json_util.dumps(pipeline))
    bounds = restored[0]["$match"]["date_received"]
    assert bounds["$gte"].replace(tzinfo=UTC) == datetime(2017, 4, 1, tzinfo=UTC)
    assert bounds["$lt"].replace(tzinfo=UTC) == datetime(2017, 5, 1, tzinfo=UTC)


# ------------------------------------------------------------------ frames
def test_frame_from_groups_keeps_null_groups_and_sorts() -> None:
    documents = [
        {"_id": {"state": None, "year_month": "2024-02"}, "complaints": 3, "timely_yes": 2},
        {"_id": {"state": "TX", "year_month": "2024-01"}, "complaints": 5, "timely_yes": 5},
        {"_id": {"state": "CA", "year_month": "2024-01"}, "complaints": 7},
    ]
    frame = da.frame_from_groups(documents, ["year_month", "state"], ["complaints", "timely_yes"])
    assert frame["state"].tolist()[:2] == ["CA", "TX"]
    assert frame["state"].iloc[2] is None
    assert frame["complaints"].tolist() == [7, 5, 3]
    assert frame["timely_yes"].tolist() == [0, 5, 2]
    assert str(frame["complaints"].dtype) == "int64"


def test_frame_from_groups_of_nothing_has_the_columns() -> None:
    frame = da.frame_from_groups([], ["year_month"], ["complaints"])
    assert list(frame.columns) == ["year_month", "complaints"]
    assert frame.empty and int(frame["complaints"].sum()) == 0


def test_months_between_is_inclusive() -> None:
    months = ["2024-03", "2024-01", "2024-02", "2023-12"]
    assert da.months_between(months, "2024-01", "2024-02") == ["2024-01", "2024-02"]
    assert da.months_between(months, None, None) == sorted(months)


def test_order_by_volume_puts_the_largest_first_and_drops_nulls() -> None:
    frame = pd.DataFrame(
        {"submitted_via": ["Web", "Phone", "Web", None, "Fax"], "complaints": [5, 9, 6, 100, 9]}
    )
    assert da.order_by_volume(frame, "submitted_via") == ("Web", "Fax", "Phone")
    assert da.order_by_volume(frame.iloc[0:0], "submitted_via") == ()


def test_split_month_eras_finds_the_months_with_both_taxonomies() -> None:
    era_months = pd.DataFrame(
        {
            "taxonomy_era": ["legacy_pre_2017-04", "legacy_pre_2017-04", "current", "current"],
            "year_month": ["2017-03", "2017-04", "2017-04", "2017-05"],
        }
    )
    single, mixed = da.split_month_eras(era_months)
    assert single == {"2017-03": "legacy_pre_2017-04", "2017-05": "current"}
    assert mixed == ["2017-04"]


def test_era_by_issue_group_from_the_aggregates_equals_the_complaint_level_cross_tab() -> None:
    """Cube months with one taxonomy plus an exact count for the mixed month: nothing is approximated."""
    rows = make_curated_rows(800)
    expected = Counter((row["taxonomy_era"], row["issue_group_std"]) for row in rows)
    era_months = pd.DataFrame(
        [
            {"taxonomy_era": era, "year_month": month}
            for era, month in {(r["taxonomy_era"], r["year_month"]) for r in rows}
        ]
    )
    month_eras, mixed_months = da.split_month_eras(era_months)
    assert mixed_months == ["2017-04"]

    cube = Counter((row["year_month"], row["issue_group_std"]) for row in rows)
    by_month = pd.DataFrame(
        [
            {"year_month": month, "issue_group_std": group, "complaints": n}
            for (month, group), n in cube.items()
        ]
    )
    in_mixed = Counter(
        (row["taxonomy_era"], row["issue_group_std"]) for row in rows if row["year_month"] in mixed_months
    )
    mixed = pd.DataFrame(
        [
            {"taxonomy_era": era, "issue_group_std": group, "complaints": n}
            for (era, group), n in in_mixed.items()
        ]
    )
    result = da.assign_eras(by_month, month_eras, mixed)
    observed = {
        (era, group): count
        for era, group, count in zip(
            result["taxonomy_era"], result["issue_group_std"], result["complaints"], strict=True
        )
    }
    assert observed == dict(expected)
    assert int(result["complaints"].sum()) == len(rows)


def test_assign_eras_of_an_empty_selection_is_empty() -> None:
    empty_months = da.frame_from_groups([], ["year_month", "issue_group_std"], ["complaints"])
    empty_mixed = da.frame_from_groups([], ["taxonomy_era", "issue_group_std"], ["complaints"])
    result = da.assign_eras(empty_months, {}, empty_mixed)
    assert result.empty and list(result.columns) == ["taxonomy_era", "issue_group_std", "complaints"]


# ------------------------------------------------------- filters and cache
def test_filters_only_keeps_the_period_and_the_named_filters() -> None:
    kept = EVERY_FILTER.only("sub_products")
    assert (kept.month_from, kept.month_to) == ("2024-01", "2024-12")
    assert kept.sub_products == EVERY_FILTER.sub_products
    assert kept.states == kept.channels == kept.issue_groups == ()
    assert EVERY_FILTER.only().categorical_count == 0
    assert EVERY_FILTER.categorical_count == 4


def test_the_refresh_token_changes_with_every_load() -> None:
    def freshness(
        refreshed: datetime, run: str = "20261128T195616Z-b1749446", rows: int = 503_228
    ) -> da.Freshness:
        return da.Freshness(
            latest_date_received=date(2026, 11, 27),
            latest_ingestion_at=None,
            latest_curation_at=None,
            latest_serving_refresh_at=refreshed,
            curated_rows=rows,
            curation_run_id=run,
            load_run_id=None,
            mapping_version="1.0.0",
            quality_status="warn",
        )

    first = freshness(datetime(2026, 11, 28, 20, 11, tzinfo=UTC))
    assert first.token == freshness(datetime(2026, 11, 28, 20, 11, tzinfo=UTC)).token
    assert first.token != freshness(datetime(2026, 11, 29, 8, 11, tzinfo=UTC)).token
    assert first.token != freshness(datetime(2026, 11, 28, 20, 11, tzinfo=UTC), run="other").token
    assert first.token != freshness(datetime(2026, 11, 28, 20, 11, tzinfo=UTC), rows=503_229).token


def test_the_cached_executor_is_keyed_on_the_source_and_the_refresh_token() -> None:
    """A new load (new token) can never be served a result cached for the previous one."""
    import inspect

    assert list(inspect.signature(da._cached_aggregate).parameters) == [
        "uri",
        "database",
        "token",
        "collection",
        "pipeline_json",
    ]
    assert da.CACHE_TTL_SECONDS > 0


def test_server_selection_timeout_is_short_and_configurable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(da.TIMEOUT_VARIABLE, raising=False)
    assert da.timeout_ms() == da.DEFAULT_TIMEOUT_MS <= 3_000
    monkeypatch.setenv(da.TIMEOUT_VARIABLE, "400")
    assert da.timeout_ms() == 400
    monkeypatch.setenv(da.TIMEOUT_VARIABLE, "not-a-number")
    assert da.timeout_ms() == da.DEFAULT_TIMEOUT_MS


def test_only_one_function_reads_the_complaints_collection() -> None:
    """The dashboard reads aggregates; the single exception is the mixed-month count."""
    import inspect

    source = inspect.getsource(da)
    assert source.count("aggregate(source, COMPLAINTS,") == 1
    assert COMPLAINTS == "complaints"


# ------------------------------------------- the benchmarked pipelines are the dashboard's own
def test_benchmarked_dashboard_queries_are_the_pipelines_the_pages_send() -> None:
    """``database.queries.DASHBOARD_QUERIES`` (measured by the index benchmark) must not drift from the pages.

    Each builder is compared with what ``dashboard.data_access`` builds for the
    same sidebar selection, with the dimensions and measures the page asks for.
    """
    from database import queries

    period = {"month_from": "2024-12", "month_to": "2026-11"}
    states = Filters(**period, states=("CA", "FL"))
    sub_products = Filters(**period, sub_products=("Checking account",))

    by_state = queries.dashboard_month_by_state("2024-12", "2026-11", ["CA", "FL"])
    assert by_state.collection == AGG_MONTHLY_CUBE
    assert by_state.pipeline == da.cube_pipeline(states, ("year_month", "state"))

    labels = queries.dashboard_issue_labels("2024-12", "2026-11", ["Checking account"])
    assert labels.collection == AGG_ISSUE_MONTHLY
    assert labels.pipeline == da.issue_pipeline(sub_products, ("taxonomy_era", "issue_src", "sub_issue_src"))

    volumes = queries.dashboard_company_volumes("2024-12", "2026-11")
    assert volumes.collection == AGG_COMPANY_MONTHLY
    assert volumes.pipeline == da.company_pipeline(Filters(**period), ("company",))

    profile = queries.dashboard_company_profile("EXAMPLE BANK, N.A.", "2024-12", "2026-11")
    assert profile.collection == AGG_COMPANY_MONTHLY
    assert profile.pipeline == da.company_pipeline(
        Filters(**period), ("year_month",), da.COMPANY_TIMELY_MEASURES, company="EXAMPLE BANK, N.A."
    )

    mixed = queries.dashboard_mixed_month_eras(["2017-04"], ["CA", "FL"])
    assert mixed.collection == COMPLAINTS
    assert mixed.pipeline == da.mixed_month_pipeline(states, ["2017-04"])
    assert queries.dashboard_mixed_month_eras(["2017-04", "2017-05"]).pipeline == da.mixed_month_pipeline(
        Filters(), ["2017-05", "2017-04"]
    )

    assert set(queries.DASHBOARD_QUERIES) == {
        "dashboard_month_by_state",
        "dashboard_issue_labels",
        "dashboard_company_volumes",
        "dashboard_company_profile",
        "dashboard_mixed_month_eras",
    }


def test_missing_state_of_the_sidebar_is_the_null_group_in_the_benchmarked_query() -> None:
    from database import queries

    selection = Filters(states=("CA", da.MISSING_STATE))
    assert queries.dashboard_month_by_state(states=["CA", None]).pipeline == da.cube_pipeline(
        selection, ("year_month", "state")
    )


def test_every_index_a_dashboard_pipeline_relies_on_is_defined() -> None:
    """The leading keys of the aggregate indexes are the fields the dashboard always filters on."""
    by_name = {spec.name: [field for field, _ in spec.keys] for spec in indexes.INDEX_SPECS}
    assert by_name["ix_month_state"] == ["year_month", "state"]
    assert by_name["ix_month_subproduct"] == ["year_month", "sub_product_std"]
    assert by_name["ix_month_company"] == ["year_month", "company"]
    assert by_name["ix_company_month"] == ["company", "year_month"]
    assert by_name["ix_date_received"] == ["date_received"]

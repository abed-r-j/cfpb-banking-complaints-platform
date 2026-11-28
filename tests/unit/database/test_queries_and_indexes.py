"""Structure of the named pipelines, the index specifications and the run-log envelope."""

from __future__ import annotations

import inspect
from datetime import UTC, datetime, timedelta

import bson
import pytest

from database import queries
from database.client import AGGREGATE_COLLECTIONS, COMPLAINTS, temporary_name
from database.indexes import INDEX_SPECS, index_table_markdown, secondary_specs_for, specs_for
from database.queries import QUERIES, QuerySpec, build_query, coerce_parameters, to_mongosh
from database.run_log import build_run_document

pytestmark = pytest.mark.unit

KNOWN_COLLECTIONS = {COMPLAINTS, *AGGREGATE_COLLECTIONS}


def test_at_least_eight_named_queries_are_registered() -> None:
    assert len(QUERIES) >= 8
    assert set(queries.EXAMPLE_PARAMETERS) == set(QUERIES)


@pytest.mark.parametrize("name", sorted(QUERIES))
def test_query_builds_a_valid_pipeline(name: str) -> None:
    spec = build_query(name, **queries.EXAMPLE_PARAMETERS[name])
    assert isinstance(spec, QuerySpec)
    assert spec.collection in KNOWN_COLLECTIONS
    assert spec.pipeline, "a pipeline needs at least one stage"
    for stage in spec.pipeline:
        assert isinstance(stage, dict)
        assert len(stage) == 1, f"a stage holds exactly one operator: {stage}"
        assert next(iter(stage)).startswith("$")
    bson.encode({"pipeline": spec.pipeline})


@pytest.mark.parametrize("name", sorted(QUERIES))
def test_query_is_documented(name: str) -> None:
    assert len(inspect.getdoc(QUERIES[name]) or "") > 40


@pytest.mark.parametrize("name", sorted(QUERIES))
def test_query_builder_returns_a_fresh_pipeline_each_time(name: str) -> None:
    first = build_query(name)
    stages = len(first.pipeline)
    first.pipeline.append({"$limit": 1})
    assert len(build_query(name).pipeline) == stages


def test_period_filter_is_inclusive_on_both_bounds() -> None:
    spec = build_query("timely_response_rate", date_from="2024-01", date_to="2024-12")
    assert spec.pipeline[0] == {"$match": {"year_month": {"$gte": "2024-01", "$lte": "2024-12"}}}
    assert "$match" not in build_query("timely_response_rate").pipeline[0]


def test_timely_rate_excludes_invalid_values_from_the_denominator() -> None:
    projection = build_query("timely_response_rate").pipeline[-2]["$project"]
    assert projection["timely_invalid"] == 1
    condition = projection["timely_rate"]["$cond"]
    assert condition[0] == {"$gt": [{"$add": ["$timely_yes", "$timely_no"]}, 0]}
    assert condition[2] is None


def test_yoy_compares_with_the_same_month_of_the_previous_year_only() -> None:
    stages = build_query("monthly_trend_yoy", date_from="2025-01").pipeline
    window = next(stage["$setWindowFields"] for stage in stages if "$setWindowFields" in stage)
    assert window["partitionBy"] == "$month"
    assert window["sortBy"] == {"year": 1}
    operators = [next(iter(stage)) for stage in stages]
    assert operators.index("$match") > operators.index("$setWindowFields")


def test_top_companies_carries_the_non_ranking_caveat() -> None:
    projection = build_query("top_companies_by_share", top=3).pipeline[-1]["$project"]
    assert projection["caveat"] == {"$literal": queries.COMPANY_SHARE_CAVEAT}
    assert "not a quality ranking" in queries.COMPANY_SHARE_CAVEAT
    assert {"$limit": 3} in build_query("top_companies_by_share", top=3).pipeline


def test_interval_query_filters_dates_with_a_half_open_month_range() -> None:
    spec = build_query("referral_interval_distribution", date_from="2024-12", date_to="2024-12")
    assert spec.pipeline[0] == {
        "$match": {
            "date_received": {
                "$gte": datetime(2024, 12, 1, tzinfo=UTC),
                "$lt": datetime(2025, 1, 1, tzinfo=UTC),
            }
        }
    }
    facets = spec.pipeline[1]["$facet"]
    assert facets["buckets"][0] == {"$match": {"referral_interval_flag": "ok"}}
    boundaries = facets["buckets"][1]["$bucket"]["boundaries"]
    assert boundaries == sorted(boundaries)
    assert boundaries[0] == 0


def test_month_helpers() -> None:
    assert queries.month_start("2026-11") == datetime(2026, 11, 1, tzinfo=UTC)
    assert queries.next_month("2026-11") == "2026-12"
    assert queries.next_month("2026-12") == "2027-01"


def test_unknown_query_and_unknown_parameter_are_rejected() -> None:
    with pytest.raises(KeyError, match="unknown query"):
        build_query("no_such_query")
    with pytest.raises(KeyError, match="no parameter"):
        coerce_parameters("tag_segments", {"top": "3"})


def test_cli_parameters_are_converted_to_the_declared_types() -> None:
    assert coerce_parameters("state_complaints_per_100k", {"year": "2024", "top": "5"}) == {
        "year": 2024,
        "top": 5,
    }
    assert coerce_parameters("tag_segments", {"date_from": "2024-01"}) == {"date_from": "2024-01"}


def test_mongosh_rendering_uses_isodate_and_the_collection_name() -> None:
    statement = to_mongosh(build_query("referral_interval_distribution", date_from="2024-12"))
    assert statement.startswith("db.complaints.aggregate([")
    assert "ISODate('2024-12-01T00:00:00Z')" in statement
    assert "__ISODate" not in statement
    assert '"ISODate' not in statement


# ------------------------------------------------------------------ indexes
def test_index_names_are_unique_per_collection_and_have_a_rationale() -> None:
    names = [(spec.collection, spec.name) for spec in INDEX_SPECS]
    assert len(names) == len(set(names))
    assert all(len(spec.rationale) > 20 for spec in INDEX_SPECS)


def test_complaint_id_has_the_only_unique_index_on_complaints() -> None:
    unique = [spec for spec in specs_for(COMPLAINTS) if spec.unique]
    assert [spec.keys for spec in unique] == [(("complaint_id", 1),)]
    assert all(not spec.unique for spec in secondary_specs_for(COMPLAINTS))


def test_compound_complaint_indexes_follow_esr_with_the_date_range_last() -> None:
    compound = [spec for spec in specs_for(COMPLAINTS) if len(spec.keys) > 1]
    assert compound
    for spec in compound:
        fields = [field for field, _ in spec.keys]
        assert fields[-1] == "date_received", spec.name
        assert "date_received" not in fields[:-1], spec.name


def test_every_dashboard_filter_field_leads_an_index() -> None:
    leading = {spec.keys[0][0] for spec in specs_for(COMPLAINTS)}
    assert {
        "date_received",
        "state",
        "sub_product_std",
        "company",
        "submitted_via",
        "company_response_std",
    } <= leading
    issue_index = next(spec for spec in specs_for(COMPLAINTS) if spec.name == "ix_subproduct_issue_date")
    assert [field for field, _ in issue_index.keys][:2] == ["sub_product_std", "issue_group_std"]


def test_every_aggregate_collection_is_indexed_on_its_period() -> None:
    for collection in AGGREGATE_COLLECTIONS:
        specs = specs_for(collection)
        assert specs, collection
        assert any(spec.keys[0][0] in {"year_month", "year"} for spec in specs), collection


def test_index_table_lists_every_index() -> None:
    table = index_table_markdown()
    assert table.count("\n") == len(INDEX_SPECS) + 1
    assert all(f"`{spec.name}`" in table for spec in INDEX_SPECS)


def test_temporary_collection_name() -> None:
    assert temporary_name("agg_monthly_cube") == "agg_monthly_cube__tmp"


# ------------------------------------------------------------------ run log
def test_run_document_envelope() -> None:
    started = datetime(2026, 11, 28, 10, 0, 0, tzinfo=UTC)
    document = build_run_document(
        run_id="20261128T100000Z-0123abcd",
        run_type="serving_load",
        status="success",
        started_at=started,
        finished_at=started + timedelta(seconds=12.5),
        summary={"curated_rows": 10},
    )
    assert document["_id"] == document["run_id"] == "20261128T100000Z-0123abcd"
    assert document["run_type"] == "serving_load"
    assert document["duration_seconds"] == 12.5
    assert document["summary"] == {"curated_rows": 10}
    assert document["error"] is None
    assert document["manifest_object"] is None
    bson.encode(document)


def test_run_document_has_the_envelope_of_the_ingestion_run_log() -> None:
    from ingestion.run_log import build_run_document as build_ingestion_document

    now = datetime(2026, 11, 28, tzinfo=UTC)
    ingestion = build_ingestion_document(
        run_id="a",
        run_type="t",
        status="success",
        started_at=now,
        finished_at=now,
        manifest_object=None,
        summary={},
    )
    serving = build_run_document(
        run_id="a", run_type="t", status="success", started_at=now, finished_at=now, summary={}
    )
    assert set(ingestion) <= set(serving)
    assert {key: serving[key] for key in ingestion} == ingestion


def test_run_document_rejects_an_unknown_status() -> None:
    now = datetime(2026, 11, 28, tzinfo=UTC)
    with pytest.raises(ValueError, match="unknown run status"):
        build_run_document(
            run_id="x", run_type="serving_load", status="done", started_at=now, finished_at=now, summary={}
        )


def test_running_run_document_has_no_end_and_a_finished_one_needs_it() -> None:
    now = datetime(2026, 11, 28, tzinfo=UTC)
    running = build_run_document(
        run_id="x", run_type="serving_load", status="running", started_at=now, finished_at=None, summary={}
    )
    assert running["finished_at"] is None
    assert running["duration_seconds"] is None
    with pytest.raises(ValueError, match="finished_at"):
        build_run_document(
            run_id="x",
            run_type="serving_load",
            status="success",
            started_at=now,
            finished_at=None,
            summary={},
        )
    with pytest.raises(ValueError, match="finished_at"):
        build_run_document(
            run_id="x", run_type="serving_load", status="running", started_at=now, finished_at=now, summary={}
        )

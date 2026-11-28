"""The analysis end to end against a scratch MongoDB database.

The database is loaded with the synthetic curated dataset by the production
load (``database.load.run``), then ``analytics.analysis.run`` reads it and
writes its outputs to a temporary directory. The real ``cfpb`` database is
never touched: every test gets its own ``cfpb_<hex>_test`` database.
"""

from __future__ import annotations

import json
import secrets
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from pymongo.database import Database

from analytics import analysis, data_access
from config.settings import Settings, get_settings
from database.client import AGGREGATE_COLLECTIONS, COMPLAINTS, create_client
from database.load import run as load_serving_layer
from tests.unit.database.curated_fixture import (
    CURATION_RUN_ID,
    POPULATION,
    make_curated_rows,
    write_curated_lake,
)

pytestmark = pytest.mark.integration

ROW_COUNT = 600


@pytest.fixture(scope="module")
def rows() -> list[dict[str, Any]]:
    """Synthetic curated rows (deterministic)."""
    return make_curated_rows(ROW_COUNT)


@pytest.fixture
def loaded(
    settings: Settings, rows: list[dict[str, Any]], tmp_path: Path
) -> Iterator[Database[dict[str, Any]]]:
    """A scratch database loaded once by the production load, dropped afterwards."""
    assert settings.is_test
    get_settings.cache_clear()
    client = create_client(get_settings())
    name = f"cfpb_{secrets.token_hex(4)}_test"
    database = client[name]
    try:
        load_serving_layer(db=database, lake=write_curated_lake(tmp_path / "lake", rows))
        yield database
    finally:
        client.drop_database(name)
        client.close()


def _snapshot(db: Database[dict[str, Any]]) -> dict[str, int]:
    return {name: db[name].count_documents({}) for name in sorted(db.list_collection_names())}


def test_analysis_outputs_exist_and_reconcile_with_the_collections(loaded, rows, tmp_path: Path) -> None:
    before = _snapshot(loaded)
    out = tmp_path / "outputs"
    summary = analysis.run(loaded, out)
    assert _snapshot(loaded) == before, "the analysis must not write to the database"

    vintage = summary["data_vintage"]
    assert vintage["curated_rows"] == len(rows) == loaded[COMPLAINTS].count_documents({})
    assert vintage["curation_run_id"] == CURATION_RUN_ID
    assert vintage["latest_date_received"] == max(row["date_received"] for row in rows).isoformat()
    assert summary["reconciliation"]["all_passed"] is True
    names = {check["name"] for check in summary["reconciliation"]["checks"]}
    for collection in (COMPLAINTS, *AGGREGATE_COLLECTIONS):
        assert f"collection {collection} sums to curated rows" in names

    files = summary["files"]
    assert len(files["tables"]) >= 20
    assert len(files["figures"]) == 11
    assert len(files["interactive"]) == 5
    for group in ("tables", "figures", "interactive"):
        for relative in files[group].values():
            assert (out / relative).is_file(), relative
    assert (out / analysis.REPORT_NAME).is_file()
    assert json.loads((out / analysis.SUMMARY_NAME).read_text(encoding="utf-8")) == summary
    assert analysis.oversized_files(out) == []

    def table(name: str) -> pd.DataFrame:
        return pd.read_csv(out / files["tables"][name])

    cube_total = data_access.collection_total(loaded, "agg_monthly_cube")
    assert cube_total == len(rows)
    for name in (
        "q1_monthly_volume",
        "q1_annual_by_sub_product",
        "q2_issue_group_overall",
        "q2_issue_group_by_era",
        "q3_state_coverage_by_year",
        "q4_response_overall",
        "q4_response_by_era",
        "q5_issue_mix_by_channel",
    ):
        assert table(name)["complaints"].sum() == cube_total, name

    monthly = table("q1_monthly_volume").set_index("year_month")["complaints"].to_dict()
    assert monthly == dict(Counter(row["year_month"] for row in rows))
    by_era = table("q2_issue_group_by_era")
    assert by_era.groupby("taxonomy_era")["complaints"].sum().to_dict() == dict(
        Counter(row["taxonomy_era"] for row in rows)
    )
    year = summary["questions"]["q3"]["numbers"]["headline_year"]
    states = table(f"q3_state_rates_{year}").set_index("state")
    in_year = Counter(row["state"] for row in rows if row["year"] == year and row["state"])
    assert states["complaints"].to_dict() == dict(in_year)
    assert states.loc["CA", "complaints_per_100k"] == pytest.approx(
        in_year["CA"] * 100_000 / POPULATION["CA"], rel=1e-5
    )
    timely = summary["questions"]["q4"]["numbers"]["timely_overall"]
    assert timely["timely_yes"] == sum(1 for row in rows if row["timely_response"] is True)
    assert timely["timely_invalid"] == sum(1 for row in rows if row["timely_response"] is None)
    companies = summary["questions"]["q5"]["numbers"]["top_companies_by_volume"]
    assert {entry["company"]: entry["complaints"] for entry in companies} == dict(
        Counter(row["company"] for row in rows)
    )
    report = (out / analysis.REPORT_NAME).read_text(encoding="utf-8")
    assert f"**{len(rows):,}**" in report
    assert report.count("**What this does not show.**") == 5


def test_data_access_frames_keep_null_groups_and_sum_to_the_total(loaded, rows) -> None:
    totals = data_access.collection_totals(loaded)
    assert set(totals) == {COMPLAINTS, *AGGREGATE_COLLECTIONS}
    assert set(totals.values()) == {len(rows)}

    by_state = data_access.cube(loaded, ["state"])
    assert by_state["complaints"].sum() == len(rows)
    missing = by_state[by_state["state"].isna()]
    assert missing["complaints"].tolist() == [sum(1 for row in rows if row["state"] is None)]

    by_year = data_access.cube(loaded, ["year"], ["complaints", "timely_yes", "interval_sum_days"])
    assert by_year["year"].tolist() == sorted({row["year"] for row in rows})
    assert by_year.set_index("year")["complaints"].to_dict() == dict(Counter(row["year"] for row in rows))
    assert by_year["interval_sum_days"].sum() == sum(
        row["days_to_referral"] for row in rows if row["referral_interval_flag"] == "ok"
    )

    era = data_access.era_cross_tab(loaded, "issue_group_std")
    assert era["complaints"].sum() == len(rows)
    legacy = era[era["taxonomy_era"] == analysis.ERA_LEGACY]
    assert legacy["last_date_received"].max() == max(
        row["date_received"] for row in rows if row["taxonomy_era"] == analysis.ERA_LEGACY
    )

    companies = data_access.company_volumes(loaded, by_year=True)
    assert list(companies.columns) == ["year", "company", "complaints"]
    assert companies["complaints"].sum() == len(rows)
    labels = data_access.issue_labels(loaded, ["taxonomy_era", "issue_src"])
    assert labels["complaints"].sum() == len(rows)
    states = data_access.state_summary(loaded)
    assert states["complaints"].sum() == len(rows)
    assert states.loc[states["state"].isna(), "population"].isna().all()

    vintage = data_access.load_vintage(loaded)
    assert vintage.curated_rows == len(rows)
    assert vintage.as_json()["latest_date_received"] == max(row["date_received"] for row in rows).isoformat()


def test_vintage_falls_back_to_the_cube_when_the_freshness_document_is_absent(loaded, rows) -> None:
    loaded["platform_meta"].delete_many({})
    vintage = data_access.load_vintage(loaded)
    assert vintage.curation_run_id is None
    assert vintage.latest_date_received is None
    assert vintage.curated_rows == len(rows)

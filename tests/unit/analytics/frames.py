"""Builds the analysis inputs from synthetic curated rows, without MongoDB.

The frames have the shape ``analytics.data_access`` returns, computed here
with plain pandas from the rows of ``tests.unit.database.curated_fixture``, so
the analysis functions can be checked against an independent recomputation.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd

from analytics.analysis import AnalysisInputs
from analytics.data_access import DataVintage
from database.client import AGGREGATE_COLLECTIONS, COMPLAINTS
from tests.unit.database.curated_fixture import CURATION_RUN_ID, MAPPING_VERSION, state_summary

LATEST_DATE = date(2018, 12, 20)
"""Latest ``date_received`` used by the tests: December 2018 is a partial month."""


def _count(frame: pd.DataFrame, dimensions: list[str]) -> pd.DataFrame:
    grouped = frame.groupby(dimensions, dropna=False).size().reset_index(name="complaints")
    for name in dimensions:
        grouped[name] = grouped[name].astype(object).where(grouped[name].notna(), None)
    return grouped


def inputs_from_rows(rows: list[dict[str, Any]], latest: date | None = LATEST_DATE) -> AnalysisInputs:
    """Return :class:`AnalysisInputs` for ``rows`` (rows after ``latest`` are dropped)."""
    kept = [row for row in rows if latest is None or row["date_received"] <= latest]
    frame = pd.DataFrame(kept)
    frame["timely_yes"] = (frame["timely_response"] == True).astype(int)  # noqa: E712
    frame["timely_no"] = (frame["timely_response"] == False).astype(int)  # noqa: E712
    frame["timely_invalid"] = frame["timely_response"].isna().astype(int)
    ok = frame["referral_interval_flag"] == "ok"
    frame["interval_n"] = ok.astype(int)
    frame["interval_sum_days"] = frame["days_to_referral"].where(ok, 0).fillna(0).astype(int)
    frame["interval_negative"] = (frame["referral_interval_flag"] == "negative").astype(int)
    frame["interval_missing"] = (frame["referral_interval_flag"] == "missing_date").astype(int)
    frame["complaints"] = 1

    def era_tab(dimension: str) -> pd.DataFrame:
        return (
            frame.groupby(["taxonomy_era", dimension])
            .agg(
                complaints=("complaints", "sum"),
                first_date_received=("date_received", "min"),
                last_date_received=("date_received", "max"),
            )
            .reset_index()
        )

    timely_measures = ["complaints", "timely_yes", "timely_no", "timely_invalid"]
    interval_measures = ["interval_n", "interval_sum_days", "interval_negative", "interval_missing"]
    tags = frame.assign(
        tag_older_american=frame["tag_older_american"].astype(int),
        tag_servicemember=frame["tag_servicemember"].astype(int),
    )
    states = pd.DataFrame(state_summary(kept))
    states["state"] = states["state"].astype(object).where(states["state"].notna(), None)
    total = len(kept)
    return AnalysisInputs(
        vintage=DataVintage(
            curation_run_id=CURATION_RUN_ID,
            load_run_id="20260101T000000Z-0000feed",
            mapping_version=MAPPING_VERSION,
            quality_status="pass",
            curated_rows=total,
            latest_date_received=latest,
            latest_serving_refresh_at=None,
        ),
        collection_totals=dict.fromkeys((COMPLAINTS, *AGGREGATE_COLLECTIONS), total),
        monthly_sub_product=_count(frame, ["year_month", "sub_product_std"]),
        year_issue_group=_count(frame, ["year", "issue_group_std"]),
        era_issue_group=era_tab("issue_group_std"),
        era_source_issue=_count(frame, ["taxonomy_era", "issue_src"]),
        states=states,
        year_response=_count(frame, ["year", "company_response_std"]),
        era_response=era_tab("company_response_std"),
        year_timely=frame.groupby("year", as_index=False)[[*timely_measures, *interval_measures]].sum(),
        company_year=_count(frame, ["year", "company"]),
        channel_issue_group=_count(frame, ["submitted_via", "issue_group_std"]),
        issue_group_tags=tags.groupby("issue_group_std", as_index=False)[
            ["complaints", "tag_older_american", "tag_servicemember"]
        ].sum(),
    )

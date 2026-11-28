"""Read-only MongoDB access for the analysis.

Every function runs one server-side ``$group`` on an aggregate collection and
returns a small pandas ``DataFrame``; nothing here writes to the database.
The complaint-level collection is read by exactly one function
(:func:`era_cross_tab`), for the cross-tabulations by taxonomy era that no
aggregate holds, and it too returns a handful of rows.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import date, datetime
from typing import Any

import pandas as pd
from pymongo.database import Database

from database.client import (
    AGG_COMPANY_MONTHLY,
    AGG_ISSUE_MONTHLY,
    AGG_MONTHLY_CUBE,
    AGG_STATE_SUMMARY,
    AGGREGATE_COLLECTIONS,
    COMPLAINTS,
    FRESHNESS_DOCUMENT_ID,
    PLATFORM_META,
    MongoDocument,
)

CUBE_MEASURES: tuple[str, ...] = (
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
)
"""Additive measures of ``agg_monthly_cube``."""

YEAR = "year"
"""Pseudo-dimension: the calendar year derived from ``year_month``."""


@dataclass(frozen=True)
class DataVintage:
    """Which publication of the dataset an analysis was computed from."""

    curation_run_id: str | None
    load_run_id: str | None
    mapping_version: str | None
    quality_status: str | None
    curated_rows: int
    latest_date_received: date | None
    latest_serving_refresh_at: datetime | None

    def as_json(self) -> dict[str, Any]:
        """Return the vintage with dates as ISO strings."""
        values = asdict(self)
        for key in ("latest_date_received", "latest_serving_refresh_at"):
            values[key] = values[key].isoformat() if values[key] is not None else None
        return values


def load_vintage(db: Database[MongoDocument]) -> DataVintage:
    """Return the data vintage from ``platform_meta`` (the served curation run).

    When the freshness document is absent (a scratch database that was never
    loaded through ``database.load``), the row count falls back to the sum of
    the cube and the other fields are ``None``.
    """
    meta = db[PLATFORM_META].find_one({"_id": FRESHNESS_DOCUMENT_ID}) or {}
    latest = meta.get("latest_date_received")
    rows = meta.get("curated_rows")
    return DataVintage(
        curation_run_id=meta.get("curation_run_id"),
        load_run_id=meta.get("load_run_id"),
        mapping_version=meta.get("mapping_version"),
        quality_status=meta.get("quality_status"),
        curated_rows=int(rows) if rows is not None else collection_total(db, AGG_MONTHLY_CUBE),
        latest_date_received=latest.date() if isinstance(latest, datetime) else latest,
        latest_serving_refresh_at=meta.get("latest_serving_refresh_at"),
    )


def _dimension_expression(name: str) -> Any:
    """Return the ``$group`` key expression of a dimension."""
    if name == YEAR:
        return {"$toInt": {"$substrBytes": ["$year_month", 0, 4]}}
    return f"${name}"


def grouped(
    db: Database[MongoDocument],
    collection: str,
    dimensions: Sequence[str],
    measures: Sequence[str] = ("complaints",),
    match: dict[str, Any] | None = None,
) -> pd.DataFrame:
    """Return the sum of ``measures`` per combination of ``dimensions``.

    ``dimensions`` are field names of the collection; ``"year"`` is derived
    from ``year_month`` when the collection has no ``year`` field of its own.
    Null dimension values are kept as their own group (as ``None``), so the
    result always sums to the collection total. Rows are sorted by the
    dimensions; measure columns are integers.
    """
    native_year = collection == AGG_STATE_SUMMARY
    keys = {name: (f"${name}" if native_year else _dimension_expression(name)) for name in dimensions}
    pipeline: list[dict[str, Any]] = [{"$match": match}] if match else []
    pipeline.append({"$group": {"_id": keys, **{name: {"$sum": f"${name}"} for name in measures}}})
    records = [
        {**{name: document["_id"].get(name) for name in dimensions}, **{m: document[m] for m in measures}}
        for document in db[collection].aggregate(pipeline, allowDiskUse=True)
    ]
    frame = pd.DataFrame(records, columns=[*dimensions, *measures])
    for name in measures:
        frame[name] = pd.to_numeric(frame[name]).fillna(0).astype("int64")
    for name in dimensions:
        if frame[name].isna().any():
            frame[name] = frame[name].astype(object).where(frame[name].notna(), None)
    if frame.empty or not dimensions:
        return frame
    return frame.sort_values(list(dimensions), na_position="last", key=_sort_key).reset_index(drop=True)


def _sort_key(column: pd.Series) -> pd.Series:
    """Sort mixed string/None columns without comparing ``None`` to ``str``."""
    return column if column.dtype != object else column.map(lambda value: "" if value is None else str(value))


def cube(
    db: Database[MongoDocument], dimensions: Sequence[str], measures: Sequence[str] = ("complaints",)
) -> pd.DataFrame:
    """Return ``agg_monthly_cube`` rolled up to ``dimensions``.

    Available dimensions: ``year_month``, ``year``, ``sub_product_std``,
    ``state``, ``submitted_via``, ``issue_group_std``, ``company_response_std``.
    """
    return grouped(db, AGG_MONTHLY_CUBE, dimensions, measures)


def issue_labels(db: Database[MongoDocument], dimensions: Sequence[str]) -> pd.DataFrame:
    """Return ``agg_issue_monthly`` rolled up to ``dimensions`` (source labels by era)."""
    return grouped(db, AGG_ISSUE_MONTHLY, dimensions)


def company_volumes(db: Database[MongoDocument], by_year: bool = False) -> pd.DataFrame:
    """Return complaints per company label (optionally per year) from ``agg_company_monthly``.

    Volume only: see ``analytics.metrics.VOLUME_SHARE_CAVEAT``.
    """
    return grouped(db, AGG_COMPANY_MONTHLY, [YEAR, "company"] if by_year else ["company"])


def state_summary(db: Database[MongoDocument]) -> pd.DataFrame:
    """Return ``agg_state_summary``: ``state`` x ``year`` with population and the stored rate.

    The row with a null ``state`` (missing or invalid source state) and the
    areas without a Census figure are kept with a null population.
    """
    projection = {"_id": 0, "state": 1, "year": 1, "complaints": 1, "population": 1, "population_year": 1}
    projection["complaints_per_100k"] = 1
    columns = [name for name in projection if name != "_id"]
    frame = pd.DataFrame(list(db[AGG_STATE_SUMMARY].find({}, projection)), columns=columns)
    frame["state"] = frame["state"].astype(object).where(frame["state"].notna(), None)
    for name in ("population", "population_year", "complaints_per_100k"):
        frame[name] = pd.to_numeric(frame[name], errors="coerce")
    frame["complaints"] = pd.to_numeric(frame["complaints"]).fillna(0).astype("int64")
    frame["year"] = pd.to_numeric(frame["year"]).astype("int64")
    return frame.sort_values(["year", "state"], na_position="last", key=_sort_key).reset_index(drop=True)


def era_cross_tab(db: Database[MongoDocument], dimension: str) -> pd.DataFrame:
    """Return complaints per ``taxonomy_era`` x ``dimension`` from the ``complaints`` collection.

    The only complaint-level read of the analysis: no aggregate holds the
    taxonomy era next to a harmonised field. One ``$group``; the result has a
    few rows and also carries the first and last ``date_received`` of each
    cell (as dates).
    """
    pipeline: list[dict[str, Any]] = [
        {
            "$group": {
                "_id": {"taxonomy_era": "$taxonomy_era", dimension: f"${dimension}"},
                "complaints": {"$sum": 1},
                "first_date_received": {"$min": "$date_received"},
                "last_date_received": {"$max": "$date_received"},
            }
        }
    ]
    records = [
        {
            "taxonomy_era": document["_id"].get("taxonomy_era"),
            dimension: document["_id"].get(dimension),
            "complaints": int(document["complaints"]),
            "first_date_received": _as_date(document["first_date_received"]),
            "last_date_received": _as_date(document["last_date_received"]),
        }
        for document in db[COMPLAINTS].aggregate(pipeline, allowDiskUse=True)
    ]
    columns = ["taxonomy_era", dimension, "complaints", "first_date_received", "last_date_received"]
    frame = pd.DataFrame(records, columns=columns)
    return frame.sort_values(["taxonomy_era", dimension], key=_sort_key).reset_index(drop=True)


def _as_date(value: Any) -> date | None:
    return value.date() if isinstance(value, datetime) else value


def collection_total(db: Database[MongoDocument], collection: str) -> int:
    """Return ``sum(complaints)`` of an aggregate collection, or the document count of ``complaints``."""
    if collection == COMPLAINTS:
        return int(db[COMPLAINTS].count_documents({}))
    result = list(
        db[collection].aggregate([{"$group": {"_id": None, "complaints": {"$sum": "$complaints"}}}])
    )
    return int(result[0]["complaints"]) if result else 0


def collection_totals(db: Database[MongoDocument]) -> dict[str, int]:
    """Return the complaint total of ``complaints`` and of each aggregate collection."""
    return {name: collection_total(db, name) for name in (COMPLAINTS, *AGGREGATE_COLLECTIONS)}

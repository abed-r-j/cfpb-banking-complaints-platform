"""Index definitions of the serving layer, each with the query it exists for.

Compound indexes follow the ESR rule (Equality, Sort, Range): the field the
dashboard filters by equality comes first and the ``date_received`` range
last, so the index bounds cover exactly the documents of the filter.
``database/benchmark_indexes.py`` measures every decision made here.

Run ``python -m database.indexes`` to create the indexes, or
``python -m database.indexes --markdown`` to print the table used in
``database/schema.md``.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass

from pymongo import ASCENDING, DESCENDING
from pymongo.collection import Collection
from pymongo.database import Database

from config.logging import get_logger, setup_logging
from database.client import (
    AGG_COMPANY_MONTHLY,
    AGG_ISSUE_MONTHLY,
    AGG_MONTHLY_CUBE,
    AGG_STATE_SUMMARY,
    COMPLAINTS,
    PIPELINE_RUNS,
    QUALITY_REPORTS,
    MongoDocument,
    mongo_database,
)

log = get_logger(__name__)


@dataclass(frozen=True)
class IndexSpec:
    """One index: where it is, its keys and the reason it exists."""

    collection: str
    name: str
    keys: tuple[tuple[str, int], ...]
    rationale: str
    unique: bool = False

    @property
    def key_document(self) -> dict[str, int]:
        """The key pattern as MongoDB shows it (``{"state": 1, "date_received": 1}``)."""
        return dict(self.keys)


INDEX_SPECS: tuple[IndexSpec, ...] = (
    IndexSpec(
        COMPLAINTS,
        "uq_complaint_id",
        (("complaint_id", ASCENDING),),
        "One document per complaint: rejects a second document with the same identifier.",
        unique=True,
    ),
    IndexSpec(
        COMPLAINTS,
        "ix_date_received",
        (("date_received", ASCENDING),),
        "Period filter with no other filter, latest-date lookup for freshness, sort by date.",
    ),
    IndexSpec(
        COMPLAINTS,
        "ix_state_date",
        (("state", ASCENDING), ("date_received", ASCENDING)),
        "State filter (equality) plus period (range): the geographic drill-down.",
    ),
    IndexSpec(
        COMPLAINTS,
        "ix_subproduct_issue_date",
        (("sub_product_std", ASCENDING), ("issue_group_std", ASCENDING), ("date_received", ASCENDING)),
        "Sub-product and issue-group filters (equality) plus period (range): the issue-mix views.",
    ),
    IndexSpec(
        COMPLAINTS,
        "ix_company_date",
        (("company", ASCENDING), ("date_received", ASCENDING)),
        "Company filter (equality, very selective) plus period (range): the company profile.",
    ),
    IndexSpec(
        COMPLAINTS,
        "ix_channel_date",
        (("submitted_via", ASCENDING), ("date_received", ASCENDING)),
        "Submission-channel filter (equality) plus period (range): the channel-shift view.",
    ),
    IndexSpec(
        COMPLAINTS,
        "ix_response_date",
        (("company_response_std", ASCENDING), ("date_received", ASCENDING)),
        "Response-category filter (equality) plus period (range): useful for the rare categories only.",
    ),
    IndexSpec(
        AGG_MONTHLY_CUBE,
        "ix_month_state",
        (("year_month", ASCENDING), ("state", ASCENDING)),
        "Every dashboard view bounds the period first; the state follows for the map and state filter.",
    ),
    IndexSpec(
        AGG_ISSUE_MONTHLY,
        "ix_month_subproduct",
        (("year_month", ASCENDING), ("sub_product_std", ASCENDING)),
        "Issue and sub-issue breakdown for a period, optionally for one sub-product.",
    ),
    IndexSpec(
        AGG_COMPANY_MONTHLY,
        "ix_month_company",
        (("year_month", ASCENDING), ("company", ASCENDING)),
        "Company shares for a period (the top-companies view).",
    ),
    IndexSpec(
        AGG_COMPANY_MONTHLY,
        "ix_company_month",
        (("company", ASCENDING), ("year_month", ASCENDING)),
        "Monthly series of one company (equality on company, then the period range).",
    ),
    IndexSpec(
        AGG_STATE_SUMMARY,
        "ix_year_state",
        (("year", ASCENDING), ("state", ASCENDING)),
        "Complaints per 100,000 residents for one year (the state map).",
    ),
    IndexSpec(
        PIPELINE_RUNS,
        "ix_run_type_started",
        (("run_type", ASCENDING), ("started_at", DESCENDING)),
        "Latest run of each type (ingestion, serving load, pipeline command) for the status view.",
    ),
    IndexSpec(
        QUALITY_REPORTS,
        "ix_generated_at",
        (("generated_at", DESCENDING),),
        "Latest quality report first.",
    ),
)


def specs_for(collection: str) -> tuple[IndexSpec, ...]:
    """Return the index specifications of ``collection``."""
    return tuple(spec for spec in INDEX_SPECS if spec.collection == collection)


def secondary_specs_for(collection: str) -> tuple[IndexSpec, ...]:
    """Return the non-unique (query-only) index specifications of ``collection``."""
    return tuple(spec for spec in specs_for(collection) if not spec.unique)


def create_collection_indexes(
    collection: Collection[MongoDocument], specs: tuple[IndexSpec, ...]
) -> list[str]:
    """Create ``specs`` on ``collection`` (a no-op for indexes that already exist)."""
    return [collection.create_index(list(spec.keys), name=spec.name, unique=spec.unique) for spec in specs]


def ensure_indexes(db: Database[MongoDocument]) -> dict[str, list[str]]:
    """Create every index of the serving layer and return the names per collection."""
    created: dict[str, list[str]] = {}
    for name in dict.fromkeys(spec.collection for spec in INDEX_SPECS):
        created[name] = create_collection_indexes(db[name], specs_for(name))
    log.info("indexes ensured", extra={"indexes": created})
    return created


def drop_secondary_indexes(db: Database[MongoDocument], collection: str) -> list[str]:
    """Drop the query-only indexes of ``collection`` (``_id`` and unique indexes stay)."""
    existing = db[collection].index_information()
    dropped = [spec.name for spec in secondary_specs_for(collection) if spec.name in existing]
    for name in dropped:
        db[collection].drop_index(name)
    return dropped


def index_table_markdown() -> str:
    """Return the index table (collection, name, keys, unique, rationale) as Markdown."""
    lines = [
        "| Collection | Index | Keys | Unique | Rationale |",
        "|---|---|---|---|---|",
    ]
    for spec in INDEX_SPECS:
        keys = json.dumps(spec.key_document)
        unique = "yes" if spec.unique else "no"
        lines.append(f"| `{spec.collection}` | `{spec.name}` | `{keys}` | {unique} | {spec.rationale} |")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """Create the indexes, or print the Markdown table with ``--markdown``."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--markdown", action="store_true", help="print the index table and exit")
    arguments = parser.parse_args(argv)
    if arguments.markdown:
        print(index_table_markdown())
        return 0
    setup_logging()
    with mongo_database() as db:
        print(json.dumps(ensure_indexes(db)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Synthetic curated dataset and aggregates for the database tests.

The rows are generated (seeded, deterministic) in the curated schema of the
platform contract and written as Parquet in the same layout the Spark curation
job produces (``year=YYYY/month=MM`` partitions, ``_SUCCESS`` marker), so the
MongoDB load can be tested without a Spark session. The complaints are
artificial: identifiers start at 9,000,000,001 and company names are invented.
"""

from __future__ import annotations

import hashlib
import json
import random
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from database.lake import CURRENT_POINTER_NAME, Lake

FIRST_COMPLAINT_ID = 9_000_000_001
CURATION_RUN_ID = "20260101T000000Z-0000abcd"
MAPPING_VERSION = "1.0.0"
INGESTED_AT = datetime(2026, 1, 1, 6, 30, 15, 123000, tzinfo=UTC)
CURATED_AT = datetime(2026, 1, 1, 7, 0, 0, tzinfo=UTC)

SUB_PRODUCTS = ("Checking account", "Savings account", "CD (Certificate of Deposit)", "Unknown")
ISSUE_GROUPS = (
    "Account opening, closing, or management",
    "Deposits and withdrawals",
    "Low funds / overdraft",
    "Debit or ATM card",
)
RESPONSES = ("Closed with explanation", "Closed with monetary relief", "In progress", "Untimely response")
CHANNELS = ("Web", "Phone", "Referral", "Postal mail")
STATES = ("CA", "TX", "NY", "FL", None)
COMPANIES = ("Example Bank A", "Example Bank B", "Example Credit Union C", "Example Savings D")
POPULATION = {"CA": 39_000_000, "TX": 30_000_000, "NY": 19_500_000, "FL": 22_500_000}

COMPLAINT_SCHEMA = pa.schema(
    [
        ("complaint_id", pa.int64()),
        ("date_received", pa.date32()),
        ("date_sent_to_company", pa.date32()),
        ("year_month", pa.string()),
        ("product_src", pa.string()),
        ("sub_product_src", pa.string()),
        ("issue_src", pa.string()),
        ("sub_issue_src", pa.string()),
        ("product_std", pa.string()),
        ("sub_product_std", pa.string()),
        ("issue_group_std", pa.string()),
        ("taxonomy_era", pa.string()),
        ("taxonomy_anomaly", pa.bool_()),
        ("ambiguous_legacy", pa.bool_()),
        ("company", pa.string()),
        ("company_public_response", pa.string()),
        ("company_response_src", pa.string()),
        ("company_response_std", pa.string()),
        ("timely_response", pa.bool_()),
        ("timely_src", pa.string()),
        ("state", pa.string()),
        ("state_src", pa.string()),
        ("state_category", pa.string()),
        ("zip_code", pa.string()),
        ("zip_quality", pa.string()),
        ("zip3", pa.string()),
        ("tags_src", pa.string()),
        ("tag_older_american", pa.bool_()),
        ("tag_servicemember", pa.bool_()),
        ("submitted_via", pa.string()),
        ("days_to_referral", pa.int32()),
        ("referral_interval_flag", pa.string()),
        ("source_system", pa.string()),
        ("source_object", pa.string()),
        ("ingest_run_id", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
        ("record_hash", pa.string()),
        ("curation_run_id", pa.string()),
        ("curated_at", pa.timestamp("us", tz="UTC")),
    ]
)
"""Columns stored inside the Parquet files (``year`` and ``month`` live in the path)."""


def record_hash(row: dict[str, Any]) -> str:
    """Return a stable hash of the source-like fields of a synthetic row."""
    fields = ("complaint_id", "date_received", "sub_product_src", "issue_src", "company", "state_src")
    fields += ("company_response_src", "timely_src", "submitted_via", "date_sent_to_company")
    return hashlib.sha256("|".join(str(row.get(name)) for name in fields).encode()).hexdigest()


def _interval(rng: random.Random) -> tuple[int | None, str]:
    draw = rng.random()
    if draw < 0.05:
        return None, "missing_date"
    if draw < 0.08:
        return -rng.randint(1, 3), "negative"
    return rng.choice((0, 0, 0, 1, 2, 5, 12)), "ok"


def make_row(complaint_id: int, rng: random.Random) -> dict[str, Any]:
    """Return one synthetic curated row."""
    received = date(2015, 1, 1) + timedelta(days=rng.randrange(0, 365 * 4))
    legacy = received < date(2017, 4, 23)
    days, flag = _interval(rng)
    timely_draw = rng.random()
    timely = None if timely_draw < 0.02 else timely_draw < 0.95
    state = rng.choice(STATES)
    tags = rng.choice((None, None, None, "Older American", "Servicemember", "Older American, Servicemember"))
    sub_product = rng.choice(SUB_PRODUCTS)
    issue_group = rng.choice(ISSUE_GROUPS)
    response = rng.choice(RESPONSES)
    row: dict[str, Any] = {
        "complaint_id": complaint_id,
        "date_received": received,
        "date_sent_to_company": None if days is None else received + timedelta(days=days),
        "year": received.year,
        "month": received.month,
        "year_month": f"{received.year:04d}-{received.month:02d}",
        "product_src": "Bank account or service" if legacy else "Checking or savings account",
        "sub_product_src": None if sub_product == "Unknown" else sub_product,
        "issue_src": issue_group,
        "sub_issue_src": None if legacy else rng.choice((None, "Fee problem", "Banking errors")),
        "product_std": "Checking or savings account",
        "sub_product_std": sub_product,
        "issue_group_std": issue_group,
        "taxonomy_era": "legacy_pre_2017-04" if legacy else "current",
        "taxonomy_anomaly": False,
        "ambiguous_legacy": False,
        "company": rng.choice(COMPANIES),
        "company_public_response": None,
        "company_response_src": response,
        "company_response_std": response,
        "timely_response": timely,
        "timely_src": None if timely is None else ("Yes" if timely else "No"),
        "state": state,
        "state_src": state,
        "state_category": "missing" if state is None else "state",
        "zip_code": None if state is None else "123XX",
        "zip_quality": "missing" if state is None else "masked3",
        "zip3": None if state is None else "123",
        "tags_src": tags,
        "tag_older_american": bool(tags and "Older American" in tags),
        "tag_servicemember": bool(tags and "Servicemember" in tags),
        "submitted_via": rng.choice(CHANNELS),
        "days_to_referral": days,
        "referral_interval_flag": flag,
        "source_system": "full_csv",
        "source_object": "raw/cfpb/full_load/ingest_date=2026-01-01/extracted/complaints.csv",
        "ingest_run_id": "20260101T000000Z-00001111",
        "ingested_at": INGESTED_AT,
        "curation_run_id": CURATION_RUN_ID,
        "curated_at": CURATED_AT,
    }
    row["record_hash"] = record_hash(row)
    return row


def make_curated_rows(count: int = 400, seed: int = 20261128) -> list[dict[str, Any]]:
    """Return ``count`` deterministic synthetic curated rows with consecutive identifiers."""
    rng = random.Random(seed)
    return [make_row(FIRST_COMPLAINT_ID + offset, rng) for offset in range(count)]


def change_response(row: dict[str, Any], response: str) -> dict[str, Any]:
    """Return a revised copy of ``row`` (new response category and therefore a new hash)."""
    revised = {**row, "company_response_src": response, "company_response_std": response}
    revised["record_hash"] = record_hash(revised)
    return revised


# ---------------------------------------------------------------- aggregates
def _group(
    rows: Iterable[dict[str, Any]],
    dimensions: Sequence[str],
    measures: dict[str, Callable[[dict[str, Any]], int]],
) -> list[dict[str, Any]]:
    totals: dict[tuple[Any, ...], dict[str, int]] = defaultdict(lambda: dict.fromkeys(measures, 0))
    for row in rows:
        bucket = totals[tuple(row[name] for name in dimensions)]
        for name, measure in measures.items():
            bucket[name] += measure(row)
    return [dict(zip(dimensions, key, strict=True)) | values for key, values in totals.items()]


_TIMELY_MEASURES: dict[str, Callable[[dict[str, Any]], int]] = {
    "complaints": lambda row: 1,
    "timely_yes": lambda row: int(row["timely_response"] is True),
    "timely_no": lambda row: int(row["timely_response"] is False),
    "timely_invalid": lambda row: int(row["timely_response"] is None),
}


def monthly_cube(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return ``agg_monthly_cube`` computed from ``rows``."""
    dimensions = (
        "year_month",
        "sub_product_std",
        "state",
        "submitted_via",
        "issue_group_std",
        "company_response_std",
    )
    measures = {
        **_TIMELY_MEASURES,
        "interval_n": lambda row: int(row["referral_interval_flag"] == "ok"),
        "interval_sum_days": lambda row: (
            row["days_to_referral"] if row["referral_interval_flag"] == "ok" else 0
        ),
        "interval_negative": lambda row: int(row["referral_interval_flag"] == "negative"),
        "interval_missing": lambda row: int(row["referral_interval_flag"] == "missing_date"),
        "tag_older_american": lambda row: int(row["tag_older_american"]),
        "tag_servicemember": lambda row: int(row["tag_servicemember"]),
    }
    return _group(rows, dimensions, measures)


def issue_monthly(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return ``agg_issue_monthly`` computed from ``rows``."""
    dimensions = ("year_month", "taxonomy_era", "sub_product_std", "issue_src", "sub_issue_src")
    return _group(rows, dimensions, {"complaints": lambda row: 1})


def response_measure_name(company_response_std: str) -> str:
    """Return the measure name of a response category (same rule as ``processing.aggregates``)."""
    slug = re.sub(r"[^a-z0-9]+", "_", company_response_std.lower()).strip("_")
    return f"response_{slug}"


def _response_measure(category: str) -> Callable[[dict[str, Any]], int]:
    return lambda row: int(row["company_response_std"] == category)


def company_monthly(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return ``agg_company_monthly`` computed from ``rows``."""
    responses = sorted({row["company_response_std"] for row in rows} | set(RESPONSES))
    measures = {
        **_TIMELY_MEASURES,
        **{response_measure_name(category): _response_measure(category) for category in responses},
    }
    return _group(rows, ("year_month", "company", "sub_product_std"), measures)


def state_summary(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return ``agg_state_summary`` computed from ``rows`` (null state kept, no population)."""
    summary = _group(rows, ("state", "year"), {"complaints": lambda row: 1})
    for entry in summary:
        population = POPULATION.get(entry["state"])
        entry["population"] = population
        entry["population_year"] = None if population is None else entry["year"]
        entry["complaints_per_100k"] = (
            None if population is None else round(entry["complaints"] * 100_000 / population, 4)
        )
    return summary


AGGREGATE_BUILDERS: dict[str, Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]]] = {
    "agg_monthly_cube": monthly_cube,
    "agg_issue_monthly": issue_monthly,
    "agg_company_monthly": company_monthly,
    "agg_state_summary": state_summary,
}

_AGGREGATE_TYPES: dict[str, pa.DataType] = {
    "state": pa.string(),
    "sub_issue_src": pa.string(),
    "population": pa.int64(),
    "population_year": pa.int32(),
    "complaints_per_100k": pa.float64(),
}


def _aggregate_table(rows: list[dict[str, Any]]) -> pa.Table:
    names = list(rows[0]) if rows else []
    columns = {name: pa.array([row[name] for row in rows], type=_AGGREGATE_TYPES.get(name)) for name in names}
    return pa.table(columns)


# ------------------------------------------------------------------- writing
def write_curated_lake(
    directory: Path,
    rows: Sequence[dict[str, Any]],
    *,
    aggregates: dict[str, list[dict[str, Any]]] | None = None,
    quality_status: str | None = "pass",
    with_pointer: bool = True,
    mapping_version: str = MAPPING_VERSION,
    declared_rows: int | None = None,
) -> Lake:
    """Write ``rows`` and their aggregates under ``directory`` and return the lake.

    ``aggregates`` overrides the computed aggregates (to simulate an
    inconsistent publication). Existing curated files are replaced, like a
    curation run that rewrites the dataset. The ``_CURRENT.json`` pointer has
    the keys ``processing.jobs.curate`` writes; ``declared_rows`` overrides
    the row count it states.
    """
    lake = Lake.local(directory.as_posix())
    layout = lake.layout
    complaints_root = directory / layout.curated_complaints_prefix()
    aggregates_root = directory / layout.curated_aggregates_root_prefix()
    for root in (complaints_root, aggregates_root):
        if root.exists():
            for path in sorted(root.rglob("*"), reverse=True):
                path.rmdir() if path.is_dir() else path.unlink()

    partitions: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        partitions[(row["year"], row["month"])].append(row)
    for (year, month), members in partitions.items():
        target = directory / layout.curated_complaints_partition_prefix(year, month)
        target.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(members, schema=COMPLAINT_SCHEMA), target / "part-00000.parquet")
    complaints_root.mkdir(parents=True, exist_ok=True)
    (complaints_root / "_SUCCESS").write_bytes(b"")

    computed = {name: builder(rows) for name, builder in AGGREGATE_BUILDERS.items()}
    for name, aggregate_rows in {**computed, **(aggregates or {})}.items():
        target = directory / layout.curated_aggregate_prefix(name)
        target.mkdir(parents=True, exist_ok=True)
        pq.write_table(_aggregate_table(aggregate_rows), target / "part-00000.parquet")
        (target / "_SUCCESS").write_bytes(b"")

    if quality_status is not None:
        report = directory / layout.quality_report(CURATION_RUN_ID)
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text(
            json.dumps(
                {
                    "run_id": CURATION_RUN_ID,
                    "generated_at": CURATED_AT.isoformat(),
                    "status": quality_status,
                    "reconciliation": {"curated_rows": len(rows), "balanced": True},
                    "checks": [],
                }
            ),
            encoding="utf-8",
        )
    if with_pointer:
        pointer = {
            "curation_run_id": CURATION_RUN_ID,
            "curated_at": CURATED_AT.isoformat(),
            "quality_status": quality_status,
            "quality_report": layout.quality_report(CURATION_RUN_ID),
            "mapping_version": mapping_version,
            "counts": {"curated_rows": len(rows) if declared_rows is None else declared_rows},
            "curated_prefix": layout.curated_complaints_prefix(),
            "aggregates_prefix": layout.curated_aggregates_root_prefix(),
            "partition_columns": ["year", "month"],
        }
        (complaints_root / CURRENT_POINTER_NAME).write_text(json.dumps(pointer), encoding="utf-8")
    return lake

"""Spark aggregations that feed the quality report.

Every ``collect_*`` function runs a handful of actions on a cached frame and
returns a plain dictionary; ``processing.quality`` turns those dictionaries
into the report and evaluates the checks.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from processing.reference import CurationRules
from processing.transforms import (
    DEDUP_CONFLICTING,
    DEDUP_EXACT,
    DEDUP_KEPT,
    INTERVAL_MISSING_DATE,
    INTERVAL_NEGATIVE,
    REJECT_REASONS,
    STATE_INVALID,
    STATE_MISSING,
    ZIP_INVALID,
    ZIP_MISSING,
    conflicting_field_counts,
    reject_reason_description,
)

_MAX_LISTED_COMBINATIONS = 50


def _count_if(condition: Column) -> Column:
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0))


def _grouped_counts(frame: DataFrame, column: str) -> dict[str, int]:
    rows = frame.groupBy(column).count().collect()
    return {str(row[column]): int(row["count"]) for row in sorted(rows, key=lambda row: str(row[column]))}


def _examples(
    frame: DataFrame, condition: Column, columns: Sequence[str], limit: int
) -> list[dict[str, Any]]:
    """Return up to ``limit`` example rows, chosen deterministically (smallest values first)."""
    selected = frame.where(condition).select(*columns)
    rows = selected.orderBy(*[F.col(name).asc_nulls_last() for name in columns]).limit(limit).collect()
    return [{name: (None if row[name] is None else str(row[name])) for name in columns} for row in rows]


def collect_curated_metrics(enriched: DataFrame, rules: CurationRules) -> dict[str, Any]:
    """Aggregate the kept rows once: counts, null counts, extremes and distributions.

    ``enriched`` is the de-duplicated frame of kept rows, still carrying the
    helper flags of ``processing.transforms``.
    """
    null_fields = (
        "complaint_id",
        "date_received",
        "date_sent_to_company",
        "product_src",
        "sub_product_src",
        "issue_src",
        "company",
        "company_public_response",
        "company_response_src",
        "timely_src",
        "state_src",
        "zip_code",
        "tags_src",
    )
    sub_issue_null = F.col("sub_issue_src").isNull()
    aggregates = [
        F.count(F.lit(1)).alias("curated_rows"),
        F.countDistinct("complaint_id").alias("distinct_complaint_ids"),
        *[_count_if(F.col(name).isNull()).alias(f"null__{name}") for name in null_fields],
        _count_if(sub_issue_null & ~F.col("sub_issue_not_applicable")).alias("null__sub_issue_src"),
        _count_if(F.col("sub_issue_not_applicable")).alias("na__sub_issue_src"),
        _count_if(F.col("submitted_via") == rules.unknown_submitted_via).alias("null__submitted_via"),
        _count_if(F.col("state_category") == STATE_MISSING).alias("state_missing"),
        _count_if(F.col("zip_quality") == ZIP_MISSING).alias("zip_missing"),
        _count_if(F.col("timely_response").isNull()).alias("timely_invalid"),
        _count_if(F.col("referral_interval_flag") == INTERVAL_NEGATIVE).alias("negative_intervals"),
        _count_if(F.col("taxonomy_anomaly")).alias("taxonomy_anomalies"),
        F.min("date_received").alias("earliest_date_received"),
        F.max("date_received").alias("latest_date_received"),
        F.max("ingested_at").alias("latest_ingested_at"),
    ]
    row = enriched.agg(*aggregates).collect()[0]
    completeness = {name: {"null_count": int(row[f"null__{name}"])} for name in null_fields}
    completeness["sub_issue_src"] = {
        "null_count": int(row["null__sub_issue_src"]),
        "not_applicable": int(row["na__sub_issue_src"]),
    }
    completeness["submitted_via"] = {"null_count": int(row["null__submitted_via"])}
    return {
        "curated_rows": int(row["curated_rows"]),
        "distinct_complaint_ids": int(row["distinct_complaint_ids"]),
        "null_complaint_id": int(row["null__complaint_id"]),
        "null_date_received": int(row["null__date_received"]),
        "state_missing": int(row["state_missing"]),
        "zip_missing": int(row["zip_missing"]),
        "timely_invalid": int(row["timely_invalid"]),
        "negative_intervals": int(row["negative_intervals"]),
        "taxonomy_anomalies": int(row["taxonomy_anomalies"]),
        "earliest_date_received": row["earliest_date_received"],
        "latest_date_received": row["latest_date_received"],
        "latest_ingested_at": row["latest_ingested_at"],
        "completeness": completeness,
        "rows_by_source_system": _grouped_counts(enriched, "source_system"),
        "rows_by_taxonomy_era": _grouped_counts(enriched, "taxonomy_era"),
        "rows_by_issue_group": _grouped_counts(enriched, "issue_group_std"),
    }


def collect_validity_flags(enriched: DataFrame, max_examples: int) -> dict[str, Any]:
    """Count the suspicious-but-kept conditions and pick examples for each."""
    rules: dict[str, tuple[Column, tuple[str, ...]]] = {
        "negative_referral_interval": (
            F.col("referral_interval_flag") == INTERVAL_NEGATIVE,
            ("complaint_id", "date_received", "date_sent_to_company", "days_to_referral"),
        ),
        "unparseable_date_sent_to_company": (
            F.col("date_sent_invalid"),
            ("complaint_id", "date_sent_to_company_raw"),
        ),
        "missing_date_sent_to_company": (
            (F.col("referral_interval_flag") == INTERVAL_MISSING_DATE) & ~F.col("date_sent_invalid"),
            ("complaint_id", "date_received"),
        ),
        "invalid_state": (F.col("state_category") == STATE_INVALID, ("complaint_id", "state_src")),
        "invalid_timely_response": (F.col("timely_response").isNull(), ("complaint_id", "timely_src")),
        "invalid_zip_code": (F.col("zip_quality") == ZIP_INVALID, ("complaint_id", "zip_code")),
    }
    counts = enriched.agg(*[_count_if(condition).alias(name) for name, (condition, _) in rules.items()])
    totals = counts.collect()[0]
    return {
        name: {
            "count": int(totals[name]),
            "examples": _examples(enriched, condition, columns, max_examples) if totals[name] else [],
        }
        for name, (condition, columns) in rules.items()
    }


def collect_rejections(rejected: DataFrame, rules: CurationRules, max_examples: int) -> dict[str, Any]:
    """Count quarantined rows per reason and pick examples (raw identifier and date)."""
    columns = ("complaint_id_raw", "date_received_raw", "source_object")
    counts = rejected.agg(
        F.count(F.lit(1)).alias("rejected_rows"),
        *[_count_if(F.array_contains("reject_reasons", reason)).alias(reason) for reason in REJECT_REASONS],
    ).collect()[0]
    by_reason = {
        reason: {
            "description": reject_reason_description(reason, rules),
            "count": int(counts[reason]),
            "examples": (
                _examples(rejected, F.array_contains("reject_reasons", reason), columns, max_examples)
                if counts[reason]
                else []
            ),
        }
        for reason in REJECT_REASONS
    }
    return {"rejected_rows": int(counts["rejected_rows"]), "by_reason": by_reason}


def collect_duplicates(deduplicated: DataFrame) -> dict[str, Any]:
    """Count exact and conflicting duplicates and which fields the conflicts touch."""
    counts = deduplicated.agg(
        _count_if(F.col("dedup_status") == DEDUP_EXACT).alias("exact"),
        _count_if(F.col("dedup_status") == DEDUP_CONFLICTING).alias("conflicting"),
        _count_if((F.col("dedup_status") == DEDUP_KEPT) & (F.col("versions") > 1)).alias("ids_with_versions"),
    ).collect()[0]
    by_field: dict[str, int] = {}
    if counts["conflicting"]:
        rows = conflicting_field_counts(deduplicated).collect()
        by_field = {
            row["field"]: int(row["differing_versions"])
            for row in sorted(rows, key=lambda row: (-int(row["differing_versions"]), row["field"]))
            if row["differing_versions"]
        }
    return {
        "exact_duplicates_removed": int(counts["exact"]),
        "conflicting_duplicates_removed": int(counts["conflicting"]),
        "complaint_ids_with_several_versions": int(counts["ids_with_versions"]),
        "conflicting_versions_by_differing_field": by_field,
    }


def _combinations(frame: DataFrame, condition: Column, columns: Sequence[str]) -> list[dict[str, Any]]:
    rows = frame.where(condition).groupBy(*columns).count().collect()
    ordered = sorted(rows, key=lambda row: (-int(row["count"]), [str(row[name]) for name in columns]))
    return [{**{name: row[name] for name in columns}, "rows": int(row["count"])} for row in ordered]


def collect_consistency(enriched: DataFrame) -> dict[str, Any]:
    """List unmapped label combinations and taxonomy anomalies."""
    unmapped_pairs = _combinations(
        enriched, F.col("sub_product_unmapped"), ("product_src", "sub_product_src")
    )
    unmapped_issues = _combinations(
        enriched, F.col("issue_unmapped"), ("product_src", "issue_src", "sub_issue_src")
    )
    anomalies = _combinations(enriched, F.col("taxonomy_anomaly"), ("issue_src", "sub_product_src"))
    flags = enriched.agg(
        _count_if(F.col("taxonomy_anomaly")).alias("anomalies"),
        _count_if(F.col("ambiguous_legacy")).alias("ambiguous"),
    ).collect()[0]
    return {
        "unmapped_label_combinations": len(unmapped_pairs) + len(unmapped_issues),
        "unmapped_sub_product_pairs": unmapped_pairs[:_MAX_LISTED_COMBINATIONS],
        "unmapped_issue_combinations": unmapped_issues[:_MAX_LISTED_COMBINATIONS],
        "rows_with_unmapped_sub_product": sum(entry["rows"] for entry in unmapped_pairs),
        "rows_with_unmapped_issue": sum(entry["rows"] for entry in unmapped_issues),
        "taxonomy_anomaly_rows": int(flags["anomalies"]),
        "taxonomy_anomalies_by_issue": anomalies[:_MAX_LISTED_COMBINATIONS],
        "ambiguous_legacy_rows": int(flags["ambiguous"]),
    }

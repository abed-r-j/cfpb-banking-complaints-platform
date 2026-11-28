"""Data quality report of a curation run.

This module is pure Python (reconciliation arithmetic, check evaluation, report
assembly) and does not import Spark, so the pass/warn/fail logic is tested on
plain dictionaries. The numbers come from ``processing.quality_metrics``, which
runs the Spark aggregations.

The report layout follows section 6 of ``docs/design/platform-contract.md``;
thresholds come from ``config/quality_thresholds.yaml``.
"""

from __future__ import annotations

import operator
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any

STATUS_PASS, STATUS_WARN, STATUS_FAIL = "pass", "warn", "fail"
SEVERITIES: tuple[str, ...] = (STATUS_FAIL, STATUS_WARN)

_OPERATORS: dict[str, Callable[[Any, Any], bool]] = {
    ">": operator.gt,
    ">=": operator.ge,
    "<": operator.lt,
    "<=": operator.le,
    "==": operator.eq,
    "!=": operator.ne,
}

_COMPLETENESS_NOTES: dict[str, str] = {
    "sub_issue_src": (
        "not_applicable = null sub-issue on a legacy complaint or on a current issue that has no "
        "sub-issue by design"
    ),
    "company_public_response": "optional by design: a company may choose not to publish a response",
    "tags_src": "optional by design: null means that no tag applies",
    "submitted_via": "counted on the curated value: null in the source is stored as the unknown label",
}


# ------------------------------------------------------------------- pure: arithmetic
def _share(part: int, whole: int) -> float:
    """Return ``part / whole`` rounded to six decimals (0.0 when ``whole`` is 0)."""
    return round(part / whole, 6) if whole else 0.0


def build_reconciliation(
    *,
    raw_full_rows_total: int,
    raw_full_rows_in_scope: int,
    raw_api_rows: int,
    raw_api_rows_in_scope: int,
    rejected: int,
    exact_duplicates_removed: int,
    conflicting_duplicates_removed: int,
    curated_rows: int,
) -> dict[str, Any]:
    """Return the reconciliation block: every input row is accounted for exactly once.

    ``in_scope_inputs - rejected - duplicates_removed`` must equal
    ``curated_rows``; ``difference`` is the signed gap and ``balanced`` says
    whether it is zero.
    """
    in_scope_inputs = raw_full_rows_in_scope + raw_api_rows_in_scope
    duplicates_removed = exact_duplicates_removed + conflicting_duplicates_removed
    difference = in_scope_inputs - rejected - duplicates_removed - curated_rows
    return {
        "raw_full_rows_total": raw_full_rows_total,
        "raw_full_rows_in_scope": raw_full_rows_in_scope,
        "raw_api_rows": raw_api_rows,
        "raw_api_rows_in_scope": raw_api_rows_in_scope,
        "in_scope_inputs": in_scope_inputs,
        "out_of_scope": (raw_full_rows_total - raw_full_rows_in_scope)
        + (raw_api_rows - raw_api_rows_in_scope),
        "rejected": rejected,
        "exact_duplicates_removed": exact_duplicates_removed,
        "conflicting_duplicates_removed": conflicting_duplicates_removed,
        "duplicates_removed": duplicates_removed,
        "curated_rows": curated_rows,
        "difference": difference,
        "balanced": difference == 0,
    }


def build_completeness(curated_rows: int, counts: Mapping[str, Mapping[str, int]]) -> dict[str, Any]:
    """Return the completeness block from per-field null and not-applicable counts.

    ``null_pct`` is the share of *applicable* rows that are null, in percent.
    """
    block: dict[str, Any] = {}
    for field, numbers in counts.items():
        not_applicable = int(numbers.get("not_applicable", 0))
        null_count = int(numbers["null_count"])
        applicable = curated_rows - not_applicable
        entry: dict[str, Any] = {
            "null_count": null_count,
            "not_applicable": not_applicable,
            "applicable_rows": applicable,
            "null_pct": round(100 * null_count / applicable, 4) if applicable else 0.0,
        }
        if field in _COMPLETENESS_NOTES:
            entry["note"] = _COMPLETENESS_NOTES[field]
        block[field] = entry
    return block


def build_freshness(
    *, latest_date_received: date | None, latest_ingested_at: datetime | None, as_of: date
) -> dict[str, Any]:
    """Return the freshness block; ``age_days`` is ``as_of`` minus the latest ``date_received``."""
    return {
        "as_of_date": as_of.isoformat(),
        "latest_date_received": None if latest_date_received is None else latest_date_received.isoformat(),
        "latest_ingested_at": _iso(latest_ingested_at),
        "age_days": None if latest_date_received is None else (as_of - latest_date_received).days,
    }


# ----------------------------------------------------------------------- pure: checks
def check_observations(
    *,
    reconciliation: Mapping[str, Any],
    curated: Mapping[str, Any],
    unmapped_label_combinations: int,
    freshness: Mapping[str, Any],
) -> dict[str, float | int | None]:
    """Return the observed value of every check named in ``quality_thresholds.yaml``."""
    rows = int(curated["curated_rows"])
    return {
        "duplicate_curated_ids": rows - int(curated["distinct_complaint_ids"]),
        "null_complaint_id": int(curated["null_complaint_id"]),
        "null_date_received": int(curated["null_date_received"]),
        "reconciliation_not_balanced": abs(int(reconciliation["difference"])),
        "rejected_share": _share(int(reconciliation["rejected"]), int(reconciliation["in_scope_inputs"])),
        "curated_rows_zero": rows,
        "missing_state_share": _share(int(curated["state_missing"]), rows),
        "missing_zip_share": _share(int(curated["zip_missing"]), rows),
        "invalid_timely_share": _share(int(curated["timely_invalid"]), rows),
        "negative_interval_share": _share(int(curated["negative_intervals"]), rows),
        "unmapped_labels": unmapped_label_combinations,
        "freshness_days": freshness["age_days"],
        "taxonomy_anomaly_share": _share(int(curated["taxonomy_anomalies"]), rows),
    }


def evaluate_check(
    definition: Mapping[str, Any], severity: str, observed: float | int | None
) -> dict[str, Any]:
    """Evaluate one threshold definition against its observed value.

    The check is violated when ``observed <operator> threshold`` holds; its
    status is then the severity (``fail`` or ``warn``), otherwise ``pass``. A
    value that could not be observed is never a pass.
    """
    if severity not in SEVERITIES:
        raise ValueError(f"unknown severity {severity!r} for check {definition.get('name')!r}")
    symbol = definition["operator"]
    if symbol not in _OPERATORS:
        raise ValueError(f"unknown operator {symbol!r} for check {definition['name']!r}")
    violated = observed is None or _OPERATORS[symbol](observed, definition["threshold"])
    return {
        "name": definition["name"],
        "dimension": definition["dimension"],
        "severity": severity,
        "description": definition.get("description"),
        "operator": symbol,
        "threshold": definition["threshold"],
        "unit": definition.get("unit"),
        "observed": observed,
        "status": severity if violated else STATUS_PASS,
    }


def evaluate_checks(
    observations: Mapping[str, float | int | None], thresholds: Mapping[str, Any]
) -> list[dict[str, Any]]:
    """Evaluate every fail and warn threshold; raise if a check has no observation.

    A check listed in the thresholds file but unknown to the code (or the
    other way round) is a configuration error, not something to skip.
    """
    definitions = [(severity, entry) for severity in SEVERITIES for entry in thresholds.get(severity) or []]
    names = [entry["name"] for _, entry in definitions]
    unknown = sorted(set(names) - set(observations))
    unused = sorted(set(observations) - set(names))
    if unknown or unused:
        raise ValueError(
            f"quality thresholds and observations disagree: no observation for {unknown}, "
            f"no threshold for {unused}"
        )
    return [evaluate_check(entry, severity, observations[entry["name"]]) for severity, entry in definitions]


def overall_status(checks: Sequence[Mapping[str, Any]]) -> str:
    """Return ``fail`` if any check failed, else ``warn`` if any warned, else ``pass``."""
    statuses = {check["status"] for check in checks}
    if STATUS_FAIL in statuses:
        return STATUS_FAIL
    return STATUS_WARN if STATUS_WARN in statuses else STATUS_PASS


def build_quality_report(
    *,
    run_id: str,
    generated_at: datetime,
    as_of: date,
    inputs: Mapping[str, Any],
    reconciliation: Mapping[str, Any],
    curated: Mapping[str, Any],
    duplicates: Mapping[str, Any],
    rejections: Mapping[str, Any],
    validity_flags: Mapping[str, Any],
    consistency: Mapping[str, Any],
    thresholds: Mapping[str, Any],
    mapping_version: str,
) -> dict[str, Any]:
    """Assemble the quality report from collected metrics (pure function)."""
    rows = int(curated["curated_rows"])
    freshness = build_freshness(
        latest_date_received=curated["latest_date_received"],
        latest_ingested_at=curated["latest_ingested_at"],
        as_of=as_of,
    )
    observations = check_observations(
        reconciliation=reconciliation,
        curated=curated,
        unmapped_label_combinations=int(consistency["unmapped_label_combinations"]),
        freshness=freshness,
    )
    checks = evaluate_checks(observations, thresholds)
    validity: dict[str, Any] = {}
    for name, entry in rejections["by_reason"].items():
        validity[name] = {
            **entry,
            "outcome": "rejected",
            "share_of_in_scope_inputs": _share(int(entry["count"]), int(reconciliation["in_scope_inputs"])),
        }
    for name, entry in validity_flags.items():
        validity[name] = {
            **entry,
            "outcome": "kept_and_flagged",
            "share_of_curated_rows": _share(int(entry["count"]), rows),
        }
    return {
        "run_id": run_id,
        "generated_at": generated_at.isoformat(),
        "mapping_version": mapping_version,
        "thresholds_version": str(thresholds.get("version")),
        "inputs": dict(inputs),
        "reconciliation": dict(reconciliation),
        "uniqueness": {
            "curated_rows": rows,
            "distinct_complaint_ids": int(curated["distinct_complaint_ids"]),
            "duplicate_curated_ids": rows - int(curated["distinct_complaint_ids"]),
            **duplicates,
        },
        "completeness": build_completeness(rows, curated["completeness"]),
        "validity": validity,
        "consistency": dict(consistency),
        "freshness": {**freshness, "earliest_date_received": _iso(curated["earliest_date_received"])},
        "distribution": {
            "rows_by_source_system": curated["rows_by_source_system"],
            "rows_by_taxonomy_era": curated["rows_by_taxonomy_era"],
            "rows_by_issue_group": curated["rows_by_issue_group"],
        },
        "checks": checks,
        "status": overall_status(checks),
    }


def _iso(value: date | datetime | None) -> str | None:
    """Format a date or an instant; a naive timestamp (as Spark returns it) is read as UTC."""
    if isinstance(value, datetime) and value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return None if value is None else value.isoformat()

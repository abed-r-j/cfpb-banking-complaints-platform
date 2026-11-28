"""Quality report logic on plain dictionaries: reconciliation, checks, status (no Spark)."""

from __future__ import annotations

import copy
from datetime import UTC, date, datetime
from typing import Any

import pytest

from config.settings import load_quality_thresholds
from processing.quality import (
    build_completeness,
    build_freshness,
    build_quality_report,
    build_reconciliation,
    check_observations,
    evaluate_check,
    evaluate_checks,
    overall_status,
)

pytestmark = pytest.mark.unit

AS_OF = date(2026, 11, 28)
GENERATED_AT = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)


def _reconciliation(**overrides: int) -> dict[str, Any]:
    numbers = {
        "raw_full_rows_total": 19_514_116,
        "raw_full_rows_in_scope": 503_228,
        "raw_api_rows": 1_200,
        "raw_api_rows_in_scope": 1_200,
        "rejected": 3,
        "exact_duplicates_removed": 1_000,
        "conflicting_duplicates_removed": 150,
        "curated_rows": 503_275,
    }
    return build_reconciliation(**{**numbers, **overrides})


def _curated(**overrides: Any) -> dict[str, Any]:
    metrics: dict[str, Any] = {
        "curated_rows": 1_000,
        "distinct_complaint_ids": 1_000,
        "null_complaint_id": 0,
        "null_date_received": 0,
        "state_missing": 10,
        "zip_missing": 20,
        "timely_invalid": 0,
        "negative_intervals": 1,
        "taxonomy_anomalies": 5,
        "earliest_date_received": date(2012, 3, 1),
        "latest_date_received": date(2026, 11, 27),
        "latest_ingested_at": GENERATED_AT,
        "completeness": {
            "state_src": {"null_count": 10},
            "sub_issue_src": {"null_count": 4, "not_applicable": 200},
        },
        "rows_by_source_system": {"full_csv": 990, "api": 10},
        "rows_by_taxonomy_era": {"current": 800, "legacy_pre_2017-04": 200},
        "rows_by_issue_group": {"Deposits and withdrawals": 1_000},
    }
    return {**metrics, **overrides}


def _report(
    curated: dict[str, Any] | None = None,
    reconciliation: dict[str, Any] | None = None,
    unmapped: int = 0,
    as_of: date = AS_OF,
) -> dict[str, Any]:
    balanced = build_reconciliation(
        raw_full_rows_total=5_000,
        raw_full_rows_in_scope=1_010,
        raw_api_rows=0,
        raw_api_rows_in_scope=0,
        rejected=2,
        exact_duplicates_removed=5,
        conflicting_duplicates_removed=3,
        curated_rows=1_000,
    )
    return build_quality_report(
        run_id="20261128T120000Z-aaaaaaaa",
        generated_at=GENERATED_AT,
        as_of=as_of,
        inputs={"fingerprint": "abc"},
        reconciliation=reconciliation or balanced,
        curated=curated or _curated(),
        duplicates={"exact_duplicates_removed": 5, "conflicting_duplicates_removed": 3},
        rejections={
            "rejected_rows": 2,
            "by_reason": {
                "missing_complaint_id": {"description": "missing complaint_id", "count": 2, "examples": []}
            },
        },
        validity_flags={
            "invalid_state": {"count": 4, "examples": [{"complaint_id": "1", "state_src": "ZZ"}]}
        },
        consistency={"unmapped_label_combinations": unmapped},
        thresholds=load_quality_thresholds(),
        mapping_version="1.0.0",
    )


def _statuses(report: dict[str, Any]) -> dict[str, str]:
    return {check["name"]: check["status"] for check in report["checks"]}


# ---------------------------------------------------------------------- reconciliation
def test_reconciliation_accounts_for_every_input_row() -> None:
    block = _reconciliation()
    assert block["in_scope_inputs"] == 503_228 + 1_200
    assert block["out_of_scope"] == 19_514_116 - 503_228
    assert block["duplicates_removed"] == 1_150
    assert block["in_scope_inputs"] - block["rejected"] - block["duplicates_removed"] == block["curated_rows"]
    assert (block["difference"], block["balanced"]) == (0, True)


@pytest.mark.parametrize(("curated_rows", "difference"), [(503_274, 1), (503_276, -1), (0, 503_275)])
def test_reconciliation_reports_the_signed_gap(curated_rows: int, difference: int) -> None:
    block = _reconciliation(curated_rows=curated_rows)
    assert (block["difference"], block["balanced"]) == (difference, False)


def test_out_of_scope_counts_both_sources() -> None:
    block = _reconciliation(raw_api_rows=1_210, curated_rows=503_275)
    assert block["out_of_scope"] == (19_514_116 - 503_228) + 10
    assert block["balanced"] is True


def test_reconciliation_of_an_empty_lake_is_balanced() -> None:
    block = build_reconciliation(
        raw_full_rows_total=0,
        raw_full_rows_in_scope=0,
        raw_api_rows=0,
        raw_api_rows_in_scope=0,
        rejected=0,
        exact_duplicates_removed=0,
        conflicting_duplicates_removed=0,
        curated_rows=0,
    )
    assert (block["in_scope_inputs"], block["balanced"]) == (0, True)


# ----------------------------------------------------------------- completeness/freshness
def test_completeness_excludes_not_applicable_rows_from_the_denominator() -> None:
    block = build_completeness(
        1_000, {"sub_issue_src": {"null_count": 4, "not_applicable": 200}, "state_src": {"null_count": 10}}
    )
    assert block["sub_issue_src"]["applicable_rows"] == 800
    assert block["sub_issue_src"]["null_pct"] == 0.5
    assert "by design" in block["sub_issue_src"]["note"]
    assert block["state_src"] == {
        "null_count": 10,
        "not_applicable": 0,
        "applicable_rows": 1_000,
        "null_pct": 1.0,
    }
    assert build_completeness(0, {"state_src": {"null_count": 0}})["state_src"]["null_pct"] == 0.0


def test_freshness_is_the_age_of_the_latest_date_received() -> None:
    block = build_freshness(
        latest_date_received=date(2026, 11, 20), latest_ingested_at=GENERATED_AT, as_of=AS_OF
    )
    assert block["age_days"] == 8
    assert block["latest_date_received"] == "2026-11-20"
    assert block["latest_ingested_at"] == "2026-11-28T12:00:00+00:00"
    naive = build_freshness(
        latest_date_received=date(2026, 11, 20),
        latest_ingested_at=datetime(2026, 11, 28, 18, 2, 2),
        as_of=AS_OF,
    )
    assert naive["latest_ingested_at"] == "2026-11-28T18:02:02+00:00"
    empty = build_freshness(latest_date_received=None, latest_ingested_at=None, as_of=AS_OF)
    assert (empty["age_days"], empty["latest_date_received"]) == (None, None)


# ------------------------------------------------------------------------------ checks
@pytest.mark.parametrize(
    ("operator", "threshold", "observed", "violated"),
    [
        (">", 0, 0, False),
        (">", 0, 1, True),
        (">", 0.005, 0.005, False),
        (">", 0.005, 0.0051, True),
        ("==", 0, 0, True),
        ("==", 0, 7, False),
        (">=", 5, 5, True),
        ("<", 5, 5, False),
        ("!=", 1, 2, True),
    ],
)
def test_a_check_is_violated_when_the_comparison_holds(
    operator: str, threshold: float, observed: float, violated: bool
) -> None:
    definition = {"name": "example", "dimension": "validity", "operator": operator, "threshold": threshold}
    assert evaluate_check(definition, "fail", observed)["status"] == ("fail" if violated else "pass")
    assert evaluate_check(definition, "warn", observed)["status"] == ("warn" if violated else "pass")


def test_a_value_that_cannot_be_observed_is_never_a_pass() -> None:
    definition = {"name": "freshness_days", "dimension": "freshness", "operator": ">", "threshold": 7}
    assert evaluate_check(definition, "warn", None)["status"] == "warn"
    assert evaluate_check(definition, "fail", None)["status"] == "fail"


def test_unknown_operator_or_severity_is_a_configuration_error() -> None:
    definition = {"name": "example", "dimension": "validity", "operator": "~", "threshold": 0}
    with pytest.raises(ValueError, match="unknown operator"):
        evaluate_check(definition, "fail", 1)
    with pytest.raises(ValueError, match="unknown severity"):
        evaluate_check({**definition, "operator": ">"}, "info", 1)


def test_thresholds_and_observations_must_name_the_same_checks() -> None:
    thresholds = load_quality_thresholds()
    observations = check_observations(
        reconciliation=_reconciliation(),
        curated=_curated(),
        unmapped_label_combinations=0,
        freshness={"age_days": 1},
    )
    assert len(evaluate_checks(observations, thresholds)) == 13
    extra = copy.deepcopy(thresholds)
    extra["warn"].append(
        {"name": "brand_new_check", "dimension": "validity", "operator": ">", "threshold": 0}
    )
    with pytest.raises(ValueError, match="brand_new_check"):
        evaluate_checks(observations, extra)
    with pytest.raises(ValueError, match="no threshold for"):
        evaluate_checks({**observations, "orphan": 1}, thresholds)


def test_overall_status_is_the_worst_check() -> None:
    assert overall_status([{"status": "pass"}, {"status": "pass"}]) == "pass"
    assert overall_status([{"status": "pass"}, {"status": "warn"}]) == "warn"
    assert overall_status([{"status": "warn"}, {"status": "fail"}, {"status": "pass"}]) == "fail"
    assert overall_status([]) == "pass"


# ------------------------------------------------------------------------------ report
def test_clean_run_passes_every_check() -> None:
    report = _report()
    assert report["status"] == "pass"
    assert set(_statuses(report).values()) == {"pass"}
    assert [check["severity"] for check in report["checks"]] == ["fail"] * 6 + ["warn"] * 7
    assert {"name", "dimension", "severity", "threshold", "observed", "status"} <= set(report["checks"][0])


def test_report_has_every_section_of_the_contract() -> None:
    report = _report()
    assert {
        "run_id",
        "generated_at",
        "inputs",
        "reconciliation",
        "uniqueness",
        "completeness",
        "validity",
        "consistency",
        "freshness",
        "checks",
        "status",
    } <= set(report)
    assert report["uniqueness"]["duplicate_curated_ids"] == 0
    assert report["validity"]["missing_complaint_id"]["outcome"] == "rejected"
    assert report["validity"]["invalid_state"]["outcome"] == "kept_and_flagged"
    assert report["validity"]["invalid_state"]["share_of_curated_rows"] == 0.004
    assert report["freshness"]["age_days"] == 1
    assert report["freshness"]["earliest_date_received"] == "2012-03-01"


@pytest.mark.parametrize(
    ("override", "check"),
    [
        ({"distinct_complaint_ids": 999}, "duplicate_curated_ids"),
        ({"null_complaint_id": 1}, "null_complaint_id"),
        ({"null_date_received": 1}, "null_date_received"),
    ],
)
def test_fail_checks_on_the_curated_rows(override: dict[str, Any], check: str) -> None:
    report = _report(curated=_curated(**override))
    assert _statuses(report)[check] == "fail"
    assert report["status"] == "fail"


def test_unbalanced_reconciliation_fails() -> None:
    report = _report(
        reconciliation=build_reconciliation(
            raw_full_rows_total=5_000,
            raw_full_rows_in_scope=1_010,
            raw_api_rows=0,
            raw_api_rows_in_scope=0,
            rejected=2,
            exact_duplicates_removed=5,
            conflicting_duplicates_removed=3,
            curated_rows=999,
        )
    )
    checks = {check["name"]: check for check in report["checks"]}
    assert (
        checks["reconciliation_not_balanced"]["observed"],
        checks["reconciliation_not_balanced"]["status"],
    ) == (1, "fail")
    assert report["status"] == "fail"


@pytest.mark.parametrize(("rejected", "status"), [(5, "pass"), (6, "fail")])
def test_rejected_share_fails_above_half_a_percent(rejected: int, status: str) -> None:
    reconciliation = build_reconciliation(
        raw_full_rows_total=5_000,
        raw_full_rows_in_scope=1_000,
        raw_api_rows=0,
        raw_api_rows_in_scope=0,
        rejected=rejected,
        exact_duplicates_removed=0,
        conflicting_duplicates_removed=0,
        curated_rows=1_000 - rejected,
    )
    report = _report(
        curated=_curated(curated_rows=1_000 - rejected, distinct_complaint_ids=1_000 - rejected),
        reconciliation=reconciliation,
    )
    assert _statuses(report)["rejected_share"] == status


def test_empty_curated_dataset_fails() -> None:
    empty = _curated(
        curated_rows=0,
        distinct_complaint_ids=0,
        state_missing=0,
        zip_missing=0,
        negative_intervals=0,
        taxonomy_anomalies=0,
        latest_date_received=None,
        earliest_date_received=None,
        latest_ingested_at=None,
    )
    reconciliation = build_reconciliation(
        raw_full_rows_total=0,
        raw_full_rows_in_scope=0,
        raw_api_rows=0,
        raw_api_rows_in_scope=0,
        rejected=0,
        exact_duplicates_removed=0,
        conflicting_duplicates_removed=0,
        curated_rows=0,
    )
    report = _report(curated=empty, reconciliation=reconciliation)
    statuses = _statuses(report)
    assert statuses["curated_rows_zero"] == "fail"
    assert statuses["freshness_days"] == "warn"
    assert report["status"] == "fail"


@pytest.mark.parametrize(
    ("override", "check", "status"),
    [
        ({"state_missing": 50}, "missing_state_share", "pass"),
        ({"state_missing": 51}, "missing_state_share", "warn"),
        ({"zip_missing": 100}, "missing_zip_share", "pass"),
        ({"zip_missing": 101}, "missing_zip_share", "warn"),
        ({"timely_invalid": 1}, "invalid_timely_share", "pass"),
        ({"timely_invalid": 2}, "invalid_timely_share", "warn"),
        ({"negative_intervals": 2}, "negative_interval_share", "warn"),
        ({"taxonomy_anomalies": 10}, "taxonomy_anomaly_share", "pass"),
        ({"taxonomy_anomalies": 11}, "taxonomy_anomaly_share", "warn"),
    ],
)
def test_warn_checks_use_the_configured_thresholds(override: dict[str, Any], check: str, status: str) -> None:
    report = _report(curated=_curated(**override))
    assert _statuses(report)[check] == status
    assert report["status"] == status


def test_unmapped_labels_and_stale_data_warn_without_failing() -> None:
    assert _statuses(_report(unmapped=1))["unmapped_labels"] == "warn"
    fresh = _report(as_of=date(2026, 12, 4))
    stale = _report(as_of=date(2026, 12, 5))
    assert (_statuses(fresh)["freshness_days"], _statuses(stale)["freshness_days"]) == ("pass", "warn")
    assert stale["status"] == "warn"

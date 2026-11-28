"""Harmonisation of the legacy and current taxonomies, and the rules loaded from ``config/``."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from processing.reference import CurationRules, load_state_population

pytestmark = pytest.mark.unit

LEGACY, CURRENT = "Bank account or service", "Checking or savings account"
ACCOUNT, DEPOSITS, LOW_FUNDS, PAYMENTS, DEBIT, ANOMALY, UNMAPPED = (
    "Account opening, closing, or management",
    "Deposits and withdrawals",
    "Low funds / overdraft",
    "Payments and third-party charges",
    "Debit or ATM card",
    "Credit reporting / other (anomaly)",
    "Unmapped",
)

# (product, sub_product, issue, sub_issue, received) -> expected columns
CASES: list[tuple[tuple[str, str | None, str | None, str | None, str], dict[str, Any]]] = [
    # Legacy labels are mapped onto the current ones.
    (
        (LEGACY, "Checking account", "Deposits and withdrawals", None, "2014-06-01"),
        {
            "sub_product_std": "Checking account",
            "issue_group_std": DEPOSITS,
            "taxonomy_era": "legacy_pre_2017-04",
            "taxonomy_anomaly": False,
            "ambiguous_legacy": False,
            "sub_issue_not_applicable": True,
        },
    ),
    (
        (LEGACY, "Savings account", "Account opening, closing, or management", None, "2013-01-15"),
        {"sub_product_std": "Savings account", "issue_group_std": ACCOUNT},
    ),
    (
        (LEGACY, "(CD) Certificate of deposit", "Problems caused by my funds being low", None, "2015-02-01"),
        {"sub_product_std": "CD (Certificate of Deposit)", "issue_group_std": LOW_FUNDS},
    ),
    (
        (
            LEGACY,
            "Other bank product/service",
            "Making/receiving payments, sending money",
            None,
            "2016-02-01",
        ),
        {"sub_product_std": "Other banking product or service", "issue_group_std": PAYMENTS},
    ),
    (
        (LEGACY, "Cashing a check without an account", "Using a debit or ATM card", None, "2012-03-01"),
        {
            "sub_product_std": "Check cashing without an account (legacy)",
            "issue_group_std": DEBIT,
            "ambiguous_legacy": True,
            "taxonomy_anomaly": False,
        },
    ),
    # Current product: issue-level and sub-issue-level groups.
    (
        (CURRENT, "Checking account", "Managing an account", "Deposits and withdrawals", "2024-03-04"),
        {
            "sub_product_std": "Checking account",
            "issue_group_std": DEPOSITS,
            "taxonomy_era": "current",
            "sub_issue_not_applicable": False,
        },
    ),
    (
        (
            CURRENT,
            "Checking account",
            "Managing an account",
            "Problem using a debit or ATM card",
            "2024-03-04",
        ),
        {"issue_group_std": DEBIT},
    ),
    (
        (
            CURRENT,
            "Savings account",
            "Managing an account",
            "Problem making or receiving payments",
            "2024-03-04",
        ),
        {"issue_group_std": PAYMENTS},
    ),
    (
        (CURRENT, "Savings account", "Managing an account", "Banking errors", "2024-03-04"),
        {"issue_group_std": ACCOUNT},
    ),
    (
        (CURRENT, "Savings account", "Managing an account", None, "2024-03-04"),
        {"issue_group_std": ACCOUNT, "issue_unmapped": False, "sub_issue_not_applicable": False},
    ),
    (
        (CURRENT, "Savings account", "Managing an account", "A sub-issue added later", "2024-03-04"),
        {"issue_group_std": UNMAPPED, "issue_unmapped": True},
    ),
    (
        (
            CURRENT,
            "CD (Certificate of Deposit)",
            "Problem caused by your funds being low",
            "Overdrafts and overdraft fees",
            "2024-03-04",
        ),
        {"sub_product_std": "CD (Certificate of Deposit)", "issue_group_std": LOW_FUNDS},
    ),
    (
        (
            CURRENT,
            "Other banking product or service",
            "Closing an account",
            "Company closed your account",
            "2024-03-04",
        ),
        {"sub_product_std": "Other banking product or service", "issue_group_std": ACCOUNT},
    ),
    (
        (
            CURRENT,
            "Checking account",
            "Problem with a lender or other company charging your account",
            "Transaction was not authorized",
            "2024-03-04",
        ),
        {"issue_group_std": PAYMENTS},
    ),
    (
        (CURRENT, "Checking account", "Debanking", None, "2026-05-04"),
        {"issue_group_std": ACCOUNT, "sub_issue_not_applicable": True},
    ),
    # Anomalies: credit-reporting labels filed under the bank product.
    (
        (
            CURRENT,
            "Checking account",
            "Incorrect information on your report",
            "Account status incorrect",
            "2019-06-03",
        ),
        {"issue_group_std": ANOMALY, "taxonomy_anomaly": True, "sub_product_std": "Checking account"},
    ),
    (
        (CURRENT, "Credit reporting", "Managing an account", "Banking errors", "2017-05-01"),
        {
            "sub_product_std": "Unknown",
            "taxonomy_anomaly": True,
            "sub_product_unmapped": False,
            "issue_group_std": ACCOUNT,
        },
    ),
    (
        (LEGACY, "Checking account", "Incorrect information on your report", None, "2015-05-01"),
        {"issue_group_std": UNMAPPED, "taxonomy_anomaly": False, "issue_unmapped": True},
    ),
    # The era follows the product label, never the date (both labels occur on the cutover days).
    (
        (LEGACY, "Checking account", "Deposits and withdrawals", None, "2017-04-22"),
        {"taxonomy_era": "legacy_pre_2017-04"},
    ),
    (
        (CURRENT, "Checking account", "Managing an account", "Banking errors", "2017-04-21"),
        {"taxonomy_era": "current"},
    ),
    (
        (LEGACY, "Checking account", "Deposits and withdrawals", None, "2026-01-01"),
        {"taxonomy_era": "legacy_pre_2017-04"},
    ),
    (
        (CURRENT, "Checking account", "Managing an account", "Banking errors", "2012-03-01"),
        {"taxonomy_era": "current"},
    ),
    # Labels outside the mapping.
    (
        (CURRENT, "Money market account", "Managing an account", "Deposits and withdrawals", "2025-04-08"),
        {"sub_product_std": "Unknown", "sub_product_unmapped": True, "issue_group_std": DEPOSITS},
    ),
    (
        (CURRENT, None, "Managing an account", "Deposits and withdrawals", "2018-04-08"),
        {"sub_product_std": "Unknown", "sub_product_unmapped": False},
    ),
    (
        (CURRENT, "checking account", "managing an account", None, "2018-04-08"),
        {"sub_product_std": "Unknown", "sub_product_unmapped": True, "issue_group_std": UNMAPPED},
    ),
    (
        (CURRENT, "Checking account", None, None, "2018-04-08"),
        {"issue_group_std": UNMAPPED, "issue_unmapped": True, "sub_issue_not_applicable": False},
    ),
    ((LEGACY, "Checking account", "Managing an account", None, "2015-04-08"), {"issue_group_std": UNMAPPED}),
]


@pytest.fixture(scope="module")
def taxonomy_rows(curate_rows: Callable[..., list[Any]]) -> list[Any]:
    overrides = [
        {
            "product": product,
            "sub_product": sub_product,
            "issue": issue,
            "sub_issue": sub_issue,
            "date_received": received,
        }
        for (product, sub_product, issue, sub_issue, received), _ in CASES
    ]
    return curate_rows(*overrides)


@pytest.mark.parametrize(
    "position", range(len(CASES)), ids=[" | ".join(str(part) for part in case[0]) for case in CASES]
)
def test_taxonomy_mapping(taxonomy_rows: list[Any], position: int) -> None:
    (product, sub_product, issue, sub_issue, _), expected = CASES[position]
    row = taxonomy_rows[position]
    assert {name: row[name] for name in expected} == expected
    assert row["product_std"] == "Checking or savings account"
    assert (row["product_src"], row["sub_product_src"], row["issue_src"], row["sub_issue_src"]) == (
        product,
        sub_product,
        issue,
        sub_issue,
    )
    assert row["reject_reasons"] == []


# ----------------------------------------------------------------- the real label space
@pytest.fixture(scope="module")
def profile_combinations(repo_root: Path) -> list[dict[str, Any]]:
    profile = json.loads(
        (repo_root / "docs" / "evidence" / "full_archive_profile.json").read_text(encoding="utf-8")
    )
    return profile["in_scope"]["label_combinations"]


@pytest.fixture(scope="module")
def profile_rows(
    curate_rows: Callable[..., list[Any]], profile_combinations: list[dict[str, Any]]
) -> list[Any]:
    """Every (product, sub-product, issue, sub-issue) combination of the real archive, harmonised."""
    return curate_rows(
        *[
            {
                "product": item["product"],
                "sub_product": item["sub_product"],
                "issue": item["issue"],
                "sub_issue": item["sub_issue"],
            }
            for item in profile_combinations
        ]
    )


def test_every_real_combination_but_the_empty_issue_is_mapped(
    profile_rows: list[Any], profile_combinations: list[dict[str, Any]], rules: CurationRules
) -> None:
    assert len(profile_rows) == len(profile_combinations) == 229
    assert not [row for row in profile_rows if row["sub_product_unmapped"]]
    unmapped = [
        (row["product_src"], row["issue_src"], row["sub_issue_src"])
        for row in profile_rows
        if row["issue_unmapped"]
    ]
    assert unmapped == [("Checking or savings account", None, None)]
    assert {row["issue_group_std"] for row in profile_rows} == {
        *rules.issue_groups,
        rules.unmapped_issue_group_std,
    }


def test_issue_groups_of_the_full_archive(
    profile_rows: list[Any], profile_combinations: list[dict[str, Any]]
) -> None:
    """Row totals per harmonised group, weighted with the real counts of the 2026-11-28 archive."""
    totals: Counter[str] = Counter()
    anomalies = 0
    for row, item in zip(profile_rows, profile_combinations, strict=True):
        totals[row["issue_group_std"]] += item["rows"]
        anomalies += item["rows"] if row["taxonomy_anomaly"] else 0
    assert sum(totals.values()) == 503_228
    assert dict(totals) == {
        ACCOUNT: 211_065,
        DEPOSITS: 118_374,
        PAYMENTS: 69_448,
        DEBIT: 58_239,
        LOW_FUNDS: 43_290,
        ANOMALY: 2_807,
        UNMAPPED: 5,
    }
    assert anomalies == 2_807


# ------------------------------------------------------------------------------- rules
def test_rules_are_loaded_from_config(rules: CurationRules) -> None:
    assert rules.products_in_scope == ("Checking or savings account", "Bank account or service")
    assert rules.null_tokens == ("", "None", "N/A")
    assert rules.earliest_valid_date_received.isoformat() == "2011-07-21"
    assert len(rules.sub_product_rules) == 10
    assert len(rules.issue_groups) == 6
    assert len(rules.anomalous_issues) == 9
    assert len(rules.company_response_std_values) == 9
    assert set(rules.company_response_mapping.values()) | {"Unknown"} == set(
        rules.company_response_std_values
    )
    assert rules.legacy_issues_have_no_sub_issue is True
    assert Counter(rules.state_categories.values()) == {
        "state": 50,
        "dc": 1,
        "territory": 5,
        "military": 3,
        "other": 3,
    }


def test_population_reference_is_one_row_per_state_and_year() -> None:
    rows = load_state_population()
    assert len(rows) == 728
    assert {row.year for row in rows} == set(range(2012, 2026))
    assert len({row.state for row in rows}) == 52
    assert all(row.population > 0 for row in rows)

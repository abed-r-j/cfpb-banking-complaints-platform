"""Curation rules loaded from ``config/`` into plain, validated Python objects.

The YAML and CSV files stay the single source of the rules; this module turns
them into lookup rows that the transforms join against. Loading is pure Python
(no Spark), so the rules themselves are easy to test.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from config.settings import (
    STATE_CODES_FILE,
    STATE_POPULATION_FILE,
    in_scope_products,
    load_quality_thresholds,
    load_taxonomy_mapping,
)


@dataclass(frozen=True, slots=True)
class SubProductRule:
    """How one (product, sub-product) source pair is harmonised."""

    product_src: str
    sub_product_src: str
    sub_product_std: str
    ambiguous_legacy: bool
    taxonomy_anomaly: bool


@dataclass(frozen=True, slots=True)
class PopulationRow:
    """Resident population of one state in one year."""

    state: str
    year: int
    population: int


@dataclass(frozen=True, slots=True)
class CurationRules:
    """Everything the transforms need to know, in lookup-friendly form."""

    mapping_version: str
    products_in_scope: tuple[str, ...]
    null_tokens: tuple[str, ...]
    product_std: str
    taxonomy_era_by_product: dict[str, str]
    sub_product_rules: tuple[SubProductRule, ...]
    unknown_sub_product_std: str
    issue_level_groups: tuple[tuple[str, str, str], ...]
    """(product, issue, group): the group holds for every sub-issue."""
    sub_issue_level_groups: tuple[tuple[str, str, str | None, str], ...]
    """(product, issue, sub-issue or None, group)."""
    unmapped_issue_group_std: str
    issue_groups: tuple[str, ...]
    anomalous_issues: tuple[str, ...]
    current_products: tuple[str, ...]
    legacy_products: tuple[str, ...]
    current_issues_without_sub_issue: tuple[str, ...]
    legacy_issues_have_no_sub_issue: bool
    company_response_mapping: dict[str, str]
    company_response_std_values: tuple[str, ...]
    unknown_company_response_std: str
    unknown_submitted_via: str
    tag_older_american: str
    tag_servicemember: str
    tag_separator: str
    state_categories: dict[str, str]
    earliest_valid_date_received: date


def _require_unique(keys: list[Any], what: str) -> None:
    duplicates = sorted({str(key) for key in keys if keys.count(key) > 1})
    if duplicates:
        raise ValueError(f"config/taxonomy_mapping.yaml lists {what} more than once: {duplicates}")


def _sub_product_rules(mapping: dict[str, Any]) -> tuple[SubProductRule, ...]:
    rules = tuple(
        SubProductRule(
            product_src=entry["product_src"],
            sub_product_src=entry["sub_product_src"],
            sub_product_std=entry["sub_product_std"],
            ambiguous_legacy=bool(entry.get("ambiguous_legacy", False)),
            taxonomy_anomaly=bool(entry.get("taxonomy_anomaly", False)),
        )
        for entry in mapping["sub_product_mapping"]
    )
    _require_unique(
        [(rule.product_src, rule.sub_product_src) for rule in rules], "a (product, sub-product) pair"
    )
    return rules


def _issue_group_rules(
    mapping: dict[str, Any],
) -> tuple[tuple[tuple[str, str, str], ...], tuple[tuple[str, str, str | None, str], ...]]:
    issue_level: list[tuple[str, str, str]] = []
    sub_issue_level: list[tuple[str, str, str | None, str]] = []
    for section in mapping["issue_group_mapping"].values():
        product = section["product_src"]
        for issue, group in (section.get("issue_level") or {}).items():
            issue_level.append((product, issue, group))
        for issue, split in (section.get("sub_issue_level") or {}).items():
            if split.get("null_sub_issue") is not None:
                sub_issue_level.append((product, issue, None, split["null_sub_issue"]))
            for sub_issue, group in (split.get("sub_issues") or {}).items():
                sub_issue_level.append((product, issue, sub_issue, group))
    _require_unique([row[:2] for row in issue_level], "a (product, issue) pair")
    _require_unique([row[:3] for row in sub_issue_level], "a (product, issue, sub-issue) combination")
    overlap = {row[:2] for row in issue_level} & {row[:2] for row in sub_issue_level}
    if overlap:
        raise ValueError(f"issues listed under both issue_level and sub_issue_level: {sorted(overlap)}")
    known_groups = set(mapping["issue_groups"])
    used_groups = {row[-1] for row in issue_level} | {row[-1] for row in sub_issue_level}
    if not used_groups <= known_groups:
        raise ValueError(f"issue groups not declared in issue_groups: {sorted(used_groups - known_groups)}")
    return tuple(issue_level), tuple(sub_issue_level)


def load_state_categories(path: Path = STATE_CODES_FILE) -> dict[str, str]:
    """Return ``{two-letter code: category}`` from ``config/reference/state_codes.csv``."""
    with path.open(encoding="utf-8", newline="") as handle:
        return {row["code"].strip().upper(): row["category"].strip() for row in csv.DictReader(handle)}


def load_state_population(path: Path = STATE_POPULATION_FILE) -> tuple[PopulationRow, ...]:
    """Return the Census state population rows (one per state and year)."""
    with path.open(encoding="utf-8", newline="") as handle:
        rows = tuple(
            PopulationRow(state=row["state"], year=int(row["year"]), population=int(row["population"]))
            for row in csv.DictReader(handle)
        )
    _require_population_unique(rows)
    return rows


def _require_population_unique(rows: tuple[PopulationRow, ...]) -> None:
    keys = [(row.state, row.year) for row in rows]
    if len(keys) != len(set(keys)):
        raise ValueError("config/reference/state_population.csv has more than one row for a state and year")


def load_curation_rules() -> CurationRules:
    """Build the curation rules from ``config/`` (mapping, thresholds, reference data)."""
    mapping = load_taxonomy_mapping()
    eras: dict[str, str] = dict(mapping["taxonomy_era_by_product"])
    issue_level, sub_issue_level = _issue_group_rules(mapping)
    products = in_scope_products()
    if set(products) != set(eras):
        raise ValueError(
            "config/scope.yaml and taxonomy_era_by_product disagree on the products in scope: "
            f"{sorted(products)} vs {sorted(eras)}"
        )
    without_sub_issue = mapping["issues_without_sub_issue_by_design"]
    return CurationRules(
        mapping_version=str(mapping["mapping_version"]),
        products_in_scope=products,
        null_tokens=tuple(mapping["null_tokens"]),
        product_std=mapping["product_std"],
        taxonomy_era_by_product=eras,
        sub_product_rules=_sub_product_rules(mapping),
        unknown_sub_product_std=mapping["unknown_sub_product_std"],
        issue_level_groups=issue_level,
        sub_issue_level_groups=sub_issue_level,
        unmapped_issue_group_std=mapping["unmapped_issue_group_std"],
        issue_groups=tuple(mapping["issue_groups"]),
        anomalous_issues=tuple(mapping["anomalous_issues"]),
        current_products=tuple(product for product, era in eras.items() if era == "current"),
        legacy_products=tuple(product for product, era in eras.items() if era != "current"),
        current_issues_without_sub_issue=tuple(without_sub_issue.get("current") or ()),
        legacy_issues_have_no_sub_issue=bool(without_sub_issue.get("legacy_all_issues", False)),
        company_response_mapping=dict(mapping["company_response_mapping"]),
        company_response_std_values=tuple(mapping["company_response_std_values"]),
        unknown_company_response_std=mapping["unknown_company_response_std"],
        unknown_submitted_via=mapping["unknown_submitted_via"],
        tag_older_american=mapping["tags"]["older_american"],
        tag_servicemember=mapping["tags"]["servicemember"],
        tag_separator=mapping["tags"]["separator"],
        state_categories=load_state_categories(),
        earliest_valid_date_received=date.fromisoformat(
            str(load_quality_thresholds()["earliest_valid_date_received"])
        ),
    )

"""Render the generated tables of the technical documentation.

The prose of ``docs/data-dictionary.md``, ``docs/taxonomy-mapping.md`` and
``docs/data-quality.md`` is written by hand; every table that restates code,
configuration or evidence is rendered by this module between two markers::

    <!-- BEGIN GENERATED: <name> (python -m scripts.build_docs) -->
    ...
    <!-- END GENERATED: <name> -->

Sources: ``processing/schemas.py`` (fields and types), ``config/*.yaml``
(mapping and thresholds), ``docs/evidence/full_archive_profile.json`` (row
counts per source label combination) and ``docs/evidence/quality_report.json``
(results of the latest curation of the real data).

Usage (the repository is read-only inside the containers, so mount ``docs``)::

    docker compose run --rm --no-deps -v "${PWD}/docs:/app/docs" app python -m scripts.build_docs
    docker compose run --rm --no-deps app python -m scripts.build_docs --check

``--check`` writes nothing and exits 1 when a document is out of date; the unit
test ``tests/unit/test_docs_generated.py`` runs the same comparison.
"""
# ruff: noqa: E501  (the field descriptions are one sentence per line on purpose)

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any

from config.settings import SOURCE_CSV_HEADER, load_quality_thresholds, load_taxonomy_mapping
from processing.reference import CurationRules, load_curation_rules

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCS_DIR = REPO_ROOT / "docs"
EVIDENCE_DIR = DOCS_DIR / "evidence"
PROFILE_FILE = EVIDENCE_DIR / "full_archive_profile.json"
QUALITY_REPORT_FILE = EVIDENCE_DIR / "quality_report.json"

BEGIN_MARKER = "<!-- BEGIN GENERATED: {name} (python -m scripts.build_docs) -->"
END_MARKER = "<!-- END GENERATED: {name} -->"

NULL_LABEL = "*(null)*"
ANY_LABEL = "*(any)*"

# --------------------------------------------------------------------------- static descriptions
SOURCE_FIELD_NOTES: dict[str, tuple[str, str]] = {
    "date_received": ("Day the CFPB received the complaint (UTC day).", "`2026-11-27`"),
    "product": (
        "Product chosen by the consumer; the scope filter is on this label.",
        "`Checking or savings account`",
    ),
    "sub_product": ("Sub-product chosen by the consumer; may be empty.", "`Checking account`"),
    "issue": ("Issue chosen by the consumer.", "`Managing an account`"),
    "sub_issue": (
        "Sub-issue; empty for legacy complaints and for issues without one.",
        "`Deposits and withdrawals`",
    ),
    "company_public_response": (
        "Optional public statement chosen by the company.",
        "`Company has responded to the consumer and the CFPB and chooses not to provide a public response`",
    ),
    "company": (
        "Company the complaint was sent to, as published.",
        "`BANK OF AMERICA, NATIONAL ASSOCIATION`",
    ),
    "state": ("Two-letter code of the consumer's mailing address; may be empty.", "`CA`"),
    "zip_code": ("ZIP code; masked by the CFPB for small areas, may be empty.", "`92301`, `923XX`, `XXXXX`"),
    "tags": ("`Older American`, `Servicemember`, both joined with `, `, or empty.", "`Servicemember`"),
    "submitted_via": ("Channel through which the CFPB received the complaint.", "`Web`"),
    "date_sent_to_company": ("Day the CFPB referred the complaint to the company.", "`2026-11-27`"),
    "company_response": ("Response category reported by the company.", "`Closed with explanation`"),
    "timely": ("Whether the company responded in time, `Yes` or `No`.", "`Yes`"),
    "complaint_id": ("Stable numeric identifier of the complaint.", "`33994216`"),
}
"""Common field name -> (meaning, example of the source value)."""

CURATED_FIELD_NOTES: dict[str, tuple[str, str]] = {
    "complaint_id": (
        "Source identifier parsed as an integer. Missing or non-numeric: the row is rejected. Unique after deduplication.",
        "`33994216`",
    ),
    "date_received": (
        "Strict `YYYY-MM-DD` parse of the CSV date or of the first 10 characters of the API timestamp. Missing, unparseable, in the future or before 2011-07-21: rejected.",
        "`2026-11-27`",
    ),
    "date_sent_to_company": (
        "Same parsing. An unparseable or missing value becomes null and is counted; the row is kept.",
        "`2026-11-27`",
    ),
    "year": ("Year of `date_received`; partition column.", "`2026`"),
    "month": ("Month of `date_received` (1-12); partition column, directory `month=MM`.", "`11`"),
    "year_month": ("`YYYY-MM` of `date_received`; grain of the monthly aggregates.", "`2026-11`"),
    "product_src": (
        "Source `Product`, trimmed. Always one of the two labels in scope.",
        "`Checking or savings account`",
    ),
    "sub_product_src": (
        "Source `Sub-product`, trimmed; empty, `None` and `N/A` become null.",
        "`Checking account`",
    ),
    "issue_src": (
        "Source `Issue`, trimmed; null tokens become null.",
        "`Problem with a lender or other company charging your account`",
    ),
    "sub_issue_src": (
        "Source `Sub-issue`, trimmed; null is *not applicable* for legacy rows and for issues without a sub-issue by design.",
        "`Money was taken from your account on the wrong day or for the wrong amount`",
    ),
    "product_std": (
        "Constant: both source products are presented as one product.",
        "`Checking or savings account`",
    ),
    "sub_product_std": (
        "Harmonised sub-product from the (product, sub-product) pair in `config/taxonomy_mapping.yaml`; null or unlisted pair gives `Unknown`.",
        "`Checking account`",
    ),
    "issue_group_std": (
        "One of six harmonised issue groups (team's analytical judgement); a combination absent from the mapping gives `Unmapped`.",
        "`Payments and third-party charges`",
    ),
    "taxonomy_era": (
        "`legacy_pre_2017-04` for product `Bank account or service`, `current` for `Checking or savings account`.",
        "`current`",
    ),
    "taxonomy_anomaly": (
        "True for a current-product row carrying a credit-reporting issue or the sub-product `Credit reporting`.",
        "`false`",
    ),
    "ambiguous_legacy": (
        "True for the legacy sub-product `Cashing a check without an account` (no deposit account behind it).",
        "`false`",
    ),
    "company": (
        "Source `Company`, trimmed, source casing preserved.",
        "`BANK OF AMERICA, NATIONAL ASSOCIATION`",
    ),
    "company_public_response": (
        "Source text, trimmed; null when the company published none (optional by design).",
        "*(null)*",
    ),
    "company_response_src": (
        "Untouched source `Company response to consumer` (null when blank).",
        "`In progress`",
    ),
    "company_response_std": (
        "One of nine fixed categories; the three legacy values are mapped to `Closed (legacy, ...)`, null or unlisted gives `Unknown`.",
        "`In progress`",
    ),
    "timely_response": (
        "`Yes` true, `No` false, case-insensitive after trimming; anything else null and counted as invalid.",
        "`true`",
    ),
    "timely_src": ("Untouched source `Timely response?` (null when blank).", "`Yes`"),
    "state": (
        "Upper-cased, trimmed source code when it is in `config/reference/state_codes.csv`; otherwise null.",
        "`CA`",
    ),
    "state_src": ("Untouched source `State` (null when blank).", "`CA`"),
    "state_category": (
        "`state`, `dc`, `territory` (PR, VI, GU, MP, AS), `military` (AE, AP, AA), `other` (FM, MH, PW), `missing`, `invalid`.",
        "`state`",
    ),
    "zip_code": ("Source `ZIP code`, trimmed, never altered.", "`92301`"),
    "zip_quality": (
        "`full` (5 digits), `masked3` (3 digits + `XX`), `masked_all` (`XXXXX`), `missing` (null), `invalid` (anything else).",
        "`full`",
    ),
    "zip3": ("First three characters of a `full` or `masked3` ZIP code; null otherwise.", "`923`"),
    "tags_src": ("Source `Tags`, trimmed; null means that no tag applies.", "`Servicemember`"),
    "tag_older_american": ("True when the tag list contains `Older American`.", "`false`"),
    "tag_servicemember": ("True when the tag list contains `Servicemember`.", "`true`"),
    "submitted_via": ("Source `Submitted via`, trimmed; null becomes `Unknown`.", "`Web`"),
    "days_to_referral": (
        "`date_sent_to_company - date_received` in days; null when a date is missing. CFPB receipt-to-referral time, not company resolution time.",
        "`0`",
    ),
    "referral_interval_flag": (
        "`ok` (interval of 0 days or more), `negative` (sent before received; kept and counted), `missing_date`.",
        "`ok`",
    ),
    "source_system": ("`full_csv` or `api`: where the retained version came from.", "`api`"),
    "source_object": (
        "Lake key of the object the retained version was read from.",
        "`raw/cfpb/api/ingest_date=2026-11-28/run_id=20261128T180202Z-869caacb/response_00001.json`",
    ),
    "ingest_run_id": (
        "Run that brought the retained version into the raw layer.",
        "`20261128T180202Z-869caacb`",
    ),
    "ingested_at": (
        "Start of that run (`ingest_started_at` of the full-load manifest, `started_at` of the API run manifest); first key of the deduplication order.",
        "`2026-11-28T18:02:02Z`",
    ),
    "record_hash": (
        "SHA-256 (hex) of the 15 normalised source fields in CSV order, joined with U+001F, null written as U+0000.",
        "`754bd431755029ae...`",
    ),
    "curation_run_id": ("Curation run that wrote the row.", "`20261128T183018Z-ddfb9a49`"),
    "curated_at": ("Start time of that curation run (UTC).", "`2026-11-28T18:30:18.601Z`"),
}
"""Curated field -> (rule, example taken from complaint 33994216 in database/schema.md)."""

SPARK_TO_BSON: dict[str, str] = {
    "bigint": "int64",
    "int": "int32",
    "string": "string",
    "boolean": "bool",
    "date": "date (00:00:00 UTC)",
    "timestamp": "date",
}

TIMELY_MEASURES: tuple[tuple[str, str], ...] = (
    ("timely_yes", "rows with `timely_response` true"),
    ("timely_no", "rows with `timely_response` false"),
    ("timely_invalid", "rows with `timely_response` null (missing or invalid source value)"),
)


@dataclass(frozen=True, slots=True)
class AggregateSpec:
    """Documentation of one aggregate collection."""

    name: str
    builder: str
    grain: tuple[str, ...]
    measures: tuple[tuple[str, str], ...]
    used_for: str


def aggregate_specs() -> tuple[AggregateSpec, ...]:
    """Return the documented grain and measures of the four aggregates."""
    from processing.aggregates import response_measure_name

    response_values = load_curation_rules().company_response_std_values
    response_measures = tuple(
        (response_measure_name(value), f"rows with `company_response_std` = `{value}`")
        for value in response_values
    )
    return (
        AggregateSpec(
            name="agg_monthly_cube",
            builder="build_monthly_cube",
            grain=(
                "year_month",
                "sub_product_std",
                "state",
                "submitted_via",
                "issue_group_std",
                "company_response_std",
            ),
            measures=(
                ("complaints", "number of curated rows in the group"),
                *TIMELY_MEASURES,
                ("interval_n", "rows with `referral_interval_flag` = `ok`"),
                (
                    "interval_sum_days",
                    "sum of `days_to_referral` over those rows (mean = sum / n at read time)",
                ),
                ("interval_negative", "rows with `referral_interval_flag` = `negative`"),
                ("interval_missing", "rows with `referral_interval_flag` = `missing_date`"),
                ("tag_older_american", "rows with `tag_older_american` true"),
                ("tag_servicemember", "rows with `tag_servicemember` true"),
            ),
            used_for="every dashboard view that needs neither company nor sub-issue",
        ),
        AggregateSpec(
            name="agg_issue_monthly",
            builder="build_issue_monthly",
            grain=("year_month", "taxonomy_era", "sub_product_std", "issue_src", "sub_issue_src"),
            measures=(("complaints", "number of curated rows in the group"),),
            used_for="issue and sub-issue composition with the source labels",
        ),
        AggregateSpec(
            name="agg_company_monthly",
            builder="build_company_monthly",
            grain=("year_month", "company", "sub_product_std"),
            measures=(
                ("complaints", "number of curated rows in the group"),
                *TIMELY_MEASURES,
                *response_measures,
            ),
            used_for="company views (counts and shares, never a quality ranking)",
        ),
        AggregateSpec(
            name="agg_state_summary",
            builder="build_state_summary",
            grain=("state", "year"),
            measures=(
                ("complaints", "number of curated rows in the group"),
                (
                    "population",
                    "resident population of the state in `population_year` (US Census Bureau); null where no figure exists",
                ),
                (
                    "population_year",
                    "year of the estimate used: the complaint year, or the nearest available year",
                ),
                (
                    "complaints_per_100k",
                    "`complaints * 100000 / population`, rounded to 4 decimals; null without a population",
                ),
            ),
            used_for="state comparison per 100,000 residents (residents, not bank customers)",
        ),
    )


# --------------------------------------------------------------------------- helpers
def _n(value: int | float) -> str:
    return f"{value:,}"


def _pct(part: int | float, whole: int | float, digits: int = 2) -> str:
    return "n/a" if not whole else f"{100 * part / whole:.{digits}f} %"


def _share(value: float, digits: int = 4) -> str:
    return f"{100 * value:.{digits}f} %"


def _code(value: object) -> str:
    return NULL_LABEL if value is None else f"`{value}`"


def _table(header: tuple[str, ...], rows: list[tuple[str, ...]], align: str = "") -> str:
    rule = [
        ":--" if position >= len(align) or align[position] != "r" else "--:"
        for position in range(len(header))
    ]
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join(rule) + "|"]
    lines.extend("| " + " | ".join(cell.replace("|", "\\|") for cell in row) + " |" for row in rows)
    return "\n".join(lines)


@cache
def _profile() -> dict[str, Any]:
    return json.loads(PROFILE_FILE.read_text(encoding="utf-8"))


@cache
def _quality_report() -> dict[str, Any]:
    return json.loads(QUALITY_REPORT_FILE.read_text(encoding="utf-8"))


@cache
def _rules() -> CurationRules:
    return load_curation_rules()


# --------------------------------------------------------------------------- taxonomy applied to the profile
@dataclass(frozen=True, slots=True)
class Combination:
    """One distinct in-scope source label combination of the archive profile, classified."""

    product: str
    sub_product: str | None
    issue: str | None
    sub_issue: str | None
    rows: int
    sub_product_std: str
    issue_group_std: str
    taxonomy_era: str
    taxonomy_anomaly: bool
    ambiguous_legacy: bool
    sub_product_unmapped: bool
    issue_unmapped: bool


def _normalise(value: str | None, null_tokens: tuple[str, ...]) -> str | None:
    if value is None:
        return None
    trimmed = value.strip()
    return None if trimmed in null_tokens else trimmed


def classify_combination(rules: CurationRules, raw: dict[str, Any]) -> Combination:
    """Apply the harmonisation rules to one label combination (pure-Python mirror of ``with_taxonomy``)."""
    product = str(raw["product"]).strip()
    sub_product = _normalise(raw.get("sub_product"), rules.null_tokens)
    issue = _normalise(raw.get("issue"), rules.null_tokens)
    sub_issue = _normalise(raw.get("sub_issue"), rules.null_tokens)
    by_pair = {(rule.product_src, rule.sub_product_src): rule for rule in rules.sub_product_rules}
    by_issue = {(row[0], row[1]): row[2] for row in rules.issue_level_groups}
    by_sub_issue = {(row[0], row[1], row[2]): row[3] for row in rules.sub_issue_level_groups}
    pair_rule = by_pair.get((product, sub_product)) if sub_product is not None else None
    group = by_sub_issue.get((product, issue, sub_issue)) or by_issue.get((product, issue))
    anomalous_issue = product in rules.current_products and issue in rules.anomalous_issues
    return Combination(
        product=product,
        sub_product=sub_product,
        issue=issue,
        sub_issue=sub_issue,
        rows=int(raw["rows"]),
        sub_product_std=pair_rule.sub_product_std if pair_rule else rules.unknown_sub_product_std,
        issue_group_std=group or rules.unmapped_issue_group_std,
        taxonomy_era=rules.taxonomy_era_by_product[product],
        taxonomy_anomaly=bool(pair_rule and pair_rule.taxonomy_anomaly) or anomalous_issue,
        ambiguous_legacy=bool(pair_rule and pair_rule.ambiguous_legacy),
        sub_product_unmapped=sub_product is not None and pair_rule is None,
        issue_unmapped=group is None,
    )


@cache
def classified_combinations() -> tuple[Combination, ...]:
    """Return every in-scope label combination of the archive profile, classified."""
    rules = _rules()
    return tuple(classify_combination(rules, raw) for raw in _profile()["in_scope"]["label_combinations"])


def _rows(predicate: Callable[[Combination], bool]) -> int:
    return sum(item.rows for item in classified_combinations() if predicate(item))


def _era_totals() -> dict[str, int]:
    totals: Counter[str] = Counter()
    for item in classified_combinations():
        totals[item.taxonomy_era] += item.rows
    return dict(totals)


def _eras() -> tuple[str, ...]:
    return tuple(_rules().taxonomy_era_by_product.values())


# --------------------------------------------------------------------------- blocks: data dictionary
def block_source_fields() -> str:
    """The 15 source fields: CSV header, common name, meaning, example."""
    from processing.schemas import CSV_TO_SOURCE_FIELD

    rows = [
        (
            str(position),
            f"`{header}`",
            f"`{CSV_TO_SOURCE_FIELD[header]}`",
            *SOURCE_FIELD_NOTES[CSV_TO_SOURCE_FIELD[header]],
        )
        for position, header in enumerate(SOURCE_CSV_HEADER, start=1)
    ]
    return _table(("#", "CSV column", "API `_source` key and staging column", "Meaning", "Example"), rows)


def block_curated_fields() -> str:
    """The curated schema in column order, with types read from ``CURATED_SCHEMA``."""
    from processing.schemas import CURATED_PARTITION_COLUMNS, CURATED_SCHEMA

    rows = []
    for position, field in enumerate(CURATED_SCHEMA.fields, start=1):
        spark_type = field.dataType.simpleString()
        rule, example = CURATED_FIELD_NOTES[field.name]
        name = f"`{field.name}`" + (" (partition)" if field.name in CURATED_PARTITION_COLUMNS else "")
        rows.append(
            (
                str(position),
                name,
                spark_type,
                SPARK_TO_BSON[spark_type],
                "yes" if field.nullable else "no",
                rule,
                example,
            )
        )
    return _table(("#", "Field", "Spark type", "BSON type", "Nullable", "Rule", "Example"), rows)


def block_aggregates() -> str:
    """Grain and measures of the four aggregate collections."""
    parts = []
    for spec in aggregate_specs():
        grain = " x ".join(f"`{name}`" for name in spec.grain)
        rows = [(f"`{name}`", definition) for name, definition in spec.measures]
        parts.append(
            f"### `{spec.name}`\n\n"
            f"- Grain: {grain} (null keys form their own group).\n"
            f"- Built by `processing.aggregates.{spec.builder}`; used for {spec.used_for}.\n\n"
            + _table(("Measure", "Definition"), rows)
        )
    return "\n\n".join(parts)


def block_reject_reasons() -> str:
    """The rejection reason codes of the quarantine dataset."""
    from processing.transforms import REJECT_REASONS, reject_reason_description

    rules = _rules()
    rows = [(f"`{code}`", reject_reason_description(code, rules)) for code in REJECT_REASONS]
    return _table(("Reason code", "Meaning"), rows)


# --------------------------------------------------------------------------- blocks: taxonomy
def block_taxonomy_summary() -> str:
    """Scope totals of the archive profile and the versions the tables were rendered from."""
    profile, rules = _profile(), _rules()
    in_scope = profile["in_scope"]
    total = in_scope["total_rows"]
    rows = [("All rows of the archive", _n(profile["total_data_rows"]), "")]
    for label, count in in_scope["rows_per_product_label"].items():
        dates = in_scope["date_received_range_per_product_label"][label]
        rows.append(
            (
                f"`{label}` ({rules.taxonomy_era_by_product[label]})",
                _n(count),
                f"{_pct(count, total)} of scope; received {dates['min']} to {dates['max']}",
            )
        )
    rows.append(
        ("In scope (both labels)", _n(total), f"{_pct(total, profile['total_data_rows'])} of the archive")
    )
    rows.append(
        (
            "Distinct (product, sub-product, issue, sub-issue) combinations in scope",
            _n(len(in_scope["label_combinations"])),
            "",
        )
    )
    header = (
        f"Mapping version `{rules.mapping_version}`; archive SHA-256 `{profile['archive']['sha256']}`; "
        f"profile generated {profile['generated_at']} by `{profile['generated_by']}`."
    )
    return header + "\n\n" + _table(("Set", "Rows", "Note"), rows, align="lr")


def block_sub_product_mapping() -> str:
    """Every (product, sub-product) pair of the mapping, with real row counts."""
    mapping, rules = load_taxonomy_mapping(), _rules()
    era_totals = _era_totals()
    rows = []
    for entry in mapping["sub_product_mapping"]:
        product, sub_product = entry["product_src"], entry["sub_product_src"]
        count = _rows(lambda item, p=product, s=sub_product: item.product == p and item.sub_product == s)
        flags = [name for name in ("ambiguous_legacy", "taxonomy_anomaly") if entry.get(name)]
        era = rules.taxonomy_era_by_product[product]
        rows.append(
            (
                f"`{product}`",
                f"`{sub_product}`",
                f"`{entry['sub_product_std']}`",
                str(entry["confidence"]),
                ", ".join(f"`{flag}`" for flag in flags) or "-",
                _n(count),
                _pct(count, era_totals[era]),
            )
        )
    for product, era in rules.taxonomy_era_by_product.items():
        count = _rows(lambda item, p=product: item.product == p and item.sub_product is None)
        rows.append(
            (
                f"`{product}`",
                NULL_LABEL,
                f"`{rules.unknown_sub_product_std}`",
                "no source value",
                "-",
                _n(count),
                _pct(count, era_totals[era]),
            )
        )
    unlisted = _rows(lambda item: item.sub_product_unmapped)
    table = _table(
        (
            "Source product",
            "Source sub-product",
            "`sub_product_std`",
            "Confidence",
            "Flags",
            "Rows",
            "Share of its era",
        ),
        rows,
        align="lllllrr",
    )
    return table + f"\n\nRows whose non-null (product, sub-product) pair is not listed above: {_n(unlisted)}."


def block_sub_product_totals() -> str:
    """Rows per harmonised sub-product and taxonomy era."""
    eras, era_totals = _eras(), _era_totals()
    total = sum(era_totals.values())
    names: list[str] = []
    for item in classified_combinations():
        if item.sub_product_std not in names:
            names.append(item.sub_product_std)
    rows = []
    for name in sorted(names, key=lambda value: -_rows(lambda item, v=value: item.sub_product_std == v)):
        cells = [f"`{name}`"]
        for era in eras:
            count = _rows(lambda item, v=name, e=era: item.sub_product_std == v and item.taxonomy_era == e)
            cells.extend((_n(count), _pct(count, era_totals[era])))
        both = _rows(lambda item, v=name: item.sub_product_std == v)
        cells.extend((_n(both), _pct(both, total)))
        rows.append(tuple(cells))
    header = ["`sub_product_std`"]
    for era in eras:
        header.extend((f"{era}: rows", "share"))
    header.extend(("All: rows", "share"))
    return _table(tuple(header), rows, align="l" + "r" * (len(header) - 1))


def block_issue_mapping() -> str:
    """Every issue rule of the mapping, with real row counts."""
    rules = _rules()
    era_totals = _era_totals()
    rows = []
    for product, issue, group in rules.issue_level_groups:
        count = _rows(lambda item, p=product, i=issue: item.product == p and item.issue == i)
        era = rules.taxonomy_era_by_product[product]
        rows.append((era, f"`{issue}`", ANY_LABEL, f"`{group}`", _n(count), _pct(count, era_totals[era])))
    for product, issue, sub_issue, group in rules.sub_issue_level_groups:
        count = _rows(
            lambda item, p=product, i=issue, s=sub_issue: (
                item.product == p and item.issue == i and item.sub_issue == s
            )
        )
        era = rules.taxonomy_era_by_product[product]
        rows.append(
            (era, f"`{issue}`", _code(sub_issue), f"`{group}`", _n(count), _pct(count, era_totals[era]))
        )
    for item in classified_combinations():
        if item.issue_unmapped:
            rows.append(
                (
                    item.taxonomy_era,
                    _code(item.issue),
                    _code(item.sub_issue),
                    f"`{item.issue_group_std}` (not in the mapping)",
                    _n(item.rows),
                    _pct(item.rows, era_totals[item.taxonomy_era]),
                )
            )
    return _table(
        ("Era", "Source issue", "Source sub-issue", "`issue_group_std`", "Rows", "Share of its era"),
        rows,
        align="llllrr",
    )


def block_issue_group_totals() -> str:
    """Rows and within-era shares per issue group, with the cross-check against the quality report."""
    rules = _rules()
    eras, era_totals = _eras(), _era_totals()
    total = sum(era_totals.values())
    report_groups: dict[str, int] = _quality_report()["distribution"]["rows_by_issue_group"]
    rows = []
    all_match = True
    for group in (*rules.issue_groups, rules.unmapped_issue_group_std):
        cells = [f"`{group}`"]
        for era in eras:
            count = _rows(lambda item, g=group, e=era: item.issue_group_std == g and item.taxonomy_era == e)
            cells.extend((_n(count), _pct(count, era_totals[era])))
        both = _rows(lambda item, g=group: item.issue_group_std == g)
        curated = report_groups.get(group, 0)
        all_match = all_match and curated == both
        cells.extend((_n(both), _pct(both, total), _n(curated)))
        rows.append(tuple(cells))
    totals = ["**Total**"]
    for era in eras:
        totals.extend((_n(era_totals[era]), "100.00 %"))
    totals.extend((_n(total), "100.00 %", _n(sum(report_groups.values()))))
    rows.append(tuple(totals))
    header = ["`issue_group_std`"]
    for era in eras:
        header.extend((f"{era}: rows", "share"))
    header.extend(("All: rows", "share", "Curated rows (quality report)"))
    verdict = (
        "The counts derived here from the archive profile equal the counts Spark wrote to the quality report for every group."
        if all_match
        else "The archive profile and the quality report describe different inputs (for example an API run added "
        "complaints after the profile was taken), so the last column differs from the profile-derived column."
    )
    return _table(tuple(header), rows, align="l" + "r" * (len(header) - 1)) + "\n\n" + verdict


def block_taxonomy_flags() -> str:
    """Rows carrying each harmonisation flag, from the profile and from the quality report."""
    consistency = _quality_report()["consistency"]
    total = sum(_era_totals().values())
    curated_rows = _quality_report()["reconciliation"]["curated_rows"]
    rows = [
        (
            "`taxonomy_anomaly` = true",
            _n(_rows(lambda item: item.taxonomy_anomaly)),
            _pct(_rows(lambda item: item.taxonomy_anomaly), total, 4),
            _n(consistency["taxonomy_anomaly_rows"]),
        ),
        (
            "`ambiguous_legacy` = true",
            _n(_rows(lambda item: item.ambiguous_legacy)),
            _pct(_rows(lambda item: item.ambiguous_legacy), total, 4),
            _n(consistency["ambiguous_legacy_rows"]),
        ),
        (
            "`issue_group_std` = `Unmapped`",
            _n(_rows(lambda item: item.issue_unmapped)),
            _pct(_rows(lambda item: item.issue_unmapped), total, 4),
            _n(consistency["rows_with_unmapped_issue"]),
        ),
        (
            "non-null sub-product pair not in the mapping",
            _n(_rows(lambda item: item.sub_product_unmapped)),
            _pct(_rows(lambda item: item.sub_product_unmapped), total, 4),
            _n(consistency["rows_with_unmapped_sub_product"]),
        ),
    ]
    table = _table(
        ("Flag", "Rows (archive profile)", "Share of scope", "Rows (quality report)"), rows, align="lrrr"
    )
    return (
        table
        + f"\n\nDenominators: {_n(total)} in-scope rows of the profile; {_n(curated_rows)} curated rows in the quality report."
    )


def block_anomalous_issues() -> str:
    """Rows per anomalous (credit-reporting) issue under the current product."""
    rules = _rules()
    anomaly_total = _rows(lambda item: item.taxonomy_anomaly)
    rows = []
    for issue in rules.anomalous_issues:
        count = _rows(lambda item, i=issue: item.product in rules.current_products and item.issue == i)
        rows.append((f"`{issue}`", _n(count), _pct(count, anomaly_total)))
    rows.sort(key=lambda row: -int(row[1].replace(",", "")))
    by_sub_product = _rows(
        lambda item: (
            item.taxonomy_anomaly
            and not (item.product in rules.current_products and item.issue in rules.anomalous_issues)
        )
    )
    note = (
        f"\n\nRows flagged only because of the sub-product `Credit reporting` (their issue is not in the list): {_n(by_sub_product)}. "
        f"Total flagged: {_n(anomaly_total)}."
    )
    return (
        _table(
            ("Anomalous source issue (current product)", "Rows", "Share of flagged rows"), rows, align="lrr"
        )
        + note
    )


def block_company_response_mapping() -> str:
    """Source response categories and their harmonised value."""
    rules = _rules()
    rows = [(f"`{source}`", f"`{target}`") for source, target in rules.company_response_mapping.items()]
    rows.append((f"{NULL_LABEL} or any unlisted value", f"`{rules.unknown_company_response_std}`"))
    return _table(("Source `Company response to consumer`", "`company_response_std`"), rows)


# --------------------------------------------------------------------------- blocks: data quality
def block_quality_run() -> str:
    """Identity of the curation run the results below come from."""
    report = _quality_report()
    full_load = report["inputs"]["full_load"]
    rows = [
        ("Curation run", f"`{report['run_id']}`"),
        ("Generated at", report["generated_at"]),
        ("Overall status", f"`{report['status']}`"),
        (
            "Thresholds version / mapping version",
            f"`{report['thresholds_version']}` / `{report['mapping_version']}`",
        ),
        (
            "Archive",
            f"`{full_load['manifest']}` ({_n(full_load['record_count'])} rows, SHA-256 `{full_load['archive_sha256']}`)",
        ),
        (
            "API runs included / skipped",
            f"{report['inputs']['api_runs_included']} / {report['inputs']['api_runs_skipped']}",
        ),
        ("Input fingerprint", f"`{report['inputs']['fingerprint']}`"),
    ]
    return _table(("Item", "Value"), rows)


def _format_threshold(check: dict[str, Any]) -> str:
    threshold = check["threshold"]
    if check["unit"] == "share":
        return _share(float(threshold), 1)
    return f"{threshold} {check['unit']}"


def _format_observed(check: dict[str, Any], observed: Any) -> str:
    if observed is None:
        return "n/a"
    if check["unit"] == "share":
        return _share(float(observed))
    return f"{_n(observed)} {check['unit']}"


def block_quality_checks() -> str:
    """Every check of ``config/quality_thresholds.yaml`` with the observed value of the real run."""
    thresholds = load_quality_thresholds()
    observed = {check["name"]: check for check in _quality_report()["checks"]}
    rows = []
    for severity in ("fail", "warn"):
        for check in thresholds[severity]:
            result = observed.get(check["name"], {})
            rows.append(
                (
                    f"`{check['name']}`",
                    check["dimension"],
                    f"**{severity}**",
                    f"{check['metric']} `{check['operator']}` {_format_threshold(check)}",
                    _format_observed(check, result.get("observed")),
                    f"`{result.get('status', 'not run')}`",
                )
            )
    return _table(
        ("Check", "Dimension", "Severity", "Violated when", "Observed", "Status"), rows, align="llllrl"
    )


def block_quality_reconciliation() -> str:
    """Run-level count reconciliation of the real run."""
    reconciliation = _quality_report()["reconciliation"]
    order = (
        ("raw_full_rows_total", "Rows in the archive"),
        ("out_of_scope", "Out of scope (other products), filtered out"),
        ("raw_full_rows_in_scope", "Archive rows in scope"),
        ("raw_api_rows", "Rows in the stored API responses"),
        ("raw_api_rows_in_scope", "API rows in scope"),
        ("in_scope_inputs", "In-scope inputs (archive + API)"),
        ("rejected", "Rejected (quarantined)"),
        ("exact_duplicates_removed", "Exact duplicates removed"),
        ("conflicting_duplicates_removed", "Conflicting duplicates removed"),
        ("duplicates_removed", "Duplicates removed (total)"),
        ("curated_rows", "Curated rows"),
        ("difference", "in_scope_inputs - rejected - duplicates_removed - curated_rows"),
    )
    rows = [(label, f"`{key}`", _n(reconciliation[key])) for key, label in order]
    rows.append(("Balanced", "`balanced`", str(reconciliation["balanced"]).lower()))
    return _table(("Step", "Report key", "Rows"), rows, align="llr")


def block_quality_completeness() -> str:
    """Field-level completeness of the real run."""
    rows = []
    for field, entry in _quality_report()["completeness"].items():
        rows.append(
            (
                f"`{field}`",
                _n(entry["applicable_rows"]),
                _n(entry["not_applicable"]),
                _n(entry["null_count"]),
                f"{entry['null_pct']:.4f} %",
                entry.get("note", ""),
            )
        )
    return _table(
        ("Field", "Applicable rows", "Not applicable", "Null", "Null share of applicable", "Note"),
        rows,
        align="lrrrrl",
    )


def block_quality_validity() -> str:
    """Validity rules of the real run: counts and one example each."""
    rows = []
    for rule, entry in _quality_report()["validity"].items():
        share = entry.get("share_of_curated_rows", entry.get("share_of_in_scope_inputs", 0.0))
        examples = entry.get("examples") or []
        example = ", ".join(f"{key}={value}" for key, value in examples[0].items()) if examples else "-"
        rows.append(
            (
                f"`{rule}`",
                entry["outcome"].replace("_", " "),
                _n(entry["count"]),
                _share(float(share)),
                f"`{example}`" if examples else "-",
            )
        )
    return _table(("Rule", "Outcome", "Rows", "Share", "First example in the report"), rows, align="llrrl")


def block_quality_distribution() -> str:
    """Curated rows by source system and taxonomy era."""
    distribution = _quality_report()["distribution"]
    total = _quality_report()["reconciliation"]["curated_rows"]
    rows = []
    for key, label in (("rows_by_source_system", "source_system"), ("rows_by_taxonomy_era", "taxonomy_era")):
        for value, count in distribution[key].items():
            rows.append((f"`{label}`", f"`{value}`", _n(count), _pct(count, total, 4)))
    return _table(("Dimension", "Value", "Curated rows", "Share"), rows, align="llrr")


BLOCKS: dict[str, tuple[str, Callable[[], str]]] = {
    "source-fields": ("data-dictionary.md", block_source_fields),
    "curated-fields": ("data-dictionary.md", block_curated_fields),
    "reject-reasons": ("data-dictionary.md", block_reject_reasons),
    "aggregates": ("data-dictionary.md", block_aggregates),
    "taxonomy-summary": ("taxonomy-mapping.md", block_taxonomy_summary),
    "sub-product-mapping": ("taxonomy-mapping.md", block_sub_product_mapping),
    "sub-product-totals": ("taxonomy-mapping.md", block_sub_product_totals),
    "issue-mapping": ("taxonomy-mapping.md", block_issue_mapping),
    "issue-group-totals": ("taxonomy-mapping.md", block_issue_group_totals),
    "taxonomy-flags": ("taxonomy-mapping.md", block_taxonomy_flags),
    "anomalous-issues": ("taxonomy-mapping.md", block_anomalous_issues),
    "company-response-mapping": ("taxonomy-mapping.md", block_company_response_mapping),
    "quality-run": ("data-quality.md", block_quality_run),
    "quality-checks": ("data-quality.md", block_quality_checks),
    "quality-reconciliation": ("data-quality.md", block_quality_reconciliation),
    "quality-completeness": ("data-quality.md", block_quality_completeness),
    "quality-validity": ("data-quality.md", block_quality_validity),
    "quality-distribution": ("data-quality.md", block_quality_distribution),
}
"""Block name -> (document under docs/, builder)."""


# --------------------------------------------------------------------------- rendering
def render_document(text: str, blocks: dict[str, str]) -> str:
    """Return ``text`` with the content between each pair of markers replaced.

    Raises ``ValueError`` when a block has no marker pair in the document.
    """
    for name, content in blocks.items():
        begin, end = BEGIN_MARKER.format(name=name), END_MARKER.format(name=name)
        pattern = re.compile(re.escape(begin) + r".*?" + re.escape(end), re.DOTALL)
        if not pattern.search(text):
            raise ValueError(f"the document has no generated block named {name!r}")
        replacement = f"{begin}\n{content}\n{end}"
        text = pattern.sub(lambda _match, value=replacement: value, text, count=1)
    return text


def rendered_documents(docs_dir: Path = DOCS_DIR) -> dict[Path, tuple[str, str]]:
    """Return ``{path: (current text, text with freshly rendered blocks)}`` for every document."""
    by_document: dict[str, dict[str, str]] = {}
    for name, (document, builder) in BLOCKS.items():
        by_document.setdefault(document, {})[name] = builder()
    result: dict[Path, tuple[str, str]] = {}
    for document, blocks in by_document.items():
        path = docs_dir / document
        current = path.read_text(encoding="utf-8")
        result[path] = (current, render_document(current, blocks))
    return result


def main(argv: list[str] | None = None) -> int:
    """Render the documents in place, or with ``--check`` report which are out of date."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--check", action="store_true", help="write nothing; exit 1 when a document is stale")
    arguments = parser.parse_args(argv)
    stale = []
    for path, (current, rendered) in rendered_documents().items():
        if current == rendered:
            continue
        stale.append(path)
        if not arguments.check:
            path.write_text(rendered, encoding="utf-8", newline="\n")
    relative = [path.relative_to(REPO_ROOT).as_posix() for path in stale]
    if arguments.check and stale:
        print(f"out of date: {', '.join(relative)} (run: python -m scripts.build_docs)", file=sys.stderr)
        return 1
    print(json.dumps({"checked" if arguments.check else "updated": relative, "blocks": len(BLOCKS)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())

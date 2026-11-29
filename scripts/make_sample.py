"""Build the committed sample and profile the full CFPB archive in one streaming pass.

The archive member is read straight from the ZIP (no extraction to disk, no
pandas). Selected rows are written verbatim, so the sample is byte-for-byte in
the source CSV format.

Sampling is deterministic and independent of row order: every complaint gets a
score ``blake2b(seed:complaint_id)`` and each stratum keeps the rows with the
smallest scores. The same seed on the same archive always yields the same file.

Run inside the project image (the repository, and therefore the cached archive,
is mounted read-only; only the output directories are writable)::

    docker compose run --rm -v ./data/sample:/app/data/sample app python -m scripts.make_sample
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import heapq
import io
import json
import sys
import time
import zipfile
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from config.logging import get_logger, setup_logging
from config.settings import (
    ARCHIVE_MEMBER_NAME,
    REPO_ROOT,
    SOURCE_CSV_HEADER,
    STATE_CODES_FILE,
    in_scope_products,
    load_taxonomy_mapping,
)

LOG = get_logger("scripts.make_sample")

DEFAULT_ARCHIVE = REPO_ROOT / "data" / "cache" / "complaints.csv.zip"
DEFAULT_OUT_DIR = REPO_ROOT / "data" / "sample"
DEFAULT_PROFILE = REPO_ROOT / "docs" / "evidence" / "full_archive_profile.json"
DEFAULT_SEED = 20261128

SAMPLE_CSV_NAME = "complaints_sample.csv"
SAMPLE_ZIP_NAME = "complaints_sample.csv.zip"
SAMPLE_MANIFEST_NAME = "sample_manifest.json"
SAMPLE_README_NAME = "README.md"

(
    COL_DATE_RECEIVED,
    COL_PRODUCT,
    COL_SUB_PRODUCT,
    COL_ISSUE,
    COL_SUB_ISSUE,
    COL_PUBLIC_RESPONSE,
    COL_COMPANY,
    COL_STATE,
    COL_ZIP,
    COL_TAGS,
    COL_SUBMITTED_VIA,
    COL_DATE_SENT,
    COL_COMPANY_RESPONSE,
    COL_TIMELY,
    COL_COMPLAINT_ID,
) = range(len(SOURCE_CSV_HEADER))

_FIXED_ZIP_TIMESTAMP = (2026, 11, 28, 0, 0, 0)
_HASH_CHUNK_BYTES = 8 * 1024 * 1024
_PROGRESS_EVERY_ROWS = 2_000_000

Row = list[str]
StratumKey = tuple[str, ...]


@dataclass(frozen=True, slots=True)
class SamplePlan:
    """How many rows each stratum keeps (the union of all strata is the sample)."""

    per_product_year_sub_product: int = 38
    per_product_month: int = 7
    per_label_combination: int = 4
    per_company_response: int = 30
    in_progress: int = 80
    per_submitted_via: int = 20
    per_tag_value: int = 45
    per_non_state_code: int = 8
    missing_state: int = 50
    per_zip_quality: int = 50
    not_timely: int = 80
    negative_interval: int = 25
    per_public_response: int = 6
    per_out_of_scope_product: int = 27


@dataclass(slots=True)
class BottomK:
    """Keeps the ``capacity`` rows with the smallest scores seen so far."""

    capacity: int
    _heap: list[tuple[int, int]] = field(default_factory=list)

    def offer(self, score: int, row_number: int) -> bool:
        """Consider one row; return True when it is kept (for now)."""
        entry = (-score, row_number)
        if len(self._heap) < self.capacity:
            heapq.heappush(self._heap, entry)
            return True
        if entry > self._heap[0]:
            heapq.heapreplace(self._heap, entry)
            return True
        return False

    def row_numbers(self) -> Iterator[int]:
        """Yield the row numbers currently kept."""
        return (row_number for _, row_number in self._heap)


class LineRecorder:
    """Iterator over text lines that remembers the lines consumed for the current record."""

    def __init__(self, lines: Iterable[str]) -> None:
        self._lines = iter(lines)
        self._consumed: list[str] = []

    def __iter__(self) -> Iterator[str]:
        return self

    def __next__(self) -> str:
        line = next(self._lines)
        self._consumed.append(line)
        return line

    def take(self) -> tuple[str, int]:
        """Return the raw text and physical line count of the record just parsed."""
        raw, physical_lines = "".join(self._consumed), len(self._consumed)
        self._consumed.clear()
        return raw, physical_lines


def sha256_file(path: Path) -> str:
    """Return the SHA-256 hex digest of the file at ``path``."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(_HASH_CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def row_score(seed: int, complaint_id: str) -> int:
    """Return the deterministic sampling score of a complaint."""
    digest = hashlib.blake2b(f"{seed}:{complaint_id}".encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big")


def zip_quality(zip_code: str) -> str:
    """Classify a source ZIP code as full, masked3, masked_all, missing or invalid."""
    if not zip_code:
        return "missing"
    if len(zip_code) == 5:
        if zip_code.isdigit():
            return "full"
        if zip_code == "XXXXX":
            return "masked_all"
        if zip_code[:3].isdigit() and zip_code[3:] == "XX":
            return "masked3"
    return "invalid"


def is_iso_day(value: str) -> bool:
    """Return True when ``value`` looks like ``YYYY-MM-DD`` (cheap structural check)."""
    return len(value) == 10 and value[4] == "-" and value[7] == "-" and value.replace("-", "").isdigit()


def has_negative_interval(row: Row) -> bool:
    """Return True when the complaint was sent to the company before it was received."""
    received, sent = row[COL_DATE_RECEIVED], row[COL_DATE_SENT]
    return is_iso_day(received) and is_iso_day(sent) and sent < received


def load_us_state_codes() -> frozenset[str]:
    """Return the codes of the 50 states and DC from the reference file."""
    with STATE_CODES_FILE.open(encoding="utf-8", newline="") as handle:
        return frozenset(row["code"] for row in csv.DictReader(handle) if row["category"] in {"state", "dc"})


def in_scope_strata(row: Row, plan: SamplePlan, us_states: frozenset[str]) -> list[tuple[StratumKey, int]]:
    """Return the ``(stratum key, capacity)`` pairs an in-scope row belongs to."""
    product, received, response = row[COL_PRODUCT], row[COL_DATE_RECEIVED], row[COL_COMPANY_RESPONSE]
    strata: list[tuple[StratumKey, int]] = [
        (
            ("product_year_sub_product", product, received[:4], row[COL_SUB_PRODUCT]),
            plan.per_product_year_sub_product,
        ),
        (("product_month", product, received[:7]), plan.per_product_month),
        (
            ("labels", product, row[COL_SUB_PRODUCT], row[COL_ISSUE], row[COL_SUB_ISSUE]),
            plan.per_label_combination,
        ),
        (("submitted_via", row[COL_SUBMITTED_VIA]), plan.per_submitted_via),
        (("tags", row[COL_TAGS]), plan.per_tag_value),
        (("public_response", row[COL_PUBLIC_RESPONSE]), plan.per_public_response),
        (
            ("company_response", response),
            plan.in_progress if response == "In progress" else plan.per_company_response,
        ),
    ]
    state = row[COL_STATE]
    if not state:
        strata.append((("state", ""), plan.missing_state))
    elif state not in us_states:
        strata.append((("state", state), plan.per_non_state_code))
    quality = zip_quality(row[COL_ZIP])
    if quality != "full":
        strata.append((("zip_quality", quality), plan.per_zip_quality))
    if row[COL_TIMELY] != "Yes":
        strata.append((("timely", row[COL_TIMELY]), plan.not_timely))
    if has_negative_interval(row):
        strata.append((("negative_interval",), plan.negative_interval))
    return strata


@dataclass(slots=True)
class ArchiveProfile:
    """Counters collected over every data row of the archive."""

    total_rows: int = 0
    physical_lines: int = 0
    rows_with_embedded_newlines: int = 0
    rows_with_unexpected_field_count: int = 0
    rows_with_malformed_date_received: int = 0
    date_min: str = "9999-12-31"
    date_max: str = "0001-01-01"
    rows_per_product: Counter[str] = field(default_factory=Counter)
    in_scope_dates: dict[str, list[str]] = field(default_factory=dict)
    in_scope_per_year: Counter[tuple[str, str]] = field(default_factory=Counter)
    in_scope_labels: Counter[tuple[str, str, str, str]] = field(default_factory=Counter)
    in_scope_ids: set[str] = field(default_factory=set)
    in_scope_duplicate_id_rows: int = 0

    def observe(self, row: Row, physical_lines: int) -> None:
        """Update the counters that apply to every well-formed row."""
        self.total_rows += 1
        self.physical_lines += physical_lines
        if physical_lines > 1:
            self.rows_with_embedded_newlines += 1
        received = row[COL_DATE_RECEIVED]
        if is_iso_day(received):
            self.date_min = min(self.date_min, received)
            self.date_max = max(self.date_max, received)
        else:
            self.rows_with_malformed_date_received += 1
        self.rows_per_product[row[COL_PRODUCT]] += 1

    def observe_malformed(self, physical_lines: int) -> None:
        """Count a row whose field count differs from the header."""
        self.total_rows += 1
        self.physical_lines += physical_lines
        self.rows_with_unexpected_field_count += 1

    def observe_in_scope(self, row: Row) -> None:
        """Update the counters that apply to in-scope rows only."""
        product, received = row[COL_PRODUCT], row[COL_DATE_RECEIVED]
        bounds = self.in_scope_dates.setdefault(product, [received, received])
        bounds[0], bounds[1] = min(bounds[0], received), max(bounds[1], received)
        self.in_scope_per_year[(received[:4], product)] += 1
        self.in_scope_labels[(product, row[COL_SUB_PRODUCT], row[COL_ISSUE], row[COL_SUB_ISSUE])] += 1
        complaint_id = row[COL_COMPLAINT_ID]
        if complaint_id in self.in_scope_ids:
            self.in_scope_duplicate_id_rows += 1
        else:
            self.in_scope_ids.add(complaint_id)


@dataclass(slots=True)
class ScanResult:
    """Everything produced by one pass over the archive member."""

    header_raw: str
    header: Row
    profile: ArchiveProfile
    sample: list[tuple[Row, str]]
    member: zipfile.ZipInfo


def _prune(kept: dict[int, tuple[Row, str]], reservoirs: dict[StratumKey, BottomK]) -> None:
    """Drop the text of rows that no stratum keeps any more."""
    selected = {row_number for reservoir in reservoirs.values() for row_number in reservoir.row_numbers()}
    for row_number in [number for number in kept if number not in selected]:
        del kept[row_number]


def scan_archive(archive: Path, seed: int, plan: SamplePlan) -> ScanResult:
    """Stream the archive member once, profiling every row and selecting the sample."""
    scope = frozenset(in_scope_products())
    us_states = load_us_state_codes()
    profile = ArchiveProfile()
    reservoirs: dict[StratumKey, BottomK] = {}
    kept: dict[int, tuple[Row, str]] = {}

    with zipfile.ZipFile(archive) as bundle:
        member = bundle.getinfo(ARCHIVE_MEMBER_NAME)
        with bundle.open(member) as binary:
            recorder = LineRecorder(io.TextIOWrapper(binary, encoding="utf-8", newline=""))
            reader = csv.reader(recorder)
            header = next(reader)
            header_raw, _ = recorder.take()
            for row_number, row in enumerate(reader, start=1):
                raw, physical_lines = recorder.take()
                if len(row) != len(SOURCE_CSV_HEADER):
                    profile.observe_malformed(physical_lines)
                    continue
                profile.observe(row, physical_lines)
                if row[COL_PRODUCT] in scope:
                    profile.observe_in_scope(row)
                    strata = in_scope_strata(row, plan, us_states)
                else:
                    strata = [(("out_of_scope", row[COL_PRODUCT]), plan.per_out_of_scope_product)]
                score = row_score(seed, row[COL_COMPLAINT_ID])
                accepted = False
                for key, capacity in strata:
                    reservoir = reservoirs.get(key)
                    if reservoir is None:
                        reservoir = reservoirs[key] = BottomK(capacity)
                    accepted = reservoir.offer(score, row_number) or accepted
                if accepted:
                    kept[row_number] = (row, raw)
                if row_number % _PROGRESS_EVERY_ROWS == 0:
                    _prune(kept, reservoirs)
                    LOG.info("scanning archive", extra={"rows": row_number, "candidates": len(kept)})

    _prune(kept, reservoirs)
    sample = [kept[row_number] for row_number in sorted(kept)]
    return ScanResult(header_raw=header_raw, header=header, profile=profile, sample=sample, member=member)


def build_profile(
    archive: Path, archive_sha256: str, result: ScanResult, elapsed_seconds: float
) -> dict[str, Any]:
    """Return the archive profile as a JSON-serialisable mapping."""
    profile, member, scope = result.profile, result.member, in_scope_products()
    in_scope_total = sum(profile.rows_per_product[label] for label in scope)
    years = sorted({year for year, _ in profile.in_scope_per_year})
    return {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "generated_by": "python -m scripts.make_sample",
        "archive": {
            "file_name": archive.name,
            "size_bytes": archive.stat().st_size,
            "sha256": archive_sha256,
            "member_name": member.filename,
            "member_uncompressed_bytes": member.file_size,
            "member_compressed_bytes": member.compress_size,
            "member_crc32": f"{member.CRC:08x}",
            "member_modified": datetime(*member.date_time).isoformat(),
        },
        "csv_header": result.header,
        "csv_header_matches_contract": tuple(result.header) == SOURCE_CSV_HEADER,
        "line_terminator": "CRLF" if result.header_raw.endswith("\r\n") else "LF",
        "total_data_rows": profile.total_rows,
        "physical_lines_excluding_header": profile.physical_lines,
        "rows_with_embedded_newlines": profile.rows_with_embedded_newlines,
        "spark_multiline_required": profile.rows_with_embedded_newlines > 0,
        "rows_with_unexpected_field_count": profile.rows_with_unexpected_field_count,
        "rows_with_malformed_date_received": profile.rows_with_malformed_date_received,
        "date_received_min": profile.date_min,
        "date_received_max": profile.date_max,
        "distinct_products": len(profile.rows_per_product),
        "rows_per_product": dict(profile.rows_per_product.most_common()),
        "in_scope": {
            "rule": "Product IN " + repr(scope),
            "total_rows": in_scope_total,
            "share_of_archive": round(in_scope_total / profile.total_rows, 6),
            "rows_per_product_label": {label: profile.rows_per_product[label] for label in scope},
            "date_received_range_per_product_label": {
                label: {"min": bounds[0], "max": bounds[1]}
                for label, bounds in sorted(profile.in_scope_dates.items())
            },
            "distinct_complaint_ids": len(profile.in_scope_ids),
            "rows_with_repeated_complaint_id": profile.in_scope_duplicate_id_rows,
            "rows_per_year": {
                year: {label: profile.in_scope_per_year[(year, label)] for label in scope} for year in years
            },
            "label_combinations": [
                {"product": p, "sub_product": sp, "issue": i, "sub_issue": si, "rows": rows}
                for (p, sp, i, si), rows in sorted(profile.in_scope_labels.items())
            ],
        },
        "elapsed_seconds": round(elapsed_seconds, 1),
    }


def summarise_sample(sample: list[tuple[Row, str]], profile: ArchiveProfile, seed: int) -> dict[str, Any]:
    """Return real counts describing the sample (written to the manifest and the README)."""
    scope = frozenset(in_scope_products())
    mapping = load_taxonomy_mapping()
    anomalous_issues = frozenset(mapping["anomalous_issues"])
    ambiguous_legacy = frozenset(mapping["ambiguous_legacy_sub_products"])
    us_states = load_us_state_codes()
    rows = [row for row, _ in sample]
    inside = [row for row in rows if row[COL_PRODUCT] in scope]
    labels = {(row[COL_PRODUCT], row[COL_SUB_PRODUCT], row[COL_ISSUE], row[COL_SUB_ISSUE]) for row in inside}
    year_table: dict[str, dict[str, int]] = {}
    for row in inside:
        year_table.setdefault(row[COL_DATE_RECEIVED][:4], dict.fromkeys(sorted(scope), 0))[
            row[COL_PRODUCT]
        ] += 1
    return {
        "seed": seed,
        "total_rows": len(rows),
        "in_scope_rows": len(inside),
        "out_of_scope_rows": len(rows) - len(inside),
        "rows_per_product": dict(Counter(row[COL_PRODUCT] for row in rows).most_common()),
        "in_scope_rows_per_year": dict(sorted(year_table.items())),
        "in_scope_date_received_min": min(row[COL_DATE_RECEIVED] for row in inside),
        "in_scope_date_received_max": max(row[COL_DATE_RECEIVED] for row in inside),
        "in_scope_sub_products": _counted(
            inside, lambda row: f"{row[COL_PRODUCT]}, {row[COL_SUB_PRODUCT] or '(empty)'}"
        ),
        "in_scope_label_combinations": {"in_sample": len(labels), "in_archive": len(profile.in_scope_labels)},
        "in_scope_company_response": _counted(inside, lambda row: row[COL_COMPANY_RESPONSE] or "(empty)"),
        "in_scope_submitted_via": _counted(inside, lambda row: row[COL_SUBMITTED_VIA] or "(empty)"),
        "in_scope_tags": _counted(inside, lambda row: row[COL_TAGS] or "(empty)"),
        "in_scope_zip_quality": _counted(inside, lambda row: zip_quality(row[COL_ZIP])),
        "in_scope_timely": _counted(inside, lambda row: row[COL_TIMELY] or "(empty)"),
        "in_scope_non_state_codes": _counted(
            [row for row in inside if row[COL_STATE] and row[COL_STATE] not in us_states],
            lambda row: row[COL_STATE],
        ),
        "special_cases": {
            "anomalous_credit_reporting_issue": sum(row[COL_ISSUE] in anomalous_issues for row in inside),
            "legacy_ambiguous_sub_product": sum(row[COL_SUB_PRODUCT] in ambiguous_legacy for row in inside),
            "empty_sub_product": sum(not row[COL_SUB_PRODUCT] for row in inside),
            "empty_issue": sum(not row[COL_ISSUE] for row in inside),
            "missing_state": sum(not row[COL_STATE] for row in inside),
            "missing_zip": sum(not row[COL_ZIP] for row in inside),
            "not_timely": sum(row[COL_TIMELY] == "No" for row in inside),
            "in_progress": sum(row[COL_COMPANY_RESPONSE] == "In progress" for row in inside),
            "negative_referral_interval": sum(has_negative_interval(row) for row in inside),
            "rows_with_embedded_newlines": sum(raw.rstrip("\r\n").count("\n") > 0 for _, raw in sample),
        },
    }


def _counted(rows: list[Row], key: Any) -> dict[str, int]:
    """Return ``{label: count}`` for ``key(row)``, most frequent first."""
    return dict(Counter(key(row) for row in rows).most_common())


def _markdown_table(headers: list[str], body: list[list[Any]]) -> list[str]:
    """Return the lines of a Markdown table."""
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines.extend(
        "| " + " | ".join(f"{cell:,}" if isinstance(cell, int) else str(cell) for cell in row) + " |"
        for row in body
    )
    return lines


_README_INTRO = """\
# Sample of the CFPB complaints archive

Generated by `python -m scripts.make_sample`; do not edit by hand. Every number below was counted
from the files in this directory when they were written.

- `{csv_name}`: {total_rows:,} real complaint rows copied verbatim from the bulk archive
  ({in_scope_rows:,} in scope, {out_of_scope_rows:,} from other products), with the same 15-column header,
  quoting and line endings as the source. Rows keep their order of appearance in the archive.
  SHA-256 `{csv_sha256}`.
- `{zip_name}`: the same file zipped with member name `{member_name}`, so the historical
  load can run on it exactly as on the real archive.
- `{manifest_name}`: the counts below in machine-readable form.
- `curated_sample.csv`: 200 curated rows (all columns of the curated schema) obtained by running the
  curation rules on `{csv_name}`. It is written by `python -m scripts.make_curated_sample`, not by this
  script; rebuild it after this one.

## Source

- Archive `{archive_name}`, {archive_bytes:,} bytes, SHA-256 `{archive_sha256}`.
- {archive_rows:,} data rows in the archive, {archive_in_scope:,} of them in scope.
- Licence of the data: CC0 (US Government work, Consumer Financial Protection Bureau).

## How rows were chosen

Deterministic stratified sampling (seed `{seed}`): each complaint gets the score
`blake2b(seed:complaint_id)` and every stratum keeps its lowest-scoring rows. The sample is the union
of the strata: product x year x sub-product, product x month, every (product, sub-product, issue,
sub-issue) combination, company response, submission channel, tags, public response, non-state codes
(territories, military, freely associated states, other literals), missing state, masked or missing
ZIP, non-timely responses, negative referral intervals, and a fixed number of rows per out-of-scope
product. It is built for testing, not for estimating proportions: rare categories are deliberately
over-represented.

Date received of the in-scope rows ranges from {date_min} to {date_max}. The sample contains
{combos_in_sample:,} of the {combos_in_archive:,} distinct in-scope (product, sub-product, issue, sub-issue)
combinations present in the archive.
"""


def _counts_table(first_header: str, counts: dict[str, int]) -> list[str]:
    """Return a two-column Markdown table of ``counts`` followed by a blank line."""
    return [*_markdown_table([first_header, "Rows"], [[key, value] for key, value in counts.items()]), ""]


def render_readme(summary: dict[str, Any], archive_profile: dict[str, Any], csv_sha256: str) -> str:
    """Return the sample README (every number comes from ``summary`` and the archive profile)."""
    archive, special, zips = (
        archive_profile["archive"],
        summary["special_cases"],
        summary["in_scope_zip_quality"],
    )
    scope = sorted(in_scope_products())
    intro = _README_INTRO.format(
        csv_name=SAMPLE_CSV_NAME,
        zip_name=SAMPLE_ZIP_NAME,
        manifest_name=SAMPLE_MANIFEST_NAME,
        member_name=ARCHIVE_MEMBER_NAME,
        csv_sha256=csv_sha256,
        total_rows=summary["total_rows"],
        in_scope_rows=summary["in_scope_rows"],
        out_of_scope_rows=summary["out_of_scope_rows"],
        archive_name=archive["file_name"],
        archive_bytes=archive["size_bytes"],
        archive_sha256=archive["sha256"],
        archive_rows=archive_profile["total_data_rows"],
        archive_in_scope=archive_profile["in_scope"]["total_rows"],
        seed=summary["seed"],
        date_min=summary["in_scope_date_received_min"],
        date_max=summary["in_scope_date_received_max"],
        combos_in_sample=summary["in_scope_label_combinations"]["in_sample"],
        combos_in_archive=summary["in_scope_label_combinations"]["in_archive"],
    )
    edge_cases = {
        "Credit-reporting issue filed under the current product (taxonomy anomaly)": special[
            "anomalous_credit_reporting_issue"
        ],
        "Legacy sub-product `Cashing a check without an account`": special["legacy_ambiguous_sub_product"],
        "Empty sub-product": special["empty_sub_product"],
        "Empty issue": special["empty_issue"],
        "Missing state": special["missing_state"],
        "Missing ZIP code": special["missing_zip"],
        "ZIP masked to three digits (`NNNXX`)": zips.get("masked3", 0),
        "ZIP fully masked (`XXXXX`)": zips.get("masked_all", 0),
        "ZIP in another format": zips.get("invalid", 0),
        "Timely response = No": special["not_timely"],
        "Company response = In progress": special["in_progress"],
        "Sent to company before date received (negative interval)": special["negative_referral_interval"],
        "Rows with a line break inside a quoted field": special["rows_with_embedded_newlines"],
    }
    year_rows = [
        [year, *(counts[label] for label in scope), sum(counts.values())]
        for year, counts in summary["in_scope_rows_per_year"].items()
    ]
    lines = [
        intro,
        "## In-scope rows by year and product label",
        "",
        *_markdown_table(["Year", *scope, "Total"], year_rows),
        "",
        "## In-scope rows by product and sub-product",
        "",
        *_counts_table("Product, sub-product", summary["in_scope_sub_products"]),
        "## Edge cases present (in-scope rows)",
        "",
        *_counts_table("Case", edge_cases),
        "### State values other than the 50 states and DC",
        "",
        *_counts_table("State value", summary["in_scope_non_state_codes"]),
        "### Company response, submission channel and tags",
        "",
        *_counts_table("Company response to consumer", summary["in_scope_company_response"]),
        *_counts_table("Submitted via", summary["in_scope_submitted_via"]),
        *_counts_table("Tags", summary["in_scope_tags"]),
        "## All rows by product",
        "",
        *_counts_table("Product", summary["rows_per_product"]),
    ]
    return "\n".join(lines)


def write_sample_csv(path: Path, header_raw: str, sample: list[tuple[Row, str]]) -> None:
    """Write the header and the selected rows verbatim."""
    with path.open("w", encoding="utf-8", newline="") as handle:
        handle.write(header_raw)
        handle.writelines(raw for _, raw in sample)


def write_sample_zip(path: Path, csv_path: Path) -> None:
    """Zip the sample under the member name of the real archive (reproducible bytes)."""
    info = zipfile.ZipInfo(ARCHIVE_MEMBER_NAME, date_time=_FIXED_ZIP_TIMESTAMP)
    info.compress_type = zipfile.ZIP_DEFLATED
    info.external_attr = 0o644 << 16
    with zipfile.ZipFile(path, "w") as bundle:
        bundle.writestr(info, csv_path.read_bytes(), compresslevel=9)


def write_json(path: Path, payload: dict[str, Any]) -> None:
    """Write ``payload`` as indented UTF-8 JSON with a trailing newline."""
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--archive", type=Path, default=DEFAULT_ARCHIVE, help="cached complaints.csv.zip")
    parser.add_argument(
        "--out-dir", type=Path, default=DEFAULT_OUT_DIR, help="where the sample files are written"
    )
    parser.add_argument("--profile-out", type=Path, default=DEFAULT_PROFILE, help="archive profile JSON")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="sampling seed")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Profile the archive and write the sample, its ZIP, manifest, README and the profile."""
    args = parse_args(argv)
    setup_logging()
    if not args.archive.is_file():
        LOG.error("archive not found", extra={"archive": str(args.archive)})
        return 2
    args.out_dir.mkdir(parents=True, exist_ok=True)
    args.profile_out.parent.mkdir(parents=True, exist_ok=True)

    started = time.monotonic()
    LOG.info("hashing archive", extra={"archive": str(args.archive)})
    archive_sha256 = sha256_file(args.archive)
    result = scan_archive(args.archive, args.seed, SamplePlan())
    if tuple(result.header) != SOURCE_CSV_HEADER:
        LOG.error("unexpected CSV header", extra={"header": result.header})
        return 1
    elapsed = time.monotonic() - started

    archive_profile = build_profile(args.archive, archive_sha256, result, elapsed)
    write_json(args.profile_out, archive_profile)

    csv_path = args.out_dir / SAMPLE_CSV_NAME
    write_sample_csv(csv_path, result.header_raw, result.sample)
    write_sample_zip(args.out_dir / SAMPLE_ZIP_NAME, csv_path)
    csv_sha256 = sha256_file(csv_path)
    summary = summarise_sample(result.sample, result.profile, args.seed)
    write_json(args.out_dir / SAMPLE_MANIFEST_NAME, {"csv_sha256": csv_sha256, **summary})
    (args.out_dir / SAMPLE_README_NAME).write_text(
        render_readme(summary, archive_profile, csv_sha256), encoding="utf-8", newline="\n"
    )

    LOG.info(
        "sample written",
        extra={
            "total_data_rows": archive_profile["total_data_rows"],
            "in_scope_rows": archive_profile["in_scope"]["total_rows"],
            "rows_with_embedded_newlines": archive_profile["rows_with_embedded_newlines"],
            "sample_rows": summary["total_rows"],
            "sample_in_scope": summary["in_scope_rows"],
            "sample_out_of_scope": summary["out_of_scope_rows"],
            "elapsed_seconds": round(elapsed, 1),
        },
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

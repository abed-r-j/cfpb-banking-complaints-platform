"""Show the quality gate on known bad records, locally and in about a minute.

    python -m scripts.demo_bad_records            (the same as: python -m scripts.pipeline demo-bad-records)
    python -m scripts.demo_bad_records --json     (one JSON document instead of the tables)

The real data has no rejected row and no conflicting duplicate, so the
quarantine of a bad record cannot be shown on it. This command runs the real
staging and curation jobs (``processing.jobs.stage_full_load`` and
``processing.jobs.curate``, with the real rules and the real thresholds of
``config/quality_thresholds.yaml``) on ``tests/fixtures/bad_records.csv``:
17 rows, each one a documented defect or edge case (``docs/data-quality.md``,
section 5).

Nothing outside a temporary directory is read or written: the lake is a
:class:`processing.lake_store.LocalLakeStore` in that directory and Spark runs
in local mode without the object-store connector. MinIO and MongoDB are not
contacted, so the published dataset and the serving layer cannot be affected.

What it prints: the count reconciliation (17 = 1 out of scope + 6 rejected +
2 duplicates + 8 curated), every rejected row with its reason, the duplicate
counts, the records that are kept but flagged, and the verdict of the quality
gate, which refuses to publish because 6 of 16 in-scope rows are rejected.
Exit code 0 when the outcome equals ``tests/fixtures/bad_records_expected.json``,
1 otherwise.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import sys
import tempfile
import time
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from config.settings import REPO_ROOT, LakeLayout, Settings, get_settings
from processing.lake_store import LakeStore, LocalLakeStore

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

BAD_RECORDS_FILE: Path = REPO_ROOT / "tests" / "fixtures" / "bad_records.csv"
EXPECTED_FILE: Path = REPO_ROOT / "tests" / "fixtures" / "bad_records_expected.json"
AS_OF = date(2026, 11, 28)
"""Reference date of the fixture: one record is dated after it on purpose (the future-date rule)."""
INGEST_DATE = "2026-11-28"
INGEST_RUN_ID = "20261128T101755Z-badrecs0"
INGEST_STARTED_AT = datetime(2026, 11, 28, 10, 17, 55, tzinfo=UTC)
CURATION_RUN_ID = "20261128T120000Z-badrecs1"


def seed_local_archive(store: LakeStore, layout: LakeLayout, data: bytes) -> dict[str, Any]:
    """Lay ``data`` (a source CSV) out in ``store`` the way the historical load stores an archive.

    Only the extracted CSV and its manifest are written, which is all the
    staging job reads. Returns the manifest.
    """
    extracted_key = layout.full_load_extracted(INGEST_DATE)
    store.write_bytes(extracted_key, data, "text/csv")
    header, *rows = [row for row in csv.reader(io.StringIO(data.decode("utf-8"), newline="")) if row]
    manifest = {
        "source_url": "local fixture (demonstration, never stored in the lake)",
        "run_id": INGEST_RUN_ID,
        "ingest_started_at": INGEST_STARTED_AT.isoformat(),
        "ingest_finished_at": INGEST_STARTED_AT.isoformat(),
        "acquisition_mode": "fixture",
        "archive_sha256": hashlib.sha256(b"archive:" + data).hexdigest(),
        "extracted_object": extracted_key,
        "extracted_sha256": hashlib.sha256(data).hexdigest(),
        "csv_header": header,
        "record_count": len(rows),
    }
    store.write_json(layout.full_load_manifest(INGEST_DATE), manifest)
    return manifest


def run_demo(
    csv_path: Path = BAD_RECORDS_FILE,
    *,
    settings: Settings | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Stage and curate ``csv_path`` in a temporary local lake; return what the jobs reported.

    The result holds the reconciliation, the rejected rows with their reasons,
    the duplicate counts, the kept-and-flagged counts, the failed and warned
    checks and whether the gate published. ``spark`` lets a test pass its own
    local session; ``settings`` is only used for the key layout.
    """
    from processing.jobs import curate, stage_full_load
    from processing.reference import load_curation_rules
    from processing.spark_session import get_spark
    from processing.transforms import reject_reason_description

    settings = settings or get_settings()
    rules = load_curation_rules()
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="demo-bad-records-") as folder:
        store = LocalLakeStore(Path(folder))
        seed_local_archive(store, settings.lake, csv_path.read_bytes())
        spark = spark or get_spark("demo-bad-records", settings, local_test=True)
        stage = stage_full_load.run(settings, spark=spark, store=store, run_id=INGEST_RUN_ID)
        summary = curate.run(
            settings, run_id=CURATION_RUN_ID, as_of=AS_OF, spark=spark, store=store, rules=rules
        )
        report = store.read_json(summary["quality_report"])
        quarantined = spark.read.parquet(store.uri(summary["rejected_prefix"])).collect()
    rejected = sorted(
        (
            {
                "complaint_id": row["complaint_id_raw"],
                "date_received": row["date_received_raw"],
                "reasons": [reject_reason_description(reason, rules) for reason in row["reject_reasons"]],
            }
            for row in quarantined
        ),
        key=lambda item: (item["complaint_id"] is None, str(item["complaint_id"])),
    )
    checks = report["checks"]
    return {
        "source": _display_path(csv_path),
        "as_of": AS_OF.isoformat(),
        "rows_read": stage["rows_read_total"],
        "reconciliation": report["reconciliation"],
        "rejected": rejected,
        "rejected_by_reason": {
            entry["description"]: entry["count"]
            for entry in report["validity"].values()
            if entry["outcome"] == "rejected" and entry["count"]
        },
        "duplicates": {
            name: report["uniqueness"][name]
            for name in (
                "exact_duplicates_removed",
                "conflicting_duplicates_removed",
                "complaint_ids_with_several_versions",
                "conflicting_versions_by_differing_field",
            )
        },
        "kept_and_flagged": {
            name: entry["count"]
            for name, entry in report["validity"].items()
            if entry["outcome"] == "kept_and_flagged" and entry["count"]
        },
        "curated_rows": report["reconciliation"]["curated_rows"],
        "quality_status": report["status"],
        "failed_checks": [
            {key: check[key] for key in ("name", "observed", "operator", "threshold")}
            for check in checks
            if check["status"] == "fail"
        ],
        "warned_checks": [check["name"] for check in checks if check["status"] == "warn"],
        "published": summary["published"],
        "seconds": round(time.monotonic() - started, 1),
    }


def _display_path(path: Path) -> str:
    """Return ``path`` relative to the repository when it is inside it."""
    return path.relative_to(REPO_ROOT).as_posix() if path.is_relative_to(REPO_ROOT) else str(path)


def differences_from_expected(result: dict[str, Any], expected: dict[str, Any]) -> list[str]:
    """Return what differs between ``result`` and the committed expectation (empty when identical)."""
    numbers = result["reconciliation"]
    observed = {
        "data_rows": result["rows_read"],
        "out_of_scope_rows": numbers["out_of_scope"],
        "in_scope_rows": numbers["in_scope_inputs"],
        "rejected_rows": numbers["rejected"],
        "exact_duplicates_removed": numbers["exact_duplicates_removed"],
        "conflicting_duplicates_removed": numbers["conflicting_duplicates_removed"],
        "curated_rows": numbers["curated_rows"],
    }
    problems = [
        f"{name}: expected {expected[name]}, got {value}"
        for name, value in observed.items()
        if expected[name] != value
    ]
    wanted = sorted((str(item["complaint_id"]), item["reason"]) for item in expected["rejected"])
    got = sorted(
        (str(item["complaint_id"]), reason) for item in result["rejected"] for reason in item["reasons"]
    )
    if wanted != got:
        problems.append(f"rejected rows: expected {wanted}, got {got}")
    return problems


def render(result: dict[str, Any], problems: list[str]) -> str:
    """Return the demonstration as plain text (what the command prints)."""
    numbers = result["reconciliation"]
    lines = [
        f"Known bad records: {result['source']} curated locally (as of {result['as_of']})",
        "Lake and MongoDB untouched: everything ran in a temporary directory.",
        "",
        "Count reconciliation",
        f"  rows read from the CSV          {result['rows_read']:>3}",
        f"  out of scope (other product)    {numbers['out_of_scope']:>3}",
        f"  in scope                        {numbers['in_scope_inputs']:>3}",
        f"  rejected (quarantined)          {numbers['rejected']:>3}",
        f"  exact duplicates removed        {numbers['exact_duplicates_removed']:>3}",
        f"  conflicting duplicates removed  {numbers['conflicting_duplicates_removed']:>3}",
        f"  curated rows                    {numbers['curated_rows']:>3}",
        f"  balanced                        {'yes' if numbers['balanced'] else 'NO'}",
        "",
        "Rejected rows (written to quality/run_id=<id>/rejected/ with their reasons)",
        f"  {'Complaint ID':<14}{'Date received':<16}Reason",
    ]
    for item in result["rejected"]:
        identifier = "(missing)" if item["complaint_id"] is None else str(item["complaint_id"])
        received = "(missing)" if item["date_received"] is None else str(item["date_received"])
        lines.append(f"  {identifier:<14}{received:<16}{'; '.join(item['reasons'])}")
    duplicates = result["duplicates"]
    differing = duplicates["conflicting_versions_by_differing_field"]
    fields = ", ".join(f"{name} ({count})" for name, count in differing.items()) or "none"
    lines += [
        "",
        "Duplicate complaint IDs (one version is kept per ID: the latest ingested, then the documented ties)",
        f"  exact duplicates removed        {duplicates['exact_duplicates_removed']:>3}",
        f"  conflicting duplicates removed  {duplicates['conflicting_duplicates_removed']:>3}"
        f"   differing field: {fields}",
        "",
        "Kept but flagged (the row stays, the value is marked)",
    ]
    lines += [f"  {name:<34}{count:>3}" for name, count in result["kept_and_flagged"].items()]
    lines += ["", f"Quality gate: {result['quality_status'].upper()}"]
    for check in result["failed_checks"]:
        lines.append(
            f"  failed check {check['name']}: observed {check['observed']} "
            f"{check['operator']} threshold {check['threshold']}"
        )
    if result["warned_checks"]:
        lines.append(f"  warnings: {', '.join(result['warned_checks'])}")
    lines.append(
        "  published: yes"
        if result["published"]
        else "  published: no. The gate stopped the run; a previously published dataset would be untouched."
    )
    lines += [
        "",
        "Matches tests/fixtures/bad_records_expected.json: " + ("yes" if not problems else "NO"),
        *[f"  {problem}" for problem in problems],
        f"({result['seconds']} s)",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; returns 0 when the outcome is the documented one."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--json", action="store_true", help="print one JSON document instead of the tables")
    arguments = parser.parse_args(argv)
    result = run_demo()
    problems = differences_from_expected(result, json.loads(EXPECTED_FILE.read_text(encoding="utf-8")))
    if arguments.json:
        print(json.dumps({**result, "matches_expected": not problems, "differences": problems}, default=str))
    else:
        print(render(result, problems))
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())

"""Write ``data/sample/curated_sample.csv``: a small, reproducible sample of curated output.

    python -m scripts.make_curated_sample            write the file
    python -m scripts.make_curated_sample --check    exit 1 when the committed file is out of date

The file shows what a curated row looks like without starting the platform:
200 rows with all the columns of the curated schema
(``processing.schemas.CURATED_COLUMNS``): the typed fields, the source labels
(``*_src``) next to the harmonised ones (``*_std``), the quality flags, the
lineage and ``record_hash``.

It is produced by the curation rules themselves, not written by hand: the
committed raw sample ``data/sample/complaints_sample.csv`` goes through the
same functions as the curation job (scope filter,
``processing.transforms.apply_curation_rules``, ``deduplicate``,
``select_curated``) in a local Spark session. No lake and no database are
involved.

Reproducible: the 200 rows are those with the smallest ``record_hash`` (a
pseudo-random but fixed choice, spread over the years and both taxonomies),
written in ``complaint_id`` order. The reference date, the run identifiers and
the two timestamps are constants, so the same input and the same rules always
give the same bytes; a unit test compares the committed file with a fresh run,
so it changes only together with the rules or the mapping.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from config.settings import REPO_ROOT

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

RAW_SAMPLE: Path = REPO_ROOT / "data" / "sample" / "complaints_sample.csv"
CURATED_SAMPLE: Path = REPO_ROOT / "data" / "sample" / "curated_sample.csv"
SAMPLE_ROWS = 200
AS_OF = date(2026, 11, 28)
"""Reference date of the future-date rule: the day the raw sample was cut."""
STAMP = datetime(2026, 11, 28, 0, 0, 0, tzinfo=UTC)
"""Constant ``ingested_at`` and ``curated_at``, so the output does not depend on when it is built."""
SOURCE_OBJECT = "data/sample/complaints_sample.csv"
INGEST_RUN_ID = "20261128T000000Z-sample00"
CURATION_RUN_ID = "20261128T000000Z-sample01"


def curated_sample_csv(spark: SparkSession, raw_csv: Path = RAW_SAMPLE, rows: int = SAMPLE_ROWS) -> str:
    """Curate ``raw_csv`` with the real rules and return ``rows`` curated rows as CSV text.

    Values are rendered by Spark's cast to string in the UTC session time
    zone (``true``/``false``, ``YYYY-MM-DD``, ``YYYY-MM-DD HH:MM:SS``); a null
    is an empty field. Lines end with a line feed.
    """
    from pyspark.sql import functions as F

    from processing.jobs.stage_full_load import read_source_csv
    from processing.reference import load_curation_rules
    from processing.schemas import CURATED_COLUMNS, SOURCE_FIELDS, SOURCE_SYSTEM_FULL_CSV
    from processing.transforms import (
        DEDUP_KEPT,
        apply_curation_rules,
        csv_to_source_fields,
        deduplicate,
        select_curated,
        with_lineage,
        with_scope_flag,
    )

    rules = load_curation_rules()
    source = read_source_csv(spark, f"file://{raw_csv.resolve().as_posix()}", multi_line=False)
    staged = with_lineage(
        csv_to_source_fields(source).select(*SOURCE_FIELDS),
        source_system=SOURCE_SYSTEM_FULL_CSV,
        source_object=SOURCE_OBJECT,
        ingest_run_id=INGEST_RUN_ID,
        ingested_at=STAMP,
    )
    in_scope = with_scope_flag(staged, rules.products_in_scope).where(F.col("in_scope"))
    annotated = deduplicate(apply_curation_rules(in_scope, rules, as_of=AS_OF))
    curated = select_curated(
        annotated.where(F.col("dedup_status") == DEDUP_KEPT),
        curation_run_id=CURATION_RUN_ID,
        curated_at=STAMP,
    )
    chosen = curated.orderBy("record_hash", "complaint_id").limit(rows)
    as_text = chosen.select(*[F.col(name).cast("string").alias(name) for name in CURATED_COLUMNS])
    records = sorted(as_text.collect(), key=lambda row: int(row["complaint_id"]))
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(CURATED_COLUMNS)
    for record in records:
        writer.writerow(["" if record[name] is None else record[name] for name in CURATED_COLUMNS])
    return buffer.getvalue()


def main(argv: list[str] | None = None) -> int:
    """Write the curated sample, or with ``--check`` compare it with the committed file."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--check", action="store_true", help="do not write; exit 1 when the file differs")
    parser.add_argument("--output", type=Path, default=CURATED_SAMPLE, help="file to write or to check")
    arguments = parser.parse_args(argv)

    from config.settings import get_settings
    from processing.spark_session import get_spark

    spark = get_spark("make-curated-sample", get_settings(), local_test=True)
    try:
        text = curated_sample_csv(spark)
    finally:
        spark.stop()
    summary = {
        "command": "make_curated_sample",
        "file": str(arguments.output),
        "rows": text.count("\n") - 1,
        "columns": len(text.split("\n", 1)[0].split(",")),
    }
    if arguments.check:
        current = arguments.output.read_text(encoding="utf-8") if arguments.output.is_file() else None
        summary["up_to_date"] = current == text
        print(json.dumps(summary))
        return 0 if current == text else 1
    arguments.output.write_text(text, encoding="utf-8", newline="\n")
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())

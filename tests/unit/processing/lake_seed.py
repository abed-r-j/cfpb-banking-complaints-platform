"""Helpers that lay out raw inputs in a lake exactly as the ingestion does.

Used by the unit tests (local directory) and the integration tests (MinIO).
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from config.settings import SOURCE_CSV_HEADER, LakeLayout
from processing.lake_store import LakeStore

DEFAULT_INGEST_DATE = "2026-11-28"
DEFAULT_FULL_LOAD_RUN_ID = "20261128T101755Z-0a0a0a0a"
DEFAULT_FULL_LOAD_STARTED = datetime(2026, 11, 28, 10, 17, 55, tzinfo=UTC)


def count_csv_rows(data: bytes) -> int:
    """Return the number of data rows of a CSV, counted with a CSV parser."""
    reader = csv.reader(io.StringIO(data.decode("utf-8"), newline=""))
    return sum(1 for _ in reader) - 1


def csv_bytes(rows: list[dict[str, str]], header: tuple[str, ...] = SOURCE_CSV_HEADER) -> bytes:
    """Serialise ``rows`` (header name to value; missing names are empty) as a source CSV."""
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(header)
    for row in rows:
        writer.writerow([row.get(name, "") for name in header])
    return buffer.getvalue().encode("utf-8")


def seed_full_load(
    store: LakeStore,
    layout: LakeLayout,
    data: bytes,
    *,
    ingest_date: str = DEFAULT_INGEST_DATE,
    run_id: str = DEFAULT_FULL_LOAD_RUN_ID,
    started_at: datetime = DEFAULT_FULL_LOAD_STARTED,
    record_count: int | None = None,
    archive_sha256: str | None = None,
) -> dict[str, Any]:
    """Store an extracted CSV and its manifest under the full-load layout; return the manifest."""
    extracted_key = layout.full_load_extracted(ingest_date)
    store.write_bytes(extracted_key, data, "text/csv")
    manifest = {
        "source_url": "https://files.consumerfinance.gov/ccdb/complaints.csv.zip",
        "run_id": run_id,
        "ingest_started_at": started_at.isoformat(),
        "ingest_finished_at": started_at.isoformat(),
        "http_status": 200,
        "archive_object": layout.full_load_archive(ingest_date),
        "archive_sha256": archive_sha256 or hashlib.sha256(b"archive:" + data).hexdigest(),
        "extracted_object": extracted_key,
        "extracted_size_bytes": len(data),
        "extracted_sha256": hashlib.sha256(data).hexdigest(),
        "csv_header": data.decode("utf-8").split("\n", 1)[0].split(","),
        "record_count": count_csv_rows(data) if record_count is None else record_count,
    }
    store.write_json(layout.full_load_manifest(ingest_date), manifest)
    return manifest


def api_response_bytes(sources: list[dict[str, Any]]) -> bytes:
    """Return a search response body holding ``sources`` as hits (same shape as the live API)."""
    hits = [
        {
            "_index": "complaint-public-v1",
            "_id": str(source.get("complaint_id")),
            "_score": None,
            "_source": source,
            "sort": [0, str(source.get("complaint_id"))],
        }
        for source in sources
    ]
    body = {
        "took": 1,
        "timed_out": False,
        "hits": {"total": {"value": len(hits), "relation": "eq"}, "max_score": None, "hits": hits},
    }
    return json.dumps(body).encode("utf-8")


def seed_api_run(
    store: LakeStore,
    layout: LakeLayout,
    pages: list[bytes],
    *,
    run_id: str,
    ingest_date: str = DEFAULT_INGEST_DATE,
    started_at: datetime,
    status: str | None = "success",
) -> str:
    """Store the pages of one API run (and its manifest unless ``status`` is None); return the prefix."""
    raw_objects = []
    for number, body in enumerate(pages, start=1):
        key = layout.api_response(ingest_date, run_id, number)
        store.write_bytes(key, body, "application/json")
        records = len(json.loads(body)["hits"]["hits"]) if body.strip().startswith(b"{") else 0
        raw_objects.append({"key": key, "sha256": hashlib.sha256(body).hexdigest(), "records": records})
    if status is not None:
        manifest = {
            "run_id": run_id,
            "started_at": started_at.isoformat(),
            "finished_at": started_at.isoformat(),
            "status": status,
            "raw_objects": raw_objects,
            "record_count": sum(item["records"] for item in raw_objects),
        }
        store.write_json(layout.api_run_manifest(ingest_date, run_id), manifest)
    return layout.api_run_prefix(ingest_date, run_id)


def read_csv_dicts(path: Path) -> list[dict[str, str]]:
    """Return the rows of a source CSV file as dictionaries keyed by header name."""
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))

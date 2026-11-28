"""Discovery of the raw inputs of the processing jobs.

The raw layer is the only input of curation. This module finds the newest
full-load archive and every stored API run by listing the lake and reading
their manifests, without Spark.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from config.run_ids import is_valid_run_id, run_id_started_at
from config.settings import LakeLayout
from processing.lake_store import LakeStore

STAGE_MANIFEST_NAME = "_stage_manifest.json"
API_SUCCESS_STATUSES: frozenset[str] = frozenset({"success", "success_empty"})

_FULL_LOAD_MANIFEST = re.compile(
    r"^(?P<prefix>raw/cfpb/full_load/ingest_date=(?P<ingest_date>\d{4}-\d{2}-\d{2})/"
    r"(?:run_id=(?P<run_id>[^/]+)/)?)manifest\.json$"
)
_API_OBJECT = re.compile(
    r"^(?P<prefix>raw/cfpb/api/ingest_date=(?P<ingest_date>\d{4}-\d{2}-\d{2})/run_id=(?P<run_id>[^/]+)/)"
    r"(?P<name>[^/]+)$"
)
_API_RESPONSE_NAME = re.compile(r"^response_\d+\.json$")
_API_MANIFEST_NAME = "run_manifest.json"


def parse_instant(value: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp (``Z`` or offset; naive values are read as UTC)."""
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


@dataclass(frozen=True, slots=True)
class FullLoadIngest:
    """One archive ingest found in the raw layer."""

    manifest_key: str
    prefix: str
    ingest_date: str
    sub_run_id: str | None
    manifest: dict[str, Any]

    @property
    def extracted_key(self) -> str:
        """Key of the extracted CSV (fixed by the lake layout)."""
        return f"{self.prefix}extracted/complaints.csv"

    @property
    def archive_sha256(self) -> str | None:
        """SHA-256 of the original archive, as recorded when it was ingested."""
        return self.manifest.get("archive_sha256")

    @property
    def run_id(self) -> str | None:
        """Run that ingested the archive."""
        return self.manifest.get("run_id") or self.sub_run_id

    @property
    def record_count(self) -> int | None:
        """Data rows counted with a CSV parser while the archive was ingested."""
        count = self.manifest.get("record_count")
        return None if count is None else int(count)

    @property
    def ingested_at(self) -> datetime | None:
        """When the download started: the stored rows cannot be newer than that."""
        started = parse_instant(self.manifest.get("ingest_started_at"))
        return started or parse_instant(self.manifest.get("ingest_finished_at"))

    def sort_key(self) -> tuple[str, str, str]:
        """Order ingests chronologically (finish time, then path)."""
        finished = parse_instant(self.manifest.get("ingest_finished_at")) or self.ingested_at
        return (finished.isoformat() if finished else "", self.ingest_date, self.sub_run_id or "")


def list_full_loads(store: LakeStore, layout: LakeLayout) -> list[FullLoadIngest]:
    """Return every archive ingest that has a manifest, oldest first."""
    ingests: list[FullLoadIngest] = []
    for key in store.list_keys(layout.full_load_root_prefix()):
        match = _FULL_LOAD_MANIFEST.match(key)
        if not match:
            continue
        ingests.append(
            FullLoadIngest(
                manifest_key=key,
                prefix=match["prefix"],
                ingest_date=match["ingest_date"],
                sub_run_id=match["run_id"],
                manifest=store.read_json(key),
            )
        )
    return sorted(ingests, key=FullLoadIngest.sort_key)


def find_latest_full_load(store: LakeStore, layout: LakeLayout) -> FullLoadIngest | None:
    """Return the newest archive ingest, or None when the raw layer has none."""
    ingests = list_full_loads(store, layout)
    return ingests[-1] if ingests else None


@dataclass(slots=True)
class ApiRun:
    """One API collection run found in the raw layer."""

    prefix: str
    ingest_date: str
    run_id: str
    response_keys: list[str] = field(default_factory=list)
    manifest: dict[str, Any] | None = None

    @property
    def status(self) -> str:
        """Manifest status, or ``no_manifest`` for a run that never wrote one."""
        return "no_manifest" if self.manifest is None else str(self.manifest.get("status"))

    @property
    def included(self) -> bool:
        """Only runs that finished successfully are curated."""
        return self.status in API_SUCCESS_STATUSES

    @property
    def ingested_at(self) -> datetime | None:
        """When the run started (manifest first, run identifier as a fallback)."""
        started = parse_instant((self.manifest or {}).get("started_at"))
        if started is None and is_valid_run_id(self.run_id):
            started = run_id_started_at(self.run_id)
        return started

    @property
    def manifest_record_count(self) -> int | None:
        """Records the collector says it stored."""
        count = (self.manifest or {}).get("record_count")
        return None if count is None else int(count)

    def summary(self) -> dict[str, Any]:
        """Describe the run for the quality report."""
        return {
            "run_id": self.run_id,
            "ingest_date": self.ingest_date,
            "prefix": self.prefix,
            "status": self.status,
            "included": self.included,
            "pages": len(self.response_keys),
            "records_in_manifest": self.manifest_record_count,
        }


def discover_api_runs(store: LakeStore, layout: LakeLayout) -> list[ApiRun]:
    """Return every API run folder in the raw layer, oldest first.

    Runs whose manifest says ``failed`` and runs without a manifest (crashed or
    still writing) are returned too, with ``included`` false, so that the
    quality report can say what was skipped.
    """
    runs: dict[str, ApiRun] = {}
    for key in store.list_keys(layout.api_root_prefix()):
        match = _API_OBJECT.match(key)
        if not match:
            continue
        run = runs.setdefault(
            match["prefix"],
            ApiRun(prefix=match["prefix"], ingest_date=match["ingest_date"], run_id=match["run_id"]),
        )
        if match["name"] == _API_MANIFEST_NAME:
            run.manifest = store.read_json(key)
        elif _API_RESPONSE_NAME.match(match["name"]):
            run.response_keys.append(key)
    return sorted(runs.values(), key=lambda run: (run.ingest_date, run.run_id))


def input_fingerprint(full_load: FullLoadIngest | None, api_runs: list[ApiRun], mapping_version: str) -> str:
    """Return a SHA-256 that changes whenever the curated output could change.

    It covers the archive hash, the stored API pages of the included runs
    (key and recorded hash) and the mapping version.
    """
    pages: list[tuple[str, str | None]] = []
    for run in api_runs:
        if not run.included:
            continue
        recorded = {
            item.get("key"): item.get("sha256") for item in (run.manifest or {}).get("raw_objects") or []
        }
        pages.extend((key, recorded.get(key)) for key in run.response_keys)
    payload = {
        "archive_sha256": None if full_load is None else full_load.archive_sha256,
        "api_pages": sorted(pages),
        "mapping_version": mapping_version,
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()

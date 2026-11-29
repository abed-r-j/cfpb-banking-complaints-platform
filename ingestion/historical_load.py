"""Historical load of the CFPB bulk archive into the raw layer.

Usage::

    python -m ingestion.historical_load                       # streaming download of CFPB_ZIP_URL
    python -m ingestion.historical_load --cache-file PATH     # reuse an archive already on disk
    python -m ingestion.historical_load --sample              # the committed sample archive

What one run does:

1. obtains the archive (``acquisition_mode``: ``download``, ``local_cache`` or ``sample``);
2. stores the original ZIP under ``raw/cfpb/full_load/ingest_date=<today UTC>/``;
3. stream-extracts its single member and uploads the CSV with a multipart upload,
   without writing the 5.9 GB file to disk or holding it in memory;
4. counts the data rows with Python's CSV parser on the same stream and checks the header;
5. writes ``manifest.json`` with sizes, SHA-256 digests and counts.

Idempotency: when the newest archive in the raw layer, whatever its ingest
date, is the same archive (same SHA-256, or same HTTP ETag for a download)
nothing is written and the status is ``already_ingested``. A different archive
on the same day goes to a ``run_id=<run_id>/`` sub-prefix, so no raw object is
ever replaced.

Sample guard: the newest archive is the input of staging and curation, so the
committed sample is refused (:class:`SampleOverFullLoadError`) when the raw
layer already holds a real archive, unless ``--replace-full-dataset`` is given.
"""

from __future__ import annotations

import argparse
import codecs
import csv
import hashlib
import json
import random
import sys
import tempfile
import time
import zipfile
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import requests

from config.logging import get_logger, run_context, setup_logging
from config.run_ids import new_run_id
from config.settings import (
    ARCHIVE_MEMBER_NAME,
    REPO_ROOT,
    SOURCE_CSV_HEADER,
    LakeLayout,
    Settings,
    get_settings,
    in_scope_products,
)
from ingestion import tool_version
from ingestion.api_client import backoff_seconds
from ingestion.run_log import build_run_document, record_run
from ingestion.storage import READ_CHUNK_BYTES, LakeStorage, ObjectStore, StoredObject, iter_chunks

SAMPLE_ARCHIVE: Path = REPO_ROOT / "data" / "sample" / "complaints_sample.csv.zip"
SAMPLE_SOURCE_URL = "repo://data/sample/complaints_sample.csv.zip"
MANIFEST_FILE_NAME = "manifest.json"
PRODUCT_COLUMN_INDEX = SOURCE_CSV_HEADER.index("Product")
STATUS_INGESTED = "ingested"
STATUS_ALREADY_INGESTED = "already_ingested"
RUN_TYPE = "ingestion_historical"

log = get_logger(__name__)


class SourceFormatError(Exception):
    """The archive does not have the expected structure (member count or CSV header)."""


class SourceDownloadError(Exception):
    """The archive could not be downloaded."""


class SampleOverFullLoadError(Exception):
    """The sample would replace a full dataset: the raw layer already holds a real archive."""


class ArchiveAlreadyIngestedError(Exception):
    """The published archive has the ETag of the newest archive already in the raw layer."""

    def __init__(self, etag: str) -> None:
        super().__init__(f"archive with ETag {etag} is already ingested")
        self.etag = etag


@dataclass(frozen=True, slots=True)
class CsvProfile:
    """What the CSV parser saw while the extracted file was streamed to the lake."""

    header: tuple[str, ...]
    record_count: int
    in_scope_record_count: int
    malformed_row_count: int


@dataclass(frozen=True, slots=True)
class ArchiveSource:
    """A local copy of the archive together with what is known about its origin."""

    mode: str
    path: Path
    source_url: str
    size_bytes: int
    sha256: str
    http_status: int | None = None
    etag: str | None = None
    last_modified: str | None = None
    source_probe: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class HistoricalLoadResult:
    """Outcome of one historical load, usable by ``scripts.pipeline``."""

    status: str
    run_id: str
    ingest_date: date
    manifest_object: str
    manifest: dict[str, Any]
    duration_seconds: float

    def summary(self) -> dict[str, Any]:
        """Return the one-line summary printed by the command line."""
        return {
            "command": "historical_load",
            "status": self.status,
            "run_id": self.run_id,
            "ingest_date": self.ingest_date.isoformat(),
            "acquisition_mode": self.manifest.get("acquisition_mode"),
            "manifest_object": self.manifest_object,
            "archive_object": self.manifest.get("archive_object"),
            "extracted_object": self.manifest.get("extracted_object"),
            "record_count": self.manifest.get("record_count"),
            "in_scope_record_count": self.manifest.get("in_scope_record_count"),
            "archive_sha256": self.manifest.get("archive_sha256"),
            "duration_seconds": self.duration_seconds,
        }


# --------------------------------------------------------------------------- CSV counting


def iter_text_lines(chunks: Iterable[bytes]) -> Iterator[str]:
    """Yield the lines (terminator included) of a UTF-8 byte stream given in arbitrary chunks."""
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    pending = ""
    for chunk in chunks:
        parts = (pending + decoder.decode(chunk)).split("\n")
        pending = parts.pop()
        for part in parts:
            yield part + "\n"
    pending += decoder.decode(b"", final=True)
    if pending:
        yield pending


def profile_csv(lines: Iterable[str], products_in_scope: frozenset[str]) -> CsvProfile:
    """Count the data rows of a CSV with the standard parser and verify its header.

    A real parser is used rather than a newline count so the figure stays
    correct if a future archive contains quoted line breaks. Raises
    :class:`SourceFormatError` when the header differs from the contract.
    """
    reader = csv.reader(lines)
    header = tuple(next(reader, ()))
    if header != SOURCE_CSV_HEADER:
        raise SourceFormatError(f"unexpected CSV header: {list(header)!r}")
    expected_fields = len(SOURCE_CSV_HEADER)
    records = in_scope = malformed = 0
    for row in reader:
        if not row:
            continue
        records += 1
        if len(row) != expected_fields:
            malformed += 1
        elif row[PRODUCT_COLUMN_INDEX] in products_in_scope:
            in_scope += 1
    return CsvProfile(
        header=header, record_count=records, in_scope_record_count=in_scope, malformed_row_count=malformed
    )


# --------------------------------------------------------------------------- acquisition


def sha256_of_file(path: Path) -> str:
    """Return the SHA-256 of a file, read in chunks."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter_chunks(handle):
            digest.update(chunk)
    return digest.hexdigest()


def probe_source(url: str, timeout_seconds: float, session: requests.Session) -> dict[str, Any]:
    """Read the response headers of ``url`` with a streaming GET and close it without the body.

    ``HEAD`` is refused by the CFPB file host, hence the GET. Network errors are
    reported in the result instead of raised: the probe only adds lineage.
    """
    try:
        with session.get(url, stream=True, timeout=timeout_seconds) as response:
            length = response.headers.get("Content-Length")
            return {
                "http_status": response.status_code,
                "etag": response.headers.get("ETag"),
                "last_modified": response.headers.get("Last-Modified"),
                "content_length": int(length) if length and length.isdigit() else None,
            }
    except requests.RequestException as error:
        return {"error": f"{type(error).__name__}: {error}"}


def _local_source(mode: str, path: Path, source_url: str, probe: dict[str, Any] | None) -> ArchiveSource:
    """Describe an archive that is already on disk.

    The HTTP headers of the probe are attributed to the local file only when
    the remote size equals the local size, i.e. the cache is the current archive.
    """
    if not path.is_file():
        raise FileNotFoundError(f"archive not found: {path}")
    size = path.stat().st_size
    current = (
        bool(probe) and probe.get("http_status") == requests.codes.ok and probe.get("content_length") == size
    )
    if probe is not None:
        probe = {**probe, "size_matches_local_file": current}
        if not current:
            log.warning("local archive differs from the published one", extra={"source_probe": probe})
    return ArchiveSource(
        mode=mode,
        path=path,
        source_url=source_url,
        size_bytes=size,
        sha256=sha256_of_file(path),
        http_status=probe["http_status"] if probe and current else None,
        etag=probe["etag"] if probe and current else None,
        last_modified=probe["last_modified"] if probe and current else None,
        source_probe=probe,
    )


def _save_response(response: requests.Response, destination: Path) -> tuple[int, str]:
    """Stream the body of ``response`` to ``destination``; return its size and SHA-256."""
    digest = hashlib.sha256()
    size = 0
    with destination.open("wb") as handle:
        for chunk in response.iter_content(chunk_size=READ_CHUNK_BYTES):
            handle.write(chunk)
            digest.update(chunk)
            size += len(chunk)
    declared = response.headers.get("Content-Length")
    if (
        declared
        and declared.isdigit()
        and int(declared) != size
        and "Content-Encoding" not in response.headers
    ):
        raise requests.ConnectionError(f"incomplete download: got {size} bytes, Content-Length is {declared}")
    return size, digest.hexdigest()


def download_archive(
    url: str,
    destination: Path,
    *,
    session: requests.Session,
    timeout_seconds: float,
    max_retries: int,
    known_etags: frozenset[str],
    sleep: Callable[[float], None] = time.sleep,
) -> ArchiveSource:
    """Download ``url`` to ``destination`` with a streaming GET, retrying transient failures.

    Raises :class:`ArchiveAlreadyIngestedError` without reading the body when
    the response ``ETag`` is in ``known_etags`` (the newest archive already in the raw layer).
    """
    attempts_allowed = max_retries + 1
    for attempt in range(1, attempts_allowed + 1):
        try:
            with session.get(url, stream=True, timeout=timeout_seconds) as response:
                status = response.status_code
                if status == requests.codes.ok:
                    etag = response.headers.get("ETag")
                    if etag and etag in known_etags:
                        raise ArchiveAlreadyIngestedError(etag)
                    size, sha256 = _save_response(response, destination)
                    return ArchiveSource(
                        mode="download",
                        path=destination,
                        source_url=url,
                        size_bytes=size,
                        sha256=sha256,
                        http_status=status,
                        etag=etag,
                        last_modified=response.headers.get("Last-Modified"),
                    )
                if status != requests.codes.too_many_requests and status < 500:
                    raise SourceDownloadError(f"HTTP {status} from {url}")
                failure = f"HTTP {status}"
        except requests.RequestException as error:
            failure = f"{type(error).__name__}: {error}"
        if attempt == attempts_allowed:
            raise SourceDownloadError(f"download of {url} failed after {attempt} attempts: {failure}")
        wait = backoff_seconds(attempt, random.random())
        log.warning(
            "archive download failed, retrying",
            extra={"source_url": url, "attempt": attempt, "wait_seconds": wait, "error": failure},
        )
        sleep(wait)
    raise AssertionError("unreachable: the retry loop either returns or raises")


# --------------------------------------------------------------------------- lake lookups


def list_full_load_manifests(
    storage: ObjectStore, layout: LakeLayout, ingest_date: date | None = None
) -> list[dict[str, Any]]:
    """Return the manifests of every stored archive (of one day when ``ingest_date`` is given).

    Each manifest gets a ``manifest_object`` entry with its own key. The list is
    sorted by ``ingest_started_at``, oldest first.
    """
    prefix = layout.full_load_root_prefix() if ingest_date is None else layout.full_load_prefix(ingest_date)
    manifests = []
    for key in storage.list_keys(prefix):
        if key.rsplit("/", 1)[-1] == MANIFEST_FILE_NAME:
            manifests.append({**storage.get_json(key), "manifest_object": key})
    return sorted(manifests, key=lambda manifest: manifest["ingest_started_at"])


def latest_full_load_manifest(storage: ObjectStore, layout: LakeLayout) -> dict[str, Any] | None:
    """Return the manifest of the most recently ingested archive, or None when there is none."""
    manifests = list_full_load_manifests(storage, layout)
    return manifests[-1] if manifests else None


SAMPLE_MODE = "sample"


def full_dataset_manifests(manifests: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return the manifests of real archives (everything that is not the committed sample)."""
    return [manifest for manifest in manifests if manifest.get("acquisition_mode") != SAMPLE_MODE]


def refuse_sample_over_full_dataset(known: list[dict[str, Any]], bucket: str) -> None:
    """Raise :class:`SampleOverFullLoadError` when ``known`` holds the manifest of a real archive."""
    full = full_dataset_manifests(known)
    if not full:
        return
    newest = full[-1]
    raise SampleOverFullLoadError(
        f"refusing to ingest the sample: bucket {bucket!r} already holds a full archive "
        f"({newest['manifest_object']}, {newest.get('record_count')} rows). The sample would become the "
        "newest archive, and staging, curation and the MongoDB load would replace the full dataset with "
        "it. Use an empty stack for the sample, or pass --replace-full-dataset to do it on purpose."
    )


def _same_archive(manifest: dict[str, Any], *, sha256: str | None, etag: str | None) -> bool:
    """Return True when ``manifest`` describes the archive identified by ``sha256`` or ``etag``."""
    if sha256 is not None and manifest.get("archive_sha256") == sha256:
        return True
    return etag is not None and manifest.get("etag") == etag


# --------------------------------------------------------------------------- upload


def single_member(archive: zipfile.ZipFile) -> zipfile.ZipInfo:
    """Return the only file of ``archive``; raise :class:`SourceFormatError` otherwise."""
    members = [info for info in archive.infolist() if not info.is_dir()]
    if len(members) != 1 or members[0].filename != ARCHIVE_MEMBER_NAME:
        names = [info.filename for info in members]
        raise SourceFormatError(f"expected the single member {ARCHIVE_MEMBER_NAME!r}, found {names!r}")
    return members[0]


def extract_to_lake(
    archive_path: Path, storage: ObjectStore, key: str, products_in_scope: frozenset[str]
) -> tuple[StoredObject, CsvProfile, str]:
    """Stream the CSV out of the ZIP into ``key`` while the CSV parser counts its rows.

    Returns the stored object, the CSV profile and the build time of the member
    recorded in the ZIP. The upload is aborted when the header is unexpected or
    the ZIP fails its CRC check, so a damaged extract never becomes visible.
    """
    with zipfile.ZipFile(archive_path) as archive:
        member = single_member(archive)
        member_modified = datetime(*member.date_time).isoformat()
        with archive.open(member) as stream, storage.open_multipart(key, content_type="text/csv") as writer:

            def uploaded_chunks() -> Iterator[bytes]:
                for chunk in iter_chunks(stream):
                    writer.write(chunk)
                    yield chunk

            profile = profile_csv(iter_text_lines(uploaded_chunks()), products_in_scope)
    return writer.result, profile, member_modified


def build_manifest(
    *,
    source: ArchiveSource,
    run_id: str,
    started_at: datetime,
    finished_at: datetime,
    bucket: str,
    ingest_date: date,
    archive: StoredObject,
    extracted: StoredObject,
    profile: CsvProfile,
    member_modified: str,
) -> dict[str, Any]:
    """Return ``manifest.json``: the contract fields first, then the additional lineage fields."""
    return {
        "source_url": source.source_url,
        "ingest_started_at": started_at.isoformat(timespec="seconds"),
        "ingest_finished_at": finished_at.isoformat(timespec="seconds"),
        "run_id": run_id,
        "http_status": source.http_status,
        "etag": source.etag,
        "last_modified": source.last_modified,
        "archive_object": archive.key,
        "archive_size_bytes": archive.size_bytes,
        "archive_sha256": archive.sha256,
        "extracted_object": extracted.key,
        "extracted_size_bytes": extracted.size_bytes,
        "extracted_sha256": extracted.sha256,
        "csv_header": list(profile.header),
        "record_count": profile.record_count,
        "tool_version": tool_version(),
        "acquisition_mode": source.mode,
        "bucket": bucket,
        "ingest_date": ingest_date.isoformat(),
        "member_name": ARCHIVE_MEMBER_NAME,
        "member_modified": member_modified,
        "in_scope_products": sorted(in_scope_products()),
        "in_scope_record_count": profile.in_scope_record_count,
        "malformed_row_count": profile.malformed_row_count,
        "source_probe": source.source_probe,
        "duration_seconds": round((finished_at - started_at).total_seconds(), 3),
    }


def _store_archive(
    source: ArchiveSource, storage: ObjectStore, layout: LakeLayout, ingest_date: date, sub_run: str | None
) -> tuple[StoredObject, StoredObject, CsvProfile, str]:
    """Upload the ZIP, then the extracted CSV; return both objects, the CSV profile and the member time."""
    archive_key = layout.full_load_archive(ingest_date, sub_run)
    with (
        source.path.open("rb") as handle,
        storage.open_multipart(archive_key, content_type="application/zip") as writer,
    ):
        for chunk in iter_chunks(handle):
            writer.write(chunk)
    archive = writer.result
    if archive.sha256 != source.sha256 or archive.size_bytes != source.size_bytes:
        raise SourceFormatError(f"{source.path} changed while it was being uploaded")
    log.info("archive stored", extra={"object": archive.key, "size_bytes": archive.size_bytes})
    extracted, profile, member_modified = extract_to_lake(
        source.path,
        storage,
        layout.full_load_extracted(ingest_date, sub_run),
        frozenset(in_scope_products()),
    )
    log.info(
        "extracted CSV stored",
        extra={"object": extracted.key, "size_bytes": extracted.size_bytes, **asdict(profile)},
    )
    return archive, extracted, profile, member_modified


# --------------------------------------------------------------------------- run


@contextmanager
def _acquired_archive(
    settings: Settings,
    *,
    cache_file: Path | None,
    source_url: str,
    sample: bool,
    probe: bool,
    session: requests.Session,
    known_etags: frozenset[str],
    sleep: Callable[[float], None],
) -> Iterator[ArchiveSource]:
    """Yield the archive to ingest and remove the temporary download afterwards."""
    if sample:
        yield _local_source("sample", SAMPLE_ARCHIVE, SAMPLE_SOURCE_URL, None)
    elif cache_file is not None:
        headers = probe_source(source_url, settings.api_timeout_seconds, session) if probe else None
        yield _local_source("local_cache", cache_file, source_url, headers)
    else:
        with tempfile.TemporaryDirectory(prefix="cfpb-archive-") as folder:
            yield download_archive(
                source_url,
                Path(folder) / "complaints.csv.zip",
                session=session,
                timeout_seconds=settings.api_timeout_seconds,
                max_retries=settings.api_max_retries,
                known_etags=known_etags,
                sleep=sleep,
            )


def run(
    settings: Settings | None = None,
    *,
    cache_file: Path | None = None,
    source_url: str | None = None,
    sample: bool = False,
    probe: bool = True,
    replace_full_dataset: bool = False,
    storage: ObjectStore | None = None,
    session: requests.Session | None = None,
    ingest_date: date | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> HistoricalLoadResult:
    """Ingest one archive into the raw layer and return the outcome.

    ``cache_file`` reuses an archive on disk, ``sample`` ingests the committed
    sample, otherwise ``source_url`` (default ``CFPB_ZIP_URL``) is downloaded.
    ``probe=False`` skips the header request that documents a cached archive.
    ``ingest_date`` defaults to today (UTC); ``sleep`` is the wait used between download retries.

    Raises :class:`SampleOverFullLoadError` when ``sample`` is requested while
    the raw layer holds a real archive and ``replace_full_dataset`` is false:
    nothing is written in that case.
    """
    settings = settings or get_settings()
    storage = storage or LakeStorage.from_settings(settings)
    session = session or requests.Session()
    started_at = datetime.now(UTC)
    clock_started = time.monotonic()
    run_id = new_run_id(started_at)
    ingest_date = ingest_date or started_at.date()
    layout = settings.lake
    url = source_url or settings.cfpb_zip_url

    with run_context(run_id):
        known = list_full_load_manifests(storage, layout)
        if sample and not replace_full_dataset:
            refuse_sample_over_full_dataset(known, settings.lake_bucket)
        # Only the newest archive counts: it is the one staging and curation read. An
        # older copy of the same archive does not make this run a no-op, otherwise a
        # full archive could never be put back in front of a sample.
        newest = known[-1:]
        known_etags = frozenset(manifest["etag"] for manifest in newest if manifest.get("etag"))
        log.info(
            "historical load started",
            extra={"ingest_date": ingest_date.isoformat(), "bucket": settings.lake_bucket, "source_url": url},
        )
        try:
            with _acquired_archive(
                settings,
                cache_file=cache_file,
                source_url=url,
                sample=sample,
                probe=probe,
                session=session,
                known_etags=known_etags,
                sleep=sleep,
            ) as source:
                # A file on disk is identified by its content only: the probed ETag
                # describes the archive published today, not necessarily this file.
                etag = source.etag if source.mode == "download" else None
                existing = _find_existing(newest, sha256=source.sha256, etag=etag)
                if existing is not None:
                    return _already_ingested(existing, run_id, ingest_date, clock_started)
                day_is_taken = bool(storage.list_keys(layout.full_load_prefix(ingest_date)))
                sub_run = run_id if day_is_taken else None
                archive, extracted, profile, member_modified = _store_archive(
                    source, storage, layout, ingest_date, sub_run
                )
                finished_at = datetime.now(UTC)
                manifest = build_manifest(
                    source=source,
                    run_id=run_id,
                    started_at=started_at,
                    finished_at=finished_at,
                    bucket=settings.lake_bucket,
                    ingest_date=ingest_date,
                    archive=archive,
                    extracted=extracted,
                    profile=profile,
                    member_modified=member_modified,
                )
        except ArchiveAlreadyIngestedError as signal:
            existing = _find_existing(newest, sha256=None, etag=signal.etag)
            if existing is None:
                raise
            return _already_ingested(existing, run_id, ingest_date, clock_started)
        manifest_key = layout.full_load_manifest(ingest_date, sub_run)
        storage.put_json(manifest_key, manifest)
        duration = round(time.monotonic() - clock_started, 3)
        result = HistoricalLoadResult(
            status=STATUS_INGESTED,
            run_id=run_id,
            ingest_date=ingest_date,
            manifest_object=manifest_key,
            manifest={**manifest, "manifest_object": manifest_key},
            duration_seconds=duration,
        )
        log.info("historical load finished", extra=result.summary())
        record_run(
            settings,
            build_run_document(
                run_id=run_id,
                run_type=RUN_TYPE,
                status=STATUS_INGESTED,
                started_at=started_at,
                finished_at=finished_at,
                manifest_object=manifest_key,
                summary=result.summary(),
            ),
        )
        return result


def _find_existing(
    manifests: list[dict[str, Any]], *, sha256: str | None, etag: str | None
) -> dict[str, Any] | None:
    """Return the manifest of the archive identified by ``sha256`` or ``etag``, if it is in ``manifests``."""
    return next((m for m in manifests if _same_archive(m, sha256=sha256, etag=etag)), None)


def _already_ingested(
    manifest: dict[str, Any], run_id: str, ingest_date: date, clock_started: float
) -> HistoricalLoadResult:
    """Build the result of a run that found its archive already in the lake."""
    result = HistoricalLoadResult(
        status=STATUS_ALREADY_INGESTED,
        run_id=run_id,
        ingest_date=ingest_date,
        manifest_object=manifest["manifest_object"],
        manifest=manifest,
        duration_seconds=round(time.monotonic() - clock_started, 3),
    )
    log.info("archive already ingested, nothing written", extra=result.summary())
    return result


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.historical_load",
        description="Load the CFPB bulk archive into the raw layer of the lake.",
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--cache-file", type=Path, help="reuse an archive that is already on disk")
    source.add_argument("--sample", action="store_true", help="ingest the committed sample archive")
    parser.add_argument("--source-url", help="archive URL (default: CFPB_ZIP_URL)")
    parser.add_argument(
        "--no-probe",
        action="store_true",
        help="with --cache-file: do not request the published archive's headers",
    )
    parser.add_argument(
        "--replace-full-dataset",
        action="store_true",
        help="with --sample: ingest the sample although the raw layer already holds a full archive",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; returns the process exit code."""
    args = _parse_args(argv)
    setup_logging()
    try:
        result = run(
            cache_file=args.cache_file,
            source_url=args.source_url,
            sample=args.sample,
            probe=not args.no_probe,
            replace_full_dataset=args.replace_full_dataset,
        )
    except SampleOverFullLoadError as refusal:
        log.error("historical load refused", extra={"error": str(refusal)})
        print(json.dumps({"command": "historical_load", "status": "refused", "error": str(refusal)}))
        return 1
    except Exception:
        log.exception("historical load failed")
        print(json.dumps({"command": "historical_load", "status": "failed"}))
        return 1
    print(json.dumps(result.summary()))
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Unit tests of the historical load (object store in memory, HTTP mocked)."""

from __future__ import annotations

import hashlib
import json
import zipfile
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest
import responses
from responses.registries import OrderedRegistry

from config.run_ids import is_valid_run_id
from config.settings import SOURCE_CSV_HEADER, Settings
from ingestion import historical_load
from ingestion.historical_load import (
    SampleOverFullLoadError,
    SourceDownloadError,
    SourceFormatError,
    iter_text_lines,
    latest_full_load_manifest,
    list_full_load_manifests,
    profile_csv,
    single_member,
)
from tests.unit.ingestion.conftest import InMemoryStorage

pytestmark = pytest.mark.unit

DAY = date(2026, 11, 28)
PREFIX = "raw/cfpb/full_load/ingest_date=2026-11-28/"
ZIP_URL = "https://files.consumerfinance.gov/ccdb/complaints.csv.zip"
IN_SCOPE = frozenset({"Checking or savings account", "Bank account or service"})
HEADER_LINE = ",".join(SOURCE_CSV_HEADER) + "\n"
CONTRACT_MANIFEST_FIELDS = {
    "source_url",
    "ingest_started_at",
    "ingest_finished_at",
    "run_id",
    "http_status",
    "etag",
    "last_modified",
    "archive_object",
    "archive_size_bytes",
    "archive_sha256",
    "extracted_object",
    "extracted_size_bytes",
    "extracted_sha256",
    "csv_header",
    "record_count",
    "tool_version",
}


def csv_row(product: str, complaint_id: int, company: str = "EXAMPLE BANK") -> str:
    fields = ["2026-11-01", product, "Checking account", "Managing an account", "", "", company, "CA"]
    fields += ["90001", "", "Web", "2026-11-01", "Closed with explanation", "Yes", str(complaint_id)]
    return ",".join(f'"{value}"' if "," in value or "\n" in value else value for value in fields) + "\n"


def make_zip(path: Path, rows: list[str], member: str = "complaints.csv") -> Path:
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member, HEADER_LINE + "".join(rows))
    return path


@pytest.fixture
def other_zip(tmp_path: Path) -> Path:
    """A small archive whose content differs from the sample."""
    rows = [
        csv_row("Checking or savings account", 1),
        csv_row("Mortgage", 2),
        csv_row("Bank account or service", 3),
    ]
    return make_zip(tmp_path / "other.zip", rows)


# ----------------------------------------------------------------- CSV counting


@pytest.mark.parametrize("chunk_size", [1, 2, 3, 7, 1024])
def test_lines_are_rebuilt_whatever_the_chunk_boundaries(chunk_size: int) -> None:
    text = "a,é\nsecond line — with a dash\n\nlast without terminator"
    data = text.encode("utf-8")
    chunks = [data[i : i + chunk_size] for i in range(0, len(data), chunk_size)]

    assert "".join(iter_text_lines(chunks)) == text
    assert list(iter_text_lines(chunks)) == [
        "a,é\n",
        "second line — with a dash\n",
        "\n",
        "last without terminator",
    ]


def test_profile_counts_rows_not_physical_lines() -> None:
    rows = [
        csv_row("Checking or savings account", 1),
        csv_row("Mortgage", 2, company="FIRST LINE\nSECOND LINE, INC."),
        csv_row("Bank account or service", 3),
        "only,three,fields\n",
        "\n",
    ]
    lines = iter_text_lines([(HEADER_LINE + "".join(rows)).encode("utf-8")])

    profile = profile_csv(lines, IN_SCOPE)

    assert profile.header == SOURCE_CSV_HEADER
    assert profile.record_count == 4
    assert profile.in_scope_record_count == 2
    assert profile.malformed_row_count == 1


def test_profile_of_the_committed_sample_matches_its_manifest(
    sample_csv_path: Path, sample_manifest: dict[str, Any]
) -> None:
    with sample_csv_path.open("rb") as handle:
        profile = profile_csv(iter_text_lines(iter(lambda: handle.read(65536), b"")), IN_SCOPE)

    assert profile.record_count == sample_manifest["total_rows"]
    assert profile.in_scope_record_count == sample_manifest["in_scope_rows"]
    assert profile.malformed_row_count == 0


def test_unexpected_header_is_rejected() -> None:
    with pytest.raises(SourceFormatError, match="header"):
        profile_csv(iter(["Date received,Product,Consumer complaint narrative\n", "x,y,z\n"]), IN_SCOPE)


def test_archive_must_hold_exactly_the_expected_member(tmp_path: Path) -> None:
    wrong_name = make_zip(tmp_path / "a.zip", [], member="other.csv")
    two_members = make_zip(tmp_path / "b.zip", [])
    with zipfile.ZipFile(two_members, "a") as archive:
        archive.writestr("readme.txt", "extra")

    for path in (wrong_name, two_members):
        with zipfile.ZipFile(path) as archive, pytest.raises(SourceFormatError, match="single member"):
            single_member(archive)


# ----------------------------------------------------------------- sample load


def test_sample_load_stores_archive_extract_and_manifest(
    settings: Settings,
    storage: InMemoryStorage,
    sample_zip_path: Path,
    sample_csv_path: Path,
    sample_manifest: dict[str, Any],
    run_log_calls: list[dict[str, Any]],
) -> None:
    result = historical_load.run(settings, sample=True, storage=storage, ingest_date=DAY)

    assert result.status == "ingested"
    assert storage.list_keys(PREFIX) == [
        f"{PREFIX}complaints.csv.zip",
        f"{PREFIX}extracted/complaints.csv",
        f"{PREFIX}manifest.json",
    ]
    assert storage.get_bytes(f"{PREFIX}complaints.csv.zip") == sample_zip_path.read_bytes()
    assert storage.get_bytes(f"{PREFIX}extracted/complaints.csv") == sample_csv_path.read_bytes()
    manifest = storage.get_json(f"{PREFIX}manifest.json")
    assert set(manifest) >= CONTRACT_MANIFEST_FIELDS
    assert is_valid_run_id(manifest["run_id"])
    assert manifest["acquisition_mode"] == "sample"
    assert manifest["source_url"] == "repo://data/sample/complaints_sample.csv.zip"
    assert (manifest["http_status"], manifest["etag"], manifest["last_modified"]) == (None, None, None)
    assert manifest["archive_object"] == f"{PREFIX}complaints.csv.zip"
    assert manifest["archive_size_bytes"] == sample_zip_path.stat().st_size
    assert manifest["archive_sha256"] == hashlib.sha256(sample_zip_path.read_bytes()).hexdigest()
    assert manifest["extracted_object"] == f"{PREFIX}extracted/complaints.csv"
    assert manifest["extracted_size_bytes"] == sample_csv_path.stat().st_size
    assert manifest["extracted_sha256"] == sample_manifest["csv_sha256"]
    assert manifest["csv_header"] == list(SOURCE_CSV_HEADER)
    assert manifest["record_count"] == sample_manifest["total_rows"]
    assert manifest["in_scope_record_count"] == sample_manifest["in_scope_rows"]
    assert manifest["malformed_row_count"] == 0
    assert manifest["ingest_date"] == "2026-11-28"
    assert manifest["tool_version"] == "cfpb-complaints-platform/1.0.0"
    assert result.manifest_object == f"{PREFIX}manifest.json"
    assert [call["run_type"] for call in run_log_calls] == ["ingestion_historical"]


def test_second_run_of_the_same_archive_is_already_ingested(
    settings: Settings, storage: InMemoryStorage
) -> None:
    first = historical_load.run(settings, sample=True, storage=storage, ingest_date=DAY)
    objects_after_first = dict(storage.objects)

    second = historical_load.run(settings, sample=True, storage=storage, ingest_date=DAY)

    assert second.status == "already_ingested"
    assert second.manifest_object == first.manifest_object
    assert second.manifest["run_id"] == first.run_id
    assert second.run_id != first.run_id
    assert storage.objects == objects_after_first


def test_different_archive_on_the_same_day_goes_to_a_run_sub_prefix(
    settings: Settings, storage: InMemoryStorage, other_zip: Path
) -> None:
    first = historical_load.run(settings, sample=True, storage=storage, ingest_date=DAY)
    objects_after_first = dict(storage.objects)

    second = historical_load.run(
        settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=DAY
    )

    sub_prefix = f"{PREFIX}run_id={second.run_id}/"
    assert second.status == "ingested"
    assert storage.list_keys(sub_prefix) == [
        f"{sub_prefix}complaints.csv.zip",
        f"{sub_prefix}extracted/complaints.csv",
        f"{sub_prefix}manifest.json",
    ]
    assert all(storage.objects[key] == value for key, value in objects_after_first.items())
    assert second.manifest["acquisition_mode"] == "local_cache"
    assert (second.manifest["record_count"], second.manifest["in_scope_record_count"]) == (3, 2)
    assert second.manifest["source_probe"] is None
    manifests = list_full_load_manifests(storage, settings.lake)
    assert [m["run_id"] for m in manifests] == [first.run_id, second.run_id]
    assert latest_full_load_manifest(storage, settings.lake)["run_id"] == second.run_id
    third = historical_load.run(settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=DAY)
    assert third.status == "already_ingested"
    assert third.manifest_object == f"{sub_prefix}manifest.json"


# ----------------------------------------------------------------- idempotency across days


def test_same_archive_on_a_later_day_is_already_ingested(
    settings: Settings, storage: InMemoryStorage, other_zip: Path
) -> None:
    """The check looks at the newest archive whatever its ingest date, not at today's prefix only."""
    first = historical_load.run(settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=DAY)
    objects_after_first = dict(storage.objects)

    week_later = DAY + timedelta(days=6)
    second = historical_load.run(
        settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=week_later
    )

    assert second.status == "already_ingested"
    assert second.manifest_object == first.manifest_object
    assert storage.objects == objects_after_first
    assert storage.list_keys(settings.lake.full_load_prefix(week_later)) == []


@responses.activate
def test_cached_file_is_identified_by_its_content_not_by_the_published_etag(
    settings: Settings, storage: InMemoryStorage, tmp_path: Path
) -> None:
    """A different file of the same size is ingested although the probe attributes the known ETag to it."""
    first_file, second_file = tmp_path / "first.zip", tmp_path / "second.zip"
    for path, complaint_id in ((first_file, 1), (second_file, 9)):
        with zipfile.ZipFile(path, "w", zipfile.ZIP_STORED) as archive:
            info = zipfile.ZipInfo("complaints.csv", date_time=(2026, 11, 28, 10, 17, 54))
            archive.writestr(info, HEADER_LINE + csv_row("Checking or savings account", complaint_id))
    assert first_file.stat().st_size == second_file.stat().st_size
    headers = {"ETag": '"abc-45"', "Last-Modified": "Sat, 28 Nov 2026 10:17:55 GMT"}
    responses.get(ZIP_URL, body=first_file.read_bytes(), headers=headers, auto_calculate_content_length=True)
    first = historical_load.run(settings, cache_file=first_file, storage=storage, ingest_date=DAY)

    second = historical_load.run(
        settings, cache_file=second_file, storage=storage, ingest_date=DAY + timedelta(days=1)
    )

    assert first.manifest["etag"] == second.manifest["etag"] == '"abc-45"'
    assert second.status == "ingested"
    assert second.manifest["archive_sha256"] != first.manifest["archive_sha256"]


def test_an_older_copy_does_not_hide_a_newer_different_archive(
    settings: Settings, storage: InMemoryStorage, other_zip: Path, tmp_path: Path
) -> None:
    """Only the newest archive makes a run a no-op: re-ingesting an earlier one puts it back in front."""
    newer = make_zip(tmp_path / "newer.zip", [csv_row("Checking or savings account", 7)])
    historical_load.run(settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=DAY)
    historical_load.run(
        settings, cache_file=newer, probe=False, storage=storage, ingest_date=DAY + timedelta(days=1)
    )

    again = historical_load.run(
        settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=DAY + timedelta(days=2)
    )

    assert again.status == "ingested"
    assert latest_full_load_manifest(storage, settings.lake)["run_id"] == again.run_id


# ----------------------------------------------------------------- sample guard


def test_sample_is_refused_when_the_raw_layer_holds_a_full_archive(
    settings: Settings, storage: InMemoryStorage, other_zip: Path, run_log_calls: list[dict[str, Any]]
) -> None:
    """``historical --sample`` must never silently replace a full dataset."""
    historical_load.run(settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=DAY)
    objects_before = dict(storage.objects)
    run_log_calls.clear()

    with pytest.raises(SampleOverFullLoadError, match="--replace-full-dataset") as refusal:
        historical_load.run(settings, sample=True, storage=storage, ingest_date=DAY + timedelta(days=1))

    assert f"{PREFIX}manifest.json" in str(refusal.value)
    assert storage.objects == objects_before, "a refused run writes nothing"
    assert run_log_calls == []


def test_sample_replaces_a_full_archive_only_with_the_explicit_flag(
    settings: Settings, storage: InMemoryStorage, other_zip: Path
) -> None:
    historical_load.run(settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=DAY)

    forced = historical_load.run(
        settings,
        sample=True,
        replace_full_dataset=True,
        storage=storage,
        ingest_date=DAY + timedelta(days=1),
    )

    assert forced.status == "ingested"
    assert latest_full_load_manifest(storage, settings.lake)["acquisition_mode"] == "sample"
    with pytest.raises(SampleOverFullLoadError):
        historical_load.run(settings, sample=True, storage=storage, ingest_date=DAY + timedelta(days=2))


def test_a_full_archive_can_be_put_back_in_front_of_a_forced_sample(
    settings: Settings, storage: InMemoryStorage, other_zip: Path
) -> None:
    """Recovery path: the same full archive is stored again, because the sample is the newest one."""
    historical_load.run(settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=DAY)
    historical_load.run(
        settings, sample=True, replace_full_dataset=True, storage=storage, ingest_date=DAY + timedelta(days=1)
    )

    restored = historical_load.run(
        settings, cache_file=other_zip, probe=False, storage=storage, ingest_date=DAY + timedelta(days=2)
    )

    assert restored.status == "ingested"
    assert latest_full_load_manifest(storage, settings.lake)["acquisition_mode"] == "local_cache"


def test_sample_runs_on_a_lake_that_only_holds_samples(settings: Settings, storage: InMemoryStorage) -> None:
    """The quick start and the end-to-end test: an empty lake, then the sample again."""
    first = historical_load.run(settings, sample=True, storage=storage, ingest_date=DAY)
    second = historical_load.run(settings, sample=True, storage=storage, ingest_date=DAY + timedelta(days=3))

    assert (first.status, second.status) == ("ingested", "already_ingested")


def test_main_reports_a_refused_sample_with_exit_code_one(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def refusing_run(**options: Any) -> None:
        raise SampleOverFullLoadError("refusing to ingest the sample")

    monkeypatch.setattr(historical_load, "run", refusing_run)
    monkeypatch.setattr(historical_load, "setup_logging", lambda: None)

    assert historical_load.main(["--sample"]) == 1
    printed = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert (printed["status"], printed["error"]) == ("refused", "refusing to ingest the sample")


def test_bad_header_aborts_the_extract_and_writes_no_manifest(
    settings: Settings, storage: InMemoryStorage, tmp_path: Path
) -> None:
    path = tmp_path / "bad.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("complaints.csv", "a,b,c\n1,2,3\n")

    with pytest.raises(SourceFormatError):
        historical_load.run(settings, cache_file=path, probe=False, storage=storage, ingest_date=DAY)

    assert storage.list_keys(PREFIX) == [f"{PREFIX}complaints.csv.zip"]
    assert storage.aborted == [f"{PREFIX}extracted/complaints.csv"]


def test_missing_cache_file_is_an_error(settings: Settings, storage: InMemoryStorage, tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        historical_load.run(settings, cache_file=tmp_path / "absent.zip", probe=False, storage=storage)


# ----------------------------------------------------------------- cache probe


@responses.activate
def test_probe_headers_are_attributed_when_the_cache_is_the_published_archive(
    settings: Settings, storage: InMemoryStorage, other_zip: Path
) -> None:
    headers = {"ETag": '"abc-45"', "Last-Modified": "Sat, 28 Nov 2026 10:17:55 GMT"}
    responses.get(ZIP_URL, body=other_zip.read_bytes(), headers=headers, auto_calculate_content_length=True)

    result = historical_load.run(settings, cache_file=other_zip, storage=storage, ingest_date=DAY)

    manifest = result.manifest
    assert (manifest["http_status"], manifest["etag"]) == (200, '"abc-45"')
    assert manifest["last_modified"] == "Sat, 28 Nov 2026 10:17:55 GMT"
    assert manifest["source_url"] == ZIP_URL
    assert manifest["source_probe"]["size_matches_local_file"] is True
    assert manifest["source_probe"]["content_length"] == other_zip.stat().st_size


@responses.activate
def test_probe_headers_are_not_attributed_to_a_stale_cache(
    settings: Settings, storage: InMemoryStorage, other_zip: Path
) -> None:
    headers = {"ETag": '"new-1"', "Last-Modified": "Sun, 29 Nov 2026 10:17:00 GMT"}
    responses.get(ZIP_URL, body=b"x" * 10, headers=headers, auto_calculate_content_length=True)

    manifest = historical_load.run(settings, cache_file=other_zip, storage=storage, ingest_date=DAY).manifest

    assert (manifest["http_status"], manifest["etag"], manifest["last_modified"]) == (None, None, None)
    assert manifest["source_probe"]["size_matches_local_file"] is False
    assert manifest["source_probe"]["etag"] == '"new-1"'


@responses.activate
def test_unreachable_source_does_not_block_a_cached_load(
    settings: Settings, storage: InMemoryStorage, other_zip: Path
) -> None:
    manifest = historical_load.run(settings, cache_file=other_zip, storage=storage, ingest_date=DAY).manifest

    assert manifest["etag"] is None
    assert "ConnectionError" in manifest["source_probe"]["error"]
    assert manifest["record_count"] == 3


# ----------------------------------------------------------------- download


@responses.activate(registry=OrderedRegistry)
def test_download_is_stored_with_its_http_lineage_and_gated_by_etag(
    settings: Settings, storage: InMemoryStorage, sample_zip_path: Path, sample_manifest: dict[str, Any]
) -> None:
    headers = {"ETag": '"89804b71-45"', "Last-Modified": "Sat, 28 Nov 2026 10:17:55 GMT"}
    body = sample_zip_path.read_bytes()
    responses.get(ZIP_URL, body=body, headers=headers)
    responses.get(ZIP_URL, body=b"a different body that must not be stored", headers=headers)

    first = historical_load.run(settings, storage=storage, ingest_date=DAY)
    second = historical_load.run(settings, storage=storage, ingest_date=DAY)

    assert first.status == "ingested"
    assert first.manifest["acquisition_mode"] == "download"
    assert first.manifest["source_url"] == ZIP_URL
    assert (first.manifest["http_status"], first.manifest["etag"]) == (200, '"89804b71-45"')
    assert first.manifest["last_modified"] == "Sat, 28 Nov 2026 10:17:55 GMT"
    assert first.manifest["archive_sha256"] == hashlib.sha256(body).hexdigest()
    assert first.manifest["record_count"] == sample_manifest["total_rows"]
    assert second.status == "already_ingested"
    assert second.manifest_object == first.manifest_object
    assert len(storage.list_keys(PREFIX)) == 3


@responses.activate(registry=OrderedRegistry)
def test_download_retries_a_server_error(
    settings: Settings, storage: InMemoryStorage, other_zip: Path
) -> None:
    waits: list[float] = []
    responses.get(ZIP_URL, status=503)
    responses.get(ZIP_URL, body=other_zip.read_bytes())

    result = historical_load.run(settings, storage=storage, ingest_date=DAY, sleep=waits.append)

    assert result.status == "ingested"
    assert len(waits) == 1


@responses.activate
def test_download_refused_by_the_source_is_an_error_without_retry(
    settings: Settings, storage: InMemoryStorage
) -> None:
    responses.get(ZIP_URL, status=403, body="Access Denied")

    with pytest.raises(SourceDownloadError, match="403"):
        historical_load.run(settings, storage=storage, ingest_date=DAY)

    assert len(responses.calls) == 1
    assert storage.objects == {}


# ----------------------------------------------------------------- command line


def test_main_prints_a_json_summary(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    settings: Settings,
    storage: InMemoryStorage,
    sample_manifest: dict[str, Any],
) -> None:
    received: dict[str, Any] = {}

    def fake_run(**options: Any) -> historical_load.HistoricalLoadResult:
        received.update(options)
        return real_run(settings, sample=True, storage=storage, ingest_date=DAY)

    real_run = historical_load.run
    monkeypatch.setattr(historical_load, "run", fake_run)
    monkeypatch.setattr(historical_load, "setup_logging", lambda: None)

    assert historical_load.main(["--sample"]) == 0

    assert received == {
        "cache_file": None,
        "source_url": None,
        "sample": True,
        "probe": True,
        "replace_full_dataset": False,
    }
    summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert summary["status"] == "ingested"
    assert summary["record_count"] == sample_manifest["total_rows"]
    assert summary["manifest_object"] == f"{PREFIX}manifest.json"


def test_main_returns_one_when_the_load_fails(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def failing_run(**options: Any) -> None:
        raise SourceDownloadError("HTTP 403")

    monkeypatch.setattr(historical_load, "run", failing_run)
    monkeypatch.setattr(historical_load, "setup_logging", lambda: None)

    assert historical_load.main([]) == 1
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])["status"] == "failed"


def test_sample_and_cache_file_are_mutually_exclusive() -> None:
    with pytest.raises(SystemExit) as stop:
        historical_load.main(["--sample", "--cache-file", "x.zip"])

    assert stop.value.code == 2

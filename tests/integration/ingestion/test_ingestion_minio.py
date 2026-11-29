"""Integration tests of the ingestion package against MinIO and MongoDB.

Everything is written to the test bucket and the test database. Each test
works under a prefix of its own (a fresh run identifier) and removes its
objects afterwards, so tests of other modules that share the bucket are not
disturbed. The historical load is the exception: whether an archive is
"already ingested" depends on every archive in the bucket, so that test
creates and removes a bucket of its own.
"""

from __future__ import annotations

import hashlib
import os
import secrets
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import responses
from pymongo import MongoClient
from responses.registries import OrderedRegistry

from config.run_ids import new_run_id
from config.settings import Settings, get_settings
from ingestion import historical_load, incremental, run_log
from ingestion.api_client import CFPBClient
from ingestion.state import HighWaterMark, read_high_water_mark, write_high_water_mark
from ingestion.storage import MIN_PART_SIZE_BYTES, LakeStorage, ObjectExistsError, ObjectNotFoundError
from tests.unit.ingestion.conftest import make_body, make_hit

pytestmark = pytest.mark.integration


def delete_prefix(storage: LakeStorage, prefix: str) -> None:
    """Remove every object under ``prefix`` (test clean-up only)."""
    for key in storage.list_keys(prefix):
        storage.client.delete_object(Bucket=storage.bucket, Key=key)


@pytest.fixture
def lake(settings: Settings) -> LakeStorage:
    """Storage bound to the test bucket."""
    storage = LakeStorage.from_settings(settings)
    assert storage.bucket.endswith("-test")
    return storage


@pytest.fixture
def scratch_prefix(lake: LakeStorage) -> Iterator[str]:
    """A prefix of the test bucket that is emptied after the test."""
    prefix = f"_it/ingestion/{new_run_id()}/"
    yield prefix
    delete_prefix(lake, prefix)


@pytest.fixture
def private_lake() -> Iterator[tuple[Settings, LakeStorage]]:
    """Settings and storage bound to an empty bucket that exists only for one test."""
    patch = pytest.MonkeyPatch()
    patch.setenv("LAKE_BUCKET", f"cfpb-lake-it-{secrets.token_hex(4)}-test")
    get_settings.cache_clear()
    settings = get_settings()
    storage = LakeStorage.from_settings(settings)
    storage.client.create_bucket(Bucket=storage.bucket)
    try:
        yield settings, storage
    finally:
        delete_prefix(storage, "")
        storage.client.delete_bucket(Bucket=storage.bucket)
        patch.undo()
        get_settings.cache_clear()


# ----------------------------------------------------------------- storage


def test_small_objects_round_trip_and_are_never_overwritten(lake: LakeStorage, scratch_prefix: str) -> None:
    key = f"{scratch_prefix}page.json"

    stored = lake.put_bytes(key, b'{"a": 1}', content_type="application/json")

    assert lake.exists(key)
    assert stored.sha256 == hashlib.sha256(b'{"a": 1}').hexdigest()
    assert lake.get_json(key) == {"a": 1}
    assert lake.size_bytes(key) == 8
    with pytest.raises(ObjectExistsError):
        lake.put_bytes(key, b"replacement")
    assert lake.get_bytes(key) == b'{"a": 1}'
    lake.put_json(key, {"a": 2}, overwrite=True)
    assert lake.get_json(key) == {"a": 2}


def test_missing_objects_are_reported_explicitly(lake: LakeStorage, scratch_prefix: str) -> None:
    key = f"{scratch_prefix}absent.json"

    assert not lake.exists(key)
    assert lake.list_keys(scratch_prefix) == []
    with pytest.raises(ObjectNotFoundError):
        lake.get_bytes(key)
    with pytest.raises(ObjectNotFoundError):
        lake.sha256_of(key)


def test_keys_are_listed_sorted_under_a_prefix(lake: LakeStorage, scratch_prefix: str) -> None:
    for name in ("b.json", "a.json", "sub/c.json"):
        lake.put_json(f"{scratch_prefix}{name}", {})

    assert lake.list_keys(scratch_prefix) == [
        f"{scratch_prefix}{name}" for name in ("a.json", "b.json", "sub/c.json")
    ]


def test_stream_is_uploaded_in_several_parts_with_a_matching_digest(
    lake: LakeStorage, scratch_prefix: str
) -> None:
    key = f"{scratch_prefix}large.bin"
    data = os.urandom(2 * MIN_PART_SIZE_BYTES + 12345)

    with lake.open_multipart(key, part_size=MIN_PART_SIZE_BYTES) as writer:
        for offset in range(0, len(data), 1_000_000):
            writer.write(data[offset : offset + 1_000_000])

    assert writer.result.size_bytes == len(data)
    assert writer.result.sha256 == hashlib.sha256(data).hexdigest()
    assert lake.size_bytes(key) == len(data)
    assert lake.sha256_of(key) == writer.result.sha256
    with pytest.raises(ObjectExistsError):
        lake.open_multipart(key)


def test_file_object_upload_and_empty_stream(
    lake: LakeStorage, scratch_prefix: str, sample_zip_path: Path
) -> None:
    with sample_zip_path.open("rb") as handle:
        stored = lake.upload_stream(f"{scratch_prefix}sample.zip", handle)
    with lake.open_multipart(f"{scratch_prefix}empty.bin") as writer:
        pass

    assert stored.sha256 == hashlib.sha256(sample_zip_path.read_bytes()).hexdigest()
    assert lake.get_bytes(f"{scratch_prefix}sample.zip") == sample_zip_path.read_bytes()
    assert writer.result.size_bytes == 0
    assert lake.get_bytes(f"{scratch_prefix}empty.bin") == b""


def test_failed_upload_is_aborted_and_leaves_no_object(lake: LakeStorage, scratch_prefix: str) -> None:
    key = f"{scratch_prefix}aborted.bin"

    with pytest.raises(RuntimeError, match="source failed"), lake.open_multipart(key) as writer:
        writer.write(b"partial content")
        raise RuntimeError("source failed")

    assert not lake.exists(key)
    uploads = lake.client.list_multipart_uploads(Bucket=lake.bucket, Prefix=key)
    assert uploads.get("Uploads", []) == []


# ----------------------------------------------------------------- historical load


def test_historical_load_of_the_sample_archive(
    private_lake: tuple[Settings, LakeStorage],
    sample_zip_path: Path,
    sample_manifest: dict[str, Any],
) -> None:
    settings, lake = private_lake
    layout = settings.lake
    artificial_day = date(1990, 1, 1) + timedelta(days=secrets.randbelow(3650))

    first = historical_load.run(settings, sample=True, storage=lake, ingest_date=artificial_day)

    assert first.status == "ingested"
    assert lake.list_keys(layout.full_load_prefix(artificial_day)) == [
        layout.full_load_archive(artificial_day),
        layout.full_load_extracted(artificial_day),
        layout.full_load_manifest(artificial_day),
    ]
    manifest = lake.get_json(layout.full_load_manifest(artificial_day))
    assert manifest["record_count"] == sample_manifest["total_rows"]
    assert manifest["in_scope_record_count"] == sample_manifest["in_scope_rows"]
    assert manifest["archive_sha256"] == hashlib.sha256(sample_zip_path.read_bytes()).hexdigest()
    assert manifest["archive_size_bytes"] == lake.size_bytes(manifest["archive_object"])
    assert manifest["extracted_sha256"] == sample_manifest["csv_sha256"]
    assert lake.sha256_of(manifest["extracted_object"]) == sample_manifest["csv_sha256"]
    assert lake.sha256_of(manifest["archive_object"]) == manifest["archive_sha256"]
    assert manifest["bucket"] == settings.lake_bucket
    assert manifest["bucket"].endswith("-test")

    second = historical_load.run(settings, sample=True, storage=lake, ingest_date=artificial_day)

    assert second.status == "already_ingested"
    assert second.manifest["run_id"] == first.run_id
    assert len(lake.list_keys(layout.full_load_prefix(artificial_day))) == 3

    another_day = artificial_day + timedelta(days=7)
    third = historical_load.run(settings, sample=True, storage=lake, ingest_date=another_day)

    assert third.status == "already_ingested", "the same archive is not stored again on a later day"
    assert third.manifest_object == first.manifest_object
    assert lake.list_keys(layout.full_load_root_prefix()) == lake.list_keys(
        layout.full_load_prefix(artificial_day)
    )
    with MongoClient(settings.mongo_uri) as client:
        runs = client[settings.mongo_db][run_log.COLLECTION]
        assert runs.find_one({"_id": first.run_id})["run_type"] == "ingestion_historical"
        assert runs.find_one({"_id": second.run_id}) is None
        assert runs.find_one({"_id": third.run_id}) is None
        runs.delete_one({"_id": first.run_id})


# ----------------------------------------------------------------- incremental


@responses.activate(registry=OrderedRegistry)
def test_incremental_run_end_to_end_with_mocked_api(settings: Settings, lake: LakeStorage) -> None:
    layout = settings.lake
    state_key = layout.high_water_mark()
    saved_state = lake.get_bytes(state_key) if lake.exists(state_key) else None
    hits = [make_hit(3262046 + n, f"2019-06-0{3 + n}T01:38:43.000Z") for n in range(3)]
    bodies = [make_body(hits[:2], total=3), make_body(hits[2:], total=3)]
    for body in bodies:
        responses.get(settings.cfpb_api_base, body=body)
    client = CFPBClient(
        settings.cfpb_api_base,
        ("Checking or savings account",),
        page_size=2,
        min_interval_seconds=0,
        max_retries=0,
        timeout_seconds=5,
    )
    result = None
    try:
        # A replay advances the mark only past the mark in force, so the test sets one that is
        # older than the replayed window (whatever was stored is put back afterwards).
        earlier = HighWaterMark(date(2019, 6, 1), 1, "20190601T000000Z-00000000", datetime.now(UTC))
        write_high_water_mark(lake, layout, earlier)
        result = incremental.run(
            settings, date_from=date(2019, 6, 3), date_to=date(2019, 6, 5), storage=lake, client=client
        )

        assert result.status == "success"
        assert (result.pages, result.record_count, result.unique_complaint_ids) == (2, 3, 3)
        today = datetime.now(UTC).date()
        assert result.raw_prefix == layout.api_run_prefix(today, result.run_id)
        assert lake.list_keys(result.raw_prefix) == [
            layout.api_response(today, result.run_id, 1),
            layout.api_response(today, result.run_id, 2),
            layout.api_run_manifest(today, result.run_id),
        ]
        assert [lake.get_bytes(layout.api_response(today, result.run_id, n)) for n in (1, 2)] == bodies
        manifest = lake.get_json(layout.api_run_manifest(today, result.run_id))
        assert manifest["status"] == "success"
        assert [item["sha256"] for item in manifest["raw_objects"]] == [
            hashlib.sha256(b).hexdigest() for b in bodies
        ]
        mark = read_high_water_mark(lake, layout)
        assert mark is not None
        assert mark.position == (date(2019, 6, 5), 3262048)
        assert mark.updated_by_run == result.run_id
        with MongoClient(settings.mongo_uri) as mongo:
            document = mongo[settings.mongo_db][run_log.COLLECTION].find_one({"_id": result.run_id})
            assert document["status"] == "success"
            assert document["manifest_object"] == result.manifest_object
    finally:
        if result is not None:
            delete_prefix(lake, result.raw_prefix)
            with MongoClient(settings.mongo_uri) as mongo:
                mongo[settings.mongo_db][run_log.COLLECTION].delete_one({"_id": result.run_id})
        if saved_state is None:
            delete_prefix(lake, state_key)
        else:
            lake.put_bytes(state_key, saved_state, overwrite=True)

"""The local lake store and the discovery of raw inputs (no Spark, no service)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from config.settings import Settings
from processing.inputs import (
    discover_api_runs,
    find_latest_full_load,
    input_fingerprint,
    list_full_loads,
    parse_instant,
)
from processing.lake_store import LocalLakeStore
from processing.spark_session import spark_conf
from tests.unit.processing.lake_seed import api_response_bytes, csv_bytes, seed_api_run, seed_full_load

pytestmark = pytest.mark.unit


# ------------------------------------------------------------------------------- store
def test_local_store_round_trips_objects_and_json(tmp_path: Path) -> None:
    store = LocalLakeStore(tmp_path)
    store.write_bytes("raw/a=1/data.bin", b"0123456789")
    store.write_json("raw/a=1/doc.json", {"b": 2, "a": "é"})
    assert store.exists("raw/a=1/data.bin")
    assert not store.exists("raw/a=1/missing.bin")
    assert store.read_bytes("raw/a=1/data.bin") == b"0123456789"
    assert store.read_bytes("raw/a=1/data.bin", max_bytes=4) == b"0123"
    assert store.read_json("raw/a=1/doc.json") == {"a": "é", "b": 2}
    assert store.uri("raw/a=1/data.bin") == f"file://{tmp_path.resolve().as_posix()}/raw/a=1/data.bin"


def test_local_store_lists_and_deletes_by_key_prefix(tmp_path: Path) -> None:
    store = LocalLakeStore(tmp_path)
    for key in ("raw/x/1.json", "raw/x/2.json", "raw/xy/3.json", "curated/4.json"):
        store.write_bytes(key, b"{}")
    assert store.list_keys("raw/x/") == ["raw/x/1.json", "raw/x/2.json"]
    assert store.list_keys("raw/x") == ["raw/x/1.json", "raw/x/2.json", "raw/xy/3.json"]
    assert store.list_keys("") == ["curated/4.json", "raw/x/1.json", "raw/x/2.json", "raw/xy/3.json"]
    assert store.list_keys("nothing/") == []
    assert store.delete_prefix("raw/x/") == 2
    assert store.list_keys("raw/") == ["raw/xy/3.json"]
    store.delete_key("raw/never-existed.json")


def test_upload_directory_keeps_paths_and_skips_hadoop_side_files(tmp_path: Path) -> None:
    source = tmp_path / "scratch" / "complaints"
    for name in (
        "year=2026/month=03/part-0.parquet",
        "year=2026/month=04/part-1.parquet",
        "_SUCCESS",
        "year=2026/month=03/.part-0.parquet.crc",
    ):
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(name.encode())
    store = LocalLakeStore(tmp_path / "lake")
    assert store.upload_directory(source, "curated/complaints/option=2/") == 2
    assert store.list_keys("curated/") == [
        "curated/complaints/option=2/year=2026/month=03/part-0.parquet",
        "curated/complaints/option=2/year=2026/month=04/part-1.parquet",
    ]
    assert store.read_bytes("curated/complaints/option=2/year=2026/month=04/part-1.parquet") == (
        b"year=2026/month=04/part-1.parquet"
    )


# ------------------------------------------------------------------------------ inputs
def test_parse_instant_accepts_z_offsets_and_naive_values() -> None:
    expected = datetime(2026, 11, 28, 17, 55, 5, tzinfo=UTC)
    assert parse_instant("2026-11-28T17:55:05+00:00") == expected
    assert parse_instant("2026-11-28T17:55:05Z") == expected
    assert parse_instant("2026-11-28T19:55:05+02:00") == expected
    assert parse_instant("2026-11-28T17:55:05") == expected
    assert parse_instant(None) is None
    assert parse_instant("") is None


def test_newest_full_load_is_chosen_by_finish_time(tmp_path: Path, settings: Settings) -> None:
    store, layout = LocalLakeStore(tmp_path), settings.lake
    assert find_latest_full_load(store, layout) is None
    data = csv_bytes([])
    seed_full_load(
        store,
        layout,
        data,
        ingest_date="2026-11-27",
        run_id="20261127T101755Z-0a0a0a0a",
        started_at=datetime(2026, 11, 27, 10, 17, 55, tzinfo=UTC),
    )
    seed_full_load(
        store,
        layout,
        data,
        ingest_date="2026-11-28",
        run_id="20261128T101755Z-0b0b0b0b",
        started_at=datetime(2026, 11, 28, 10, 17, 55, tzinfo=UTC),
    )
    second_of_the_day = layout.full_load_manifest("2026-11-27", "20261127T220000Z-0c0c0c0c")
    store.write_json(
        second_of_the_day,
        {
            "run_id": "20261127T220000Z-0c0c0c0c",
            "archive_sha256": "abc",
            "ingest_started_at": "2026-11-27T22:00:00+00:00",
            "ingest_finished_at": "2026-11-27T22:05:00+00:00",
            "record_count": 5,
        },
    )
    ingests = list_full_loads(store, layout)
    assert [item.ingest_date for item in ingests] == ["2026-11-27", "2026-11-27", "2026-11-28"]
    assert ingests[1].sub_run_id == "20261127T220000Z-0c0c0c0c"
    assert ingests[1].extracted_key == (
        "raw/cfpb/full_load/ingest_date=2026-11-27/run_id=20261127T220000Z-0c0c0c0c/extracted/complaints.csv"
    )
    latest = find_latest_full_load(store, layout)
    assert latest is not None
    assert (latest.ingest_date, latest.run_id, latest.record_count) == (
        "2026-11-28",
        "20261128T101755Z-0b0b0b0b",
        0,
    )
    assert latest.extracted_key == layout.full_load_extracted("2026-11-28")
    assert latest.ingested_at == datetime(2026, 11, 28, 10, 17, 55, tzinfo=UTC)


def test_api_runs_are_discovered_with_their_status(tmp_path: Path, settings: Settings) -> None:
    store, layout = LocalLakeStore(tmp_path), settings.lake
    page = api_response_bytes([{"complaint_id": "1"}])
    started = datetime(2026, 11, 28, 11, tzinfo=UTC)
    seed_api_run(store, layout, [page, page], run_id="20261128T110000Z-11111111", started_at=started)
    seed_api_run(
        store, layout, [page], run_id="20261128T120000Z-22222222", started_at=started, status="failed"
    )
    seed_api_run(store, layout, [page], run_id="20261128T130000Z-33333333", started_at=started, status=None)
    seed_api_run(
        store,
        layout,
        [],
        run_id="20261127T130000Z-44444444",
        ingest_date="2026-11-27",
        started_at=started,
        status="success_empty",
    )
    store.write_bytes(f"{layout.api_root_prefix()}stray.txt", b"ignored")
    runs = discover_api_runs(store, layout)
    assert [(run.run_id[-8:], run.status, run.included, len(run.response_keys)) for run in runs] == [
        ("44444444", "success_empty", True, 0),
        ("11111111", "success", True, 2),
        ("22222222", "failed", False, 1),
        ("33333333", "no_manifest", False, 1),
    ]
    assert runs[1].manifest_record_count == 2
    assert runs[1].ingested_at == started
    assert runs[3].ingested_at == datetime(2026, 11, 28, 13, tzinfo=UTC)
    assert runs[1].summary()["pages"] == 2


def test_fingerprint_changes_only_when_curated_output_could_change(
    tmp_path: Path, settings: Settings
) -> None:
    store, layout = LocalLakeStore(tmp_path), settings.lake
    seed_full_load(store, layout, csv_bytes([]))
    started = datetime(2026, 11, 28, 11, tzinfo=UTC)
    seed_api_run(
        store, layout, [api_response_bytes([])], run_id="20261128T110000Z-11111111", started_at=started
    )
    ingest, runs = find_latest_full_load(store, layout), discover_api_runs(store, layout)
    base = input_fingerprint(ingest, runs, "1.0.0")
    assert base == input_fingerprint(ingest, discover_api_runs(store, layout), "1.0.0")
    assert base != input_fingerprint(ingest, runs, "1.1.0")
    assert base != input_fingerprint(None, runs, "1.0.0")
    seed_api_run(
        store,
        layout,
        [api_response_bytes([])],
        run_id="20261128T120000Z-22222222",
        started_at=started,
        status="failed",
    )
    assert base == input_fingerprint(ingest, discover_api_runs(store, layout), "1.0.0")
    seed_api_run(
        store, layout, [api_response_bytes([])], run_id="20261128T130000Z-33333333", started_at=started
    )
    assert base != input_fingerprint(ingest, discover_api_runs(store, layout), "1.0.0")


# ----------------------------------------------------------------------- Spark settings
def test_job_session_is_configured_for_minio_and_a_single_node(settings: Settings) -> None:
    conf = spark_conf(settings)
    assert conf["spark.master"] == "local[*,3]"
    assert conf["spark.driver.memory"] == settings.spark_driver_memory
    assert conf["spark.sql.session.timeZone"] == "UTC"
    assert conf["spark.sql.shuffle.partitions"] == "8"
    assert conf["spark.hadoop.fs.s3a.endpoint"] == settings.minio_endpoint
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert conf["spark.hadoop.fs.s3a.endpoint.region"] == "us-east-1"
    assert conf["spark.hadoop.fs.s3a.aws.credentials.provider"].endswith("SimpleAWSCredentialsProvider")
    assert conf["spark.hadoop.fs.s3a.secret.key"] == settings.minio_root_password.get_secret_value()


def test_test_session_needs_no_object_store(settings: Settings) -> None:
    conf = spark_conf(settings, local_test=True)
    assert conf["spark.master"] == "local[2]"
    assert conf["spark.sql.shuffle.partitions"] == "2"
    assert conf["spark.sql.session.timeZone"] == "UTC"
    assert not [key for key in conf if key.startswith("spark.hadoop.fs.s3a")]

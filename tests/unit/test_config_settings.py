"""Unit tests for config.settings: environment parsing, safety guards and lake layout."""

from __future__ import annotations

import csv
from collections import Counter
from collections.abc import Callable
from datetime import date

import pytest
from pydantic import ValidationError

from config.settings import (
    SOURCE_CSV_HEADER,
    STATE_CODES_FILE,
    STATE_POPULATION_FILE,
    LakeLayout,
    Settings,
    in_scope_products,
    load_quality_thresholds,
    load_scope,
    load_taxonomy_mapping,
)

pytestmark = pytest.mark.unit

RUN_ID = "20261128T101755Z-3fa9c21b"


@pytest.fixture
def lake() -> LakeLayout:
    return LakeLayout(bucket="cfpb-lake-test", option=2)


def test_settings_use_the_test_bucket_and_database(settings: Settings) -> None:
    assert settings.cfpb_env == "test"
    assert settings.lake_bucket == "cfpb-lake-test"
    assert settings.mongo_db == "cfpb_test"
    assert settings.lake == LakeLayout(bucket="cfpb-lake-test", option=2)


def test_contract_defaults(settings: Settings) -> None:
    assert settings.option_number == 2
    assert settings.api_page_size == 1000
    assert settings.api_min_interval_seconds == 1.5
    assert settings.api_max_retries == 5
    assert settings.api_timeout_seconds == 120
    assert settings.overlap_days == 60
    assert settings.max_window_days == 31
    assert settings.collect_every_hours == 12
    assert settings.spark_driver_memory == "4g"
    assert settings.cfpb_zip_url == "https://files.consumerfinance.gov/ccdb/complaints.csv.zip"
    assert settings.cfpb_api_base.endswith("/search/api/v1/")


def test_environment_overrides_are_parsed(make_settings: Callable[..., Settings]) -> None:
    custom = make_settings(API_PAGE_SIZE="50", OVERLAP_DAYS="3", SPARK_DRIVER_MEMORY="2g")
    assert (custom.api_page_size, custom.overlap_days, custom.spark_driver_memory) == (50, 3, "2g")


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("LAKE_BUCKET", "cfpb-lake"),
        ("MONGO_DB", "cfpb"),
        ("API_PAGE_SIZE", "10001"),
        ("API_PAGE_SIZE", "0"),
        ("API_MIN_INTERVAL_SECONDS", "-1"),
        ("MAX_WINDOW_DAYS", "0"),
        ("SPARK_DRIVER_MEMORY", "four"),
        ("MINIO_ENDPOINT", "minio:9000"),
        ("CFPB_ENV", "prod"),
    ],
)
def test_invalid_environment_is_rejected(
    make_settings: Callable[..., Settings], name: str, value: str
) -> None:
    with pytest.raises(ValidationError):
        make_settings(**{name: value})


def test_short_api_interval_is_allowed_only_in_the_test_environment(
    make_settings: Callable[..., Settings],
) -> None:
    assert make_settings(API_MIN_INTERVAL_SECONDS="0").api_min_interval_seconds == 0
    with pytest.raises(ValidationError, match=r"at least 1\.5"):
        make_settings(CFPB_ENV="dev", API_MIN_INTERVAL_SECONDS="0.5")
    assert make_settings(CFPB_ENV="dev", API_MIN_INTERVAL_SECONDS="2").api_min_interval_seconds == 2


def test_missing_credentials_are_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MINIO_ROOT_PASSWORD")
    with pytest.raises(ValidationError):
        Settings()


def test_secret_is_not_exposed(settings: Settings) -> None:
    secret = settings.minio_root_password.get_secret_value()
    assert secret not in repr(settings)
    assert "minio_root_password" not in settings.public_dict()
    assert secret not in str(settings.public_dict())


def test_spark_s3a_conf_points_at_the_object_store(settings: Settings) -> None:
    conf = settings.spark_s3a_conf()
    assert conf["spark.hadoop.fs.s3a.endpoint"] == settings.minio_endpoint
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert conf["spark.hadoop.fs.s3a.access.key"] == settings.minio_root_user


def test_full_load_keys_match_the_contract(lake: LakeLayout) -> None:
    day = date(2026, 11, 28)
    prefix = "raw/cfpb/full_load/ingest_date=2026-11-28/"
    assert lake.full_load_prefix(day) == prefix
    assert lake.full_load_archive(day) == f"{prefix}complaints.csv.zip"
    assert lake.full_load_extracted("2026-11-28") == f"{prefix}extracted/complaints.csv"
    assert lake.full_load_manifest(day) == f"{prefix}manifest.json"
    assert lake.full_load_archive(day, RUN_ID) == f"{prefix}run_id={RUN_ID}/complaints.csv.zip"


def test_api_keys_match_the_contract(lake: LakeLayout) -> None:
    prefix = f"raw/cfpb/api/ingest_date=2026-11-28/run_id={RUN_ID}/"
    assert lake.api_run_prefix("2026-11-28", RUN_ID) == prefix
    assert lake.api_response("2026-11-28", RUN_ID, 1) == f"{prefix}response_00001.json"
    assert lake.api_response("2026-11-28", RUN_ID, 123) == f"{prefix}response_00123.json"
    assert lake.api_run_manifest("2026-11-28", RUN_ID) == f"{prefix}run_manifest.json"
    with pytest.raises(ValueError, match="start at 1"):
        lake.api_response("2026-11-28", RUN_ID, 0)


def test_state_staging_curated_and_quality_keys_match_the_contract(lake: LakeLayout) -> None:
    assert lake.high_water_mark() == "state/cfpb_api/high_water_mark.json"
    assert (
        lake.staging_full_load_prefix("2026-11-28")
        == "staging/full_load_scoped/option=2/ingest_date=2026-11-28/"
    )
    assert lake.curated_complaints_prefix() == "curated/complaints/option=2/"
    assert (
        lake.curated_complaints_partition_prefix(2026, 3) == "curated/complaints/option=2/year=2026/month=03/"
    )
    assert lake.curated_aggregate_prefix("monthly_cube") == "curated/aggregates/option=2/monthly_cube/"
    assert lake.quality_report(RUN_ID) == f"quality/run_id={RUN_ID}/quality_report.json"
    assert lake.quality_rejected_prefix(RUN_ID) == f"quality/run_id={RUN_ID}/rejected/"


def test_lake_layout_rejects_bad_arguments(lake: LakeLayout) -> None:
    with pytest.raises(ValueError):
        lake.full_load_prefix("28/11/2026")
    with pytest.raises(ValueError):
        lake.curated_complaints_partition_prefix(2026, 13)
    with pytest.raises(ValueError):
        lake.curated_aggregate_prefix("a/b")


def test_uris(lake: LakeLayout, settings: Settings) -> None:
    key = lake.high_water_mark()
    assert lake.s3a(key) == "s3a://cfpb-lake-test/state/cfpb_api/high_water_mark.json"
    assert lake.s3(key) == "s3://cfpb-lake-test/state/cfpb_api/high_water_mark.json"
    assert settings.s3a_uri(key) == lake.s3a(key)


def test_scope_file() -> None:
    scope = load_scope()
    assert scope["option_number"] == 2
    assert in_scope_products() == ("Checking or savings account", "Bank account or service")
    assert all(entry["reason"] for entry in scope["excluded_adjacent_products"])
    assert not {entry["label"] for entry in scope["excluded_adjacent_products"]} & set(in_scope_products())


def test_quality_thresholds_match_the_contract() -> None:
    thresholds = load_quality_thresholds()
    fail = {check["name"]: check["threshold"] for check in thresholds["fail"]}
    warn = {check["name"]: check["threshold"] for check in thresholds["warn"]}
    assert fail == {
        "duplicate_curated_ids": 0,
        "null_complaint_id": 0,
        "null_date_received": 0,
        "reconciliation_not_balanced": 0,
        "rejected_share": 0.005,
        "curated_rows_zero": 0,
    }
    assert warn == {
        "missing_state_share": 0.05,
        "missing_zip_share": 0.10,
        "invalid_timely_share": 0.001,
        "negative_interval_share": 0.001,
        "unmapped_labels": 0,
        "freshness_days": 7,
        "taxonomy_anomaly_share": 0.01,
    }
    dimensions = {check["dimension"] for check in (*thresholds["fail"], *thresholds["warn"])}
    assert dimensions <= {"uniqueness", "completeness", "validity", "consistency", "freshness"}


def test_taxonomy_mapping_is_internally_consistent() -> None:
    mapping = load_taxonomy_mapping()
    groups = set(mapping["issue_groups"])
    assert len(groups) == 6
    rules = mapping["issue_group_mapping"]
    assigned = [
        *rules["legacy"]["issue_level"].values(),
        *rules["current"]["issue_level"].values(),
        *(
            group
            for rule in rules["current"]["sub_issue_level"].values()
            for group in rule["sub_issues"].values()
        ),
        *(rule["null_sub_issue"] for rule in rules["current"]["sub_issue_level"].values()),
    ]
    assert set(assigned) == groups
    assert len(mapping["anomalous_issues"]) == 9
    assert all(
        rules["current"]["issue_level"][issue] == "Credit reporting / other (anomaly)"
        for issue in mapping["anomalous_issues"]
    )
    pairs = [(entry["product_src"], entry["sub_product_src"]) for entry in mapping["sub_product_mapping"]]
    assert len(pairs) == len(set(pairs)) == 10
    assert {entry["product_src"] for entry in mapping["sub_product_mapping"]} == set(in_scope_products())
    assert set(mapping["company_response_mapping"].values()) | {"Unknown"} == set(
        mapping["company_response_std_values"]
    )
    assert set(mapping["taxonomy_era_by_product"]) == set(in_scope_products())


def test_state_codes_reference() -> None:
    with STATE_CODES_FILE.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    codes = [row["code"] for row in rows]
    assert len(codes) == len(set(codes)) == 62
    assert all(len(code) == 2 and code.isupper() for code in codes)
    assert Counter(row["category"] for row in rows) == {
        "state": 50,
        "dc": 1,
        "territory": 5,
        "other": 3,
        "military": 3,
    }


def test_state_population_reference_joins_to_state_codes() -> None:
    with STATE_CODES_FILE.open(encoding="utf-8", newline="") as handle:
        categories = {row["code"]: row["category"] for row in csv.DictReader(handle)}
    with STATE_POPULATION_FILE.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    years = sorted({int(row["year"]) for row in rows})
    assert years == list(range(2012, 2026))
    assert len(rows) == 52 * len(years)
    assert len({(row["state"], row["year"]) for row in rows}) == len(rows)
    states = {row["state"] for row in rows}
    assert states == {code for code, category in categories.items() if category in {"state", "dc"}} | {"PR"}
    assert all(int(row["population"]) > 0 for row in rows)
    assert {row["vintage"] for row in rows if int(row["year"]) < 2020} == {"Vintage 2020"}
    assert {row["vintage"] for row in rows if int(row["year"]) >= 2020} == {"Vintage 2025"}


def test_source_header_has_fifteen_columns() -> None:
    assert len(SOURCE_CSV_HEADER) == 15
    assert SOURCE_CSV_HEADER[0] == "Date received"
    assert SOURCE_CSV_HEADER[-1] == "Complaint ID"

"""Environment-driven settings and lake layout for the complaints platform.

Every module reads its configuration through :func:`get_settings`. The object
keys of the data lake (``docs/design/platform-contract.md``, section 4) are
built only by :class:`LakeLayout`, so no other module hard-codes a path.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal, Self

import yaml
from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

REPO_ROOT: Path = Path(__file__).resolve().parent.parent
CONFIG_DIR: Path = REPO_ROOT / "config"
REFERENCE_DIR: Path = CONFIG_DIR / "reference"

SCOPE_FILE: Path = CONFIG_DIR / "scope.yaml"
TAXONOMY_MAPPING_FILE: Path = CONFIG_DIR / "taxonomy_mapping.yaml"
QUALITY_THRESHOLDS_FILE: Path = CONFIG_DIR / "quality_thresholds.yaml"
STATE_CODES_FILE: Path = REFERENCE_DIR / "state_codes.csv"
STATE_POPULATION_FILE: Path = REFERENCE_DIR / "state_population.csv"

TEST_BUCKET_SUFFIX = "-test"
TEST_DATABASE_SUFFIX = "_test"
MIN_LIVE_API_INTERVAL_SECONDS = 1.5

SOURCE_CSV_HEADER: tuple[str, ...] = (
    "Date received",
    "Product",
    "Sub-product",
    "Issue",
    "Sub-issue",
    "Company public response",
    "Company",
    "State",
    "ZIP code",
    "Tags",
    "Submitted via",
    "Date sent to company",
    "Company response to consumer",
    "Timely response?",
    "Complaint ID",
)
"""Exact header of the CFPB bulk CSV (15 columns, in source order)."""

ARCHIVE_MEMBER_NAME = "complaints.csv"
ARCHIVE_FILE_NAME = "complaints.csv.zip"

DateLike = date | str


def _iso_day(value: DateLike) -> str:
    """Return ``value`` as a validated ``YYYY-MM-DD`` string."""
    if isinstance(value, date):
        return value.isoformat()
    return date.fromisoformat(value).isoformat()


@dataclass(frozen=True, slots=True)
class LakeLayout:
    """Builds every object key used in the lake bucket.

    Methods ending in ``_prefix`` return a key that ends with ``/``; the others
    return the key of a single object. Use :meth:`s3a` to turn either into a URI
    for Spark and :meth:`s3` for a human-readable ``s3://`` reference.
    """

    bucket: str
    option: int

    # ---------------------------------------------------------------- URIs
    def s3a(self, key: str) -> str:
        """Return the ``s3a://`` URI of ``key`` (what Spark/Hadoop expects)."""
        return f"s3a://{self.bucket}/{key}"

    def s3(self, key: str) -> str:
        """Return the ``s3://`` URI of ``key`` (for logs and manifests)."""
        return f"s3://{self.bucket}/{key}"

    # ------------------------------------------------------- raw: full load
    def full_load_root_prefix(self) -> str:
        """Prefix under which every archive ingest is stored."""
        return "raw/cfpb/full_load/"

    def full_load_prefix(self, ingest_date: DateLike, run_id: str | None = None) -> str:
        """Prefix of one archive ingest.

        ``run_id`` is given only when a second, different archive is ingested on
        the same day; it then gets its own sub-prefix so nothing is overwritten.
        """
        prefix = f"{self.full_load_root_prefix()}ingest_date={_iso_day(ingest_date)}/"
        return f"{prefix}run_id={run_id}/" if run_id else prefix

    def full_load_archive(self, ingest_date: DateLike, run_id: str | None = None) -> str:
        """Key of the original ZIP archive."""
        return f"{self.full_load_prefix(ingest_date, run_id)}{ARCHIVE_FILE_NAME}"

    def full_load_extracted(self, ingest_date: DateLike, run_id: str | None = None) -> str:
        """Key of the extracted CSV."""
        return f"{self.full_load_prefix(ingest_date, run_id)}extracted/{ARCHIVE_MEMBER_NAME}"

    def full_load_manifest(self, ingest_date: DateLike, run_id: str | None = None) -> str:
        """Key of the full-load manifest."""
        return f"{self.full_load_prefix(ingest_date, run_id)}manifest.json"

    # ------------------------------------------------------------- raw: API
    def api_root_prefix(self) -> str:
        """Prefix under which every API run is stored."""
        return "raw/cfpb/api/"

    def api_run_prefix(self, ingest_date: DateLike, run_id: str) -> str:
        """Prefix of one API collection run."""
        return f"{self.api_root_prefix()}ingest_date={_iso_day(ingest_date)}/run_id={run_id}/"

    def api_response(self, ingest_date: DateLike, run_id: str, page: int) -> str:
        """Key of the verbatim response body of page ``page`` (1-based)."""
        if page < 1:
            raise ValueError(f"page numbers start at 1, got {page}")
        return f"{self.api_run_prefix(ingest_date, run_id)}response_{page:05d}.json"

    def api_run_manifest(self, ingest_date: DateLike, run_id: str) -> str:
        """Key of the manifest of one API run."""
        return f"{self.api_run_prefix(ingest_date, run_id)}run_manifest.json"

    # ----------------------------------------------------------------- state
    def high_water_mark(self) -> str:
        """Key of the incremental high-water mark."""
        return "state/cfpb_api/high_water_mark.json"

    # --------------------------------------------------------------- staging
    def staging_full_load_root_prefix(self) -> str:
        """Prefix holding the staged (in-scope) Parquet of every archive."""
        return f"staging/full_load_scoped/option={self.option}/"

    def staging_full_load_prefix(self, ingest_date: DateLike) -> str:
        """Prefix of the staged Parquet of one archive."""
        return f"{self.staging_full_load_root_prefix()}ingest_date={_iso_day(ingest_date)}/"

    # --------------------------------------------------------------- curated
    def curated_complaints_prefix(self) -> str:
        """Root of the curated dataset (partitioned by ``year`` and ``month``)."""
        return f"curated/complaints/option={self.option}/"

    def curated_complaints_partition_prefix(self, year: int, month: int) -> str:
        """Prefix of one ``year``/``month`` partition of the curated dataset."""
        if not 1 <= month <= 12:
            raise ValueError(f"month must be between 1 and 12, got {month}")
        return f"{self.curated_complaints_prefix()}year={year:04d}/month={month:02d}/"

    def curated_aggregates_root_prefix(self) -> str:
        """Root of all curated aggregates."""
        return f"curated/aggregates/option={self.option}/"

    def curated_aggregate_prefix(self, aggregate_name: str) -> str:
        """Prefix of one named aggregate."""
        if not aggregate_name or "/" in aggregate_name:
            raise ValueError(f"invalid aggregate name: {aggregate_name!r}")
        return f"{self.curated_aggregates_root_prefix()}{aggregate_name}/"

    # --------------------------------------------------------------- quality
    def quality_run_prefix(self, run_id: str) -> str:
        """Prefix of the quality outputs of one curation run."""
        return f"quality/run_id={run_id}/"

    def quality_report(self, run_id: str) -> str:
        """Key of the quality report of one curation run."""
        return f"{self.quality_run_prefix(run_id)}quality_report.json"

    def quality_rejected_prefix(self, run_id: str) -> str:
        """Prefix of the quarantined records of one curation run."""
        return f"{self.quality_run_prefix(run_id)}rejected/"


class Settings(BaseSettings):
    """Runtime configuration, read from environment variables only.

    Docker Compose injects the variables from ``.env``; nothing is read from a
    file here, which keeps behaviour identical in containers, tests and CI.
    """

    model_config = SettingsConfigDict(case_sensitive=False, extra="ignore", frozen=True)

    cfpb_env: Literal["dev", "test"] = "dev"

    minio_endpoint: str = "http://minio:9000"
    minio_root_user: str = Field(min_length=3)
    minio_root_password: SecretStr = Field(min_length=8)
    lake_bucket: str = Field(default="cfpb-lake", min_length=3, max_length=63)

    mongo_uri: str = "mongodb://mongo:27017"
    mongo_db: str = Field(default="cfpb", min_length=1, max_length=63)

    option_number: int = Field(default=2, ge=1)

    cfpb_api_base: str = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
    cfpb_zip_url: str = "https://files.consumerfinance.gov/ccdb/complaints.csv.zip"
    api_page_size: int = Field(default=1000, ge=1, le=10_000)
    api_min_interval_seconds: float = Field(default=1.5, ge=0)
    api_max_retries: int = Field(default=5, ge=0, le=20)
    api_timeout_seconds: float = Field(default=120.0, gt=0)

    overlap_days: int = Field(default=60, ge=0)
    max_window_days: int = Field(default=31, ge=1)
    max_scheduled_window_days: int = Field(default=180, ge=1)
    collect_every_hours: int = Field(default=12, ge=1)

    spark_driver_memory: str = Field(default="4g", pattern=r"^[1-9][0-9]*[mg]$")

    @field_validator("minio_endpoint", "cfpb_api_base", "cfpb_zip_url")
    @classmethod
    def _require_http_url(cls, value: str) -> str:
        if not value.startswith(("http://", "https://")):
            raise ValueError("must be an http:// or https:// URL")
        return value

    @field_validator("cfpb_api_base")
    @classmethod
    def _require_trailing_slash(cls, value: str) -> str:
        return value if value.endswith("/") else f"{value}/"

    @model_validator(mode="after")
    def _guard_test_environment(self) -> Self:
        """Refuse to run tests against the real bucket or database."""
        if self.cfpb_env == "test":
            if not self.lake_bucket.endswith(TEST_BUCKET_SUFFIX):
                raise ValueError(
                    f"CFPB_ENV=test requires LAKE_BUCKET to end with {TEST_BUCKET_SUFFIX!r}, "
                    f"got {self.lake_bucket!r}"
                )
            if not self.mongo_db.endswith(TEST_DATABASE_SUFFIX):
                raise ValueError(
                    f"CFPB_ENV=test requires MONGO_DB to end with {TEST_DATABASE_SUFFIX!r}, "
                    f"got {self.mongo_db!r}"
                )
        return self

    @model_validator(mode="after")
    def _guard_request_rate(self) -> Self:
        """Keep real collection runs under one request per 1.5 seconds.

        Only the test environment, where HTTP is mocked, may use a shorter interval.
        """
        if self.cfpb_env != "test" and self.api_min_interval_seconds < MIN_LIVE_API_INTERVAL_SECONDS:
            raise ValueError(
                f"API_MIN_INTERVAL_SECONDS must be at least {MIN_LIVE_API_INTERVAL_SECONDS} outside "
                f"CFPB_ENV=test, got {self.api_min_interval_seconds}"
            )
        return self

    @property
    def is_test(self) -> bool:
        """True when running against the test bucket and database."""
        return self.cfpb_env == "test"

    @property
    def lake(self) -> LakeLayout:
        """Key builder for the configured bucket and option."""
        return LakeLayout(bucket=self.lake_bucket, option=self.option_number)

    @property
    def minio_secure(self) -> bool:
        """True when the object store endpoint uses TLS."""
        return self.minio_endpoint.startswith("https://")

    def s3a_uri(self, key: str) -> str:
        """Return the ``s3a://`` URI of ``key`` in the lake bucket."""
        return self.lake.s3a(key)

    def spark_s3a_conf(self) -> dict[str, str]:
        """Return the Spark configuration that points S3A at the object store."""
        return {
            "spark.hadoop.fs.s3a.endpoint": self.minio_endpoint,
            "spark.hadoop.fs.s3a.endpoint.region": "us-east-1",
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": str(self.minio_secure).lower(),
            "spark.hadoop.fs.s3a.access.key": self.minio_root_user,
            "spark.hadoop.fs.s3a.secret.key": self.minio_root_password.get_secret_value(),
            "spark.hadoop.fs.s3a.aws.credentials.provider": (
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
            ),
        }

    def public_dict(self) -> dict[str, Any]:
        """Return the settings without secrets, safe to log or store in a manifest."""
        return self.model_dump(mode="json", exclude={"minio_root_password"})


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings (cached; call ``get_settings.cache_clear()`` in tests)."""
    return Settings()  # type: ignore[call-arg]  # required fields come from the environment


@lru_cache(maxsize=8)
def _load_yaml(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as handle:
        content = yaml.safe_load(handle)
    if not isinstance(content, dict):
        raise ValueError(f"{path} must contain a YAML mapping at the top level")
    return content


def load_scope() -> dict[str, Any]:
    """Return ``config/scope.yaml`` (project option and product labels in scope)."""
    return _load_yaml(SCOPE_FILE)


def load_taxonomy_mapping() -> dict[str, Any]:
    """Return ``config/taxonomy_mapping.yaml`` (legacy-to-current harmonisation rules)."""
    return _load_yaml(TAXONOMY_MAPPING_FILE)


def load_quality_thresholds() -> dict[str, Any]:
    """Return ``config/quality_thresholds.yaml`` (fail and warn thresholds)."""
    return _load_yaml(QUALITY_THRESHOLDS_FILE)


def in_scope_products() -> tuple[str, ...]:
    """Return the exact source ``Product`` labels that define the project scope."""
    return tuple(entry["label"] for entry in load_scope()["products_in_scope"])

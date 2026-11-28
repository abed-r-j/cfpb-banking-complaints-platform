"""Shared pytest configuration and fixtures.

Importing this module forces the test bucket and the test database, so no test
can touch real data even when the suite is started with the development
environment loaded. Tests marked ``integration`` or ``e2e`` are skipped when
MinIO or MongoDB cannot be reached.
"""

from __future__ import annotations

import json
import os
import socket
from collections.abc import Callable, Iterator
from functools import cache
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest

TEST_LAKE_BUCKET = "cfpb-lake-test"
TEST_MONGO_DB = "cfpb_test"

_FORCED_ENVIRONMENT = {"CFPB_ENV": "test", "LAKE_BUCKET": TEST_LAKE_BUCKET, "MONGO_DB": TEST_MONGO_DB}
_DEFAULT_ENVIRONMENT = {
    "MINIO_ENDPOINT": "http://minio:9000",
    "MINIO_ROOT_USER": "unit-test-access-key",
    "MINIO_ROOT_PASSWORD": "unit-test-secret-key",
    "MONGO_URI": "mongodb://mongo:27017",
}
os.environ.update(_FORCED_ENVIRONMENT)
for _name, _value in _DEFAULT_ENVIRONMENT.items():
    os.environ.setdefault(_name, _value)

from config.settings import SOURCE_CSV_HEADER, Settings, get_settings  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures"
SAMPLE_DIR = REPO_ROOT / "data" / "sample"
_SERVICE_MARKERS = ("integration", "e2e")
_DEFAULT_PORTS = {"http": 80, "https": 443, "mongodb": 27017}


def _is_reachable(url: str) -> bool:
    """Return True when a TCP connection to the host and port of ``url`` succeeds."""
    parts = urlsplit(url)
    host, port = parts.hostname, parts.port or _DEFAULT_PORTS.get(parts.scheme)
    if host is None or port is None:
        return False
    try:
        with socket.create_connection((host, port), timeout=2):
            return True
    except OSError:
        return False


@cache
def _unreachable_services() -> tuple[str, ...]:
    """Return the names of the backing services that cannot be reached (checked once)."""
    targets = {"MinIO": os.environ["MINIO_ENDPOINT"], "MongoDB": os.environ["MONGO_URI"]}
    return tuple(name for name, url in targets.items() if not _is_reachable(url))


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip service-dependent tests when MinIO or MongoDB is not running."""
    service_tests = [
        item for item in items if any(item.get_closest_marker(name) for name in _SERVICE_MARKERS)
    ]
    if not service_tests:
        return
    missing = _unreachable_services()
    if not missing:
        return
    skip = pytest.mark.skip(reason=f"{' and '.join(missing)} not reachable (run: docker compose up -d)")
    for item in service_tests:
        item.add_marker(skip)


@pytest.fixture(autouse=True)
def _fresh_settings_cache() -> Iterator[None]:
    """Make every test read its settings from the environment it sets up."""
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture
def settings() -> Settings:
    """Settings bound to the test bucket and the test database."""
    current = get_settings()
    assert current.is_test
    assert current.lake_bucket == TEST_LAKE_BUCKET
    assert current.mongo_db == TEST_MONGO_DB
    return current


@pytest.fixture
def make_settings(monkeypatch: pytest.MonkeyPatch) -> Callable[..., Settings]:
    """Return a factory that builds settings with environment overrides.

    Example: ``make_settings(API_PAGE_SIZE="50", OVERLAP_DAYS="3")``.
    """

    def factory(**overrides: str) -> Settings:
        for name, value in overrides.items():
            monkeypatch.setenv(name.upper(), value)
        get_settings.cache_clear()
        return get_settings()

    return factory


@pytest.fixture(scope="session")
def repo_root() -> Path:
    """Repository root."""
    return REPO_ROOT


@pytest.fixture(scope="session")
def fixtures_dir() -> Path:
    """Directory holding the committed test fixtures."""
    return FIXTURES_DIR


@pytest.fixture(scope="session")
def source_csv_header() -> tuple[str, ...]:
    """The 15 column names of the CFPB bulk CSV, in source order."""
    return SOURCE_CSV_HEADER


@pytest.fixture(scope="session")
def sample_csv_path() -> Path:
    """Stratified sample of real complaints in the source CSV format."""
    return SAMPLE_DIR / "complaints_sample.csv"


@pytest.fixture(scope="session")
def sample_zip_path() -> Path:
    """The sample zipped like the real archive (member ``complaints.csv``)."""
    return SAMPLE_DIR / "complaints_sample.csv.zip"


@pytest.fixture(scope="session")
def sample_manifest() -> dict[str, Any]:
    """Real counts of the sample (rows per product, year, edge case and so on)."""
    return json.loads((SAMPLE_DIR / "sample_manifest.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def bad_records_path() -> Path:
    """Deliberately defective records in the source CSV format."""
    return FIXTURES_DIR / "bad_records.csv"


@pytest.fixture(scope="session")
def bad_records_expected() -> dict[str, Any]:
    """Expected curation outcome for ``bad_records.csv``."""
    return json.loads((FIXTURES_DIR / "bad_records_expected.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def api_page_sample_bytes() -> bytes:
    """Verbatim body of a real API page (five hits)."""
    return (FIXTURES_DIR / "api_page_sample.json").read_bytes()


@pytest.fixture
def api_page_sample(api_page_sample_bytes: bytes) -> dict[str, Any]:
    """A real API page, parsed (a fresh copy for every test)."""
    return json.loads(api_page_sample_bytes)


@pytest.fixture(scope="session")
def api_empty_response_bytes() -> bytes:
    """Verbatim body of a real API response with zero hits."""
    return (FIXTURES_DIR / "api_empty_response.json").read_bytes()


@pytest.fixture
def api_empty_response(api_empty_response_bytes: bytes) -> dict[str, Any]:
    """A real empty API response, parsed (a fresh copy for every test)."""
    return json.loads(api_empty_response_bytes)

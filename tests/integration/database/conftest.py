"""Fixtures of the database integration tests.

Each test gets its own scratch database (``cfpb_<hex>_test``, dropped
afterwards) so the tests can run while other suites use ``cfpb_test`` on the
same MongoDB server, and never touch the real ``cfpb`` database.
"""

from __future__ import annotations

import secrets
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from pymongo import MongoClient
from pymongo.database import Database

from config.settings import Settings
from database.client import create_client
from database.lake import Lake
from tests.unit.database.curated_fixture import make_curated_rows, write_curated_lake

ROW_COUNT = 400


@pytest.fixture(scope="session")
def mongo_client(request: pytest.FixtureRequest) -> Iterator[MongoClient[dict[str, Any]]]:
    """One client for the whole session, built by the production factory."""
    from config.settings import get_settings

    get_settings.cache_clear()
    client = create_client(get_settings())
    yield client
    client.close()


@pytest.fixture
def db(mongo_client: MongoClient[dict[str, Any]], settings: Settings) -> Iterator[Database[dict[str, Any]]]:
    """An empty scratch database, dropped after the test."""
    assert settings.is_test
    name = f"cfpb_{secrets.token_hex(4)}_test"
    database = mongo_client[name]
    yield database
    mongo_client.drop_database(name)


@pytest.fixture
def rows() -> list[dict[str, Any]]:
    """Synthetic curated rows (deterministic)."""
    return make_curated_rows(ROW_COUNT)


@pytest.fixture
def lake(tmp_path: Path, rows: list[dict[str, Any]]) -> Lake:
    """A local lake holding the curated rows, their aggregates and a quality report."""
    return write_curated_lake(tmp_path, rows)

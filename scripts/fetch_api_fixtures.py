"""Fetch two small, real CFPB API responses and store them verbatim as test fixtures.

* ``api_page_sample.json``: first page (``size=5``) of a fixed past window.
* ``api_empty_response.json``: a window before the CFPB opened, so zero hits.

Exactly two requests are sent, 1.5 seconds apart, with the default
``python-requests`` User-Agent (other User-Agents are rejected by the CDN).

Run inside the project image::

    docker compose run --rm -v ./tests/fixtures:/app/tests/fixtures app python -m scripts.fetch_api_fixtures
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests

from config.logging import get_logger, setup_logging
from config.settings import REPO_ROOT

LOG = get_logger("scripts.fetch_api_fixtures")

DEFAULT_API_BASE = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
DEFAULT_OUT_DIR = REPO_ROOT / "tests" / "fixtures"
MANIFEST_NAME = "api_fixtures_manifest.json"
_PAUSE_SECONDS = 1.5
_TIMEOUT_SECONDS = 120

_COMMON_PARAMS: dict[str, str] = {
    "product": "Checking or savings account",
    "sort": "created_date_asc",
    "size": "5",
    "no_aggs": "true",
}
FIXTURE_REQUESTS: dict[str, dict[str, str]] = {
    "api_page_sample.json": {
        **_COMMON_PARAMS,
        "date_received_min": "2019-06-03",
        "date_received_max": "2019-06-05",
    },
    "api_empty_response.json": {
        **_COMMON_PARAMS,
        "date_received_min": "2011-01-01",
        "date_received_max": "2011-01-02",
    },
}


def fetch_fixture(
    session: requests.Session, api_base: str, params: dict[str, str], target: Path
) -> dict[str, Any]:
    """Send one request, write the response body unchanged and return its manifest entry."""
    response = session.get(api_base, params=params, timeout=_TIMEOUT_SECONDS)
    response.raise_for_status()
    body = response.content
    payload = json.loads(body)
    target.write_bytes(body)
    return {
        "file": target.name,
        "request_url": response.url,
        "params": params,
        "retrieved_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "http_status": response.status_code,
        "user_agent": response.request.headers.get("User-Agent"),
        "size_bytes": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
        "hits_total": payload["hits"]["total"]["value"],
        "hits_returned": len(payload["hits"]["hits"]),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--api-base", default=DEFAULT_API_BASE, help="CFPB search API base URL")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR, help="fixture directory")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Fetch both fixtures and write their manifest."""
    args = parse_args(argv)
    setup_logging()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    entries: list[dict[str, Any]] = []
    for index, (file_name, params) in enumerate(FIXTURE_REQUESTS.items()):
        if index:
            time.sleep(_PAUSE_SECONDS)
        entry = fetch_fixture(session, args.api_base, params, args.out_dir / file_name)
        LOG.info("fixture stored", extra=entry)
        entries.append(entry)
    manifest = {"generated_by": "python -m scripts.fetch_api_fixtures", "fixtures": entries}
    (args.out_dir / MANIFEST_NAME).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())

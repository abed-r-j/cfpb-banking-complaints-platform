"""Data acquisition: historical archive load and incremental API collection.

Modules:

- :mod:`ingestion.storage`: object-store helpers (streaming multipart upload, no overwrite of raw objects).
- :mod:`ingestion.historical_load`: one-off load of the CFPB bulk archive into the raw layer.
- :mod:`ingestion.api_client`: rate-limited, retrying client of the CFPB search API.
- :mod:`ingestion.state`: high-water mark of the incremental collector.
- :mod:`ingestion.incremental`: incremental collection run with a manifest.
- :mod:`ingestion.run_log`: best-effort run log in MongoDB.
- :mod:`ingestion.scheduler`: periodic execution of the incremental pipeline.
"""

from __future__ import annotations

import tomllib
from functools import cache

from config.settings import REPO_ROOT


@cache
def tool_version() -> str:
    """Return ``<project name>/<version>`` from ``pyproject.toml`` (recorded in every manifest)."""
    with (REPO_ROOT / "pyproject.toml").open("rb") as handle:
        project = tomllib.load(handle)["project"]
    return f"{project['name']}/{project['version']}"

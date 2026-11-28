"""Read-only access to the lake for the serving-layer load and the status view.

The curated Parquet datasets, the manifests and the quality reports are read
with ``pyarrow`` (its S3 filesystem talks to MinIO directly), so loading
MongoDB needs no Spark session. The same code reads a local directory, which
is what the tests use.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import pyarrow.dataset as pads
import pyarrow.fs as pafs

from config.settings import LakeLayout, Settings, get_settings

CURRENT_POINTER_NAME = "_CURRENT.json"
"""Written last by ``processing.jobs.curate``: its presence marks a complete curated dataset."""

STAGE_MANIFEST_NAME = "_stage_manifest.json"
"""Written by ``processing.jobs.stage_full_load`` next to the staged Parquet."""

_S3_REGION = "us-east-1"


class NotPublishedError(RuntimeError):
    """No complete curated dataset is published in the lake."""


@dataclass(frozen=True)
class Lake:
    """A filesystem plus the root (bucket or directory) that holds the lake keys."""

    filesystem: pafs.FileSystem
    root: str
    layout: LakeLayout

    @classmethod
    def from_settings(cls, settings: Settings | None = None) -> Lake:
        """Return the lake of the configured bucket on the object store."""
        resolved = settings or get_settings()
        scheme, _, endpoint = resolved.minio_endpoint.partition("://")
        filesystem = pafs.S3FileSystem(
            access_key=resolved.minio_root_user,
            secret_key=resolved.minio_root_password.get_secret_value(),
            endpoint_override=endpoint,
            scheme=scheme,
            region=_S3_REGION,
            force_virtual_addressing=False,
        )
        return cls(filesystem=filesystem, root=resolved.lake_bucket, layout=resolved.lake)

    @classmethod
    def local(cls, directory: str, option: int = 2) -> Lake:
        """Return a lake rooted at a local directory (used by tests)."""
        return cls(
            filesystem=pafs.LocalFileSystem(),
            root=directory,
            layout=LakeLayout(bucket="local", option=option),
        )

    def path(self, key: str) -> str:
        """Return the filesystem path of a lake key."""
        return f"{self.root}/{key.rstrip('/')}"

    def key(self, path: str) -> str:
        """Return the lake key of a filesystem path (inverse of :meth:`path`)."""
        return path[len(self.root) + 1 :]

    def exists(self, key: str) -> bool:
        """Return True when ``key`` is an existing object or a non-empty prefix."""
        return self.filesystem.get_file_info(self.path(key)).type != pafs.FileType.NotFound

    def list_keys(self, prefix: str) -> list[str]:
        """Return the keys of all objects under ``prefix`` (recursive, sorted)."""
        selector = pafs.FileSelector(self.path(prefix), recursive=True, allow_not_found=True)
        infos = self.filesystem.get_file_info(selector)
        return sorted(self.key(info.path) for info in infos if info.type == pafs.FileType.File)

    def read_json(self, key: str) -> dict[str, Any] | None:
        """Return the JSON object stored at ``key``, or None when it does not exist."""
        if self.filesystem.get_file_info(self.path(key)).type != pafs.FileType.File:
            return None
        with self.filesystem.open_input_stream(self.path(key)) as stream:
            content = json.loads(stream.read())
        if not isinstance(content, dict):
            raise ValueError(f"{key} does not contain a JSON object")
        return content

    def dataset(self, prefix: str, *, hive_partitioned: bool = False) -> pads.Dataset:
        """Return the Parquet dataset stored under ``prefix``.

        Files whose name starts with ``_`` or ``.`` (Spark ``_SUCCESS`` markers,
        the ``_CURRENT.json`` pointer, checksum files) are ignored by pyarrow.
        """
        return pads.dataset(
            self.path(prefix),
            filesystem=self.filesystem,
            format="parquet",
            partitioning="hive" if hive_partitioned else None,
        )


@dataclass(frozen=True)
class CuratedLocation:
    """The published curated dataset: where it is and what the curation job said about it."""

    complaints_prefix: str
    aggregates_prefix: str
    pointer: dict[str, Any]

    def aggregate_prefix(self, name: str) -> str:
        """Return the prefix of the aggregate called ``name``."""
        return f"{self.aggregates_prefix}{name}/"

    @property
    def curation_run_id(self) -> str | None:
        """Run that published the dataset."""
        value = self.pointer.get("curation_run_id")
        return None if value is None else str(value)

    @property
    def mapping_version(self) -> str | None:
        """Version of ``config/taxonomy_mapping.yaml`` the dataset was curated with."""
        value = self.pointer.get("mapping_version")
        return None if value is None else str(value)

    @property
    def quality_report_key(self) -> str | None:
        """Lake key of the quality report of the publishing run."""
        value = self.pointer.get("quality_report")
        return None if value is None else str(value)

    @property
    def declared_rows(self) -> int | None:
        """Number of curated rows the curation job wrote, when the pointer states it."""
        value = (self.pointer.get("counts") or {}).get("curated_rows")
        return None if value is None else int(value)


def current_pointer_key(layout: LakeLayout) -> str:
    """Return the key of the pointer that marks the published curated dataset as complete."""
    return f"{layout.curated_complaints_prefix()}{CURRENT_POINTER_NAME}"


def _as_prefix(value: str) -> str:
    return value if value.endswith("/") else f"{value}/"


def resolve_curated_location(lake: Lake) -> CuratedLocation:
    """Return the location of the published curated dataset.

    The curation job removes ``_CURRENT.json`` before it replaces the dataset
    and writes it back last, so a missing pointer means "nothing published
    yet" or "publication in progress"; both raise :class:`NotPublishedError`
    instead of serving a partial dataset.
    """
    layout = lake.layout
    pointer_key = current_pointer_key(layout)
    pointer = lake.read_json(pointer_key)
    if pointer is None:
        raise NotPublishedError(
            f"{lake.path(pointer_key)} not found: no complete curated dataset is published "
            "(run the curation job, or wait for the running one to finish)"
        )
    return CuratedLocation(
        complaints_prefix=_as_prefix(
            str(pointer.get("curated_prefix") or layout.curated_complaints_prefix())
        ),
        aggregates_prefix=_as_prefix(
            str(pointer.get("aggregates_prefix") or layout.curated_aggregates_root_prefix())
        ),
        pointer=pointer,
    )


def latest_full_load_manifest(lake: Lake) -> dict[str, Any] | None:
    """Return the manifest of the most recent archive ingest (with its key), or None."""
    keys = [
        key for key in lake.list_keys(lake.layout.full_load_root_prefix()) if key.endswith("/manifest.json")
    ]
    manifests = [
        {**manifest, "manifest_object": key} for key in keys if (manifest := lake.read_json(key)) is not None
    ]
    if not manifests:
        return None
    return max(manifests, key=lambda manifest: str(manifest.get("ingest_finished_at") or ""))


def latest_api_run_manifest(lake: Lake) -> dict[str, Any] | None:
    """Return the manifest of the most recent API collection run, or None."""
    keys = [
        key for key in lake.list_keys(lake.layout.api_root_prefix()) if key.endswith("/run_manifest.json")
    ]
    if not keys:
        return None
    return lake.read_json(max(keys, key=lambda key: key.rsplit("run_id=", 1)[-1]))


def latest_stage_manifest(lake: Lake) -> dict[str, Any] | None:
    """Return the stage manifest of the most recently staged archive, or None."""
    suffix = f"/{STAGE_MANIFEST_NAME}"
    keys = [
        key for key in lake.list_keys(lake.layout.staging_full_load_root_prefix()) if key.endswith(suffix)
    ]
    manifests = [manifest for key in keys if (manifest := lake.read_json(key)) is not None]
    if not manifests:
        return None
    return max(manifests, key=lambda manifest: str(manifest.get("staged_at") or ""))


def count_parquet_rows(lake: Lake, prefix: str, *, hive_partitioned: bool = False) -> int | None:
    """Return the row count of the Parquet dataset under ``prefix`` (footers only), or None."""
    if not lake.exists(prefix):
        return None
    return lake.dataset(prefix, hive_partitioned=hive_partitioned).count_rows()

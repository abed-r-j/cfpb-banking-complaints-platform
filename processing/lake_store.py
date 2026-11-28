"""Small-object access to the data lake for the Spark jobs.

Spark reads and writes the datasets themselves; the jobs also need to list
keys, read manifests and write JSON documents. :class:`LakeStore` is that thin
interface, with one implementation for the S3-compatible object store
(:class:`S3LakeStore`) and one for a local directory (:class:`LocalLakeStore`)
so that whole jobs can be tested without any service.
"""

from __future__ import annotations

import json
import shutil
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from config.settings import Settings

JSON_CONTENT_TYPE = "application/json"


def _is_hidden(key: str) -> bool:
    """Return True for Hadoop side files (``_SUCCESS``, ``.crc``) that are not data."""
    name = key.rsplit("/", 1)[-1]
    return name.startswith(("_", "."))


class LakeStore(ABC):
    """Key-addressed access to the lake, independent of where it is stored."""

    @abstractmethod
    def uri(self, key: str) -> str:
        """Return the URI Spark uses to read or write ``key``."""

    @abstractmethod
    def list_keys(self, prefix: str) -> list[str]:
        """Return every object key that starts with ``prefix``, sorted."""

    @abstractmethod
    def exists(self, key: str) -> bool:
        """Return True when the object ``key`` exists."""

    @abstractmethod
    def read_bytes(self, key: str, max_bytes: int | None = None) -> bytes:
        """Return the content of ``key`` (only the first ``max_bytes`` when given)."""

    @abstractmethod
    def write_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        """Create or replace the object ``key``."""

    @abstractmethod
    def delete_key(self, key: str) -> None:
        """Delete the object ``key`` (no error when it does not exist)."""

    @abstractmethod
    def upload_file(self, path: Path, key: str) -> None:
        """Store the local file ``path`` as the object ``key``."""

    def read_json(self, key: str) -> Any:
        """Return the JSON document stored at ``key``."""
        return json.loads(self.read_bytes(key).decode("utf-8"))

    def write_json(self, key: str, document: Any) -> None:
        """Store ``document`` at ``key`` as indented, key-sorted UTF-8 JSON."""
        body = json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False, default=str)
        self.write_bytes(key, body.encode("utf-8"), JSON_CONTENT_TYPE)

    def delete_prefix(self, prefix: str) -> int:
        """Delete every object under ``prefix`` and return how many were removed."""
        keys = self.list_keys(prefix)
        for key in keys:
            self.delete_key(key)
        return len(keys)

    def upload_directory(self, directory: Path, prefix: str) -> int:
        """Upload the data files under ``directory`` to ``prefix``, keeping relative paths.

        Hadoop side files (names starting with ``_`` or ``.``, such as
        ``_SUCCESS`` and checksum files) are not uploaded. Returns the number
        of objects stored.
        """
        uploaded = 0
        for path in sorted(directory.rglob("*")):
            if path.is_file() and not _is_hidden(path.name):
                self.upload_file(path, f"{prefix}{path.relative_to(directory).as_posix()}")
                uploaded += 1
        return uploaded


class S3LakeStore(LakeStore):
    """The lake bucket on the S3-compatible object store (MinIO)."""

    def __init__(self, settings: Settings) -> None:
        import boto3
        from botocore.config import Config

        self._bucket = settings.lake_bucket
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_root_user,
            aws_secret_access_key=settings.minio_root_password.get_secret_value(),
            region_name="us-east-1",
            config=Config(
                s3={"addressing_style": "path"},
                retries={"max_attempts": 5, "mode": "standard"},
                signature_version="s3v4",
            ),
        )

    def uri(self, key: str) -> str:
        """Return the ``s3a://`` URI of ``key``."""
        return f"s3a://{self._bucket}/{key}"

    def list_keys(self, prefix: str) -> list[str]:
        """Return every key under ``prefix`` (all result pages), sorted."""
        paginator = self._client.get_paginator("list_objects_v2")
        keys: list[str] = []
        for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
            keys.extend(item["Key"] for item in page.get("Contents", []))
        return sorted(keys)

    def exists(self, key: str) -> bool:
        """Return True when ``key`` exists in the bucket."""
        from botocore.exceptions import ClientError

        try:
            self._client.head_object(Bucket=self._bucket, Key=key)
        except ClientError as error:
            if error.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
                return False
            raise
        return True

    def read_bytes(self, key: str, max_bytes: int | None = None) -> bytes:
        """Return the object body, using a ranged request when ``max_bytes`` is given."""
        arguments: dict[str, Any] = {"Bucket": self._bucket, "Key": key}
        if max_bytes is not None:
            arguments["Range"] = f"bytes=0-{max_bytes - 1}"
        return self._client.get_object(**arguments)["Body"].read()

    def write_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        """Create or replace ``key``."""
        self._client.put_object(Bucket=self._bucket, Key=key, Body=data, ContentType=content_type)

    def delete_key(self, key: str) -> None:
        """Delete ``key``."""
        self._client.delete_object(Bucket=self._bucket, Key=key)

    def upload_file(self, path: Path, key: str) -> None:
        """Upload one local file (multipart when it is large)."""
        self._client.upload_file(str(path), self._bucket, key)


class LocalLakeStore(LakeStore):
    """A lake kept in a local directory (tests and offline runs)."""

    def __init__(self, root: Path) -> None:
        self._root = root.resolve()
        self._root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        return self._root / key

    def uri(self, key: str) -> str:
        """Return the ``file://`` URI of ``key`` (not percent-encoded: Hadoop reads it literally)."""
        return f"file://{self._root.as_posix()}/{key}"

    def list_keys(self, prefix: str) -> list[str]:
        """Return the relative paths of all files whose key starts with ``prefix``."""
        base = self._path(prefix.rsplit("/", 1)[0]) if "/" in prefix else self._root
        if not base.exists():
            return []
        keys = (path.relative_to(self._root).as_posix() for path in base.rglob("*") if path.is_file())
        return sorted(key for key in keys if key.startswith(prefix))

    def exists(self, key: str) -> bool:
        """Return True when the file behind ``key`` exists."""
        return self._path(key).is_file()

    def read_bytes(self, key: str, max_bytes: int | None = None) -> bytes:
        """Return the file content (only the first ``max_bytes`` when given)."""
        with self._path(key).open("rb") as handle:
            return handle.read() if max_bytes is None else handle.read(max_bytes)

    def write_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        """Create or replace the file behind ``key``."""
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def delete_key(self, key: str) -> None:
        """Delete the file behind ``key``."""
        self._path(key).unlink(missing_ok=True)

    def upload_file(self, path: Path, key: str) -> None:
        """Copy one local file into the lake directory."""
        target = self._path(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)


def open_lake_store(settings: Settings) -> LakeStore:
    """Return the store of the configured lake bucket."""
    return S3LakeStore(settings)

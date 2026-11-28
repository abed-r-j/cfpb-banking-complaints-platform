"""Object-store helpers for the lake bucket (MinIO through the S3 API).

Raw objects are immutable: every write refuses to replace an existing key
unless the caller passes ``overwrite=True`` (used only for the mutable
high-water mark). Large objects are uploaded with a streaming multipart upload
that hashes the bytes on the way, so nothing is ever held fully in memory.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass
from types import TracebackType
from typing import Any, BinaryIO, Protocol, Self

import boto3
from botocore.client import BaseClient
from botocore.config import Config
from botocore.exceptions import ClientError

from config.settings import Settings

MIN_PART_SIZE_BYTES = 5 * 1024 * 1024
DEFAULT_PART_SIZE_BYTES = 64 * 1024 * 1024
READ_CHUNK_BYTES = 4 * 1024 * 1024
JSON_CONTENT_TYPE = "application/json"
_NOT_FOUND_CODES = frozenset({"404", "NoSuchKey", "NotFound"})


class StorageError(Exception):
    """Base class of object-store errors raised by this module."""


class ObjectExistsError(StorageError):
    """Raised when a write would replace an existing object."""

    def __init__(self, key: str) -> None:
        super().__init__(f"object already exists and raw objects are never overwritten: {key}")
        self.key = key


class ObjectNotFoundError(StorageError):
    """Raised when a requested object does not exist."""

    def __init__(self, key: str) -> None:
        super().__init__(f"object not found: {key}")
        self.key = key


@dataclass(frozen=True, slots=True)
class StoredObject:
    """What was written: key, size and SHA-256 of the stored bytes."""

    key: str
    size_bytes: int
    sha256: str


class ObjectStore(Protocol):
    """The storage operations the ingestion code relies on."""

    def exists(self, key: str) -> bool:
        """Return True when ``key`` exists."""
        ...

    def put_bytes(
        self, key: str, data: bytes, *, content_type: str = ..., overwrite: bool = ...
    ) -> StoredObject:
        """Store ``data`` under ``key``."""
        ...

    def put_json(self, key: str, document: Any, *, overwrite: bool = ...) -> StoredObject:
        """Store ``document`` as JSON under ``key``."""
        ...

    def get_bytes(self, key: str) -> bytes:
        """Return the content of ``key``."""
        ...

    def get_json(self, key: str) -> Any:
        """Return the parsed JSON content of ``key``."""
        ...

    def list_keys(self, prefix: str) -> list[str]:
        """Return every key that starts with ``prefix``, sorted."""
        ...

    def open_multipart(self, key: str, *, content_type: str = ..., part_size: int = ...) -> MultipartWriter:
        """Return a writer that streams an object of any size to ``key``."""
        ...


def sha256_hex(data: bytes) -> str:
    """Return the SHA-256 of ``data`` as lower-case hex."""
    return hashlib.sha256(data).hexdigest()


def dumps_json(document: Any) -> bytes:
    """Serialise ``document`` as stable, human-readable UTF-8 JSON."""
    return (json.dumps(document, indent=2, ensure_ascii=False, sort_keys=False) + "\n").encode("utf-8")


def iter_chunks(stream: BinaryIO, chunk_size: int = READ_CHUNK_BYTES) -> Iterator[bytes]:
    """Yield the content of ``stream`` in chunks of at most ``chunk_size`` bytes."""
    while chunk := stream.read(chunk_size):
        yield chunk


def build_s3_client(settings: Settings) -> BaseClient:
    """Return a boto3 S3 client configured for the MinIO endpoint of ``settings``."""
    return boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password.get_secret_value(),
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
            connect_timeout=10,
            read_timeout=120,
        ),
    )


class MultipartWriter:
    """Streams bytes into one object with an S3 multipart upload.

    Use as a context manager: ``write`` buffers at most one part in memory,
    leaving the block completes the upload, and an exception aborts it so no
    partial object is ever visible. ``result`` is available after completion.
    """

    def __init__(self, client: BaseClient, bucket: str, key: str, content_type: str, part_size: int) -> None:
        if part_size < MIN_PART_SIZE_BYTES:
            raise ValueError(f"part_size must be at least {MIN_PART_SIZE_BYTES} bytes, got {part_size}")
        self._client = client
        self._bucket = bucket
        self._key = key
        self._content_type = content_type
        self._part_size = part_size
        self._buffer = bytearray()
        self._parts: list[dict[str, Any]] = []
        self._hash = hashlib.sha256()
        self._size = 0
        self._upload_id: str | None = None
        self._result: StoredObject | None = None

    def __enter__(self) -> Self:
        response = self._client.create_multipart_upload(
            Bucket=self._bucket, Key=self._key, ContentType=self._content_type
        )
        self._upload_id = response["UploadId"]
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc_type is None:
            self._complete()
        else:
            self._abort()

    @property
    def result(self) -> StoredObject:
        """Key, size and SHA-256 of the completed object."""
        if self._result is None:
            raise StorageError(f"multipart upload of {self._key} is not complete")
        return self._result

    @property
    def bytes_written(self) -> int:
        """Number of bytes accepted so far."""
        return self._size

    def write(self, data: bytes) -> None:
        """Append ``data`` to the object, uploading every full part."""
        if self._upload_id is None:
            raise StorageError("MultipartWriter must be used as a context manager")
        self._hash.update(data)
        self._size += len(data)
        self._buffer += data
        while len(self._buffer) >= self._part_size:
            self._upload_part(bytes(self._buffer[: self._part_size]))
            del self._buffer[: self._part_size]

    def _upload_part(self, body: bytes) -> None:
        part_number = len(self._parts) + 1
        response = self._client.upload_part(
            Bucket=self._bucket,
            Key=self._key,
            UploadId=self._upload_id,
            PartNumber=part_number,
            Body=body,
        )
        self._parts.append({"ETag": response["ETag"], "PartNumber": part_number})

    def _complete(self) -> None:
        if self._buffer or not self._parts:
            self._upload_part(bytes(self._buffer))
            self._buffer.clear()
        self._client.complete_multipart_upload(
            Bucket=self._bucket,
            Key=self._key,
            UploadId=self._upload_id,
            MultipartUpload={"Parts": self._parts},
        )
        self._result = StoredObject(key=self._key, size_bytes=self._size, sha256=self._hash.hexdigest())

    def _abort(self) -> None:
        self._client.abort_multipart_upload(Bucket=self._bucket, Key=self._key, UploadId=self._upload_id)


class LakeStorage:
    """Reads and writes objects of one bucket."""

    def __init__(self, client: BaseClient, bucket: str) -> None:
        self.client = client
        self.bucket = bucket

    @classmethod
    def from_settings(cls, settings: Settings) -> Self:
        """Return the storage of the lake bucket configured in ``settings``."""
        return cls(build_s3_client(settings), settings.lake_bucket)

    def exists(self, key: str) -> bool:
        """Return True when ``key`` exists."""
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as error:
            if _is_not_found(error):
                return False
            raise
        return True

    def size_bytes(self, key: str) -> int:
        """Return the size of ``key`` in bytes."""
        try:
            return int(self.client.head_object(Bucket=self.bucket, Key=key)["ContentLength"])
        except ClientError as error:
            if _is_not_found(error):
                raise ObjectNotFoundError(key) from error
            raise

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        overwrite: bool = False,
    ) -> StoredObject:
        """Store ``data`` under ``key``; refuse to replace an existing object unless ``overwrite``."""
        self._refuse_overwrite(key, overwrite)
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data, ContentType=content_type)
        return StoredObject(key=key, size_bytes=len(data), sha256=sha256_hex(data))

    def put_json(self, key: str, document: Any, *, overwrite: bool = False) -> StoredObject:
        """Store ``document`` as JSON under ``key``."""
        return self.put_bytes(key, dumps_json(document), content_type=JSON_CONTENT_TYPE, overwrite=overwrite)

    def get_bytes(self, key: str) -> bytes:
        """Return the content of ``key`` (small objects only: it is read into memory)."""
        try:
            return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        except ClientError as error:
            if _is_not_found(error):
                raise ObjectNotFoundError(key) from error
            raise

    def get_json(self, key: str) -> Any:
        """Return the parsed JSON content of ``key``."""
        return json.loads(self.get_bytes(key))

    def list_keys(self, prefix: str) -> list[str]:
        """Return every key that starts with ``prefix``, sorted."""
        paginator = self.client.get_paginator("list_objects_v2")
        keys = [
            item["Key"]
            for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix)
            for item in page.get("Contents", [])
        ]
        return sorted(keys)

    def open_multipart(
        self,
        key: str,
        *,
        content_type: str = "application/octet-stream",
        part_size: int = DEFAULT_PART_SIZE_BYTES,
    ) -> MultipartWriter:
        """Return a writer that streams an object of any size to ``key`` (never replaces an object)."""
        self._refuse_overwrite(key, overwrite=False)
        return MultipartWriter(self.client, self.bucket, key, content_type, part_size)

    def upload_stream(
        self,
        key: str,
        stream: BinaryIO,
        *,
        content_type: str = "application/octet-stream",
        part_size: int = DEFAULT_PART_SIZE_BYTES,
    ) -> StoredObject:
        """Upload a file-like object to ``key`` without loading it in memory; return size and SHA-256."""
        with self.open_multipart(key, content_type=content_type, part_size=part_size) as writer:
            for chunk in iter_chunks(stream):
                writer.write(chunk)
        return writer.result

    def sha256_of(self, key: str) -> str:
        """Return the SHA-256 of a stored object, computed while streaming it back."""
        try:
            body = self.client.get_object(Bucket=self.bucket, Key=key)["Body"]
        except ClientError as error:
            if _is_not_found(error):
                raise ObjectNotFoundError(key) from error
            raise
        digest = hashlib.sha256()
        for chunk in body.iter_chunks(chunk_size=READ_CHUNK_BYTES):
            digest.update(chunk)
        return digest.hexdigest()

    def _refuse_overwrite(self, key: str, overwrite: bool) -> None:
        if not overwrite and self.exists(key):
            raise ObjectExistsError(key)


def _is_not_found(error: ClientError) -> bool:
    """Return True when a boto3 error means that the object is absent."""
    return error.response.get("Error", {}).get("Code") in _NOT_FOUND_CODES

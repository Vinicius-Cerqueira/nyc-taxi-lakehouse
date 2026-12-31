"""Download and verify the pinned TLC inputs before the pipeline reads them."""

from __future__ import annotations

import hashlib
import http.client
import logging
import os
import shutil
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from pathlib import Path
from time import sleep

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.pandas.types import from_arrow_schema

from sdp.bronze import plan_bronze_casts
from sdp.config import Config, ManifestEntry, PublicationBlocked, load_manifest

log = logging.getLogger(__name__)
CHUNK_SIZE = 8 * 1024 * 1024
RETRY_WAITS = (5, 15, 45)  # Seconds before the second, third and fourth attempts
BUSY = {408, 425, 429, 500, 502, 503, 504}  # HTTP statuses that can clear up without a person


@dataclass(frozen=True)
class StagedFile:
    file_name: str
    sha256: str
    path: str
    file_rows: int


@dataclass(frozen=True)
class Rejection:
    reason: str
    audit: dict | None = None


class IncompleteDownload(OSError):
    """The server announced more bytes than it sent."""


TRANSFER_ERRORS = (
    urllib.error.URLError,
    ConnectionError,
    TimeoutError,
    http.client.IncompleteRead,
    IncompleteDownload,
)


def version_path(landing: str, file_name: str, sha256: str) -> str:
    name = file_name.removesuffix(".parquet")
    return f"{landing}/{name}/sha256_{sha256}/{file_name}"


def download_with_checksum(url: str, destination: Path, timeout: int = 300) -> tuple[int, str]:
    """Read the remote file once, checking for an incomplete transfer when size is known."""
    digest = hashlib.sha256()
    size = 0
    request = urllib.request.Request(url, headers={"User-Agent": "nyc-taxi-lakehouse/1.0"})
    with urllib.request.urlopen(request, timeout=timeout) as response, destination.open("wb") as output:
        expected = response.headers.get("Content-Length")
        while chunk := response.read(CHUNK_SIZE):
            digest.update(chunk)
            output.write(chunk)
            size += len(chunk)
    if expected is not None and size != int(expected):
        raise IncompleteDownload(f"Incomplete download from {url}: {size} of {expected} bytes")
    return size, digest.hexdigest()


def download_with_retries(url: str, destination: Path) -> tuple[int, str]:
    """Repeat a transfer that failed. The caller judges a complete file by its hash, only once.

    TLC answers 403 or 404 for a month it has not published, so those two are final."""
    for wait in RETRY_WAITS:
        try:
            return download_with_checksum(url, destination)
        except TRANSFER_ERRORS as error:
            if isinstance(error, urllib.error.HTTPError) and error.code not in BUSY:
                raise
            log.warning("Download of %s failed: %s. Trying again in %s s.", url, error, wait)
            sleep(wait)
    return download_with_checksum(url, destination)


def stage_file_version(entry: ManifestEntry, landing: str) -> StagedFile | Rejection:
    """Keep only verified Parquets that Bronze can read. Never replace a previous version.

    The pipeline registers a flow for every staged version, including superseded ones. An
    incompatible file would keep failing there even after the manifest is restored.

    A new version must also have every Bronze column. A version already in landing may lack one,
    and refusing it now would break its replay and its rollback.

    A rollback sets use_retained_copy in the manifest, because the source may no longer serve
    the earlier bytes. Every other entry is downloaded, which is how a source change is noticed."""
    if entry.approved and entry.use_retained_copy:
        return reuse_retained_version(entry, landing)
    tmp = Path(landing) / "_tmp" / f"{uuid.uuid4().hex}.part"
    tmp.parent.mkdir(parents=True, exist_ok=True)
    try:
        try:
            size, sha = download_with_retries(entry.url, tmp)
        except urllib.error.URLError as error:
            return Rejection(
                f"{entry.file_name}: missing batch: unavailable at the source ({entry.url}): {error}"
            )

        if not entry.approved or sha != entry.sha256 or entry.bytes not in (None, size):
            return _reject(entry, size, sha)

        destination = version_path(landing, entry.file_name, sha)
        stored = os.path.exists(destination)
        rows = readable_rows(entry, tmp, require_all_columns=not stored)
        if isinstance(rows, Rejection):
            return rows

        if stored:
            check_landing_hash(destination, sha)
        else:
            os.makedirs(os.path.dirname(destination), exist_ok=True)
            shutil.move(str(tmp), destination)
        return StagedFile(entry.file_name, sha, destination, rows)
    finally:
        tmp.unlink(missing_ok=True)


def reuse_retained_version(entry: ManifestEntry, landing: str) -> StagedFile | Rejection:
    """Verify a version that an earlier run stored, without contacting the source."""
    path = version_path(landing, entry.file_name, entry.sha256)
    if not os.path.exists(path):
        return Rejection(f"{entry.file_name}: no retained copy in landing for {entry.sha256}")
    check_landing_hash(path, entry.sha256)
    size = os.path.getsize(path)
    if entry.bytes not in (None, size):
        return Rejection(f"{entry.file_name}: retained copy has {size} bytes, approved {entry.bytes}")
    rows = readable_rows(entry, path)
    return rows if isinstance(rows, Rejection) else StagedFile(entry.file_name, entry.sha256, path, rows)


def readable_rows(
    entry: ManifestEntry, path: str | Path, *, require_all_columns: bool = False
) -> int | Rejection:
    """Read the Parquet footer once for both schema validation and the row count."""
    metadata = pq.read_metadata(path)
    schema = metadata.schema.to_arrow_schema()
    # Spark cannot read nanoseconds and reads INT96 as an instant. PyArrow reports both as ns.
    reasons = [
        f"unsupported type in {field.name}: {field.type}"
        for field in schema
        if pa.types.is_timestamp(field.type) and field.type.unit == "ns"
    ]
    try:
        # Clients before Spark 4.2 read timestamps without a time zone as TIMESTAMP by default.
        plan_bronze_casts(
            from_arrow_schema(schema, prefer_timestamp_ntz=True), require_all_columns=require_all_columns
        )
    except PublicationBlocked as error:
        reasons += error.reasons
    if reasons:
        return Rejection(f"{entry.file_name}: {'; '.join(reasons)}")
    return metadata.num_rows


def check_landing_hash(path: str, sha256: str) -> None:
    with open(path, "rb") as existing:
        if hashlib.file_digest(existing, "sha256").hexdigest() != sha256:
            raise OSError(f"Corrupted file in landing: {path}")


def stage_approved_files(spark: SparkSession, cfg: Config) -> list[StagedFile]:
    """Return the complete batch or fail before the first Bronze write."""
    manifest = {entry.file_name: entry for entry in load_manifest(cfg.manifest)}
    expected = cfg.expected_files()
    for outside in sorted(set(manifest) - set(expected)):
        log.warning("Ignoring manifest entry outside the window: %s", outside)

    staged, failures, audit = [], [], []
    try:
        for name in expected:
            if name not in manifest:
                failures.append(f"{name}: missing batch: not in the manifest")
                continue
            result = stage_file_version(manifest[name], cfg.landing)
            if isinstance(result, Rejection):
                failures.append(result.reason)
                if result.audit:
                    audit.append(result.audit)
            else:
                staged.append(result)
    finally:
        # A later I/O error must not erase evidence of earlier mismatches.
        if audit:
            record_rejections(spark, cfg.rejections, audit)
    if failures:
        raise PublicationBlocked(failures)
    return staged


def _reject(entry: ManifestEntry, size: int, sha: str) -> Rejection:
    if entry.approved:
        reason = f"received hash {sha} ({size} bytes) differs from approved {entry.sha256} ({entry.bytes} bytes)"
    else:
        reason = f"version with status '{entry.status}' in the manifest"
    return Rejection(
        f"{entry.file_name}: {reason}",
        {
            "file_name": entry.file_name,
            "url": entry.url,
            "expected_sha256": entry.sha256,
            "received_sha256": sha,
            "expected_bytes": entry.bytes,
            "received_bytes": size,
            "manifest_status": entry.status,
        },
    )


def record_rejections(spark: SparkSession, table: str, rejections: list[dict]) -> None:
    schema = (
        "file_name STRING, url STRING, expected_sha256 STRING, received_sha256 STRING, "
        "expected_bytes BIGINT, received_bytes BIGINT, manifest_status STRING"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ({schema}, detected_at TIMESTAMP) "
        "USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')"
    )
    (
        spark.createDataFrame(rejections, schema)
        .withColumn("detected_at", F.current_timestamp())
        .write.format("delta").mode("append")
        .saveAsTable(table)
    )

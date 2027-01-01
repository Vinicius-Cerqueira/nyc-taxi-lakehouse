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
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from time import sleep

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.pandas.types import from_arrow_schema

from sdp.config import Config, ManifestEntry, PublicationBlocked, load_manifest
from sdp.contracts import SourceContract, contract_for
from sdp.services import YELLOW, Service

log = logging.getLogger(__name__)
CHUNK_SIZE = 8 * 1024 * 1024
RETRY_WAITS = (5, 15, 45)  # Seconds before the second, third and fourth attempts
BUSY = {408, 425, 429, 500, 502, 503, 504}  # HTTP statuses that can clear up without a person
PARALLEL_FILES = 4  # TLC's server refuses long bursts of requests.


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


def contract_folder(landing: str, contract: SourceContract) -> str:
    """Each contract has its own folder, so one Auto Loader stream reads files of a single service and schema."""
    return f"{landing}/{contract.folder}"


def version_path(landing: str, file_name: str, sha256: str) -> str:
    folder = contract_folder(landing, contract_for(file_name))
    return f"{folder}/{file_name.removesuffix('.parquet')}/sha256_{sha256}/{file_name}"


def stored_versions(landing: Path, service: Service = YELLOW) -> set[tuple[str, str]]:
    """List every version of this service that landing keeps, including the ones that a later approval replaced."""
    paths = [path for contract in service.contracts for path in landing.glob(f"{contract.folder}/*/sha256_*/*.parquet")]
    return {(path.name, path.parent.name.removeprefix("sha256_")) for path in paths}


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

    TLC answers 403 for a month it has not published, so a missing file is final."""
    for wait in RETRY_WAITS:
        try:
            return download_with_checksum(url, destination)
        except TRANSFER_ERRORS as error:
            if isinstance(error, urllib.error.HTTPError) and error.code not in BUSY:
                raise
            log.warning("Download of %s failed: %s. Trying again in %s s.", url, error, wait)
            sleep(wait)
    return download_with_checksum(url, destination)


def served_etag(url: str) -> str | None:
    """Ask for the headers only. Without an answer, the download decides what is wrong."""
    request = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "nyc-taxi-lakehouse/1.0"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return (response.headers.get("ETag") or "").strip('"') or None
    except TRANSFER_ERRORS:
        return None


def stage_file_version(entry: ManifestEntry, landing: str) -> StagedFile | Rejection:
    """Keep only verified Parquets with the approved schema. Never replace a previous version.

    Auto Loader reads every file in the folder of a contract, including superseded versions. A file with
    another schema would keep failing there even after the manifest is restored.

    A rollback sets use_retained_copy in the manifest, because the source may no longer serve the earlier
    bytes. Any other file is downloaded, unless landing has the approved version and the source still serves
    the ETag that was approved with it. That is how a change at the source is noticed."""
    if entry.approved:
        stored = os.path.exists(version_path(landing, entry.file_name, entry.sha256))
        if entry.use_retained_copy or (stored and entry.etag and served_etag(entry.url) == entry.etag):
            return reuse_stored_version(entry, landing)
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

        rows = approved_rows(entry, tmp)
        if isinstance(rows, Rejection):
            return rows

        destination = version_path(landing, entry.file_name, sha)
        if os.path.exists(destination):
            check_landing_hash(destination, sha)
        else:
            os.makedirs(os.path.dirname(destination), exist_ok=True)
            shutil.move(str(tmp), destination)
        return StagedFile(entry.file_name, sha, destination, rows)
    finally:
        tmp.unlink(missing_ok=True)


def reuse_stored_version(entry: ManifestEntry, landing: str) -> StagedFile | Rejection:
    """Verify a version that an earlier run stored, without downloading it."""
    path = version_path(landing, entry.file_name, entry.sha256)
    if not os.path.exists(path):
        return Rejection(f"{entry.file_name}: no retained copy in landing for {entry.sha256}")
    check_landing_hash(path, entry.sha256)
    size = os.path.getsize(path)
    if entry.bytes not in (None, size):
        return Rejection(f"{entry.file_name}: retained copy has {size} bytes, approved {entry.bytes}")
    rows = approved_rows(entry, path)
    return rows if isinstance(rows, Rejection) else StagedFile(entry.file_name, entry.sha256, path, rows)


def approved_rows(entry: ManifestEntry, path: str | Path) -> int | Rejection:
    """Read the Parquet footer once, compare its schema with the contract and return the row count."""
    metadata = pq.read_metadata(path)
    schema = metadata.schema.to_arrow_schema()
    # Spark cannot read nanoseconds and reads INT96 as an instant. PyArrow reports both as ns.
    reasons = [
        f"unsupported type in {field.name}: {field.type}"
        for field in schema
        if pa.types.is_timestamp(field.type) and field.type.unit == "ns"
    ]
    # Clients before Spark 4.2 read timestamps without a time zone as TIMESTAMP by default.
    columns = from_arrow_schema(schema, prefer_timestamp_ntz=True).fields
    contract = contract_for(entry.file_name)
    reasons += contract.differences({c.name: c.dataType.simpleString().upper() for c in columns})
    if reasons:
        reasons.append(f"see the schema approved from {contract.first_month} on, in src/sdp/contracts.py")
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
        log.warning("Ignoring manifest entry outside the expected files: %s", outside)
    for contract in cfg.service.contracts:  # Auto Loader needs the folder even before its first file.
        os.makedirs(contract_folder(cfg.landing, contract), exist_ok=True)

    with ThreadPoolExecutor(PARALLEL_FILES) as pool:
        futures = [
            pool.submit(stage_file_version, manifest[name], cfg.landing)
            if name in manifest
            else pool.submit(Rejection, f"{name}: missing batch: not in the manifest")
            for name in expected
        ]
    errors = [error for future in futures if (error := future.exception())]
    results = [future.result() for future in futures if not future.exception()]
    rejections = [result for result in results if isinstance(result, Rejection)]
    # An I/O error in one file must not erase the evidence of a mismatch in another.
    if audit := [rejection.audit for rejection in rejections if rejection.audit]:
        record_rejections(spark, cfg.rejections, audit)
    if errors:
        raise errors[0]
    if rejections:
        raise PublicationBlocked([rejection.reason for rejection in rejections])
    return results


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

"""Match the approved manifest entries to the file versions staged in landing."""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass

from sdp.config import Config, ManifestEntry
from sdp.landing import version_path


@dataclass(frozen=True)
class ExpectedBatch:
    file_name: str
    sha256: str | None  # None when there is no approved manifest entry
    path: str | None  # Path of the approved version
    parquet_rows: int | None  # Footer row count, or None if the file is absent

    @property
    def directory(self) -> str | None:
        return os.path.dirname(self.path) if self.path else None


def expected_batches(cfg: Config, manifest: list[ManifestEntry]) -> list[ExpectedBatch]:
    """Match every expected input file to its approved version and local Parquet metadata."""
    import pyarrow.parquet as pq

    by_file = {e.file_name: e for e in manifest}
    batches = []
    for file_name in cfg.expected_files():
        entry = by_file.get(file_name)
        if entry is None or not entry.approved:
            batches.append(ExpectedBatch(file_name, None, None, None))
            continue
        path = version_path(cfg.landing, file_name, entry.sha256)
        rows = pq.ParquetFile(path).metadata.num_rows if os.path.exists(path) else None
        batches.append(ExpectedBatch(file_name, entry.sha256, path, rows))
    return batches


def approved_versions(batches: list[ExpectedBatch]) -> list[tuple[str, str]]:
    return [(batch.file_name, batch.sha256) for batch in batches if batch.sha256]


def staged_versions(cfg: Config) -> list[ExpectedBatch]:
    """List staged versions, including versions superseded by a later approval."""
    versions = []
    for file_name in cfg.expected_files():
        folder = os.path.dirname(os.path.dirname(version_path(cfg.landing, file_name, "")))
        if not os.path.isdir(folder):
            continue
        for name in sorted(os.listdir(folder)):
            sha = name.removeprefix("sha256_")
            path = version_path(cfg.landing, file_name, sha)
            if name.startswith("sha256_") and os.path.exists(path):
                versions.append(ExpectedBatch(file_name, sha, path, None))
    return versions


def flow_name(file_batch: ExpectedBatch) -> str:
    """Generate a stable flow name from the month, content hash and directory."""
    month = file_batch.file_name.removesuffix(".parquet").rsplit("_", 1)[-1].replace("-", "_")
    directory = hashlib.sha256(file_batch.directory.encode("utf-8")).hexdigest()[:8]
    return f"bronze_{month}_{file_batch.sha256[:12]}_{directory}"

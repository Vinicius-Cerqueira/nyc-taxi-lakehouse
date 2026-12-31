"""Load pipeline settings and the human-approved file manifest.

Only a reviewed manifest change can select a different SHA-256 for a source file."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

VALID_STATUSES = {"pending", "approved"}
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class PublicationBlocked(Exception):
    """Block publication and retain all reasons detected during this run."""

    def __init__(self, reasons: list[str]):
        self.reasons = list(reasons)
        super().__init__("Publication blocked:\n- " + "\n- ".join(self.reasons))


@dataclass(frozen=True)
class ManifestEntry:
    file_name: str
    url: str
    bytes: int | None
    sha256: str
    status: str
    use_retained_copy: bool = False  # Roll back to a version already in landing.

    @property
    def approved(self) -> bool:
        return self.status == "approved"


@dataclass(frozen=True)
class Config:
    manifest: str
    landing: str
    bronze: str
    silver: str
    gold: str
    gold_monthly: str
    publications: str
    rejections: str
    start: date
    end: date
    file_prefix: str = "yellow_tripdata_"
    min_passenger_coverage: float = 0.9  # The report warns about months below this share of trips.

    def __post_init__(self):
        if not 0 <= self.min_passenger_coverage <= 1:
            raise ValueError("min_passenger_coverage must be a share between 0 and 1.")
        if self.start.day != 1 or self.end.day != 1 or self.start >= self.end:
            raise ValueError("The window must start and end on the first day of a month, with start < end.")

    def months(self) -> list[str]:
        """Return pickup months in [start, end) as YYYY-MM strings."""
        months, year, month = [], self.start.year, self.start.month
        while date(year, month, 1) < self.end:
            months.append(f"{year:04d}-{month:02d}")
            year, month = (year + 1, 1) if month == 12 else (year, month + 1)
        return months

    def expected_files(self) -> list[str]:
        return [f"{self.file_prefix}{m}.parquet" for m in self.months()]

    @property
    def validation(self) -> str:
        """The pipeline publishes the validation view next to Silver."""
        return ".".join([*self.silver.split(".")[:-1], "batch_validation"])


def load_config(path: str | Path, root: str | Path | None = None, schema: str | None = None) -> Config:
    """Read the settings. Short table names and a relative landing belong to one catalog.schema.

    The bundle passes the schema of its target. The file has the default, and full names stay as they are."""
    path = Path(path)
    root = Path(root) if root else path.resolve().parent.parent
    data = json.loads(path.read_text(encoding="utf-8"))
    schema = schema or data.get("schema")
    tables = {
        key: name if "." in name or not schema else f"{schema}.{name}" for key, name in data["tables"].items()
    }
    landing = data["landing"]
    if schema and Path(landing).name == landing:  # A bare name is a Volume of the schema.
        landing = f"/Volumes/{schema.replace('.', '/')}/{landing}"
    manifest = Path(data["manifest"])
    return Config(
        manifest=str(manifest if manifest.is_absolute() else root / manifest),
        landing=landing,
        bronze=tables["bronze"],
        silver=tables["silver"],
        gold=tables["gold"],
        gold_monthly=tables["gold_monthly"],
        publications=tables["publications"],
        rejections=tables["rejections"],
        start=date.fromisoformat(data["window"]["start"]),
        end=date.fromisoformat(data["window"]["end"]),
        file_prefix=data.get("file_prefix", Config.file_prefix),
        min_passenger_coverage=data.get("min_passenger_coverage", Config.min_passenger_coverage),
    )


def load_manifest(path: str | Path) -> list[ManifestEntry]:
    """Reject malformed entries and repeated names or approved bytes before processing any files."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    entries, seen, approved = [], set(), {}
    for item in data["files"]:
        entry = ManifestEntry(
            file_name=item["file_name"],
            url=item["url"],
            bytes=item.get("bytes"),
            sha256=item["sha256"].lower(),
            status=item["status"],
            use_retained_copy=item.get("use_retained_copy", False),
        )
        if entry.file_name in seen:
            raise ValueError(f"Duplicate file in the manifest: {entry.file_name}")
        if not _SHA256.match(entry.sha256):
            raise ValueError(f"Invalid SHA-256 in the manifest for {entry.file_name}")
        if entry.status not in VALID_STATUSES:
            raise ValueError(f"Invalid status in the manifest for {entry.file_name}: {entry.status}")
        if not isinstance(entry.use_retained_copy, bool):
            raise ValueError(f"use_retained_copy must be true or false for {entry.file_name}")
        if entry.approved:
            other = approved.setdefault(entry.sha256, entry.file_name)
            if other != entry.file_name:
                raise ValueError(f"{entry.file_name} has the same SHA-256 as {other}")
        seen.add(entry.file_name)
        entries.append(entry)
    return entries


def approved_files(cfg: Config, manifest: list[ManifestEntry]) -> list[tuple[str, str]]:
    """Return the file name and hash of each approved version inside the window."""
    expected = set(cfg.expected_files())
    return [(e.file_name, e.sha256) for e in manifest if e.approved and e.file_name in expected]

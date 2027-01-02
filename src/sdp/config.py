"""Load pipeline settings and the human-approved file manifest.

Only a reviewed manifest change can select a different SHA-256 for a source file."""

from __future__ import annotations

import argparse
import json
import re
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path

from sdp.services import SERVICES, Service

VALID_STATUSES = {"pending", "approved"}
# Tables that only one of the services has
OPTIONAL_TABLES = ("gold", "gold_monthly", "published", "published_monthly", "approved_publications", "public")
OPTIONAL_TABLES += ("public_monthly", "known_gap_months", "service_months")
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
    rows: int | None = None
    etag: str | None = None  # Names the bytes at the source, so an unchanged file needs no download.
    use_retained_copy: bool = False  # Roll back to a version already in landing.

    @property
    def approved(self) -> bool:
        return self.status == "approved"


@dataclass(frozen=True)
class Config:
    manifest: str
    landing: str
    approvals: str
    replaced: str
    bronze: str
    silver: str
    publications: str
    rejections: str
    start: date  # Publish pickups from this day
    end: date  # until the day before this one.
    gold: str = ""  # Only the yellow service has public Gold tables.
    gold_monthly: str = ""
    published: str = ""  # Copies of both Gold tables, with the number of their publication
    published_monthly: str = ""
    approved_publications: str = ""
    public: str = ""  # The views that show the last approved publication
    public_monthly: str = ""
    known_gap_months: str = ""  # How many days of each month the source lost, for the public months
    service_months: str = ""  # The comparison of both services, published by the green job
    first_delivery: date | None = None  # An older file can hold the first trips of the window.
    known_gaps: str = ""  # Days that the files miss, and TLC's own trips per day. See sdp/gaps.py.
    indicators: str = ""
    file_prefix: str = "yellow_tripdata_"
    min_passenger_coverage: float = 0.9  # The report warns about months below this share of trips.
    max_charge_change: float = 0.25  # It also warns when an average charge moves more than this in one month,
    max_recorded_twice: float = 0.001  # and when more than this share of the records repeats a ride.

    def __post_init__(self):
        for name in ("min_passenger_coverage", "max_charge_change", "max_recorded_twice"):
            if not 0 <= getattr(self, name) <= 1:
                raise ValueError(f"{name} must be a share between 0 and 1.")
        if self.start.day != 1 or self.end.day != 1 or self.start >= self.end:
            raise ValueError("The window must start and end on the first day of a month, with start < end.")
        if self.first_delivery and (self.first_delivery.day != 1 or self.first_delivery > self.start):
            raise ValueError("first_delivery must be the first day of a month, up to the start of the window.")

    @property
    def service(self) -> Service:
        """The prefix of the files says which taxi service these settings are for."""
        for service in SERVICES.values():
            if service.file_prefix == self.file_prefix:
                return service
        raise ValueError(f"file_prefix {self.file_prefix!r} belongs to no known service")

    def months(self) -> list[str]:
        """Return the published pickup months in [start, end) as YYYY-MM strings."""
        return _months(self.start, self.end)

    def expected_files(self) -> list[str]:
        """Return the files to read. They can start before the published months."""
        return [f"{self.file_prefix}{m}.parquet" for m in _months(self.first_delivery or self.start, self.end)]

    @property
    def validation(self) -> str:
        """The pipeline publishes the validation view next to Silver."""
        return self._next_to_silver("batch_validation")

    @property
    def daily_volume(self) -> str:
        """The trips of each day are next to Silver too."""
        return self._next_to_silver("daily_volume")

    def _next_to_silver(self, name: str) -> str:
        return ".".join([*self.silver.split(".")[:-1], name])


def _months(start: date, end: date) -> list[str]:
    months, year, month = [], start.year, start.month
    while date(year, month, 1) < end:
        months.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return months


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

    def in_project(name: str) -> str:
        """Find a file of the settings from the root of the project. A full path stays as it is."""
        return str(root / data[name]) if data.get(name) else ""

    first_delivery = data["window"].get("first_delivery")
    return Config(
        manifest=in_project("manifest"),
        landing=landing,
        approvals=tables["approvals"],
        replaced=tables["replaced"],
        bronze=tables["bronze"],
        silver=tables["silver"],
        **{name: tables.get(name, "") for name in OPTIONAL_TABLES},
        publications=tables["publications"],
        rejections=tables["rejections"],
        start=date.fromisoformat(data["window"]["start"]),
        end=date.fromisoformat(data["window"]["end"]),
        first_delivery=date.fromisoformat(first_delivery) if first_delivery else None,
        known_gaps=in_project("known_gaps"),
        indicators=in_project("indicators"),
        file_prefix=data.get("file_prefix", Config.file_prefix),
        min_passenger_coverage=data.get("min_passenger_coverage", Config.min_passenger_coverage),
        max_charge_change=data.get("max_charge_change", Config.max_charge_change),
        max_recorded_twice=data.get("max_recorded_twice", Config.max_recorded_twice),
    )


def add_options(parser: argparse.ArgumentParser) -> None:
    """Add the options that every task of the job shares."""
    parser.add_argument("--root", required=True, help="folder of the deployed project")
    parser.add_argument("--config", default="config/sdp.json")
    parser.add_argument("--schema", help="catalog.schema of the target, instead of the one in the config")
    parser.add_argument("--until", help="last month to publish, as 2026-03. The default is the whole window.")
    parser.add_argument("--manifest", help="another manifest, for a recovery drill. Never in prod.")
    parser.add_argument("--target", default="", help="target of the bundle that runs the task")


def config_from(args: argparse.Namespace) -> Config:
    """Load the settings and apply the options of this run. An empty option changes nothing."""
    cfg = load_config(Path(args.root) / args.config, schema=args.schema)
    if args.until:
        last = date.fromisoformat(f"{args.until}-01")
        end = date(last.year + last.month // 12, last.month % 12 + 1, 1)
        if end > cfg.end:
            raise ValueError(f"--until {args.until} is after the configured window")
        cfg = replace(cfg, end=end)
    if args.manifest and args.target == "prod":
        raise ValueError("prod publishes only the reviewed manifest of the repository")
    return replace(cfg, manifest=args.manifest) if args.manifest else cfg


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
            rows=item.get("rows"),
            etag=item.get("etag"),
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
    """Return the file name and hash of each approved version that the pipeline should read."""
    expected = set(cfg.expected_files())
    return [(e.file_name, e.sha256) for e in manifest if e.approved and e.file_name in expected]

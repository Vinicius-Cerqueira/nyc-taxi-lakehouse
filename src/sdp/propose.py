"""Add new TLC files to the manifest for a review: python -m sdp.propose 2026-07 [--service green]

Every entry starts as pending. Staging refuses it until a person changes it to approved. A file whose
schema nobody has approved is not added. The message names what changed."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date
from pathlib import Path

from sdp.config import ManifestEntry, PublicationBlocked
from sdp.landing import Rejection, approved_rows, download_with_retries, served_etag
from sdp.services import SERVICES, YELLOW, Service

ROOT = Path(__file__).resolve().parents[2]
MANIFESTS = {"yellow": ROOT / "config/manifest.json", "green": ROOT / "config/green_manifest.json"}
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"


def write_manifest(path: Path, data: dict) -> None:
    """Keep one file per line, so a review shows one changed line for each changed file."""
    files = ",\n".join("    " + json.dumps(entry) for entry in sorted(data["files"], key=lambda f: f["file_name"]))
    description = json.dumps(data["description"])
    path.write_text(f'{{\n  "description": {description},\n  "files": [\n{files}\n  ]\n}}\n', encoding="utf-8")


def propose(month: str, cache: Path, service: Service = YELLOW) -> dict:
    """Describe the file that TLC serves now. Keep a copy in the cache."""
    name = f"{service.file_prefix}{month}.parquet"
    path, url = cache / name, f"{BASE_URL}/{name}"
    if not path.exists():
        cache.mkdir(parents=True, exist_ok=True)
        partial = path.with_suffix(".part")
        download_with_retries(url, partial)
        partial.rename(path)
    with path.open("rb") as content:
        sha256 = hashlib.file_digest(content, "sha256").hexdigest()
    size = path.stat().st_size
    rows = approved_rows(ManifestEntry(name, url, size, sha256, "pending"), path)
    if isinstance(rows, Rejection):
        raise PublicationBlocked([rows.reason])
    return {
        "file_name": name,
        "url": url,
        "bytes": size,
        "rows": rows,
        "sha256": sha256,
        "etag": served_etag(url),
        "status": "pending",
        "observed_on": str(date.today()),
    }


def unlisted_month(end: date, entries: list[ManifestEntry], service: Service = YELLOW) -> str | None:
    """Return the month after the published ones if TLC already serves its file and nobody has listed it."""
    month = f"{end:%Y-%m}"
    name = f"{service.file_prefix}{month}.parquet"
    listed = any(entry.file_name == name for entry in entries)
    return None if listed or served_etag(f"{BASE_URL}/{name}") is None else month


def months_between(first: str, last: str) -> list[str]:
    numbers = [int(month[:4]) * 12 + int(month[5:]) - 1 for month in (first, last)]
    return [str(date(n // 12, n % 12 + 1, 1))[:7] for n in range(numbers[0], numbers[1] + 1)]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first", help="first month, as 2026-07")
    parser.add_argument("last", nargs="?", help="last month, when there is more than one")
    parser.add_argument("--service", choices=SERVICES, default="yellow")
    parser.add_argument("--manifest", type=Path, help="instead of the manifest of the service")
    parser.add_argument("--cache", type=Path, default=ROOT / "data")
    args = parser.parse_args(argv)
    service, manifest = SERVICES[args.service], args.manifest or MANIFESTS[args.service]
    data = json.loads(manifest.read_text(encoding="utf-8"))
    known = {entry["file_name"] for entry in data["files"]}
    for month in months_between(args.first, args.last or args.first):
        if f"{service.file_prefix}{month}.parquet" in known:
            print(f"{month}: already in the manifest")
            continue
        entry = propose(month, args.cache, service)
        data["files"].append(entry)
        write_manifest(manifest, data)
        print(f"{month}: {entry['rows']:,} rows, {entry['bytes']:,} bytes, sha256 {entry['sha256'][:12]}, pending")


if __name__ == "__main__":
    main()

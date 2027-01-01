"""Prepare a recovery drill: python -m validation.drill <folder> --seen-as /Volumes/<catalog>/<schema>/results/drill

Copy the April 2023 file with one charge changed, and write a manifest that approves the copy. A run of the job
with that manifest is a correction. The next run without it is the rollback.

The changed trip began on March 31, so the correction has to move March and leave April alone. The copy is not
TLC data. It never enters config/manifest.json."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from sdp.propose import write_manifest

ROOT = Path(__file__).resolve().parents[1]
NAME = "yellow_tripdata_2023-04.parquet"
DIFFERENCE = 2.0  # US dollars


def change_one_march_trip(source: Path, target: Path) -> dict:
    """Add US$ 2 to the last March pickup of the April file and describe it."""
    table = pq.read_table(source)
    pickups = table["tpep_pickup_datetime"]
    march = pc.and_(
        pc.greater_equal(pickups, pa.scalar(datetime(2023, 3, 1), pickups.type)),
        pc.less(pickups, pa.scalar(datetime(2023, 4, 1), pickups.type)),
    )
    last = pc.max(pickups.filter(march))
    row = pc.index(pickups, last).as_py()
    charges = table["total_amount"].to_pylist()
    before = charges[row]
    charges[row] = before + DIFFERENCE
    position = table.column_names.index("total_amount")
    pq.write_table(table.set_column(position, "total_amount", pa.array(charges, pa.float64())), target)
    return {"pickup": str(last.as_py()), "before": before, "after": charges[row]}


def drill_manifest(manifest: dict, copy: Path, seen_as: str) -> dict:
    """Approve the copy instead of the April file. Nothing else changes."""
    content = copy.read_bytes()
    changed = {
        "url": f"file://{seen_as}/{copy.name}",
        "bytes": len(content),
        "sha256": hashlib.sha256(content).hexdigest(),
        "etag": None,
    }
    files = [entry | changed if entry["file_name"] == copy.name else entry for entry in manifest["files"]]
    return {"description": "Recovery drill with an altered copy of April 2023. Never approve it.", "files": files}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="where to write the copy and its manifest")
    parser.add_argument("--seen-as", required=True, help="the same folder as the job will see it")
    args = parser.parse_args(argv)
    args.folder.mkdir(parents=True, exist_ok=True)
    trip = change_one_march_trip(ROOT / "data" / NAME, args.folder / NAME)
    manifest = json.loads((ROOT / "config/manifest.json").read_text(encoding="utf-8"))
    write_manifest(args.folder / "manifest.json", drill_manifest(manifest, args.folder / NAME, args.seen_as))
    print(f"Changed the trip of {trip['pickup']} from US$ {trip['before']:.2f} to US$ {trip['after']:.2f}.")


if __name__ == "__main__":
    main()

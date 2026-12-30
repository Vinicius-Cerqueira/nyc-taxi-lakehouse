"""Reproduce one Midtown Center sample offline with python -m analysis.midtown."""

import argparse
import hashlib
import os
from dataclasses import dataclass
from datetime import date
from itertools import zip_longest
from pathlib import Path

import duckdb

from validation.acceptance import REFERENCE_VERSIONS

ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Sample:
    directory: Path
    start: date
    end: date
    versions: dict[str, str]


REFERENCE = Sample(ROOT / "data", date(2023, 1, 1), date(2023, 6, 1), REFERENCE_VERSIONS)
# These are local research inputs only. They have no approval status in the pipeline.
PILOT = Sample(
    ROOT / "artifacts/schema-pilot",
    date(2024, 12, 1),
    date(2025, 2, 1),
    {
        "yellow_tripdata_2024-12.parquet": "41ebf7db80bebde60c58e5143c14cdf38ad04a0f3e3ff44215b3e240d55f6c78",
        "yellow_tripdata_2025-01.parquet": "9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a",
    },
)
# The zone and the windows were already fixed when these two files were first counted.
RECENT = Sample(
    ROOT / "artifacts/midtown-2026",
    date(2026, 5, 1),
    date(2026, 7, 1),
    {
        "yellow_tripdata_2026-05.parquet": "9aa5a1609e2bf07d9051b7d530de05b1019e12a560ecb2c59c137c8b3a8b6750",
        "yellow_tripdata_2026-06.parquet": "f340c62a18885c56176433c9db28e97d0a8a14e6e49869276ad8afb20ebf088b",
    },
)


def analyze(db: duckdb.DuckDBPyConnection, sample: Sample) -> None:
    """Use a fresh connection per sample. Never infer coverage from observed trips."""
    db.execute(
        "CREATE TEMP TABLE calendar AS SELECT d::DATE AS day FROM range(?, ?, INTERVAL 1 DAY) AS t(d)",
        [sample.start, sample.end],
    )
    expected = db.execute("SELECT DISTINCT strftime(day, 'yellow_tripdata_%Y-%m.parquet') FROM calendar")
    names = {row[0] for row in expected.fetchall()}
    if not names or names != sample.versions.keys():
        raise ValueError(f"Files do not match the calendar: {sorted(names ^ sample.versions.keys())}")

    files = {}
    seen = {}
    for name, digest in sample.versions.items():
        if digest in seen:
            raise ValueError(f"{name} has the same SHA-256 as {seen[digest]}")
        seen[digest] = name
        path = sample.directory / name
        if not path.is_file():
            raise FileNotFoundError(f"Incomplete sample: {name}")
        with path.open("rb") as source:
            files[path] = (os.fstat(source.fileno()), digest)
            actual = hashlib.file_digest(source, "sha256").hexdigest()
        if actual != digest:
            raise ValueError(f"{name}: expected SHA-256 {digest}, found {actual}")

    db.read_parquet([str(path) for path in files], union_by_name=True).create_view("trips")
    db.execute(Path(__file__).with_suffix(".sql").read_text(encoding="utf-8"))
    check_daily(db)
    # Both queries can agree on a replacement made after hashing. Detect ordinary cache updates.
    for path, (before, digest) in files.items():
        after = path.stat()
        same_inode = before.st_ino != 0 and os.path.samestat(before, after)
        if not same_inode or before.st_size != after.st_size or before.st_mtime_ns != after.st_mtime_ns:
            if before.st_ino == 0 and before.st_size == after.st_size and before.st_mtime_ns == after.st_mtime_ns:
                with path.open("rb") as source:
                    if hashlib.file_digest(source, "sha256").hexdigest() == digest:
                        continue
            raise ValueError(f"{path.name} changed during analysis. Retry with a stable cache.")


def check_daily(db: duckdb.DuckDBPyConnection) -> None:
    """Compare all four counts, including NULLs. Equal net balances can hide errors."""
    actual = db.execute("""
        SELECT day, am_pickups, am_dropoffs, pm_pickups, pm_dropoffs, am, pm, reversal
        FROM daily WHERE scenario = 'base' ORDER BY day
    """).fetchall()
    expected = db.execute("""
        SELECT *, am_pickups - am_dropoffs, pm_pickups - pm_dropoffs,
               CASE WHEN am_pickups IS NOT NULL AND pm_pickups IS NOT NULL
                    THEN am_pickups < am_dropoffs AND pm_pickups > pm_dropoffs END
        FROM recount ORDER BY day
    """).fetchall()
    for observed, recounted in zip_longest(actual, expected):
        if observed != recounted:
            raise ValueError(f"Daily mismatch: {observed} vs independent count {recounted}")


def show(result: duckdb.DuckDBPyRelation) -> None:
    rows = result.fetchall()
    if not rows:
        print("None")
        return
    print(*result.columns, sep="\t")
    for row in rows:
        print(*("NULL" if value is None else value for value in row), sep="\t")


def main(argv: list[str] | None = None) -> None:
    samples = {"reference": REFERENCE, "pilot": PILOT, "recent": RECENT}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sample", choices=samples, nargs="?", default="reference")
    parser.add_argument("--daily", action="store_true", help="Show all base dates and component counts")
    args = parser.parse_args(argv)
    sample = samples[args.sample]
    with duckdb.connect() as db:
        analyze(db, sample)
        print(f"{args.sample} [{sample.start}, {sample.end}) | DuckDB {duckdb.__version__}")
        for name, digest in sample.versions.items():
            print(name, digest)
        print("Base case matches the independent recount.")
        summary = db.sql("""
            SELECT scenario, coalesce(month, 'all') AS period,
                   IF(weekday, 'Mon-Fri', 'Sat-Sun') AS days, dates, paired, reversals,
                   changed_dates, median_am, median_pm
            FROM summary WHERE month IS NULL OR scenario = 'base'
            ORDER BY scenario, month NULLS FIRST, weekday DESC
        """)
        show(summary)
        print("Daily counts" if args.daily else "Weekday exceptions")
        dates = db.sql(
            """
            SELECT day, am_pickups, am_dropoffs, pm_pickups, pm_dropoffs, am, pm, reversal
            FROM daily WHERE scenario = 'base' AND (? OR (weekday AND reversal IS NOT TRUE))
            ORDER BY day
        """,
            params=[args.daily],
        )
        show(dates)
        gaps = db.sql("SELECT day, scenario FROM daily WHERE reversal IS NULL ORDER BY 1, 2").fetchall()
        if gaps:
            raise SystemExit(f"Inconclusive: missing window coverage for {gaps}")


if __name__ == "__main__":
    main()

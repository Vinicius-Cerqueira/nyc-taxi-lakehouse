"""Count Flex Fare trips in the public files with python -m analysis.app_trips.

DuckDB reads only the columns it needs over HTTP. Nothing is saved. This checks the lakehouse from outside:
it shares no code with the pipeline and counts each trip in the month of its file."""

import argparse
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal
from itertools import batched
from pathlib import Path
from urllib.request import Request, urlopen

import duckdb

from analysis.report import change, format_decimal, load_queries, markdown, percentage, round_half_up
from sdp.config import load_manifest

PAGE = Path(__file__).with_suffix(".md")
QUERIES = load_queries(Path(__file__).with_suffix(".sql"))
# TLC's server started to refuse requests after about 250 in five minutes.
BATCH = 15  # Files
PAUSE = 300  # Seconds
# request_source codes in TLC's yellow taxi and high-volume dictionaries. See app_trips.md.
SOURCES = {
    "HV0003": "Uber",
    "A": "Company's own app",
    "EH0004": "Another e-hail company",
    "CC": "Call center",
    None: "Not recorded",
}


@dataclass(frozen=True)
class PublicFile:
    month: str
    url: str
    rows: int
    bytes: int
    etag: str


# The versions approved for the lakehouse, without the file that only brings late trips to January 2023.
FILES = tuple(
    PublicFile(entry.file_name[-15:-8], entry.url, entry.rows, entry.bytes, entry.etag)
    for entry in load_manifest(Path(__file__).parents[1] / "config/manifest.json")
    if entry.file_name >= "yellow_tripdata_2023-01"
)


def served_version(file: PublicFile) -> tuple[str, int]:
    """Ask for the headers only."""
    with urlopen(Request(file.url, method="HEAD"), timeout=30) as response:
        return response.headers["ETag"].strip('"'), int(response.headers["Content-Length"])


def check_versions(files: Sequence[PublicFile]) -> None:
    """A partial read cannot prove a SHA-256. Compare the version that the server announces."""
    with ThreadPoolExecutor(max_workers=4) as pool:
        served = list(pool.map(served_version, files))
    changed = [
        f"{file.month}: pinned {file.etag} with {file.bytes:,} bytes, now {etag} with {size:,} bytes"
        for file, (etag, size) in zip(files, served, strict=True)
        if (etag, size) != (file.etag, file.bytes)
    ]
    if changed:
        raise ValueError(
            "TLC republished pinned files. The published counts may not hold. " + "; ".join(changed)
        )


def connect() -> duckdb.DuckDBPyConnection:
    """Keep few requests in flight and retry after 1, 4 and 16 seconds."""
    db = duckdb.connect(config={"threads": 4})
    db.execute("SET http_retry_wait_ms = 1000")
    return db


def select(db: duckdb.DuckDBPyConnection, files: Sequence[PublicFile]) -> None:
    urls = [file.url for file in files]
    db.read_parquet(urls, union_by_name=True, filename=True).create_view("trips", replace=True)


def count_months(db: duckdb.DuckDBPyConnection, files: Sequence[PublicFile]) -> None:
    select(db, files)
    db.execute(QUERIES["months"])
    read = dict(db.sql("SELECT month, trips FROM months").fetchall())
    wrong = [
        f"{f.month}: pinned {f.rows:,} rows, read {read.get(f.month, 0):,}"
        for f in files
        if read.get(f.month) != f.rows
    ]
    if wrong:
        raise ValueError("Row counts differ from the pinned files. " + "; ".join(wrong))
    months = db.sql("SELECT list(month ORDER BY month) FROM months WHERE contradictions > 0").fetchone()[0]
    if months:
        raise ValueError(f"passenger_count is no longer missing on exactly the Flex Fare trips in {months}")


def study_june(db: duckdb.DuckDBPyConnection, file: PublicFile) -> None:
    select(db, [file])
    db.execute(QUERIES["june"])
    others = db.sql("SELECT sum(others) FROM request_sources WHERE source IS NOT NULL").fetchone()[0]
    if others:
        raise ValueError(f"request_source is filled in on {others:,} trip(s) outside Flex Fare")


def study_rows(db: duckdb.DuckDBPyConnection, files: Sequence[PublicFile]) -> None:
    for file in files:
        select(db, [file])
        db.execute(QUERIES["row_checks"])


def first_half_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("SELECT year, trips, flex_fare, others, with_passengers FROM first_halves ORDER BY year").fetchall()
    first, last = rows[0], rows[-1]
    growth = format_decimal(round_half_up(Decimal(last[2]) / first[2], 1), 1)
    return markdown(
        ["January–June", "All trips", "Flex Fare", "Share", "Outside Flex Fare", "With a passenger count"],
        [
            *(
                (year, trips, flex, percentage(flex, trips, 1), others, counted)
                for year, trips, flex, others, counted in rows
            ),
            (
                f"**{first[0]} to {last[0]}**",
                f"**{change(first[1], last[1])}**",
                f"**{growth}x**",
                "",
                f"**{change(first[3], last[3])}**",
                f"**{change(first[4], last[4])}**",
            ),
        ],
    )


def month_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("SELECT month, trips, flex_fare, others, with_passengers FROM months ORDER BY month")
    return markdown(
        ["File", "All trips", "Flex Fare", "Share", "Outside Flex Fare"]
        + ["With a passenger count", "Passenger coverage"],
        [
            (month, trips, flex, percentage(flex, trips, 1), others, counted, percentage(counted, trips, 1))
            for month, trips, flex, others, counted in rows.fetchall()
        ],
    )


def source_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("SELECT source, trips, sum(trips) OVER () FROM request_sources ORDER BY trips DESC")
    return markdown(
        ["`request_source`", "Meaning", "Flex Fare trips", "Share"],
        [
            (source or "empty", SOURCES.get(source, "Unknown code"), trips, percentage(trips, total, 1))
            for source, trips, total in rows.fetchall()
        ],
        text_columns=2,
    )


def look_alike_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    flex = db.sql("SELECT sum(trips) FROM request_sources").fetchone()[0]
    rows = []
    for shift, pickup, both in db.sql("FROM look_alikes ORDER BY abs(shift), shift").fetchall():
        clock = f"{abs(shift)} minutes {'later' if shift > 0 else 'earlier'}" if shift else "As recorded"
        rows.append((clock, pickup, percentage(pickup, flex), both, percentage(both, flex)))
    return markdown(
        [
            "Flex Fare clock",
            "Same zones, distance and pickup time",
            "Share",
            "Same drop-off time too",
            "Share",
        ],
        rows,
    )


def row_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    db.execute(QUERIES["rows_left"])
    rows = db.sql("FROM rows_left ORDER BY year").fetchall()
    first, last = rows[0], rows[-1]
    changes = [f"**{change(first[column], last[column])}**" for column in (5, 6)]
    return markdown(
        ["First half", "Flex Fare refunds", "Other refunds", "Flex Fare repeats", "Other repeats"]
        + ["All trips left", "Left outside Flex Fare"],
        [*rows, (f"**{first[0]} to {last[0]}**", "", "", "", "", *changes)],
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all", action="store_true", help="count all 42 months (11 minutes, two pauses)")
    parser.add_argument("--rows", action="store_true", help="look for refunds and repeated rows (620 MB)")
    args = parser.parse_args(argv)
    compared = [file for file in FILES if file.month[:4] in ("2023", "2026") and file.month[5:] <= "06"]
    others = [file for file in FILES if file not in compared] if args.all else []
    try:
        with connect() as db:
            check_versions(compared)
            count_months(db, compared)
            study_june(db, compared[-1])
            for batch in batched(others, BATCH):
                time.sleep(PAUSE)
                check_versions(batch)
                count_months(db, batch)
            tables = [first_half_table(db), source_table(db), look_alike_table(db), month_table(db)]
            if args.rows:
                study_rows(db, compared)
                tables.append(row_table(db))
    except (OSError, duckdb.IOException) as error:
        raise SystemExit(
            "TLC's server refused or dropped a request. It does this after many requests in a short time. "
            f"Wait a few minutes and run again.\n{error}"
        ) from error

    print(f"{len(compared) + len(others)} files read over HTTP with DuckDB {duckdb.__version__}")
    for table in tables:
        print("", *table, sep="\n")
    published = PAGE.read_text(encoding="utf-8").splitlines()
    different = [line for table in tables for line in table if line not in published]
    if different:
        raise SystemExit("\n".join([f"\nThese lines are not on the page {PAGE.name}:", *different]))
    print(f"\nEvery line matches {PAGE.name}.")


if __name__ == "__main__":
    main()

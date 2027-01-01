"""Count Flex Fare trips in the public files with python -m analysis.app_trips.

DuckDB reads only the columns it needs over HTTP, and nothing is saved. --all counts every month from the files
in data/. This checks the lakehouse from outside: it shares no code with the pipeline and counts each trip in
the month of its file."""

import argparse
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
from urllib.request import Request, urlopen

import duckdb

from analysis.report import (
    change,
    format_decimal,
    load_queries,
    markdown,
    months_from_january,
    percentage,
    round_half_up,
)
from analysis.reproduce import local_file
from sdp.config import load_manifest
from sdp.contracts import CONTRACTS

PAGE = Path(__file__).with_suffix(".md")
QUERIES = load_queries(Path(__file__).with_suffix(".sql"))
FIRST_WITH_SOURCE = next(c.first_month for c in CONTRACTS if "request_source" in c.columns)
# request_source codes in TLC's yellow taxi and high-volume dictionaries. See app_trips.md.
SOURCES = {
    "HV0003": "Uber",
    "HV0005": "Lyft",
    "A": "Company's own app",
    "EH0004": "Another e-hail company",
    "EH0010": "Another e-hail company",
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


ROOT = Path(__file__).parents[1]
# The versions approved for the lakehouse, without the file that only brings early trips of January 2023.
APPROVED = {
    entry.file_name[-15:-8]: entry
    for entry in load_manifest(ROOT / "config/manifest.json")
    if entry.file_name >= "yellow_tripdata_2023-01"
}
FILES = tuple(PublicFile(month, e.url, e.rows, e.bytes, e.etag) for month, e in APPROVED.items())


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


def from_cache(files: Sequence[PublicFile]) -> list[PublicFile]:
    """Use the copies of python -m analysis.reproduce. It checks their SHA-256 and downloads what is missing."""
    cache = ROOT / "data"
    cache.mkdir(exist_ok=True)
    return [replace(file, url=local_file(APPROVED[file.month], cache).as_posix()) for file in files]


def connect() -> duckdb.DuckDBPyConnection:
    """Keep few requests in flight and retry after 1, 4 and 16 seconds."""
    db = duckdb.connect(config={"threads": 4})
    db.execute("SET http_retry_wait_ms = 1000")
    return db


def select(db: duckdb.DuckDBPyConnection, files: Sequence[PublicFile]) -> None:
    trips = db.read_parquet([file.url for file in files], union_by_name=True, filename=True)
    if "request_source" not in trips.columns:
        trips = trips.project("*, NULL::VARCHAR AS request_source")
    trips.create_view("trips", replace=True)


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


def study_rides(db: duckdb.DuckDBPyConnection, files: Sequence[PublicFile]) -> None:
    """Look for rides with two records in each file, and for near copies in the last one."""
    others = db.sql("SELECT sum(others) FROM senders WHERE source IS NOT NULL").fetchone()[0]
    if others:
        raise ValueError(f"request_source is filled in on {others:,} trip(s) outside Flex Fare")
    for file in files:
        select(db, [file])
        db.execute(f"SET VARIABLE month = '{file.month}'")
        db.execute(QUERIES["rides"])
    db.execute(QUERIES["look_alikes"])


def study_rows(db: duckdb.DuckDBPyConnection, files: Sequence[PublicFile]) -> None:
    for file in files:
        select(db, [file])
        db.execute(QUERIES["row_checks"])


def year_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("SELECT year, trips, flex_fare, others, with_passengers FROM same_months ORDER BY year").fetchall()
    first, last = rows[0], rows[-1]
    growth = format_decimal(round_half_up(Decimal(last[2]) / first[2], 1), 1)
    period = months_from_january(db.sql("SELECT max(month) FROM months").fetchone()[0])
    return markdown(
        [period, "All trips", "Flex Fare", "Share", "Outside Flex Fare", "With a passenger count"],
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
    """One column per month, and the largest senders of the last one first."""
    sent = db.execute("SELECT month, source, flex_fare FROM senders WHERE month >= ?", [FIRST_WITH_SOURCE]).fetchall()
    counts = {(month, source): trips for month, source, trips in sent}
    months = sorted({month for month, _ in counts})
    total = sum(trips for (month, _), trips in counts.items() if month == months[-1])
    rows = [[source, *(counts.get((month, source), 0) for month in months)] for source in {s for _, s in counts}]
    rows.sort(key=lambda row: (-row[-1], str(row[0])))
    return markdown(
        ["`request_source`", "Meaning", *months, f"Share in {months[-1]}"],
        [
            (source or "empty", SOURCES.get(source, "Unknown code"), *trips, percentage(trips[-1], total, 1))
            for source, *trips in rows
        ],
        text_columns=2,
    )


def twice_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("""
        SELECT month, rides, flex_fare, trips FROM recorded_twice JOIN months USING (month) ORDER BY month
    """).fetchall()
    return markdown(
        ["File", "Flex Fare rides with a second record", "Share of Flex Fare", "Share of all records"],
        [(month, rides, percentage(rides, flex, 1), percentage(rides, trips, 1)) for month, rides, flex, trips in rows],
    )


def look_alike_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    flex = db.sql("SELECT count(*) FROM rides WHERE flex_fare").fetchone()[0]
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
    changes = [f"**{change(first[column], last[column])}**" for column in (6, 7)]
    return markdown(
        ["Year", "Flex Fare refunds", "Other refunds", "Flex Fare repeats", "Other repeats", "Second records"]
        + ["All rides left", "Left outside Flex Fare"],
        [*rows, (f"**{first[0]} to {last[0]}**", "", "", "", "", "", *changes)],
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all", action="store_true", help="count every month, from the files in data/ (2.9 GB)")
    args = parser.parse_args(argv)
    first, last = FILES[0].month[:4], FILES[-1].month
    with_source = {file.month for file in FILES if file.month >= FIRST_WITH_SOURCE}
    compared = {file.month for file in FILES if file.month[:4] in (first, last[:4]) and file.month[5:] <= last[5:]}
    # TLC's server refuses requests for some minutes after about 250 in a row. Over HTTP, read the months that
    # say who sent the requests, and the last month in the first year.
    files = [file for file in FILES if args.all or file.month in with_source | {first + last[4:]}]
    try:
        with connect() as db:
            if args.all:
                files = from_cache(files)
            else:
                check_versions(files)
            count_months(db, files)
            study_rides(db, [file for file in files if file.month in (with_source if args.all else {last})])
            tables = [source_table(db), twice_table(db), look_alike_table(db), month_table(db)]
            if args.all:
                study_rows(db, [file for file in files if file.month in compared])
                tables += [year_table(db), row_table(db)]
    except (OSError, duckdb.IOException) as error:
        raise SystemExit(
            "TLC's server refused or dropped a request. It does this after many requests in a short time. "
            f"Wait a few minutes and run again.\n{error}"
        ) from error

    print(f"{len(files)} files read {'from data/' if args.all else 'over HTTP'} with DuckDB {duckdb.__version__}")
    for table in tables:
        print("", *table, sep="\n")
    published = PAGE.read_text(encoding="utf-8").splitlines()
    different = [line for table in tables for line in table if line not in published]
    if different:
        raise SystemExit("\n".join([f"\nThese lines are not on the page {PAGE.name}:", *different]))
    print(f"\nEvery line matches {PAGE.name}.")


if __name__ == "__main__":
    main()

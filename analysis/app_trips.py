"""Count app-requested trips in the public files with python -m analysis.app_trips.

DuckDB reads only the columns it needs over HTTP. Nothing is saved."""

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

from analysis.report import format_decimal, load_queries, percentage, round_half_up

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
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
    rows: int
    bytes: int
    etag: str

    @property
    def url(self) -> str:
        return f"{BASE_URL}/yellow_tripdata_{self.month}.parquet"


# Research inputs only. None of these pins approves a file for the pipeline.
FILES = (
    PublicFile("2023-01", 3066766, 47673370, "c1744317232f0b94f424e50e381189b5-3"),
    PublicFile("2023-02", 2913955, 47748012, "cc5e7e18ef48fa1a92214995762c11cb-3"),
    PublicFile("2023-03", 3403766, 56127762, "65e0f2cce54e069c191a8b273d98aa7d-4"),
    PublicFile("2023-04", 3288250, 54222699, "c2b6e702f0c2a5101686c5fc7cb3552f-4"),
    PublicFile("2023-05", 3513649, 58654627, "332e1b9e06438e71d5647a88a4c850ef-4"),
    PublicFile("2023-06", 3307234, 54999465, "12dd05ef3f0fd2b3bec5e4e367ed29e6-4"),
    PublicFile("2023-07", 2907108, 48361828, "0760939cdf0420e38bdf1a79fca850c8-3"),
    PublicFile("2023-08", 2824209, 48152353, "62c2d12c1ea3287202c04398bddbc3bb-3"),
    PublicFile("2023-09", 2846722, 47895515, "3ca7fcd32fd4acbf6e4c17e6c70fa30c-3"),
    PublicFile("2023-10", 3522285, 59009059, "19546cf551b48e08c2a476ec49365ec8-4"),
    PublicFile("2023-11", 3339715, 56094653, "0b64f83933047d8572df0bbc005dc0d5-4"),
    PublicFile("2023-12", 3376567, 56804275, "3e6ebc07f0ca52821a58f00785065b15-4"),
    PublicFile("2024-01", 2964624, 49961641, "d6ebae95a45f284994e283e2df97c06f-3"),
    PublicFile("2024-02", 3007526, 50349284, "7337741e6032c0652369749781534e79-3"),
    PublicFile("2024-03", 3582628, 60078280, "7a8994a37b02c8200aac7bcf9c3a2c69-4"),
    PublicFile("2024-04", 3514289, 59133625, "e67ba6e0a21daa942fb9c10aafa2a354-4"),
    PublicFile("2024-05", 3723833, 62553128, "e7dbcee49593af9a20818857f421e7be-4"),
    PublicFile("2024-06", 3539193, 59859922, "247a4df111330ea3b9d909854f8c72bc-4"),
    PublicFile("2024-07", 3076903, 52299432, "56fcd589e51d2a8919047175e973f240-4"),
    PublicFile("2024-08", 2979183, 51067350, "067a7eaf85df072942b9c62b9ae97b8f-3"),
    PublicFile("2024-09", 3633030, 61170186, "064399d34a57ef1d0b0b2a7d7c45bc43-4"),
    PublicFile("2024-10", 3833771, 64346071, "9fd448f7f073698d04344137417ce731-4"),
    PublicFile("2024-11", 3646369, 60658709, "b2fc70ec04da5a1f8b6db3f987b4e3b9-4"),
    PublicFile("2024-12", 3668371, 61524085, "485c9d3e08117991f3d9788c016798b4-4"),
    PublicFile("2025-01", 3475226, 59158238, "3f99a46606c0c7e76a386f81167d8e15-12"),
    PublicFile("2025-02", 3577543, 60343086, "d19a36ff5f2728d5fb856785ff055bda-12"),
    PublicFile("2025-03", 4145257, 69964745, "5a7b279b75549fe3c5270e995a5b8c02-14"),
    PublicFile("2025-04", 3970553, 67352824, "6cb85e58a1a6db7ef4610209de63c7ff-13"),
    PublicFile("2025-05", 4591845, 77837865, "82ed0af5930f3035156cb5f8cb248725-15"),
    PublicFile("2025-06", 4322960, 73542954, "fc94b9119612348a42e0887bb449b155-15"),
    PublicFile("2025-07", 3898963, 66943728, "16edd40595f73ceb5035197d0e652dbc-13"),
    PublicFile("2025-08", 3574091, 62293743, "7e65c5d9df82665d81d51f84f1e62011-12"),
    PublicFile("2025-09", 4251015, 72432945, "59e6ee2cf1cdaf10a4a380b13229c493-14"),
    PublicFile("2025-10", 4428699, 75267589, "3bdef91e79578e57e911fccdd8e00e24-15"),
    PublicFile("2025-11", 4181444, 71134255, "53a8054ab5bedeacf3da3cd159338e2e-14"),
    PublicFile("2025-12", 4305006, 73701327, "2c31ea7afe9bc1a94e01fd0833a06490-15"),
    PublicFile("2026-01", 3724889, 64165080, "715f1a37bbf83f6ec7b8d21038e8dc22-13"),
    PublicFile("2026-02", 3399866, 58683353, "41497120d17df99f437634b60f5b9d75-12"),
    PublicFile("2026-03", 3952451, 67891249, "7c9bd1bcac249e15858f8b1731c2039c-4"),
    PublicFile("2026-04", 3831240, 64818115, "39887281adfc4e33d959ff78c7cab632-4"),
    PublicFile("2026-05", 4090836, 69699174, "88babcd4eea8fabf135efb5b2b8cfc5c-5"),
    PublicFile("2026-06", 3837248, 65465637, "91b7716b26443cce54f6225273edf8e8-4"),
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


def change(before: int, after: int) -> str:
    percent = round_half_up((Decimal(after) / before - 1) * 100, 1)
    return f"**{percent:+}%**".replace("-", "−")


def markdown(header: list[str], rows: list[tuple], text_columns: int = 1) -> list[str]:
    align = ["---"] * text_columns + ["---:"] * (len(header) - text_columns)
    cells = (
        [f"{cell:,}" if isinstance(cell, int) else cell for cell in row] for row in (header, align, *rows)
    )
    return ["|" + "|".join(f" {cell} " if cell else " " for cell in row) + "|" for row in cells]


def first_half_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("SELECT year, trips, flex_fare, others FROM first_halves ORDER BY year").fetchall()
    (first, *before), (last, *after) = rows[0], rows[-1]
    growth = format_decimal(round_half_up(Decimal(after[1]) / before[1], 1), 1)
    return markdown(
        ["January–June", "All trips", "Flex Fare", "Share", "Other trips"],
        [
            *((year, trips, flex, percentage(flex, trips, 1), others) for year, trips, flex, others in rows),
            (
                f"**{first} to {last}**",
                change(before[0], after[0]),
                f"**{growth}x**",
                "",
                change(before[2], after[2]),
            ),
        ],
    )


def month_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("SELECT month, trips, flex_fare, others, with_passengers FROM months ORDER BY month")
    return markdown(
        ["File", "All trips", "Flex Fare", "Share", "Other trips", "Passenger coverage"],
        [
            (month, trips, flex, percentage(flex, trips, 1), others, percentage(counted, trips, 1))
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
    changes = [change(first[column], last[column]) for column in (5, 6)]
    return markdown(
        ["First half", "Flex Fare refunds", "Other refunds", "Flex Fare repeats", "Other repeats"]
        + ["All trips left", "Other trips left"],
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

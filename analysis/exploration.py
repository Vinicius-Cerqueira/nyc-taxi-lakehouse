"""Profile the approved files with python -m analysis.exploration, and compare the tables with the page.

It reads the cache of python -m analysis.reproduce, in about two minutes. --identity also looks for repeated
rows, which takes three more."""

import argparse
from decimal import Decimal
from pathlib import Path

import duckdb

from analysis.report import format_decimal, load_queries, markdown
from sdp.config import load_manifest
from sdp.contracts import CONTRACTS, contract_for

ROOT = Path(__file__).resolve().parents[1]
ENTRIES = load_manifest(ROOT / "config/manifest.json")
FEW = "VendorID, passenger_count, total_amount, tpep_pickup_datetime, tpep_dropoff_datetime"
GOLD = f"{FEW}, PULocationID, DOLocationID, trip_distance, payment_type"


def schema_table() -> list[str]:
    """Describe the contracts from the manifest. This needs no file."""
    rows = []
    for contract in CONTRACTS:
        files = [entry for entry in ENTRIES if contract_for(entry.file_name) is contract]
        totals = (sum(entry.rows for entry in files), sum(entry.bytes for entry in files))
        rows.append((contract.first_month, len(files), len(contract.columns), *totals))
    return markdown(["First file", "Files", "Columns", "Rows", "Bytes"], rows)


def connect(files: list[Path]) -> duckdb.DuckDBPyConnection:
    db = duckdb.connect()
    db.read_parquet([str(path) for path in files], union_by_name=True, filename=True).create_view("files")
    db.execute(r"""
        CREATE VIEW source AS
        SELECT *, regexp_extract(filename, '(\d{4}-\d{2})\.parquet$', 1) AS delivered,
               strftime(tpep_pickup_datetime, '%Y-%m') AS pickup_month
        FROM files
    """)
    return db


def table(db: duckdb.DuckDBPyConnection, query: str) -> list[str]:
    result = db.execute(query)
    header = [column[0] for column in result.description]
    rows = [
        tuple(format_decimal(cell) if isinstance(cell, Decimal) else cell for cell in row) for row in result.fetchall()
    ]
    return markdown(header, rows, text_columns={"File": 2, "Drop-off before the pickup": 0}.get(header[0], 1))


def identity_table(files: list[Path]) -> list[str]:
    """Count the rows that DISTINCT would delete, file by file to keep the grouping in memory."""
    rows = []
    for name in ("Five columns", "The Gold columns", "Every source column"):
        deleted, charges = 0, Decimal(0)
        for path in files:
            source = contract_for(path.name).columns
            chosen = {
                "Five columns": FEW,
                "The Gold columns": GOLD + (", request_source" if "request_source" in source else ""),
                "Every source column": ", ".join(f'"{column}"' for column in source),
            }[name]
            extra, amount = duckdb.execute(f"""
                SELECT coalesce(sum(copies - 1), 0)::BIGINT,
                       coalesce(sum((copies - 1) * total::DECIMAL(18, 2)), 0)
                FROM (SELECT count(*) AS copies, any_value(total_amount) AS total
                      FROM read_parquet('{path}') GROUP BY {chosen})
                WHERE copies > 1
            """).fetchone()
            deleted, charges = deleted + extra, charges + amount
        rows.append((name, deleted, format_decimal(charges)))
    return markdown(["DISTINCT over", "Rows it would delete", "Charges (US$)"], rows)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--identity", action="store_true", help="also look for repeated rows")
    args = parser.parse_args(argv)
    files = [ROOT / "data" / entry.file_name for entry in ENTRIES]
    queries = load_queries(Path(__file__).with_suffix(".sql"))
    with connect(files) as db:
        tables = [schema_table(), *(table(db, query) for query in queries.values())]
    if args.identity:
        tables.append(identity_table(files))
    for lines in tables:
        print("", *lines, sep="\n")
    published = (ROOT / "analysis/exploration.md").read_text(encoding="utf-8").splitlines()
    if different := [line for lines in tables for line in lines if line not in published]:
        raise SystemExit("\n".join(["\nThese lines are not in exploration.md:", *different]))
    print("\nEvery line matches exploration.md.")


if __name__ == "__main__":
    main()

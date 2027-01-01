"""Count the rides in other ways with python -m analysis.ride_key, and compare the tables with the page.

TLC publishes no trip ID. Gold takes the records of one file with the same provider, times, zones and distance as
one ride, and so does every other count of this project. This one asks what changes when that rule does. It reads
the files in data/ and changes nothing in the lakehouse. --service green asks whether the same rule fits the green
files."""

import argparse
from collections.abc import Sequence
from datetime import date
from pathlib import Path

import duckdb

from analysis.report import change, format_decimal, load_queries, markdown, months_from_january, percentage
from analysis.reproduce import local_file
from sdp.config import ManifestEntry, load_config, load_manifest
from sdp.contracts import delivery_month
from sdp.services import GREEN, SERVICES, YELLOW, Service

ROOT = Path(__file__).resolve().parents[1]
CONFIGS = {"yellow": load_config(ROOT / "config/sdp.json"), "green": load_config(ROOT / "config/green.json")}
# The records that came from a request: Flex Fare in the yellow files, and no payment type in the green ones.
MARKS = {"yellow": "payment_type IS NOT DISTINCT FROM 0", "green": "payment_type IS NULL"}
PAGE = Path(__file__).with_suffix(".md")
QUERIES = load_queries(Path(__file__).with_suffix(".sql"))
# The title of each rule and its column in the rules view.
RULES = {
    "One ride per key and file, the rule in use": "published",
    "One ride per key in all the files": "any_file",
    "The rule in use, without refunds that have no charge": "with_charge",
    "Every charge is a ride": "every_charge",
    "Every record is a ride": "records",
}


def study(db: duckdb.DuckDBPyConnection, files: Sequence[Path], start: date, service: Service = YELLOW) -> None:
    """Group the records of each file. Start from empty tables, so a second run gives the same counts."""
    names = [path.name for path in files]
    if repeated := [name for name in names if names.count(name) > 1]:
        raise ValueError(f"{repeated[0]} is listed twice")
    db.execute(QUERIES["tables"])
    db.execute(f"SET VARIABLE start = TIMESTAMP '{start}'")
    for blocks in (["moved"], ["groups", "near"] if service is GREEN else ["groups"]):
        for path in files:
            db.execute(f"""
                CREATE OR REPLACE TEMP VIEW trips AS
                SELECT VendorID, {service.pickup} AS pickup, {service.dropoff} AS dropoff, PULocationID, DOLocationID,
                       trip_distance AS miles, fare_amount, total_amount, {MARKS[service.name]} AS is_marked
                FROM read_parquet('{path}')
            """)
            db.execute(f"SET VARIABLE month = TIMESTAMP '{delivery_month(path.name)}-01'")
            for block in blocks:
                db.execute(QUERIES[block])
    db.execute(QUERIES["rules"])


def rides_by_month(db: duckdb.DuckDBPyConnection, rule: str) -> dict[str, int]:
    return dict(db.sql(f"SELECT pickup_month, {RULES[rule]}::BIGINT FROM rules").fetchall())


def rule_table(db: duckdb.DuckDBPyConnection, last_month: str) -> list[str]:
    """Compare the rules on the same months of every year, since the first year and in the last one."""
    years: list[str] = []
    rows = []
    for rule in RULES:
        by_month = {month: rides for month, rides in rides_by_month(db, rule).items() if month[4:] <= last_month[4:]}
        years = sorted({month[:4] for month in by_month if month <= last_month})
        totals = [sum(rides for month, rides in by_month.items() if month[:4] == year) for year in years]
        rows.append((rule, *totals, f"**{change(totals[0], totals[-1])}**", f"**{change(totals[-2], totals[-1])}**"))
    spans = [f"{years[0]} to {years[-1]}", f"{years[-2]} to {years[-1]}"]
    return markdown([months_from_january(last_month), *years, *spans], rows)


def size_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("""
        SELECT marked + plain + refunds, sum(rides)::BIGINT, coalesce(sum(rides) FILTER (refunds > 0), 0)::BIGINT,
               coalesce(sum(rides) FILTER (marked > 0 AND plain > 0), 0)::BIGINT
        FROM groups GROUP BY 1 ORDER BY 1
    """)
    return markdown(
        ["Records with the same key", "Keys", "With a refund", "Flex Fare and another fare"], rows.fetchall()
    )


def two_files_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("SELECT pickup, first_file, first_amount, last_file, last_amount FROM two_files ORDER BY pickup")
    return markdown(
        ["Pickup", "First file", "US$", "Next file", "US$"],
        [
            (str(pickup), first, format_decimal(charge), last, format_decimal(refund))
            for pickup, first, charge, last, refund in rows.fetchall()
        ],
    )


def field_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("SELECT sum(records)::BIGINT, sum(missing)::BIGINT, sum(fractions)::BIGINT FROM files")
    return markdown(
        ["Trip records", "With a field of the key missing", "With a fraction of a second"], rows.fetchall(), 0
    )


def pair_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    """Describe the rides with a Flex Fare record and another one. A sum needs exactly one record on each side."""
    pairs, uneven, fares, totals, amount = db.sql("""
        SELECT sum(pairs)::BIGINT, sum(uneven)::BIGINT, sum(other_fare)::BIGINT, sum(other_total)::BIGINT, sum(plain_amount)
        FROM files
    """).fetchone()
    if uneven:
        raise ValueError(f"{uneven:,} rides have more than one record on a side, so a join would count charges twice")
    header = ["Pairs", "Another base fare", "Another total", "Share", "Charges outside Flex Fare (US$)"]
    return markdown(header, [(pairs, fares, totals, percentage(totals, pairs or 1, 1), format_decimal(amount))], 0)


def chance_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    rows = db.sql("SELECT '10 minutes', sum(chance)::BIGINT, sum(rides)::BIGINT FROM files")
    return markdown(["Clock moved by", "Pairs of rides that still agree", "Rides"], rows.fetchall())


def check_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    """Put the questions about the key of green rides in one table."""
    records, missing, fractions, chance, pairs, repeated, refunded, two_files, near, near_by_chance = db.sql("""
        SELECT sum(records)::BIGINT, sum(missing)::BIGINT, sum(fractions)::BIGINT, sum(chance)::BIGINT, sum(pairs)::BIGINT,
               (SELECT coalesce(sum(rides), 0)::BIGINT FROM groups WHERE marked + plain + refunds > 1),
               (SELECT coalesce(sum(rides), 0)::BIGINT FROM groups WHERE marked + plain + refunds > 1 AND refunds > 0),
               (SELECT count(*) FROM two_files),
               (SELECT coalesce(sum(pairs), 0)::BIGINT FROM near WHERE NOT moved),
               (SELECT coalesce(sum(pairs), 0)::BIGINT FROM near WHERE moved)
        FROM files
    """).fetchone()
    moved = "with one clock moved by 10 minutes"
    return markdown(
        ["In the green files", "Found"],
        [
            ("Trip records", records),
            ("Records with a field of the key missing", missing),
            ("Records with a fraction of a second", fractions),
            ("Keys with more than one record", repeated),
            ("Of them, with a refund", refunded),
            ("Keys in more than one file", two_files),
            ("Keys with and without a payment type", pairs),
            (f"Pairs of rides that agree in the key, {moved}", chance),
            ("Pairs of rides that nearly agree, as recorded", near),
            (f"Pairs of rides that nearly agree, {moved}", near_by_chance),
        ],
    )


def files_of(service: str) -> list[ManifestEntry]:
    """List the files of the window. The green ones are read even before somebody approves them."""
    cfg = CONFIGS[service]
    entries = {entry.file_name: entry for entry in load_manifest(cfg.manifest)}
    return [entries[name] for name in cfg.expected_files()]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service", choices=SERVICES, default="yellow")
    args = parser.parse_args(argv)
    service, cfg = SERVICES[args.service], CONFIGS[args.service]
    cache = ROOT / "data"
    cache.mkdir(exist_ok=True)
    files = [local_file(entry, cache, approved_only=service is YELLOW) for entry in files_of(args.service)]
    with duckdb.connect() as db:
        study(db, files, cfg.start, service)
        tables = [rule_table(db, cfg.months()[-1])]
        if service is YELLOW:
            tables += [size_table(db), two_files_table(db), chance_table(db), field_table(db), pair_table(db)]
        else:
            tables.append(check_table(db))
    for table in tables:
        print("", *table, sep="\n")
    published = PAGE.read_text(encoding="utf-8").splitlines()
    if different := [line for table in tables for line in table if line not in published]:
        raise SystemExit("\n".join([f"\nThese lines are not on the page {PAGE.name}:", *different]))
    print(f"\nEvery line matches {PAGE.name}.")


if __name__ == "__main__":
    main()

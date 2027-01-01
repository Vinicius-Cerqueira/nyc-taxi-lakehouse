"""Count green taxi trip records with python -m analysis.green, and compare the tables with the page.

DuckDB reads each file alone, without the transformations of the pipeline, after comparing its columns with the schema
of its service and month. The green files go to data/, 61 MB. The fields of the last yellow file are read over HTTP if
it is not there. --all also counts every yellow file in data/, 2.9 GB. No Databricks account is needed.

These are the versions that somebody observed. config/green_manifest.json says which ones are approved."""

import argparse
from calendar import month_name
from collections.abc import Sequence
from pathlib import Path

import duckdb

from analysis import app_trips
from analysis.report import change, difference, load_queries, markdown, percentage
from analysis.reproduce import local_file, verify
from sdp.config import ManifestEntry, load_config, load_manifest
from sdp.contracts import contract_for, delivery_month
from sdp.services import SERVICES

ROOT = Path(__file__).resolve().parents[1]
CFG = load_config(ROOT / "config/green.json")
PAGE = Path(__file__).with_suffix(".md")
QUERIES = load_queries(Path(__file__).with_suffix(".sql"))
LYFT = "HV0005"  # The only high-volume company with requests in the green files
CLASSES = ("Above zero", "Zero", "Below zero", "Missing")
FIELDS = (
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "payment_type",
    "trip_type",
    "airport_fee",
    "total_amount",
)


# Reading one file


def observed_file(entry: ManifestEntry, folder: Path) -> Path:
    """Reuse or download a version that somebody observed, approved or not, and check its bytes."""
    return local_file(entry, folder, approved_only=False)


def footer_schema(db: duckdb.DuckDBPyConnection, source: str) -> dict[str, str]:
    """Read the columns from the Parquet footer, in the type names of the contracts."""
    fields = db.execute("SELECT name, type, logical_type FROM parquet_schema(?) WHERE num_children IS NULL", [source])
    physical = {"INT32": "INT", "INT64": "BIGINT", "DOUBLE": "DOUBLE"}
    schema = {}
    for name, stored, logical in fields.fetchall():
        logical = logical or ""
        if logical.startswith("NullType"):
            schema[name] = "VOID"
        elif logical.startswith("TimestampType"):
            schema[name] = "TIMESTAMP_NTZ" if "isAdjustedToUTC=0" in logical else "TIMESTAMP"
        elif logical.startswith("StringType"):
            schema[name] = "STRING"
        else:
            schema[name] = physical.get(stored, stored)
    return schema


def check_schema(db: duckdb.DuckDBPyConnection, source: str, name: str) -> dict[str, str]:
    """Stop at a file whose columns are not the ones of its service and month."""
    schema = footer_schema(db, source)
    if reasons := contract_for(name).differences(schema):
        raise ValueError(f"{name}: {'; '.join(reasons)}")
    return schema


def start(db: duckdb.DuckDBPyConnection) -> None:
    db.execute(QUERIES["start"])


def count_file(db: duckdb.DuckDBPyConnection, source: str, name: str) -> None:
    """Add the counts of one file. source is a path or an address, and name says the service and the month."""
    columns = {column.lower() for column in check_schema(db, source, name)}
    service = SERVICES[contract_for(name).service]
    has_source = "request_source" in columns
    sender = "request_source" if has_source else "NULL::VARCHAR"
    extra = ", ".join(field for field in FIELDS if field.lower() in columns)
    db.execute(f"""
        CREATE OR REPLACE TEMP VIEW trips AS
        SELECT {service.pickup} AS pickup, {extra}, {has_source} AS has_source, {sender} AS request_source
        FROM read_parquet('{source}')
    """)
    db.execute(f"SET VARIABLE service = '{service.name}'")
    db.execute(f"SET VARIABLE file_month = '{delivery_month(name)}'")
    db.execute(QUERIES["count_file"])
    if has_source:
        counts = ", ".join(f"count(*) - count({field}) AS {field}" for field in FIELDS if field.lower() in columns)
        db.execute(f"""
            INSERT INTO empty_fields
            UNPIVOT (SELECT getvariable('service') AS service, getvariable('file_month') AS file_month,
                            request_source IS NOT NULL AS known, count(*) AS everything, {counts}
                     FROM trips GROUP BY ALL)
            ON COLUMNS(* EXCLUDE (service, file_month, known)) INTO NAME field VALUE missing
        """)


# Tables


def check_claims(db: duckdb.DuckDBPyConnection, months: Sequence[str]) -> None:
    """Stop when the files no longer support a sentence of the page that no table shows, or lack a month."""
    for month in months:
        if not count(db, "green", pickup_month=[month]):
            raise ValueError(f"There is no green record with a pickup in {month}")
    if found := count(db, "green", payment=["Flex Fare"]):
        raise ValueError(f"{found:,} green record{'s have' if found > 1 else ' has'} payment_type 0. The page says that none does.")


def count(db: duckdb.DuckDBPyConnection, service: str, where: str = "true", **among: Sequence[str]) -> int:
    """Add up the records of a service. among keeps the rows whose column has one of these values."""
    conditions = [f"{column} IN ({', '.join(repr(value) for value in values)})" for column, values in among.items()]
    query = f"SELECT coalesce(sum(records), 0)::BIGINT FROM records WHERE service = '{service}' AND {where}"
    return db.sql(" AND ".join([query, *conditions])).fetchone()[0]


def a_year_before(months: Sequence[str]) -> list[str]:
    return [f"{int(month[:4]) - 1}{month[4:]}" for month in months]


def period(months: Sequence[str]) -> str:
    first, last = (month_name[int(month[5:])] for month in (months[0], months[-1]))
    return first if len(months) == 1 else f"{first}–{last}"


def question_table(db: duckdb.DuckDBPyConnection, last_month: str, months: Sequence[str]) -> list[str]:
    """Compare these months with the year before, by pickup and by file, with and without the filter."""
    rows = []
    for title, kept in (("every record", CLASSES), ("passenger count above zero", CLASSES[:1])):
        by_pickup, by_file = (
            [count(db, "green", passengers=kept, **{column: which}) for which in (a_year_before(months), months)]
            for column in ("pickup_month", "file_month")
        )
        changes = difference(*by_pickup), change(*by_pickup)
        rows.append((f"{period(months)}, {title}", *by_pickup, *changes, *by_file, change(*by_file)))
    before, after = str(int(last_month[:4]) - 1), last_month[:4]
    header = ["Green trip records", before, after, "Change", "Change in %"]
    return markdown([*header, f"{before}, by file", f"{after}, by file", "Change in %"], rows)


def part_table(db: duckdb.DuckDBPyConnection, last_month: str, months: Sequence[str]) -> list[str]:
    """Split the change of these months by the passenger count. The parts add up to the whole."""
    before, after = a_year_before(months), months

    def line(title: str, kept: Sequence[str], mark: str = "") -> tuple:
        values = [count(db, "green", passengers=kept, pickup_month=which) for which in (before, after)]
        return (title, *values, f"{mark}{difference(*values)}{mark}")

    parts = [line(name, [name]) for name in CLASSES]
    parts = [part for part in parts if part[0] != "Below zero" or any(part[1:3])]
    years = [str(int(last_month[:4]) - 1), last_month[:4]]
    return markdown([f"Passenger count, {period(months)}", *years, "Change"], [*parts, line("All records", CLASSES, "**")])


def year_table(db: duckdb.DuckDBPyConnection, last_month: str) -> list[str]:
    """Show the same months of every year, so that one month does not pass for the trend."""
    years = [str(year) for year in range(CFG.start.year, int(last_month[:4]) + 1)]
    spans = [[f"{year}-{number:02d}" for number in range(1, int(last_month[5:]) + 1)] for year in years]
    records = [count(db, "green", pickup_month=months) for months in spans]
    counted = [count(db, "green", passengers=CLASSES[:1], pickup_month=months) for months in spans]
    coverage = [percentage(part, whole, 1) for part, whole in zip(counted, records, strict=True)]
    return markdown(
        [f"{period(spans[-1])}, by pickup", *years, f"{years[-2]} to {years[-1]}"],
        [
            ("Trip records", *records, f"**{change(*records[-2:])}**"),
            ("Records with a passenger count above zero", *counted, f"**{change(*counted[-2:])}**"),
            ("Passenger coverage", *coverage, ""),
        ],
    )


def source_table(db: duckdb.DuckDBPyConnection, months: Sequence[str]) -> list[str]:
    """Count the green records of each sender by file, in the files that have the field."""
    months = [month for month in months if count(db, "green", "has_source", file_month=[month])]
    sources = {source for (source,) in db.sql("SELECT DISTINCT source FROM records WHERE service = 'green'").fetchall()}
    rows = []
    for source in sources:
        kept = "source IS NULL" if source is None else f"source = '{source}'"
        rows.append((source, app_trips.SOURCES.get(source, "Unknown code"), *(count(db, "green", kept, file_month=[m]) for m in months)))
    rows.sort(key=lambda row: (row[0] is None, -row[-1], row[0] or ""))
    return markdown(["`request_source`", "Meaning", *months], [(row[0] or "empty", *row[1:]) for row in rows], text_columns=2)


def sender_table(db: duckdb.DuckDBPyConnection, month: str, code: str) -> list[str]:
    """Show what the records of one sender say about the fare in each service."""
    rows = []
    for service in ("yellow", "green"):
        sent = {"file_month": [month], "source": [code]}
        values = [count(db, service, **sent, **kept) for kept in ({}, {"payment": ["Flex Fare"]}, {"payment": ["Missing"]})]
        rows.append((service.capitalize(), *values, count(db, service, **sent, passengers=["Missing"])))
    header = [f"`{code}` in the file of {month}", "Records", "`payment_type` = 0", "`payment_type` missing"]
    return markdown([*header, "Passenger count missing"], rows)


def field_table(db: duckdb.DuckDBPyConnection, month: str) -> list[str]:
    """Count the records that leave each field empty, with and without a known sender."""
    found = {
        (service, known, field): missing
        for service, known, field, missing in db.execute(
            "SELECT service, known, field, missing FROM empty_fields WHERE file_month = ?", [month]
        ).fetchall()
    }
    columns = [(service, known) for service in ("yellow", "green") for known in (True, False)]
    everything = ("All records in the file", *(found.get((*column, "everything"), 0) for column in columns))
    names = {service: {name.lower() for name in SERVICES[service].bronze_columns} for service in ("yellow", "green")}
    rows = [
        (
            f"`{field}`",
            *(found.get((*column, field), 0) if field.lower() in names[column[0]] else "no field" for column in columns),
        )
        for field in FIELDS
    ]
    titles = [f"{service.capitalize()}, {'known' if known else 'no'} sender" for service, known in columns]
    return markdown(["Records without a value", *titles], [everything, *rows])


def month_table(db: duckdb.DuckDBPyConnection, months: Sequence[str]) -> list[str]:
    rows = []
    for month in months:
        by_pickup = {"pickup_month": [month]}
        records, above, zero, missing = (
            count(db, "green", **by_pickup, passengers=kept) for kept in (CLASSES, ["Above zero"], ["Zero"], ["Missing"])
        )
        delivered = count(db, "green", "has_source", file_month=[month])
        known = count(db, "green", "source IS NOT NULL", **by_pickup) if delivered else "no field"
        unpaid = count(db, "green", **by_pickup, payment=["Missing"])
        others = count(db, "green", "file_month <> pickup_month", **by_pickup)
        rows.append((month, records, above, zero, missing, percentage(above, records, 1), unpaid, known, others))
    return markdown(
        ["Pickup month", "Trip records", "Above zero", "Zero", "Missing", "Coverage"]
        + ["No payment type", "Known sender", "From other files"],
        rows,
    )


def service_table(db: duckdb.DuckDBPyConnection, months: Sequence[str]) -> list[str]:
    """Put both services side by side. Their counts are not added, because they cover different places."""
    rows = []
    for title, kept in (("Every record", CLASSES), ("Passenger count above zero", CLASSES[:1])):
        cells = []
        for service in ("yellow", "green"):
            values = [count(db, service, passengers=kept, pickup_month=which) for which in (a_year_before(months), months)]
            cells += [*values, f"**{change(*values)}**"]
        rows.append((title, *cells))
    years = [str(int(months[-1][:4]) - 1), months[-1][:4]]
    titles = [name for service in ("Yellow", "Green") for name in (*(f"{service} {year}" for year in years), "Change")]
    return markdown([f"{period(months)}, both services", *titles], rows)


def status_line(entries: Sequence[ManifestEntry]) -> str:
    approved = sum(entry.approved for entry in entries)
    return f"{len(entries)} green files observed: {approved} approved, {len(entries) - approved} pending."


# The command


def yellow_file(month: str, folder: Path) -> tuple[str, str]:
    """Return the approved yellow file of this month, from the folder or from TLC's server."""
    entry = app_trips.APPROVED[month]
    path = folder / entry.file_name
    if path.exists():
        verify(path, entry)
        return str(path), entry.file_name
    app_trips.check_versions([file for file in app_trips.FILES if file.month == month])
    return entry.url, entry.file_name


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all", action="store_true", help="also count every yellow file, from the folder (2.9 GB)")
    parser.add_argument("--data", type=Path, default=ROOT / "data", help="folder of the Parquet files")
    args = parser.parse_args(argv)
    args.data.mkdir(exist_ok=True)
    entries = load_manifest(CFG.manifest)
    last_month = CFG.months()[-1]
    months = [month for month in CFG.months() if month[:4] == last_month[:4]]
    files = [(str(observed_file(entry, args.data)), entry.file_name) for entry in entries]
    print(status_line(entries))
    try:
        with app_trips.connect() as db:
            start(db)
            if args.all:
                yellow = {entry.file_name: entry for entry in load_manifest(ROOT / "config/manifest.json")}
                files += [(str(local_file(entry, args.data)), name) for name, entry in yellow.items()]
            else:
                files.append(yellow_file(last_month, args.data))
            for source, name in files:
                count_file(db, source, name)
            check_claims(db, CFG.months())
            tables = [question_table(db, last_month, which) for which in ((last_month,), months)]
            tables += [part_table(db, last_month, which) for which in ((last_month,), months)]
            tables += [year_table(db, last_month), source_table(db, CFG.months())]
            tables += [sender_table(db, last_month, LYFT), field_table(db, last_month)]
            tables.append(month_table(db, CFG.months()))
            if args.all:
                tables.append(service_table(db, months))
    except duckdb.IOException as error:
        raise SystemExit(f"TLC's server refused a request. Wait a few minutes and run again.\n{error}") from error
    print(f"{len(files)} files read with DuckDB {duckdb.__version__}")
    for table in tables:
        print("", *table, sep="\n")
    published = PAGE.read_text(encoding="utf-8").splitlines()
    if different := [line for table in tables for line in table if line not in published]:
        raise SystemExit("\n".join([f"\nThese lines are not on the page {PAGE.name}:", *different]))
    print(f"\nEvery line matches {PAGE.name}.")


if __name__ == "__main__":
    main()

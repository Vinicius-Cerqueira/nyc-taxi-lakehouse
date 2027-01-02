"""The wrong files and the wrong steps that docs/what-would-pass.md asks the checks about, and the small world of them.

test_what_would_pass.py injects each one and records what the checks of the project say. `python -m tests.faults --write`
does the same and writes docs/what-would-pass.json and the table of the page."""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(path) for path in (ROOT, ROOT / "src", ROOT / "tests") if str(path) not in sys.path]

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from conftest import green_trip, trip  # noqa: E402

DATA = ROOT / "docs" / "what-would-pass.json"
PAGE = ROOT / "docs" / "what-would-pass.md"
START, END = date(2025, 5, 1), date(2025, 9, 1)
FAULT_MONTH = "2025-08"  # indicator_note judges a month against the three before it, so only the fourth one
DOWN = (date(2025, 8, 12), date(2025, 8, 14))  # The days on which a provider or both services send nothing

PLACES = {
    "source": "At the source, in a file that is approved as it came",
    "table": "Between the file and the table",
    "publication": "At the publication",
}

# Each check has the title of its column and the moment when it runs.
CHECKS = {
    "staging": ("Staging", "Before the pipeline: bytes, hash and schema against the reviewed manifest"),
    "rules": ("Pipeline rules", "In the pipeline, before Gold is replaced"),
    "comparison": ("Comparison with the files", "After Gold is replaced: every row, and the counts of DuckDB"),
    "warnings": ("Report warnings", "When the report is written"),
    "tlc": ("TLC's own count", "When the report is written, once TLC's trips per day are copied"),
    "other_service": ("The other service", "Before the comparison of both services is published"),
    "publication": ("Published copies", "After the comparison: the copies and the order of approvals"),
}


# The healthy world: four months of both services, one file for each month. Yellow has two providers, and one of them
# sends the Flex Fare trips. A July trip is refunded, and another one arrives in the August file.


def moment(day: date, vendor: int, number: int, of: int) -> str:
    """Spread the trips of a provider over the day, each one in a minute of its own."""
    return f"{day} {number * 24 // of:02d}:{(vendor * 7 + number) % 60:02d}:00"


def ordinary(make, day: date, vendor: int, number: int, of: int) -> dict:
    row = make(moment(day, vendor, number, of), 12.0 + number % 4, vendor=vendor)
    return row | {"PULocationID": 100 + number, "DOLocationID": 200 + number, "tip_amount": 2.0,
                  "trip_distance": 1.0 + (day.toordinal() % 40 + number) / 10}  # fmt: skip


def healthy() -> dict[str, dict[str, list[dict]]]:
    """Return the rows of every file, by service and month."""
    files = {service: {f"{2025}-{month:02d}": [] for month in range(5, 9)} for service in ("yellow", "green")}
    day = START
    while day < END:
        month = f"{day:%Y-%m}"
        for vendor, of in ((1, 4), (2, 12)):
            files["yellow"][month] += [ordinary(trip, day, vendor, number, of) for number in range(of)]
        flex = trip(f"{day} 15:30:00", 25.0, passengers=None) | {"payment_type": 0, "tip_amount": 0.0}
        files["yellow"][month].append(flex)
        for vendor, of in ((1, 2), (2, 6)):
            files["green"][month] += [ordinary(green_trip, day, vendor, number, of) for number in range(of)]
        day += timedelta(days=1)
    refunded = ordinary(trip, date(2025, 7, 10), 2, 3, 12)
    files["yellow"]["2025-07"].append(refunded | {"total_amount": -refunded["total_amount"], "tip_amount": -2.0})
    late = ordinary(trip, date(2025, 7, 31), 2, 11, 12) | {"trip_distance": 9.9}
    files["yellow"][FAULT_MONTH].append(late)
    return files


# Faults in the rows of a file. Each function changes the files in place.


def down(row: dict, pickup: str = "tpep_pickup_datetime") -> bool:
    return DOWN[0] <= row[pickup].date() <= DOWN[1]


def keep(files: dict, wanted: Callable[[dict], bool], service: str = "yellow") -> None:
    files[service][FAULT_MONTH] = [row for row in files[service][FAULT_MONTH] if wanted(row)]


def change(files: dict, new: Callable[[int, dict], dict]) -> None:
    files["yellow"][FAULT_MONTH] = [row | new(index, row) for index, row in enumerate(files["yellow"][FAULT_MONTH])]


def one_in_a_hundred(index: int) -> bool:
    return index % 100 == 50


def provider_silent_for_days(files):
    keep(files, lambda row: not (row["VendorID"] == 1 and down(row)))


def both_silent_for_days(files):
    keep(files, lambda row: not down(row))
    keep(files, lambda row: not down(row, "lpep_pickup_datetime"), "green")


def trips_missing(files):
    rows = files["yellow"][FAULT_MONTH]
    files["yellow"][FAULT_MONTH] = [row for index, row in enumerate(rows) if not one_in_a_hundred(index)]


def provider_silent_for_hours(files):
    first, last = datetime(2025, 8, 13, 6), datetime(2025, 8, 13, 9)
    keep(files, lambda row: not (row["VendorID"] == 1 and first <= row["tpep_pickup_datetime"] < last))


def rides_sent_twice(files):
    """Send 3% of the records again as an ordinary trip, the share in the file of October 2026."""
    rows = files["yellow"][FAULT_MONTH]
    flex = [row for row in rows if row["payment_type"] == 0]
    again = {"payment_type": 1, "passenger_count": 1, "total_amount": 27.0}
    rows += [row | again for row in flex[: round(0.03 * len(rows))]]


def rows_repeated(files):
    rows = files["yellow"][FAULT_MONTH]
    rows += [dict(row) for index, row in enumerate(rows) if one_in_a_hundred(index)]


def counts_lost(files):
    change(files, lambda index, row: {"passenger_count": None} if index % 3 == 0 else {})


def flex_charge_doubled(files):
    change(files, lambda index, row: {"total_amount": 2 * row["total_amount"]} if row["payment_type"] == 0 else {})


def absurd_charge(files):
    change(files, lambda index, row: {"total_amount": 863_380.37} if index == 100 else {})


def clock_in_utc(files):
    four = timedelta(hours=4)  # New York is four hours behind UTC in August
    times = ("tpep_pickup_datetime", "tpep_dropoff_datetime")
    change(files, lambda index, row: {name: row[name] + four for name in times})


def zones_swapped(files):
    change(files, lambda index, row: {"PULocationID": row["DOLocationID"], "DOLocationID": row["PULocationID"]})


def kilometers(files):
    change(files, lambda index, row: {"trip_distance": row["trip_distance"] * 1.609344})


def pickups_missing(files):
    change(files, lambda index, row: {"tpep_pickup_datetime": None} if one_in_a_hundred(index) else {})


# Faults in the Parquet file itself


def another_type(path: Path) -> None:
    """Write passenger_count as a decimal number, as TLC did until January 2023."""
    table = pq.read_table(path)
    column = table.schema.get_field_index("passenger_count")
    pq.write_table(table.set_column(column, "passenger_count", table["passenger_count"].cast(pa.float64())), path)


def other_bytes(path: Path) -> None:
    table = pq.read_table(path)
    pq.write_table(table.slice(1), path)


# Faults between the file and the table. Each function returns Bronze and Silver, as a wrong step would leave them.


def one_trip(vendor: int, number: int, of: int):
    """Name one trip of August 12."""
    from pyspark.sql import functions as F

    pickup = moment(date(2025, 8, 12), vendor, number, of)
    return (F.col("VendorID") == vendor) & (F.col("tpep_pickup_datetime") == F.lit(pickup).cast("timestamp_ntz"))


def loaded_twice(bronze, silver):
    from pyspark.sql import functions as F

    again = F.col("source_file").contains(FAULT_MONTH)
    later = (F.col("ingested_at") + F.expr("INTERVAL 1 HOUR")).alias("ingested_at")
    second = bronze.where(again).select(*[later if name == "ingested_at" else F.col(name) for name in bronze.columns])
    return bronze.unionByName(second), silver.unionByName(silver.where(again))


def trip_lost(bronze, silver):
    return bronze, silver.where(~one_trip(2, 1, 12))


def lost_and_repeated(bronze, silver):
    """Trips 1 and 5 of a day have the same charge. One is gone, and the other one is there twice."""
    return bronze, silver.where(~one_trip(2, 1, 12)).unionByName(silver.where(one_trip(2, 5, 12)))


def one_value(column: str, new) -> Callable:
    def tamper(bronze, silver):
        from pyspark.sql import functions as F

        value = F.when(one_trip(2, 1, 12), new(F.col(column))).otherwise(F.col(column))
        return bronze, silver.withColumn(column, value.cast(dict(silver.dtypes)[column]))

    return tamper


@dataclass(frozen=True)
class Fault:
    id: str
    place: str
    title: str
    belief: str
    rows: Callable | None = None  # Changes the rows of a file before it is written and approved
    parquet: Callable | None = None  # Changes the written file before it is approved
    after_approval: Callable | None = None  # Changes the file at the source once the manifest has its hash
    tables: Callable | None = None  # Changes Bronze or Silver
    serves_replaced: bool = False  # A correction is approved, and Silver keeps the version before it
    gold: Callable | None = None  # Changes Bronze and Silver before Gold is replaced again, after the comparison
    late_run: bool = False  # A run that started earlier ends after a newer one
    early_read: bool = False  # A reader queries Gold before the comparison ends
    page: str | None = None  # The page that shows it in TLC's files


FAULTS = [
    Fault("provider-silent-days", "source", "One provider sends nothing for three days",
          "Taxi demand fell for three days.",
          rows=provider_silent_for_days, page="analysis/missing_days.md"),  # fmt: skip
    Fault("both-silent-days", "source", "Both services send nothing for three days",
          "The city stopped for three days, as in a storm.", rows=both_silent_for_days),
    Fault("trips-missing", "source", "One trip in a hundred is missing",
          "The month had 1% fewer trips.", rows=trips_missing),
    Fault("provider-silent-hours", "source", "One provider sends nothing for three hours",
          "Three hours of one morning were slow.", rows=provider_silent_for_hours),
    Fault("rides-sent-twice", "source", "Some rides come twice, as two different trips",
          "There were 3% more rides.", rows=rides_sent_twice, page="analysis/app_trips.md"),
    Fault("rows-repeated", "source", "Some rows are repeated exactly",
          "There were 1% more trips.", rows=rows_repeated, page="analysis/exploration.md"),
    Fault("counts-lost", "source", "A third of the trips lose their passenger count",
          "Fewer trips carried passengers.", rows=counts_lost, page="analysis/app_trips.md"),
    Fault("charge-doubled", "source", "The charge of one type of fare doubles",
          "Flex Fare rides cost twice as much.", rows=flex_charge_doubled),
    Fault("absurd-charge", "source", "One trip has an absurd charge",
          "Revenue jumped.", rows=absurd_charge, page="analysis/exploration.md"),
    Fault("clock-in-utc", "source", "The clock is in UTC and not in local time",
          "People ride four hours later than they do.", rows=clock_in_utc),
    Fault("zones-swapped", "source", "Pickup and drop-off zones change places",
          "Trips start where they end.", rows=zones_swapped),
    Fault("kilometers", "source", "The distance is in kilometers",
          "Trips became 61% longer in miles.", rows=kilometers),
    Fault("pickups-missing", "source", "Some trips have no pickup time",
          "Nothing: the trips would leave every month in silence.", rows=pickups_missing),
    Fault("another-type", "source", "A column has another type",
          "Values may be cut or read as empty.", parquet=another_type, page="analysis/exploration.md"),
    Fault("not-approved", "table", "The file is not the approved one",
          "The numbers come from the reviewed file.", after_approval=other_bytes),
    Fault("loaded-twice", "table", "A file is loaded twice", "Trips doubled in one month.", tables=loaded_twice),
    Fault("trip-lost", "table", "One trip is lost", "The table has every trip of the file.", tables=trip_lost),
    Fault("lost-and-repeated", "table", "One trip is lost and another with the same charge is there twice",
          "The count and the total are right, so the rows are too.", tables=lost_and_repeated),
    Fault("charge-changed", "table", "One charge changes", "The trip cost what the table says.",
          tables=one_value("total_amount", lambda value: value + 1)),
    Fault("zone-changed", "table", "One zone changes", "The trip started where the table says.",
          tables=one_value("PULocationID", lambda value: value + 1)),
    Fault("tip-changed", "table", "One tip changes, in a column that Gold does not have",
          "The tip in Silver is the one in the file.", tables=one_value("tip_amount", lambda value: value + 1)),
    Fault("replaced-served", "table", "The replaced version of a file is served",
          "The correction is in the numbers.", serves_replaced=True),
    Fault("changed-after-comparison", "publication", "The tables change after the comparison",
          "The public numbers are the compared ones.", gold=lost_and_repeated),
    Fault("older-run-ends-late", "publication", "An older run ends after a newer one",
          "The public numbers are the newest ones.", late_run=True),
    Fault("early-read", "publication", "Somebody reads the pipeline's tables before the comparison ends",
          "What Gold returns was checked.", tables=lost_and_repeated, early_read=True),
]  # fmt: skip


def unseen(fault: dict) -> bool:
    return not fault["seen_by"]


def matrix(data: dict) -> str:
    """Write the table of the page. Inside each place, the faults that pass every check come first, in bold."""
    checks = [check["id"] for check in data["checks"]]
    lines = [
        "| " + " | ".join(["Fault", *[check["title"] for check in data["checks"]]]) + " |",
        "| --- |" + " --- |" * len(checks),
    ]
    for place, heading in PLACES.items():
        lines.append("| *" + heading + "* |" + " |" * len(checks))
        for fault in sorted((one for one in data["faults"] if one["place"] == place), key=lambda one: not unseen(one)):
            cells = {seen["check"]: seen["how"] for seen in fault["seen_by"]}
            cells |= dict.fromkeys(fault.get("too_late", []), "too late")
            title = f"**{fault['title']}**" if unseen(fault) else fault["title"]
            lines.append("| " + " | ".join([title, *[cells.get(check, "") for check in checks]]) + " |")
    return "\n".join(lines)


def result(observed: dict[str, dict]) -> dict:
    """Join the catalog with what the checks said about each fault."""
    faults = [
        {"id": fault.id, "place": fault.place, "title": fault.title, "belief": fault.belief, **observed[fault.id],
         "real": fault.page is not None, "page": fault.page, "decision": DECISIONS.get(fault.id)}
        for fault in FAULTS
    ]  # fmt: skip
    checks = [{"id": key, "title": title, "runs": runs} for key, (title, runs) in CHECKS.items()]
    return {"checks": checks, "faults": faults}


def write(observed: dict[str, dict]) -> None:
    data = result(observed)
    DATA.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
    if PAGE.exists():
        before, _, rest = PAGE.read_text(encoding="utf-8").partition(MARKS[0])
        after = rest.partition(MARKS[1])[2]
        PAGE.write_text(f"{before}{MARKS[0]}\n{matrix(data)}\n{MARKS[1]}{after}", encoding="utf-8", newline="\n")


MARKS = ("<!-- matrix -->", "<!-- /matrix -->")

# What was decided about each fault that passes, for the JSON. The page says why.
DECISIONS = {
    "trips-missing": "accepted",
    "provider-silent-hours": "accepted",
    "clock-in-utc": "close: the quietest hour of a month is between 2 and 5",
    "zones-swapped": "close: pickups against drop-offs at the two airports",
    "kilometers": "accepted",
    "tip-changed": "accepted",
    "early-read": "closed for the public views in dev, accepted for gold_trips",
}


def main() -> None:
    import pytest

    if sys.argv[1:] != ["--write"]:
        raise SystemExit("usage: python -m tests.faults --write")
    os.environ["WRITE_WHAT_WOULD_PASS"] = "1"
    raise SystemExit(pytest.main(["-q", "-p", "no:cacheprovider", str(ROOT / "tests/test_what_would_pass.py")]))


if __name__ == "__main__":
    main()

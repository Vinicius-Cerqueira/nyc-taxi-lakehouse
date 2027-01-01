"""Format the collected SQL results and check them, without a Spark session."""

from __future__ import annotations

import re
from calendar import month_name
from decimal import ROUND_HALF_UP, Decimal
from itertools import pairwise
from pathlib import Path

LATE_FILES = 2  # No trip arrived more than two files after its month. See exploration.md.


def load_queries(path: str | Path) -> dict[str, str]:
    """Load the named SQL blocks in file order."""
    parts = re.split(r"^-- name: (\w+)[ \t]*$", Path(path).read_text(encoding="utf-8"), flags=re.MULTILINE)
    return {name: body.strip().rstrip(";") for name, body in zip(parts[1::2], parts[2::2], strict=True)}


# Number formatting


def format_decimal(value, places: int = 2) -> str:
    return f"{Decimal(value):,.{places}f}"


def round_half_up(value, places: int = 2) -> Decimal:
    return Decimal(value).quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)


def percentage(part: int, whole: int, places: int = 2) -> str:
    return format_decimal(round_half_up(Decimal(part) * 100 / Decimal(whole), places), places) + "%"


def change(before: int, after: int) -> str:
    return f"{round_half_up((Decimal(after) / before - 1) * 100, 1):+}%".replace("-", "−")


def movement(before: int, after: int) -> str:
    """Say a change in words, as in rose 17.1%."""
    percent = change(before, after)
    return f"{'fell' if percent.startswith('−') else 'rose'} {percent[1:]}"


def markdown(header: list[str], rows: list[tuple], text_columns: int = 1) -> list[str]:
    align = ["---"] * text_columns + ["---:"] * (len(header) - text_columns)
    cells = (
        [f"{cell:,}" if isinstance(cell, int) else cell for cell in row] for row in (header, align, *rows)
    )
    return ["|" + "|".join(f" {cell} " if cell else " " for cell in row) + "|" for row in cells]


# Checks


def check_results(results: dict) -> dict[str, bool]:
    """Compare the two Gold tables, which the same update publishes in separate steps."""
    columns = ("pickup_month", "trips", "total_amount", "with_passenger_count")
    monthly, trips = (
        [tuple(row[column] for column in columns) for row in results[name]] for name in ("months", "recount")
    )
    return {
        "Both Gold tables have the same trips, charges and passenger counts in every month": monthly == trips,
        "The delivered months follow each other without a gap": not missing_months(results["months"]),
    }


def missing_months(months: list[dict]) -> list[str]:
    """List the calendar months without trips between the first and the last one."""
    numbers = [int(row["pickup_month"][:4]) * 12 + int(row["pickup_month"][5:]) - 1 for row in months]
    absent = set(range(min(numbers), max(numbers) + 1)) - set(numbers)
    return [f"{number // 12}-{number % 12 + 1:02d}" for number in sorted(absent)]


def coverage_note(months: list[dict], limit: float) -> list[str]:
    """Warn when the occupancy describes too few trips. The report still runs."""
    low = [row for row in months if row["with_passenger_count"] < limit * row["trips"]]
    if not low:
        return []

    def name(row: dict) -> str:
        return f"{row['pickup_month']} ({percentage(row['with_passenger_count'], row['trips'], 1)})"

    worst = min(low, key=lambda row: Decimal(row["with_passenger_count"]) / row["trips"])
    return [
        f"- **Low passenger coverage**: {len(low)} of {len(months)} months are below {limit:.0%}, from "
        f"{name(low[0])} on. The lowest is {name(worst)}. Passengers per trip describe only the covered trips."
    ]


def average_charges(row: dict) -> dict[str, Decimal | None]:
    """Separate the average charge of a Flex Fare trip from that of every other trip."""
    flex_amount = Decimal(row["flex_fare_amount"] or 0)
    other_trips = row["trips"] - row["flex_fare"]
    return {
        "Flex Fare": flex_amount / row["flex_fare"] if row["flex_fare"] else None,
        "Other fares": (Decimal(row["total_amount"] or 0) - flex_amount) / other_trips if other_trips else None,
    }


def charge_note(months: list[dict], limit: float) -> list[str]:
    """Warn when an average charge jumps from one month to the next. The schema stays the same when it does."""
    jumps = []
    for before, after in pairwise(months):
        earlier = average_charges(before)
        for fare, new in average_charges(after).items():
            old = earlier[fare]
            if old and new and abs(new / old - 1) > Decimal(str(limit)):
                values = (format_decimal(round_half_up(value)) for value in (old, new))
                jumps.append("{} from US$ {} to US$ {} in {}".format(fare, *values, after["pickup_month"]))
    if not jumps:
        return []
    return [f"- **Average charge moved more than {limit:.0%} in one month**: {', '.join(jumps)}."]


def twice_note(months: list[dict], limit: float) -> list[str]:
    """Name the months in which too many records repeat a ride. Refunds do not count."""
    affected = [row for row in months if row["recorded_twice"] > Decimal(str(limit)) * row["trips"]]
    if not affected:
        return []
    worst = max(affected, key=lambda row: Decimal(row["recorded_twice"]) / row["trips"])
    records, charges = (sum(row[name] for row in affected) for name in ("recorded_twice", "amount_recorded_twice"))
    return [
        f"- **Rides recorded twice**: {records:,} records with US$ {format_decimal(charges)} repeat a ride, in "
        f"{', '.join(row['pickup_month'] for row in affected)}. The highest share is "
        f"{percentage(worst['recorded_twice'], worst['trips'], 1)}, in {worst['pickup_month']}. Gold keeps these "
        "records and counts them in trips_recorded_twice."
    ]


# The page


def months_from_january(last_month: str) -> str:
    """Name the months that the years are compared on, such as January–October."""
    last = int(last_month[5:])
    return month_name[1] + (f"–{month_name[last]}" if last > 1 else "")


def year_table(rows: list[dict], period: str) -> list[str]:
    first, last = rows[0], rows[-1]

    def line(title: str, column: str) -> tuple:
        return (title, *(int(row[column]) for row in rows), f"**{change(first[column], last[column])}**")

    coverage = [percentage(row["with_passenger_count"], row["trips"]) for row in rows]
    return markdown(
        [period, *(row["year"] for row in rows), f"{first['year']} to {last['year']}"],
        [
            line("Records", "trips"),
            line("Rides, each counted once", "rides"),
            line("Rides outside Flex Fare", "other_rides"),
            line("Records with a passenger count above zero", "with_passenger_count"),
            ("Passenger coverage", *coverage, ""),
        ],
    )


def month_table(rows: list[dict]) -> list[str]:
    def averages(row: dict) -> list[str]:
        means = average_charges(row).values()
        return ["no trips" if mean is None else format_decimal(round_half_up(mean)) for mean in means]

    return markdown(
        ["Pickup month", "Records", "Rides", "Flex Fare", "Charges (US$ million)", "Per Flex Fare trip", "Per other trip"]
        + ["Passenger coverage", "From other files", "Recorded twice"],
        [
            (
                row["pickup_month"],
                int(row["trips"]),
                int(row["rides"]),
                percentage(row["flex_fare"], row["trips"], 1),
                format_decimal(round_half_up(Decimal(row["total_amount"] or 0) / 1_000_000, 1) + 0, 1),  # No -0.0
                *averages(row),
                percentage(row["with_passenger_count"], row["trips"], 1),
                int(row["from_other_files"]),
                int(row["recorded_twice"]),
            )
            for row in rows
        ],
    )


def render_answers(results: dict) -> list[str]:
    """Write the answers, whatever engine computed them."""
    years, months = results["same_months"], results["months"]
    md = []
    if len(years) > 1:
        first, last, period = years[0], years[-1], months_from_january(months[-1]["pickup_month"])
        records, rides, others, counted = (
            movement(first[column], last[column])
            for column in ("trips", "rides", "other_rides", "with_passenger_count")
        )
        md += [
            "## Did yellow taxis grow?",
            "",
            f"**It depends on what you count.** From {period} {first['year']} to {period} {last['year']}, records "
            f"{records}. A ride can have more than one record, such as a refund. With each ride counted once, the "
            f"total {rides}, and outside Flex Fare it {others}. Keep only the rows with a passenger count above zero, "
            f"as a routine cleaning step would, and the same files say that trips {counted}.",
            "",
            *year_table(years, period),
            "",
        ]
    still_open = [row["pickup_month"] for row in months[-LATE_FILES:]]
    return [
        *md,
        "## Month by month",
        "",
        f"A trip counts in its local pickup month, even when TLC delivered it in the file of another month. Late "
        f"trips came up to {LATE_FILES} files after their month, so {' and '.join(still_open)} can still change.",
        "",
        *month_table(months),
        "",
    ]


def render(results: dict, checks: dict[str, bool]) -> list[str]:
    """Build the answers and their checks. The job supplies the header."""
    return [
        *render_answers(results),
        "## Checks",
        "",
        *(f"- [{'OK' if ok else 'MISMATCH'}] {name}" for name, ok in checks.items()),
        "",
        "The [acceptance job](../validation/check_acceptance.py) compares both Gold tables with the source files. "
        "[DuckDB](reproduce.py) computes the same tables from those files without any pipeline code.",
    ]

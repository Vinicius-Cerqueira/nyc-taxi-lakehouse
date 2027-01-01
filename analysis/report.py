"""Format the collected SQL results and check them, without a Spark session."""

from __future__ import annotations

import re
from decimal import ROUND_HALF_UP, Decimal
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
        "The published months follow each other without a gap": not missing_months(results["months"]),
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


# The page


def half_year_table(rows: list[dict]) -> list[str]:
    first, last = rows[0], rows[-1]

    def line(title: str, column: str) -> tuple:
        return (title, *(int(row[column]) for row in rows), f"**{change(first[column], last[column])}**")

    coverage = [percentage(row["with_passenger_count"], row["trips"]) for row in rows]
    return markdown(
        ["January–June", *(row["year"] for row in rows), f"{first['year']} to {last['year']}"],
        [
            line("All trips", "trips"),
            line("Outside Flex Fare", "other_fares"),
            line("With a passenger count", "with_passenger_count"),
            ("Passenger coverage", *coverage, ""),
        ],
    )


def month_table(rows: list[dict]) -> list[str]:
    def occupancy(row: dict) -> str:
        counted = row["with_passenger_count"]
        return format_decimal(Decimal(row["passengers"]) / counted, 3) if counted else "no count"

    return markdown(
        ["Pickup month", "Trips", "Flex Fare", "Charges (US$)", "Passenger coverage"]
        + ["Passengers per covered trip", "From other files"],
        [
            (
                row["pickup_month"],
                int(row["trips"]),
                percentage(row["flex_fare"], row["trips"], 1),
                format_decimal(row["total_amount"] or 0),
                percentage(row["with_passenger_count"], row["trips"], 1),
                occupancy(row),
                int(row["from_other_files"]),
            )
            for row in rows
        ],
    )


def render_answers(results: dict) -> list[str]:
    """Write the answers, whatever engine computed them."""
    halves, months = results["half_years"], results["months"]
    md = []
    if len(halves) > 1:
        first, last = halves[0], halves[-1]
        all_trips, others, counted = (
            movement(first[column], last[column]) for column in ("trips", "other_fares", "with_passenger_count")
        )
        md += [
            "## Did yellow taxis grow?",
            "",
            f"**It depends on which rows you keep.** Between the first halves of {first['year']} and "
            f"{last['year']}, recorded trips {all_trips}. Outside Flex Fare they {others}. Drop the rows without a "
            f"passenger count, as a routine cleaning step would, and the same files say that trips {counted}.",
            "",
            *half_year_table(halves),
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

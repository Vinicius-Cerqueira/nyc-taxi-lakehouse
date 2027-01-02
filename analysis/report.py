"""Format the collected SQL results and check them, without a Spark session."""

from __future__ import annotations

import re
from calendar import month_name
from collections.abc import Sequence
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from itertools import pairwise
from pathlib import Path

from sdp.gaps import ESTIMATES, INDICATOR_LIMIT, KnownGap, compare_with_indicator

# Who teaches the filter on the passenger count, on the New York taxi files
TAUGHT_BY = (
    "[Microsoft's tutorial](https://github.com/MicrosoftDocs/azure-docs/blob/main/articles/synapse-analytics/"
    "get-started-analyze-spark.md) and the [Data Engineering Zoomcamp](https://github.com/DataTalksClub/"
    "data-engineering-zoomcamp/blob/main/cohorts/2024/02-workflow-orchestration/homework.md) teach that filter on the "
    "New York taxi files, next to a distance above zero."
)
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


def clock(seconds: float) -> str:
    """Write seconds as minutes and seconds, as in 4:30."""
    whole = whole_seconds(seconds)
    return f"{whole // 60}:{whole % 60:02d}"


def whole_seconds(seconds: float) -> int:
    return int(round_half_up(repr(float(seconds)), 0))


def percentage(part: int, whole: int, places: int = 2) -> str:
    return format_decimal(round_half_up(Decimal(part) * 100 / Decimal(whole), places), places) + "%"


def change(before: int, after: int) -> str:
    """Write a change in percent. A change from zero has none."""
    if not before:
        return "n/a"
    return f"{round_half_up((Decimal(after) / before - 1) * 100, 1):+}%".replace("-", "−")


def difference(before: int, after: int) -> str:
    return f"{after - before:+,}".replace("-", "−")


def movement(before: int, after: int) -> str:
    """Say a change in words, as in rose 17.1%."""
    if not before:
        return f"went from 0 to {after:,}"
    percent = change(before, after)
    return f"{'fell' if percent.startswith('−') else 'rose'} {percent[1:]}"


def filled_changes(
    before: int, after: int, missing_before: tuple[int, int, int], missing_after: tuple[int, int, int] = (0, 0, 0)
) -> tuple[str, str]:
    """Return the change with the missing records filled in, and the range that their lowest and highest estimates give."""
    lowest = change(before + missing_before[2], after + missing_after[0])
    highest = change(before + missing_before[0], after + missing_after[2])
    return change(before + missing_before[1], after + missing_after[1]), f"{lowest} to {highest}"


def about(count: int) -> str:
    """Write an estimate with three digits. More would promise a precision that it does not have."""
    return f"{int(round_half_up(count, min(0, 3 - len(str(count))))):,}"


def day_range(first: date, last: date) -> str:
    """Write a range of days, naming each month and each year once."""
    if first == last:
        return spoken_day(last)
    same_month = (first.year, first.month) == (last.year, last.month)
    end = f"{last.day}, {last.year}" if same_month else spoken_day(last)
    return f"{spoken_day(first, year=first.year != last.year)} to {end}"


def spoken_day(day: date, year: bool = True) -> str:
    return f"{month_name[day.month]} {day.day}" + (f", {day.year}" if year else "")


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
        "Flex Fare and the other rides add up to all rides in every year": all(
            row["flex_rides"] + row["other_rides"] == row["rides"] for row in results["same_months"]
        ),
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


def gap_note(gaps: Sequence[KnownGap], months: list[dict]) -> list[str]:
    """Name the declared gaps of the published months. No check can see them, because each one believes the file."""
    published = {row["pickup_month"] for row in months}
    return [
        f"- **Days that the files miss**: TLC's files lack trips from {spoken_day(gap.first.date())} at {gap.first:%H:%M} "
        f"to {spoken_day(gap.last.date())} at {gap.last:%H:%M}. About {about(gap.missing_records[1])} records of providers "
        f"{' and '.join(map(str, gap.vendor_ids))} are missing, by estimate ([study]({Path(gap.evidence).name}))."
        for gap in gaps
        if gap.service == "yellow" and published & {f"{day:%Y-%m}" for day in gap.days()}
    ]


def changed_gap_note(gaps: Sequence[KnownGap]) -> list[str]:
    """Name the gaps that were measured in another version of a file. Their estimates stay out of the report."""
    return [
        f"- **A gap to measure again**: {' and '.join(f'`{name}`' for name, _ in gap.files)} changed after somebody "
        f"measured the trips that it misses ([study]({Path(gap.evidence).name})). It can have them now, so this report adds "
        "no estimate."
        for gap in gaps
        if gap.service == "yellow"
    ]


def indicator_note(months: list[dict], indicators: dict[tuple[str, str], float], service: str) -> list[str]:
    """Warn when a month leaves TLC's trips per day by more than the three months before it did."""
    trips = {row["pickup_month"]: row["trips"] for row in months}
    away, without, unjudged = compare_with_indicator(trips, indicators, service)
    notes = []
    if away:
        named = ", ".join(f"{month} ({signed(here)} against {signed(usual)})" for month, here, usual in away)
        notes.append(
            f"- **Away from TLC's monthly report**: the records per day are more than {INDICATOR_LIMIT} points from the "
            f"usual difference of the three months before in {named}. The files may be short or repeat records."
        )
    if without:
        later = f" {', '.join(unjudged)} cannot be compared with the three months before." if unjudged else ""
        notes.append(
            f"- **No indicator**: TLC's trips per day are not copied for {', '.join(without)}, so nothing outside the files "
            f"counts these months.{later}"
        )
    return notes


def signed(percent: Decimal) -> str:
    """Write −9.52%, or +0.00% for nothing."""
    return f"{round_half_up(percent) + 0:+.2f}%".replace("-", "−")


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
    """Name the months in which too many records seem to repeat a ride. Refunds do not count."""
    affected = [row for row in months if row["recorded_twice"] > Decimal(str(limit)) * row["trips"]]
    if not affected:
        return []
    worst = max(affected, key=lambda row: Decimal(row["recorded_twice"]) / row["trips"])
    records, charges = (sum(row[name] for row in affected) for name in ("recorded_twice", "amount_recorded_twice"))
    return [
        f"- **Probable duplicate records**: {records:,} records with US$ {format_decimal(charges)} seem to repeat a ride, in "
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
            line("Trip records", "trips"),
            line("Estimated rides", "rides"),
            line("Estimated rides outside Flex Fare", "other_rides"),
            line("Records with a passenger count above zero", "with_passenger_count"),
            ("Passenger coverage", *coverage, ""),
        ],
    )


def passenger_table(years: list[dict], recount: list[dict], last_month: str) -> list[str]:
    """Split the trip records of the first and the last year by their passenger count. A filter keeps one part."""
    ends = [years[0]["year"], years[-1]["year"]]
    months = {year: [row for row in recount if year <= row["pickup_month"] <= year + last_month[4:]] for year in ends}

    def line(title: str, column: str, mark: str = "") -> tuple:
        before, after = (sum(int(row[column]) for row in months[year]) for year in ends)
        return (title, before, after, f"{mark}{difference(before, after)}{mark}")

    return markdown(
        [f"Passenger count, {months_from_january(last_month)}", *ends, "Change"],
        [
            line("Above zero", "with_passenger_count"),
            line("Zero or less", "zero_count"),
            line("Missing", "missing_count"),
            line("All trip records", "trips", "**"),
        ],
    )


def last_year(years: list[dict], period: str) -> list[str]:
    """Say what each type of fare added to the change of the last year. Never use an older year in its place."""
    last = years[-1]
    name = str(int(last["year"]) - 1)
    before = next((row for row in years if row["year"] == name), None)
    if before is None:
        return [f"There is no comparison with {name}, because not all of its months from {period} are here.", ""]
    parts = (("Flex Fare", "flex_rides", ""), ("Other fares", "other_rides", ""), ("All", "rides", "**"))
    flex, others, total = (movement(before[column], last[column]) for _, column, _ in parts)
    return [
        f"**In the last year, estimated rides {total}.** From {period} {name} to {period} {last['year']}, Flex Fare rides "
        f"{flex} and the others {others}. These counts do not say why, or whether anyone moved from one to the other.",
        "",
        *markdown(
            [f"Estimated rides, {period}", name, last["year"], "Change", "Change in %"],
            [
                (title, int(before[column]), int(last[column]))
                + tuple(f"{mark}{text(before[column], last[column])}{mark}" for text in (difference, change))
                for title, column, mark in parts
            ],
        ),
        "",
    ]


def month_table(rows: list[dict]) -> list[str]:
    def averages(row: dict) -> list[str]:
        means = average_charges(row).values()
        return ["no trips" if mean is None else format_decimal(round_half_up(mean)) for mean in means]

    return markdown(
        ["Pickup month", "Trip records", "Estimated rides", "Flex Fare", "Charges (US$ million)", "Per Flex Fare trip"]
        + ["Per other trip", "Passenger coverage", "From other files", "Probable duplicates"],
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


def gap_lines(first: dict, last: dict, last_month: str, gaps: Sequence[KnownGap]) -> list[str]:
    """Say which compared period the files cut short, and show the changes with an estimate in the gap."""
    numbers = range(1, int(last_month[5:]) + 1)
    inside = [
        [gap for gap in gaps if gap.service == "yellow" and any(f"{day:%Y-%m}" in period for day in gap.days())]
        for period in ({f"{row['year']}-{number:02}" for number in numbers} for row in (first, last))
    ]
    if not any(inside):
        return []
    before, after = (
        {name: tuple(map(sum, zip((0, 0, 0), *(getattr(gap, name) for gap in found), strict=False))) for name in ESTIMATES}
        for found in inside
    )
    found = [gap for period in inside for gap in period]
    short = " and ".join(dict.fromkeys(f"{month_name[day.month]} {day.year}" for gap in found for day in gap.days()))
    rows = []
    for title, column, name in (
        ("Trip records", "trips", "missing_records"),
        ("Estimated rides", "rides", "missing_rides"),
        ("Records with a passenger count above zero", "with_passenger_count", "missing_with_passengers"),
    ):
        filled, limits = filled_changes(first[column], last[column], before[name], after[name])
        rows.append((title, change(first[column], last[column]), f"**{filled}**", limits))
    header = f"{months_from_january(last_month)}, {first['year']} to {last['year']}"
    total = sum(gap.missing_records[1] for gap in found)
    return [
        f"**The files of {short} are short.** About {about(total)} records are missing. With an estimate in their place, "
        f"the changes above are these ([how it is estimated]({Path(found[0].evidence).name})):",
        "",
        *markdown([header, "Published", "Gap filled", "Lowest and highest"], rows),
        "",
    ]


def render_answers(results: dict, gaps: Sequence[KnownGap] = ()) -> list[str]:
    """Write the answers, whatever engine computed them."""
    years, months = results["same_months"], results["months"]
    md = []
    if len(years) > 1:
        first, last, last_month = years[0], years[-1], months[-1]["pickup_month"]
        period = months_from_january(last_month)
        records, rides, others, counted = (
            movement(first[column], last[column])
            for column in ("trips", "rides", "other_rides", "with_passenger_count")
        )
        md += [
            "## Did yellow taxis grow?",
            "",
            f"**It depends on what you count.** From {period} {first['year']} to {period} {last['year']}, trip records "
            f"{records}. A ride can have more than one record, such as a refund, and TLC publishes no trip ID. The "
            f"estimated rides {rides}, and outside Flex Fare they {others}. Keep only the rows with a passenger count "
            f"above zero, as a cleaning step would, and the same files say that trips {counted}. {TAUGHT_BY}",
            "",
            *year_table(years, period),
            "",
            "**Why the filter changes the answer.** It keeps the first row of this table and drops the next two. A Flex "
            "Fare trip comes without a passenger count, and a provider sends zero when the driver enters nothing.",
            "",
            *passenger_table(years, results["recount"], last_month),
            "",
            *gap_lines(first, last, last_month, gaps),
            "## What changed in the last year?",
            "",
            *last_year(years, period),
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


def render(results: dict, checks: dict[str, bool], gaps: Sequence[KnownGap] = ()) -> list[str]:
    """Build the answers and their checks. The job supplies the header."""
    return [
        *render_answers(results, gaps),
        "## Checks",
        "",
        *(f"- [{'OK' if ok else 'MISMATCH'}] {name}" for name, ok in checks.items()),
        "",
        "The [acceptance job](../validation/check_acceptance.py) compares both Gold tables with the source files. "
        "[DuckDB](reproduce.py) computes the same tables from those files without any pipeline code.",
    ]

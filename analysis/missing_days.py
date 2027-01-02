"""Show the days that TLC's files lost with python -m analysis.missing_days, and compare the tables with the page.

DuckDB reads the 47 yellow and the 47 green files in data/, downloads the ones that are not there and checks their
SHA-256. It compares the trips of each provider and day with the weeks around, and writes the two small tables of
docs/missing-days/ and the picture of the page. --open-data also asks NYC Open Data for the trips of four days. No Databricks account is needed."""

import argparse
import csv
import json
from calendar import month_name, monthrange
from collections.abc import Iterable, Sequence
from datetime import date, time, timedelta
from decimal import Decimal
from itertools import takewhile
from pathlib import Path
from statistics import median
from urllib.parse import urlencode
from urllib.request import urlopen

import duckdb

from analysis.report import (
    about,
    change,
    day_range,
    filled_changes,
    load_queries,
    markdown,
    months_from_january,
    movement,
    percentage,
    round_half_up,
    spoken_day,
)
from analysis.reproduce import local_file
from sdp.config import load_config, load_manifest
from sdp.gaps import ESTIMATES, Estimate, KnownGap, load_indicators, load_known_gaps

ROOT = Path(__file__).resolve().parents[1]
CONFIGS = {"yellow": load_config(ROOT / "config/sdp.json"), "green": load_config(ROOT / "config/green.json")}
PAGE = Path(__file__).with_suffix(".md")
RESULTS = ROOT / "analysis/answers.md"
TABLES = ROOT / "docs/missing-days"
PICTURE = TABLES.with_suffix(".svg")
QUERIES = load_queries(Path(__file__).with_suffix(".sql"))
OPEN_DATA = "https://data.cityofnewyork.us/resource/4b4i-vvec.json"  # 2023 Yellow Taxi Trip Data
OPEN_DATA_DAYS = [date(2023, 9, day) for day in (15, 22, 23, 26)]  # A day before, two inside and one after

# The rule, in percent of the usual level and in trips a day, and the other limits that the page shows
LOW, KEEP, MINIMUM = 40, 75, 1000
LIMITS = [(low, keep) for keep in (75, 60) for low in (30, 40, 50, 60)]

# Chosen after the results, to show them: three days on which the city stopped, the silence of a provider that is too
# small for the rule, and the three ways in which TLC's report has followed the files.
STORMS = {date(2026, 1, 25): "snow", date(2026, 2, 23): "blizzard", date(2023, 12, 25): "Christmas"}
SMALL = (6, date(2026, 5, 26), date(2026, 5, 31))
PERIODS = (("2023-01", "2025-07"), ("2025-08", "2026-05"), ("2026-06", "2026-10"))

COUNTS = {"provider_1": "yellow 1", "provider_2": "yellow 2", "flex_fare": "flex fare", "green": "green"}
LEVELS = {"street_level": "street"} | {f"{column}_level": channel for column, channel in COUNTS.items()}
CHANNELS = ["Yellow, provider 1", "Yellow, provider 2", "Flex Fare", "Green taxis"]  # Names for COUNTS
DAY_COLUMNS = ["day", *COUNTS, *LEVELS]
MONTH_COLUMNS = ["service", "month", "records", "days", "per_day", "tlc_per_day", "difference"]
# The picture shows 13 days around September 23, 2023 and around February 23, 2026, next to each other
PANELS = ((date(2023, 9, 23), 72), (date(2026, 2, 23), 360))  # The day in the middle, and where the panel starts
SPAN, WIDTH, TOP, ZERO, FULL = 6, 260, 150, 340, Decimal("1.25")  # Days on each side, and the scale in SVG units
LINES = (("yellow", "street_level", "#c98500"), ("green", "green_level", "#3987e5"))
NUMBERS = ("no", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "eleven")
Quiet = tuple[date, str, int]  # The day, the service and the provider


# Counting


def study(db: duckdb.DuckDBPyConnection, files: dict[str, Sequence[Path]], start: date, end: date) -> None:
    """Count the trips of each provider and day from start until before end, and find the usual level of each day."""
    for service, paths in files.items():
        source = db.read_parquet([str(path) for path in paths], union_by_name=True, filename=True)
        source.create_view(f"{service}_files", replace=True)
    db.execute(f"SET VARIABLE first_day = DATE '{start}'; SET VARIABLE next_day = DATE '{end}'")
    for block in ("trips", "days", "levels"):
        db.execute(QUERIES[block])


def quiet_days(db: duckdb.DuckDBPyConnection, low: int = LOW, keep: int = KEEP, minimum: int = MINIMUM) -> list[Quiet]:
    """Find the days on which one provider falls and the other service does not."""
    return db.execute(QUERIES["quiet"], {"low": low, "keep": keep, "minimum": minimum}).fetchall()


def look_around(db: duckdb.DuckDBPyConnection, quiet: Sequence[Quiet]) -> None:
    """Keep the records of the quiet providers in the weeks around. The next questions read only these."""
    db.execute("CREATE OR REPLACE TEMP TABLE quiet (day DATE, service VARCHAR, provider BIGINT)")
    db.executemany("INSERT INTO quiet VALUES (?, ?, ?)", quiet)
    db.execute(QUERIES["around"])


def estimate(db: duckdb.DuckDBPyConnection) -> dict[str, Estimate]:
    """Return the lowest, the median and the highest total of the weeks. Half a trip is cut from a median."""
    _, *totals = zip(*week_totals(db), strict=True)
    return {name: (min(each), int(median(each)), max(each)) for name, each in zip(ESTIMATES, totals, strict=True)}


def week_totals(db: duckdb.DuckDBPyConnection) -> list[tuple[int, int, int, int]]:
    """Return how many days away each week is, and the records, rides and records with passengers that it has more."""
    return db.execute(QUERIES["missing"]).fetchall()


def studied_gap(gaps: Sequence[KnownGap]) -> KnownGap:
    """Return the gap of this page. The list can declare others, such as one of a smaller provider."""
    [gap] = [gap for gap in gaps if (gap.service, f"{gap.first:%Y-%m}") == ("yellow", "2023-09")]
    return gap


def check_declared(gap: KnownGap, quiet: Sequence[Quiet], missing: dict[str, Estimate]) -> None:
    """The reviewed list has to say what the files say. The report and the public tables believe it."""
    declared = [(day, gap.service, provider) for day in gap.days() for provider in gap.vendor_ids]
    if list(quiet) != declared:
        found, known = (", ".join(" ".join(map(str, each)) for each in days) for days in (quiet, declared))
        raise ValueError(f"The rule finds {found or 'no day'}, and config/known_gaps.json declares {known}")
    for name, values in missing.items():
        if values != getattr(gap, name):
            raise ValueError(f"{name} is {values}, and config/known_gaps.json has {getattr(gap, name)}")


def other_fares(db: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Count the yellow trips outside Flex Fare of each month, from every provider."""
    return {month: others for service, month, _, others, _ in months_of(db) if service == "yellow"}


def months_of(db: duckdb.DuckDBPyConnection) -> list[tuple[str, str, int, int, int]]:
    return db.execute(QUERIES["months"]).fetchall()


def yellow_trips(db: duckdb.DuckDBPyConnection, days: Sequence[date]) -> int:
    """Count every yellow trip of these days, Flex Fare included."""
    query = "SELECT coalesce(sum(records), 0)::BIGINT FROM days WHERE service = 'yellow' AND day IN (SELECT unnest($1))"
    return db.execute(query, [list(days)]).fetchone()[0]


def whole_days(gap: KnownGap) -> list[date]:
    """List the days that the gap covers from midnight to midnight."""
    return [day for day in gap.days() if day > gap.first.date() or gap.first.time() == time.min]


# The published files


def day_rows(db: duckdb.DuckDBPyConnection) -> list[dict]:
    """Put the channels of a day in one row: their trips, and their share of the usual level."""
    found = db.execute("SELECT day, channel, trips, usual FROM levels").fetchall()
    trips = {(day, channel): (count, usual) for day, channel, count, usual in found}
    rows = []
    for day in sorted({day for day, *_ in found}):
        here = {channel: trips.get((day, channel), (0, None)) for channel in LEVELS.values()}
        counts = {column: here[channel][0] for column, channel in COUNTS.items()}
        rows.append({"day": str(day)} | counts | {column: level(*here[channel]) for column, channel in LEVELS.items()})
    return rows


def level(trips: int, usual: float | None) -> Decimal | None:
    return round_half_up(Decimal(trips) / Decimal(usual), 3) if usual else None


def month_rows(db: duckdb.DuckDBPyConnection, indicators: dict[tuple[str, str], float]) -> list[dict]:
    """Compare the records per day of each month with TLC's own trips per day, in percent."""
    rows = []
    for service, month, records, *_ in months_of(db):
        days, official = monthrange(int(month[:4]), int(month[5:]))[1], indicators.get((service, month))
        row = {"service": service, "month": month, "records": records, "days": days}
        row |= {"per_day": round_half_up(Decimal(records) / days, 1), "tlc_per_day": None, "difference": None}
        if official:
            whole = int(official) if official == int(official) else official
            row |= {"tlc_per_day": whole, "difference": against(records, days, official)}
        rows.append(row)
    return rows


def against(records: int, days: int, official: float) -> Decimal:
    """Return how far the records per day are from TLC's trips per day, in percent. Zero has no sign."""
    return round_half_up((Decimal(records) / days / Decimal(official) - 1) * 100) + 0


def write_tables(folder: Path, days: Iterable[dict], months: Iterable[dict]) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for name, columns, rows in (("days", DAY_COLUMNS, days), ("months", MONTH_COLUMNS, months)):
        with (folder / f"{name}.csv").open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, columns, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


def read_table(path: Path) -> list[dict]:
    """Read a published table with its types. The page and the picture show what it says."""

    def typed(name: str, value: str):
        if name in ("day", "service", "month") or not value:
            return value or None
        return Decimal(value) if "." in value else int(value)

    with path.open(encoding="utf-8", newline="") as lines:
        return [{name: typed(name, value) for name, value in row.items()} for row in csv.DictReader(lines)]


def published(page: Path, header: str) -> dict[str, list[str]]:
    """Read the table of a page that starts with this header, by the first cell of each row."""
    lines = page.read_text(encoding="utf-8").splitlines()
    start = next(number for number, line in enumerate(lines) if line.startswith(header))
    table = takewhile(lambda line: line.startswith("|"), lines[start:])
    return {name: cells for name, *cells in ([cell.strip(" *") for cell in line[1:-1].split("|")] for line in table)}


def published_rides(months: Iterable[dict]) -> dict[str, int]:
    """Read the estimated rides of each month from the results. To group the records of every file again would take
    longer than the rest of this study. The records have to be the ones that were counted here."""
    table = published(RESULTS, "| Pickup month |")
    for row in months:
        if row["service"] == "yellow" and table[row["month"]][0] != f"{row['records']:,}":
            raise ValueError(f"{RESULTS.name} has {table[row['month']][0]} records in {row['month']}, not {row['records']:,}")
    return {month: int(cells[1].replace(",", "")) for month, cells in table.items() if month.startswith("20")}


def published_years() -> tuple[dict, dict]:
    """Read the first and the last year of the results, in the columns of analysis/answers.sql."""
    table = published(RESULTS, "| January")
    *years, _ = next(iter(table.values()))
    names = {"trips": "Trip records", "rides": "Estimated rides", "other_rides": "Estimated rides outside Flex Fare"}
    names |= {"with_passenger_count": "Records with a passenger count above zero"}
    rows = [
        {"year": year} | {column: int(table[name][number].replace(",", "")) for column, name in names.items()}
        for number, year in enumerate(years)
    ]
    return rows[0], rows[-1]


# The picture


def picture(days: Iterable[dict]) -> str:
    """Draw yellow outside Flex Fare and green in the two weeks, from the published days and with one scale."""
    levels = {row["day"]: row for row in days}
    title = "One of these is a blizzard. The other is missing data."
    said = " ".join(
        f"On {spoken_day(middle)}, yellow taxis outside Flex Fare were at {100 * levels[str(middle)]['street_level']:.0f}% "
        f"of their usual level and green taxis at {100 * levels[str(middle)]['green_level']:.0f}%."
        for middle, _ in PANELS
    )
    parts = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="640" height="412" viewBox="0 0 640 412" role="img" '
        'aria-labelledby="title desc">',
        f'  <title id="title">{title}</title>',
        f'  <desc id="desc">Trips per day as a share of the usual level. {said}</desc>',
        '  <rect width="640" height="412" rx="16" fill="#0e1e2c"/>',
        '  <g font-family="Segoe UI, Arial, sans-serif">',
        words(24, 40, "One of these is a blizzard.", 24, bold=True),
        words(24, 70, "The other is missing data.", 24, bold=True),
        words(24, 100, "Trips per day, where 100% is a usual day", 18),
    ]
    for share in (Decimal(0), Decimal("0.5"), Decimal(1)):
        y = height(share)
        parts.append(words(62, y + 6, f"{100 * share:.0f}%", 16, anchor="end"))
        for number, (_, left) in enumerate(PANELS):
            name = ' id="zero"' if share == 0 and number == 0 else ""
            parts.append(f'    <path{name} d="M{left} {y} H{left + WIDTH}" stroke="#c1ceda" stroke-opacity="0.25"/>')
    for middle, left in PANELS:
        shown = [middle + timedelta(days=step) for step in range(-SPAN, SPAN + 1)]
        parts.append(words(left, 136, f"{middle:%B %Y}", 18, bold=True))
        for line, column, colour in LINES:
            values = [levels[str(day)][column] for day in shown]
            points = " L".join(f"{left + number * WIDTH / (2 * SPAN):.1f} {height(value)}" for number, value in enumerate(values))
            parts.append(
                f'    <path id="{line}-{middle.year}" d="M{points}" fill="none" stroke="{colour}" stroke-width="2.5" '
                f'stroke-linejoin="round" data-values="{" ".join(map(str, values))}"/>'
            )
        for day, x, anchor in ((shown[0], left, "start"), (middle, left + WIDTH // 2, "middle"), (shown[-1], left + WIDTH, "end")):
            parts.append(words(x, 364, f"{day:%b} {day.day}", 16, anchor=anchor))
    parts += [
        words(202, 178, "Green taxis", 16, bold=True, anchor="middle"),
        words(200, 322, "Yellow", 16, bold=True, anchor="middle"),
        words(24, 394, "Yellow counts the taxi trips outside Flex Fare.", 16),
        "  </g>",
        "</svg>",
    ]
    return "\n".join(parts) + "\n"


def height(share: Decimal) -> float:
    return round(float(ZERO - share / FULL * (ZERO - TOP)), 1)


def words(x: float, y: float, text: str, size: int, bold: bool = False, anchor: str = "start") -> str:
    colour, weight = ("#f7fafc", 700) if bold else ("#c1ceda", 400)
    return (
        f'    <text x="{x}" y="{y:g}" font-size="{size}" font-weight="{weight}" text-anchor="{anchor}" '
        f'fill="{colour}">{text}</text>'
    )


# The tables of the page


def day_table(days: Iterable[dict], gap: KnownGap) -> list[str]:
    """Show the days of the gap between the whole days next to it."""
    first, last = (str(moment.date() + timedelta(days=step)) for moment, step in ((gap.first, -1), (gap.last, 1)))
    rows = [(spoken_day(date.fromisoformat(row["day"])), *(row[name] for name in COUNTS)) for row in days if first <= row["day"] <= last]
    return markdown(["Trips per day", *CHANNELS], rows)


def storm_table(days: Iterable[dict], gap: KnownGap) -> list[str]:
    """Put the days of the gap next to the days on which the city stopped."""
    levels, rows = {row["day"]: row for row in days}, []
    for day, name in (dict.fromkeys(whole_days(gap), "missing data") | STORMS).items():
        shares = (f"{100 * levels[str(day)][f'{column}_level']:.1f}%" for column in COUNTS)
        rows.append((f"{spoken_day(day)}, {name}", *shares))
    return markdown(["Share of the usual level", *CHANNELS], rows)


def signed(percent: Decimal) -> str:
    return f"{percent:+.2f}%".replace("-", "−")


def official_rows(db: duckdb.DuckDBPyConnection, months: Iterable[dict], gap: KnownGap) -> list[tuple[dict, int, int]]:
    """Return the month of the gap and its neighbors, each with its records and days outside the whole days of the gap."""
    near = [gap.first.date().replace(day=1) + timedelta(days=step) for step in (-1, 1, 31)]
    rows = {row["month"]: row for row in months if row["service"] == gap.service}
    found = []
    for month in (f"{day:%Y-%m}" for day in near):
        empty = [day for day in whole_days(gap) if f"{day:%Y-%m}" == month]
        found.append((rows[month], rows[month]["records"] - yellow_trips(db, empty), rows[month]["days"] - len(empty)))
    return found


def official_table(db: duckdb.DuckDBPyConnection, months: Iterable[dict], gap: KnownGap) -> list[str]:
    """Compare the month of the gap with TLC's report, with and without its empty days."""
    lines = []
    for row, records, days in official_rows(db, months, gap):
        official = row["tlc_per_day"]
        cells = [month_name[int(row["month"][5:])], official, per_day(row["records"], row["days"])]
        cells.append(signed(against(row["records"], row["days"], official)))
        rest = (per_day(records, days), signed(against(records, days, official))) if days < row["days"] else ("", "")
        lines.append((*cells, *rest))
    header = [f"Yellow trips per day, {gap.first.year}", "TLC's report", "The files", "Difference"]
    return markdown([*header, f"Without {listed(whole_days(gap), 'and')}", "Difference"], lines)


def per_day(records: int, days: int) -> int:
    return int(round_half_up(Decimal(records) / days, 0))


def listed(days: Sequence[date], word: str) -> str:
    """Write days of one month as in September 22, 23 and 24."""
    *first, last = (str(day.day) for day in days)
    return f"{month_name[days[0].month]} {', '.join(first)} {word} {last}" if first else spoken_day(days[0], year=False)


CHANGES = {  # The row of each published change, its column, and the estimate that fills it
    "Trip records": ("trips", "missing_records"),
    "Estimated rides": ("rides", "missing_rides"),
    "Estimated rides outside Flex Fare": ("other_rides", "missing_rides"),
    "Records with a passenger count above zero": ("with_passenger_count", "missing_with_passengers"),
}


def change_table(first: dict, last: dict, missing: dict[str, Estimate], last_month: str) -> list[str]:
    """Fill the first year of every published change."""
    rows = []
    for title, (column, name) in CHANGES.items():
        lowest, middle, highest = missing[name]
        filled, limits = filled_changes(first[column], last[column], missing[name])
        between = f"{lowest:,} to {highest:,}"
        rows.append((title, middle, between, change(first[column], last[column]), f"**{filled}**", limits))
    header = [f"{months_from_january(last_month)}, {first['year']} to {last['year']}", f"Missing in {first['year']}"]
    return markdown([*header, "Lowest and highest", "Published", "Gap filled", "Lowest and highest"], rows)


def clue_changes(trips: dict[str, int], last_month: str) -> dict[str, tuple[int, int]]:
    """Pair each month of the first year with the same month of the last one."""
    first = min(trips)[:4]
    numbers = range(1, int(last_month[5:]) + 1)
    return {month_name[n]: (trips[f"{first}-{n:02}"], trips[f"{last_month[:4]}-{n:02}"]) for n in numbers}


def clue_table(trips: dict[str, int], last_month: str) -> list[str]:
    pairs = clue_changes(trips, last_month)
    row = (f"{min(trips)[:4]} to {last_month[:4]}", *(change(*pair) for pair in pairs.values()))
    return markdown(["Outside Flex Fare", *pairs], [row])


def rule_table(db: duckdb.DuckDBPyConnection, gap: KnownGap, minimum: int = MINIMUM) -> list[str]:
    """Count the days that other limits find."""
    rows = []
    for low, keep in LIMITS:
        days = {day for day, *_ in quiet_days(db, low, keep, minimum)}
        others = [day for day in days if (day.year, day.month) != (gap.first.year, gap.first.month)]
        mark = "**" if (low, keep) == (LOW, KEEP) else ""
        rows.append(tuple(f"{mark}{cell}{mark}" for cell in (f"{low}%", f"{keep}%", len(days), len(others))))
    header = ["The provider falls under", "The other service keeps", "Days found", f"Not in {gap.first:%B %Y}"]
    return markdown(header, rows, text_columns=0)


def silence_of(db: duckdb.DuckDBPyConnection, provider: int, first: date, last: date) -> dict[str, list[int]]:
    """Count the trips of a provider on the same weekdays of the week before, on these days and in the week after."""
    query = "SELECT coalesce(sum(records), 0)::BIGINT FROM days WHERE service = ? AND provider = ? AND day BETWEEN ? AND ?"
    return {
        service: [db.execute(query, [service, provider, *span]).fetchone()[0] for span in three_weeks(first, last)]
        for service in ("green", "yellow")
    }


def three_weeks(first: date, last: date) -> list[tuple[date, date]]:
    return [(first + timedelta(weeks=week), last + timedelta(weeks=week)) for week in (-1, 0, 1)]


def silence_table(silence: dict[str, list[int]], provider: int, first: date, last: date) -> list[str]:
    header = [f"Trips of provider {provider}", *(day_range(*span) for span in three_weeks(first, last))]
    return markdown(header, [(service.capitalize(), *trips) for service, trips in silence.items()])


def period_table(
    months: Iterable[dict], rides: dict[str, int], gap: KnownGap, periods: Sequence[tuple[str, str]] = PERIODS
) -> list[str]:
    """Show between which differences the files stay, when they are compared with TLC's report."""
    rows = []
    for first, last in periods:
        found = differences(months, rides, gap, first, last)
        name = month_range(first, last)
        if first <= f"{gap.first:%Y-%m}" <= last:
            name += f", without {gap.first:%B %Y}"
        rows.append((name, *(signed(pick(each)) for each in found for pick in (min, max))))
    header = ["Files against TLC's report", "Trip records, lowest", "Highest", "Estimated rides, lowest", "Highest"]
    return markdown(header, rows)


def differences(
    months: Iterable[dict], rides: dict[str, int], gap: KnownGap, first: str, last: str
) -> tuple[list[Decimal], list[Decimal]]:
    """Return how far the records and the rides of each yellow month are from the report. The month of the gap is out."""
    rows = [row for row in months if row["service"] == "yellow" and first <= row["month"] <= last]
    rows = [row for row in rows if row["month"] != f"{gap.first:%Y-%m}"]
    counts = ([row["records"] for row in rows], [rides[row["month"]] for row in rows])
    return tuple(
        [against(count, row["days"], row["tlc_per_day"]) for row, count in zip(rows, each, strict=True)] for each in counts
    )


def month_range(first: str, last: str) -> str:
    """Write months as in June to October 2026, naming the year once."""
    start, end = (f"{month_name[int(month[5:])]} {month[:4]}" for month in (first, last))
    if first == last:
        return end
    return f"{start.split()[0] if first[:4] == last[:4] else start} to {end}"


# The sentences of the page whose numbers are in no table


def lead_line(db: duckdb.DuckDBPyConnection, gap: KnownGap, missing: dict[str, Estimate]) -> str:
    left = sum(edges(db, gap)[-1])
    end = "that day" if gap.first.date() == gap.last.date() else spoken_day(gap.last, year=False)
    return (
        f"From {spoken_day(gap.first)} at {gap.first:%H:%M} to the end of {end}, TLC's files have {left:,} yellow trips "
        f"outside Flex Fare. About {about(missing['missing_records'][1])} are missing."
    )


def edges(db: duckdb.DuckDBPyConnection, gap: KnownGap) -> list[tuple[int, ...]]:
    """Return one tuple per question of the query, with a number for each provider."""
    moments = {"first": gap.first, "after": gap.last + timedelta(minutes=1)}
    return list(zip(*db.execute(QUERIES["edges"], moments).fetchall(), strict=True))


def edges_line(db: duckdb.DuckDBPyConnection, gap: KnownGap) -> str:
    """Say how each provider stops and comes back."""
    before, first, last, after, _ = edges(db, gap)

    def each(counts: tuple[int, ...]) -> str:
        return " and ".join(f"{count:,}" for count in counts) if any(counts) else "none"

    return (
        f"At {gap.first - timedelta(minutes=1):%H:%M} they have {each(before)} pickups, and at {gap.first:%H:%M} {each(first)}. "
        f"In the last hour of {spoken_day(gap.last, year=False)} they have {each(last)}, and in the next one {each(after)}."
    )


def under_way_line(db: duckdb.DuckDBPyConnection, gap: KnownGap) -> str:
    """Show that a trip is in the files when it began before the gap, whatever its end is."""
    counts = dict(db.execute(QUERIES["under_way"], {"first": gap.first}).fetchall())
    ours = counts.pop(0)
    return (
        f"{ours:,} trips that began before {gap.first:%H:%M} ended after it, and they are in the file. On the eight "
        f"{gap.first:%A}s around, {min(counts.values()):,} to {max(counts.values()):,} did."
    )


def share_line(db: duckdb.DuckDBPyConnection) -> str:
    query = "SELECT sum(records) FILTER (provider IN (1, 2)), sum(records) FROM days WHERE service = 'yellow' AND NOT flex_fare"
    return f"Providers 1 and 2 have {percentage(*map(int, db.execute(query).fetchone()), 0)} of these trips."


def copy_line(db: duckdb.DuckDBPyConnection) -> str:
    """Give the counts that --open-data compares for the days inside the gap."""
    (one, first), (two, second) = ((yellow_trips(db, [day]), spoken_day(day, year=False)) for day in OPEN_DATA_DAYS[1:3])
    return f"{one:,} trips on {first} and {two:,} on {second}"


def official_line(db: duckdb.DuckDBPyConnection, months: Iterable[dict], gap: KnownGap) -> str:
    _, (row, records, days), _ = official_rows(db, months, gap)
    return (
        f"It gives {row['tlc_per_day']:,} trips per day. The files have {per_day(row['records'], row['days']):,} over the "
        f"{row['days']} days of the month and {per_day(records, days):,} over the {days} days that are not "
        f"{listed(whole_days(gap), 'or')}."
    )


def change_line(first: dict, last: dict, missing: dict[str, Estimate]) -> str:
    filled, _ = filled_changes(first["trips"], last["trips"], missing["missing_records"])
    return f"the records grew by about {filled[1:]}, and not by {change(first['trips'], last['trips'])[1:]}"


def weeks_line(db: duckdb.DuckDBPyConnection, gap: KnownGap) -> str:
    """Name the weeks with the lowest totals. Without them the range is narrow."""
    (_, one), (_, two), *others = sorted((records, shift) for shift, records, *_ in week_totals(db))
    starts = (spoken_day(gap.first.date() + timedelta(days=shift), year=False) for shift in sorted((one, two)))
    return (
        f"The two lowest totals come from the weeks of {' and '.join(starts)}. The other {NUMBERS[len(others)]} are between "
        f"{others[0][0]:,} and {others[-1][0]:,} records."
    )


def before_line(days: Iterable[dict], gap: KnownGap) -> str:
    """Show how busy the same taxis were just before the gap. Under the usual level, the estimate may be too high."""
    near = [gap.first.date() - timedelta(days=number) for number in (2, 1)]
    levels = {row["day"]: row["street_level"] for row in days}
    shares = " and ".join(f"{100 * levels[str(day)]:.0f}%" for day in near)
    return f"On {listed(near, 'and')} the same trips were at {shares} of their usual level."


def clue_line(trips: dict[str, int], last_month: str, gap: KnownGap) -> str:
    """Say how much the month of the gap fell, and between which changes the other months are."""
    pairs = clue_changes(trips, last_month)
    if rose := [month for month, (before, after) in pairs.items() if after >= before]:
        raise ValueError(f"{', '.join(rose)} did not fall outside Flex Fare. The page says that every month did")
    falls = {month: change(*pair)[1:] for month, pair in pairs.items()}
    short = falls.pop(month_name[gap.first.month])
    lowest, highest = (pick(falls.values(), key=lambda fall: Decimal(fall[:-1])) for pick in (min, max))
    return f"{month_name[gap.first.month]} fell {short}. The other {NUMBERS[len(falls)]} months fell {lowest} to {highest}."


def rule_line(days: Sequence[dict], gap: KnownGap) -> str:
    """Say what the rule finds. check_declared has compared it with the gap."""
    providers = " and ".join(map(str, gap.vendor_ids))
    return (
        f"In {len(days):,} days it finds {day_range(gap.first.date(), gap.last.date())}, for {gap.service} providers {providers}, "
        "and nothing else."
    )


def holiday_line(db: duckdb.DuckDBPyConnection, gap: KnownGap, minimum: int = MINIMUM) -> str:
    """Name the days that a looser pair of limits adds. A reader can look them up in a calendar."""
    low, keep = 50, 60
    days = sorted({day for day, *_ in quiet_days(db, low, keep, minimum)} - set(gap.days()))
    *first, last = map(spoken_day, days)
    return f"At {low}% and {keep}% it also finds {', '.join(first)} and {last}."


def steady_line(days: Iterable[dict], gap: KnownGap) -> str:
    """Say why Flex Fare is not under the rule."""
    inside = {str(day) for day in gap.days()}
    flex, others = (
        sum(row[name] < Decimal("0.5") for row in days if row["day"] not in inside) for name in ("flex_fare_level", "street_level")
    )
    return (
        f"Flex Fare is under half of its usual level on {flex} days, and the other trips of the same providers on {others}, "
        "without the days of the gap."
    )


def green_line(months: Iterable[dict]) -> str:
    """Show that TLC's report saw the silence of the small provider."""
    month = f"{SMALL[1]:%Y-%m}"
    found = {row["month"]: row["difference"] for row in months if row["service"] == "green"}
    here = found.pop(month)
    if min(found.values()) <= here:
        raise ValueError(f"{month} is not the month in which the green files are furthest below TLC's report")
    return (
        f"In {SMALL[1]:%B %Y} the green files have {-here}% fewer trips per day than TLC's report. In the other {len(found)} "
        f"months they are never more than {max(Decimal(0), -min(found.values()))}% below it."
    )


def small_line(months: Iterable[dict], silence: dict[str, list[int]], last_month: str) -> str:
    """Say what the silence of the small provider would change, if its days are filled from the week before."""
    records = {row["month"]: row["records"] for row in months if row["service"] == "green"}
    before, after = (
        sum(count for month, count in records.items() if month[:4] == year and month[4:] <= last_month[4:])
        for year in (str(int(last_month[:4]) - 1), last_month[:4])
    )
    filled = after + silence["green"][0] - silence["green"][1]
    return f"If it lost them, green taxis {movement(before, filled)} in the last year, and not {change(before, after)[1:]}."


def rides_line(months: Iterable[dict], rides: dict[str, int], gap: KnownGap) -> str:
    """Say how close the report is to the rides in the first period."""
    first, last = PERIODS[0]
    _, by_rides = differences(months, rides, gap, first, last)
    return f"Until {month_range(last, last)} the report is within {max(map(abs, by_rides))}% of the estimated rides."


def equal_line(months: Iterable[dict]) -> str:
    """Name the months in which the report is the number of records per day, to the trip."""
    rows = [row for row in months if row["service"] == "yellow"]
    equal = [row["month"] for row in rows if per_day(row["records"], row["days"]) == row["tlc_per_day"]]
    between = [row["month"] for row in rows if equal[0] <= row["month"] <= equal[-1]]
    if others := sorted(set(between) - set(equal)):
        raise ValueError(f"TLC's report is not the number of records in {', '.join(others)}")
    return f"From {month_range(equal[0], equal[-1])} it equals the records per day, to the trip."


# The other copy of the city


def compare_open_data(db: duckdb.DuckDBPyConnection, days: Sequence[date]) -> list[str]:
    """Ask NYC Open Data for the yellow trips of these days. A difference stops the command."""
    try:
        theirs = [open_data_trips(day) for day in days]
    except OSError as error:
        return [f"NYC Open Data did not answer, so nothing was compared with it: {error}"]
    for day, trips in zip(days, theirs, strict=True):
        if trips != (ours := yellow_trips(db, [day])):
            raise ValueError(f"NYC Open Data has {trips:,} trips on {spoken_day(day)}, and the files have {ours:,}")
    *first, last = (f"{trips:,} on {spoken_day(day)}" for day, trips in zip(days, theirs, strict=True))
    return [f"NYC Open Data has the trips of the files: {' and '.join([', '.join(first), last] if first else [last])}."]


def open_data_trips(day: date) -> int:
    where = f"tpep_pickup_datetime >= '{day}T00:00:00' AND tpep_pickup_datetime <= '{day}T23:59:59'"
    with urlopen(f"{OPEN_DATA}?{urlencode({'$select': 'count(*) AS trips', '$where': where})}", timeout=60) as answer:
        return int(json.load(answer)[0]["trips"])


# The command


def source_files(service: str, folder: Path) -> list[Path]:
    """Return the approved files of the window, from the cache or from TLC's server."""
    cfg = CONFIGS[service]
    entries = {entry.file_name: entry for entry in load_manifest(cfg.manifest)}
    return [local_file(entries[name], folder) for name in cfg.expected_files()]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--open-data", action="store_true", help="also ask NYC Open Data for the trips of four days")
    args = parser.parse_args(argv)
    cache, cfg = ROOT / "data", CONFIGS["yellow"]
    cache.mkdir(exist_ok=True)
    files = {service: source_files(service, cache) for service in CONFIGS}
    gap = studied_gap(load_known_gaps(cfg.known_gaps))
    last_month = cfg.months()[-1]
    with duckdb.connect() as db:
        study(db, files, cfg.start, cfg.end)
        quiet = quiet_days(db)
        look_around(db, quiet)
        missing = estimate(db)
        check_declared(gap, quiet, missing)
        outputs = [TABLES / "days.csv", TABLES / "months.csv", PICTURE]
        before = {path.name: path.read_bytes() for path in outputs if path.exists()}
        write_tables(TABLES, day_rows(db), month_rows(db, load_indicators(cfg.indicators)))
        days, months = (read_table(TABLES / f"{name}.csv") for name in ("days", "months"))
        PICTURE.write_text(picture(days), encoding="utf-8", newline="\n")
        rides, years, trips, silence = published_rides(months), published_years(), other_fares(db), silence_of(db, *SMALL)
        tables = [day_table(days, gap), storm_table(days, gap), official_table(db, months, gap)]
        tables += [change_table(*years, missing, last_month), clue_table(trips, last_month), rule_table(db, gap)]
        tables += [silence_table(silence, *SMALL), period_table(months, rides, gap)]
        said = [lead_line(db, gap, missing), share_line(db), edges_line(db, gap), under_way_line(db, gap), copy_line(db)]
        said += [official_line(db, months, gap), change_line(*years, missing), weeks_line(db, gap), before_line(days, gap)]
        said += [clue_line(trips, last_month, gap), rule_line(days, gap), holiday_line(db, gap), steady_line(days, gap)]
        said += [green_line(months), small_line(months, silence, last_month), rides_line(months, rides, gap), equal_line(months)]
        compared = compare_open_data(db, OPEN_DATA_DAYS) if args.open_data else []
    print(f"{sum(map(len, files.values()))} files read with DuckDB {duckdb.__version__}")
    for table in [*tables, *([line] for line in [*said, *compared])]:
        print("", *table, sep="\n")
    changed = [path.name for path in outputs if before.get(path.name) != path.read_bytes()]
    print("\nEvery file is the published one." if not changed else f"\nChanged: {', '.join(changed)}")
    page = PAGE.read_text(encoding="utf-8")
    lines = page.splitlines()
    different = [line for table in tables for line in table if line not in lines] + [line for line in said if line not in page]
    if different:
        raise SystemExit("\n".join([f"\nThese lines are not on the page {PAGE.name}:", *different]))
    print(f"Every line matches {PAGE.name}.")


if __name__ == "__main__":
    main()

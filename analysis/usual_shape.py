"""Measure the usual shape of a month with python -m analysis.usual_shape, and compare it with the page.

DuckDB reads the monthly files of both services in data/, as analysis.missing_days caches and verifies them. The
numbers are the ground of the two checks that docs/what-would-pass.md recommends. No Databricks account is needed."""

from datetime import date, timedelta
from pathlib import Path

import duckdb

from analysis.missing_days import CONFIGS, ROOT, source_files
from analysis.report import markdown

PAGE = ROOT / "docs/what-would-pass.md"
PROVIDER = 30_000  # Trips in a month from which the quietest hour of one provider is looked at
AIRPORTS = "(132, 138)"  # JFK and LaGuardia
HOURS = """
    SELECT VendorID, hour({pickup}) AS hour, count(*) AS trips, max(total_amount) AS highest,
           count_if(PULocationID IN {airports}) AS pickups, count_if(DOLocationID IN {airports}) AS dropoffs,
           count_if(CAST({pickup} AS DATE) = $night) AS skipped, count_if(CAST({pickup} AS DATE) = $before) AS before
    FROM read_parquet($path) WHERE strftime({pickup}, '%Y-%m') = $month GROUP BY ALL"""
DISTANCE = "SELECT median(trip_distance) FROM read_parquet($path) WHERE strftime({pickup}, '%Y-%m') = $month"


def skipped_night(year: int) -> date:
    """The clock of New York goes from 2:00 to 3:00 on the second Sunday of March."""
    first = date(year, 3, 1)
    return first + timedelta(days=(6 - first.weekday()) % 7 + 7)


def measure(db, path: Path, pickup: str, month: str) -> dict:
    """Return the measures of the trips that the file of a month has in that month."""
    night, names = skipped_night(int(month[:4])), {"path": str(path), "month": month}
    query = HOURS.format(pickup=pickup, airports=AIRPORTS)
    cursor = db.execute(query, names | {"night": night, "before": night - timedelta(weeks=1)})
    rows = [dict(zip([column[0] for column in cursor.description], row, strict=True)) for row in cursor.fetchall()]

    def quietest(part: list[dict]) -> int:
        trips = {hour: sum(row["trips"] for row in part if row["hour"] == hour) for hour in range(24)}
        return min(trips, key=trips.get)

    vendors = [[row for row in rows if row["VendorID"] == vendor] for vendor in {row["VendorID"] for row in rows}]
    march = month[5:] == "03"
    return {
        "quietest": quietest(rows),
        "providers": [quietest(part) for part in vendors if sum(row["trips"] for row in part) >= PROVIDER],
        "ratio": sum(row["pickups"] for row in rows) / sum(row["dropoffs"] for row in rows),
        "distance": db.execute(DISTANCE.format(pickup=pickup), names).fetchone()[0],
        "skipped": sum(row["skipped"] for row in rows if row["hour"] == 2) if march else None,
        "before": sum(row["before"] for row in rows if row["hour"] == 2) if march else None,
        "trips": sum(row["trips"] for row in rows),
        "highest": max(row["highest"] for row in rows) if month[:4] == "2025" else None,
    }


def span(values, form: str = "{}") -> str:
    found = [value for value in values if value is not None]
    if not found:
        return "none"
    low, high = (form.format(value) for value in (min(found), max(found)))
    return low if low == high else f"{low} to {high}"


def table(measures: dict[str, list[dict]]) -> list[str]:
    """Write the ranges over the months of each service, which are in the order of the calendar."""

    def row(title: str, cell) -> tuple:
        return (title, *map(cell, measures.values()))

    def moves(months: list[dict]) -> str:
        steps = [abs(new["distance"] / old["distance"] - 1) for old, new in zip(months, months[1:], strict=False)]
        return f"{max(steps, default=0):.1%}"

    def spread(months: list[dict]) -> str:
        highest = [month["highest"] for month in months if month["highest"] is not None]
        return f"US$ {max(highest) / min(month['trips'] for month in months):,.2f}" if highest else "none"

    rows = [
        row("Monthly files", len),
        row("Quietest hour of a month", lambda months: span(m["quietest"] for m in months)),
        row("The same hour in UTC, 4 or 5 later", lambda months:
            f"{min(m['quietest'] for m in months) + 4} to {max(m['quietest'] for m in months) + 5}"),
        row(f"Quietest hour of a provider with {PROVIDER:,} trips in the month",
            lambda months: span(hour for m in months for hour in m["providers"])),
        row("Trips from 2:00 to 2:59 on the night that skips that hour", lambda months: span(m["skipped"] for m in months)),
        row("The same hour a week earlier", lambda months: span((m["before"] for m in months), "{:,}")),
        row("Pickups for each drop-off at JFK and LaGuardia", lambda months: span((m["ratio"] for m in months), "{:.2g}")),
        row("The same with the zones swapped", lambda months: span((1 / m["ratio"] for m in months), "{:.2g}")),
        row("Largest move of the median distance from the month before", moves),
        row("Highest charge of 2025, spread over the month with the fewest trips", spread),
    ]  # fmt: skip
    return markdown(["Over the monthly files", *(service.title() for service in measures)], rows)


def main() -> None:
    with duckdb.connect() as db:
        db.execute("SET enable_progress_bar = false")
        measures = {}
        for service, cfg in CONFIGS.items():
            files = dict(zip(cfg.expected_files(), source_files(service, ROOT / "data"), strict=True))
            measures[service] = [
                measure(db, files[f"{cfg.file_prefix}{month}.parquet"], cfg.service.pickup, month) for month in cfg.months()
            ]
    lines = table(measures)
    print(*lines, sep="\n")
    if different := [line for line in lines if line not in PAGE.read_text(encoding="utf-8").splitlines()]:
        raise SystemExit("\n".join([f"\nThese lines are not on the page {PAGE.name}:", *different]))
    print(f"\nEvery line matches {PAGE.name}.")


if __name__ == "__main__":
    (ROOT / "data").mkdir(exist_ok=True)
    main()

"""Compare the time from request to pickup of Uber and Lyft with python -m analysis.uber_lyft.

DuckDB reads TLC's high-volume file of October 2026 and its table of zones. The command downloads both to data/ once,
547 MB, checks their SHA-256 and then needs no network. It checks the results, writes the small tables of
docs/uber-lyft/ and two pictures, and compares the tables with the pages. No Databricks account is needed.
--month 2026-09 does the same with September, 510 MB, to see if the answers repeat.

Nobody approved these versions for the lakehouse, and no pipeline reads them. --trips reads any other month and writes
to a folder of its own."""

import argparse
import csv
import hashlib
from collections.abc import Iterable, Sequence
from datetime import date, timedelta
from pathlib import Path
from time import perf_counter

import duckdb

from analysis import uber_lyft_charts
from analysis.green import footer_schema
from analysis.report import clock, load_queries, markdown, percentage, round_half_up, whole_seconds
from analysis.reproduce import local_file
from sdp.config import load_manifest
from sdp.contracts import HVFHV_OBSERVED, delivery_month

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "config/hvfhv_manifest.json"
TABLES = ROOT / "docs/uber-lyft"  # With one folder per month
PICTURES = ROOT / "docs"
PAGES = (Path(__file__).with_suffix(".md"), ROOT / "docs/hvfhv-pilot.md")
QUERIES = load_queries(Path(__file__).with_suffix(".sql"))
Rows = list[dict]
MONTHS = ("2026-10", "2026-09")  # The one that the study describes, and the one that shows if it repeats

# Fixed before any zone was compared. The page says why.
LONG = 600  # Seconds. Ten minutes is next to the 90th percentile of both services.
LONG_SHARE = 0.2
WEEK_MINIMUM = 200  # Usable trips of each service in each of the four weeks, for a zone in some hours
ZONE_MINIMUM = 1000  # And in the month, for a whole zone
# Fixed before a second month was read. The pilot page has the other rules for it.
CLEAR = 10  # Seconds. Each company sends its own times, so a smaller gap does not say who was sooner.
# Chosen after the results, to say them in another way. No rule uses it.
SOON = 300  # Seconds

CITY = "New York City"
AREAS = (CITY, "Central Manhattan", "Everywhere else")
UNKNOWN = "Unknown place"
AIRPORTS = (132, 138)  # JFK and LaGuardia. Three trips of the month began at Newark.
MAIN = "Every usable interval"
RULES = {  # Which trips count. Each rule changes one thing.
    MAIN: "usable",
    "No request on a full five minutes": "usable AND NOT on_five_minutes",
    "No driver there before the request": "usable AND NOT driver_first",
    "Neither of them": "usable AND NOT on_five_minutes AND NOT driver_first",
    "Negative intervals stay in the order": "kind <> 'missing'",
    "No shared, wheelchair or MTA request": "usable AND NOT special",
    "No pickup at JFK or LaGuardia": f"usable AND coalesce(zone_id NOT IN {AIRPORTS}, true)",
}
REQUEST_CLOCK = "Hours and days of the request"
CELL = "zone_id, day_type, hours"
PERCENTILES = ("p50_seconds", "p90_seconds")
MIXES = {  # The cells that weigh the same on both sides, and the weight of each one
    "The mix of all trips": (CELL, "uber + lyft"),
    "Uber's mix": (CELL, "uber"),
    "Lyft's mix": (CELL, "lyft"),
    "The mix of all trips, hour by hour": ("zone_id, hour_of_week", "uber + lyft"),
}
ORDERS = {  # Who was sooner in all four weeks, at the median and at the 90th percentile
    ("Uber", "Uber"): "Uber at both",
    ("Lyft", "Lyft"): "Lyft at both",
    ("Uber", "Lyft"): "Uber at the median, Lyft at P90",
    ("Lyft", "Uber"): "Lyft at the median, Uber at P90",
}

KEYS = {
    "areas": ("service", "area", "rule"),
    "zones": ("service", "zone_id"),
    "zone_hours": ("service", "zone_id", "day_type", "hours"),
    "recurrent_weeks": ("service", "zone_id", "day_type", "hours", "week"),
    "first_places": ("rule", "rank"),
}
_COUNTS = ("records", "missing", "negative", "usable", "coverage", "p50_seconds", "p90_seconds", "over_10_min")
_PLACE = ("zone_id", "zone", "borough")
COLUMNS = {
    "areas": ("service", "month", "area", "rule", *_COUNTS[:3], "zero", *_COUNTS[3:-1], "over_5_min", "over_10_min"),
    "zones": ("service", "month", *_PLACE, "area", *_COUNTS, "compared"),
    "zone_hours": ("service", "month", *_PLACE, "day_type", "hours", *_COUNTS, "compared")
    + ("weeks_sooner_p50", "weeks_sooner_p90", "weeks_long"),
    "recurrent_weeks": ("service", "month", *_PLACE, "day_type", "hours", "week", "first_day", "last_day")
    + ("usable", "p50_seconds", "p90_seconds", "over_10_min"),
    "first_places": ("month", "rule", "rank", *_PLACE, "day_type", "hours", "usable", "over_10_min", "days", "per_day"),
}
_DECIMALS = {"coverage": 4, "p50_seconds": 1, "p90_seconds": 1, "per_day": 1}
_TEXT = {"service", "month", "area", "rule", "zone", "borough", "day_type", "hours", "first_day", "last_day", "compared"}


# Reading


def observed_files(folder: Path, month: str | None = None) -> list[Path]:
    """Reuse or download the observed trips of this month, if any, and the table of zones. Their bytes are checked."""
    folder.mkdir(parents=True, exist_ok=True)
    names = [f"fhvhv_tripdata_{month}.parquet"] if month else []
    entries = {entry.file_name: entry for entry in load_manifest(MANIFEST)}
    return [local_file(entries[name], folder, approved_only=False) for name in (*names, "taxi_zone_lookup.csv")]


def fetch(db: duckdb.DuckDBPyConnection, query: str, **names: str) -> Rows:
    result = db.execute(query.format(**names) if names else query)
    columns = [column[0] for column in result.description]
    return [dict(zip(columns, row, strict=True)) for row in result.fetchall()]


def first_and_next(month: str) -> tuple[date, date]:
    first = date.fromisoformat(f"{month}-01")
    return first, (first + timedelta(days=31)).replace(day=1)


def load(db: duckdb.DuckDBPyConnection, trips: Path, zones: Path, month: str) -> int:
    """Put the records of one month in a table, one row each, and return how many the file has."""
    if reasons := HVFHV_OBSERVED.differences(footer_schema(db, str(trips))):
        raise ValueError(f"{trips.name}: {'; '.join(reasons)}")
    first, after = first_and_next(month)
    for name, value in {"trip_file": str(trips), "zone_file": str(zones), "first_day": first, "next_month": after}.items():
        db.execute(f"SET VARIABLE {name} = {value!r}" if isinstance(value, str) else f"SET VARIABLE {name} = DATE '{value}'")
    for name, value in {"soon": SOON, "long": LONG, "long_share": LONG_SHARE, "week_minimum": WEEK_MINIMUM}.items():
        db.execute(f"SET VARIABLE {name} = {value}")
    licenses = db.execute("SELECT DISTINCT hvfhs_license_num FROM read_parquet(getvariable('trip_file')) ORDER BY 1").fetchall()
    if others := [str(code) for (code,) in licenses if code not in ("HV0003", "HV0005")]:
        raise ValueError(f"{', '.join(others)} is neither Uber nor Lyft. The page compares these two.")
    db.execute(QUERIES["zones"])
    if repeated := db.execute("SELECT zone_id FROM zones GROUP BY 1 HAVING count(*) > 1 ORDER BY 1").fetchall():
        raise ValueError(f"the table of zones has {', '.join(str(zone) for (zone,) in repeated)} more than once")
    db.execute("DROP TABLE IF EXISTS trips; DROP TABLE IF EXISTS weeks")
    if not db.execute("SELECT count(*) FROM duckdb_types() WHERE type_name = 'area'").fetchone()[0]:
        db.execute(QUERIES["types"])
    db.execute(QUERIES["trips"])
    records = db.execute("SELECT sum(num_rows)::BIGINT FROM parquet_file_metadata(?)", [str(trips)]).fetchone()[0]
    kept, others = db.execute("SELECT count(*) FROM trips").fetchone()[0], other_months(db)
    if kept + others != records:
        raise ValueError(f"{records:,} records became {kept + others:,} after the join with the zones")
    return records


def other_months(db: duckdb.DuckDBPyConnection) -> int:
    """Count the records whose pickup is in another month than the file says."""
    return db.execute("""
        SELECT count(*) FROM read_parquet(getvariable('trip_file'))
        WHERE pickup_datetime < getvariable('first_day') OR pickup_datetime >= getvariable('next_month')
    """).fetchone()[0]


# Calculating


def summarize(db: duckdb.DuckDBPyConnection, keys: Sequence[str], condition: str = "true") -> Rows:
    """Count the records of each group by class, with the percentiles of the usable ones."""
    return fetch(db, QUERIES["summary"], keys=", ".join(keys), condition=condition)


def same_mix(db: duckdb.DuckDBPyConnection, mix: str) -> Rows:
    cell, weight = MIXES[mix]
    return fetch(db, QUERIES["same_mix"], cell=cell, weight=weight)


def missing_days(db: duckdb.DuckDBPyConnection, month: str) -> list[str]:
    first, after = first_and_next(month)
    seen = set(db.execute("SELECT DISTINCT service::VARCHAR, pickup_day FROM trips").fetchall())
    days = [first + timedelta(days=number) for number in range((after - first).days)]
    return [f"{service} has no trip on {day}" for service in ("Uber", "Lyft") for day in days if (service, day) not in seen]


def area_rows(db: duckdb.DuckDBPyConnection) -> Rows:
    """The city and its parts under every rule. Only the main rule counts the classes, because the others filter them."""
    rows = [row | {"area": CITY, "rule": MAIN} for row in summarize(db, ["service"])]
    rows += [row | {"rule": MAIN} for row in summarize(db, ["service", "area"])]
    for rule, condition in RULES.items():
        if rule != MAIN:
            known = [row for row in fetch(db, QUERIES["rule"], condition=condition) if row["area"] != UNKNOWN]
            rows += [row | {"rule": rule} for row in known]
    return rows + [row | {"area": CITY, "rule": mix} for mix in MIXES for row in same_mix(db, mix)]


def study(db: duckdb.DuckDBPyConnection, month: str, follow: Rows = ()) -> dict[str, Rows]:
    """Compute every published table from the loaded records. The weeks of the places to follow stay, slow or not."""
    if absent := missing_days(db, month):
        raise ValueError("The month is not complete: " + "; ".join(absent))
    names = {row["zone_id"]: row for row in fetch(db, "SELECT * FROM zones")}
    known = f"area <> '{UNKNOWN}'"
    db.execute(QUERIES["weeks"])

    zones = summarize(db, ["service", "zone_id"], known)
    usable = {(row["service"], row["zone_id"]): row["usable"] for row in zones}
    for row in zones:
        enough = min(usable.get((service, row["zone_id"]), 0) for service in ("Uber", "Lyft")) >= ZONE_MINIMUM
        row["compared"] = "yes" if enough else "no"

    weeks = {tuple(row[key] for key in KEYS["zone_hours"]): row for row in fetch(db, QUERIES["cells"])}
    zone_hours = summarize(db, KEYS["zone_hours"], f"{known} AND hours IS NOT NULL")
    for row in zone_hours:
        found = weeks.get(tuple(row[key] for key in KEYS["zone_hours"]))
        row |= (found or {}) | {"compared": "yes" if found else "no"}
    for row in [*zones, *zone_hours]:  # Too few trips for a percentile. The counts stay, to show what was left out.
        if row["compared"] == "no":
            row["p50_seconds"] = row["p90_seconds"] = None

    first_places = []
    for rule, condition in (RULES | {REQUEST_CLOCK: RULES[MAIN]}).items():
        day_type, hours = ("request_day_type", "request_hours") if rule == REQUEST_CLOCK else ("day_type", "hours")
        found = fetch(db, QUERIES["places"], condition=condition, day_type=day_type, hours=hours)
        first_places += [row | {"rule": rule} for row in found]

    shown = recurrent_cells({"zone_hours": zone_hours}) | {cell_of(place) for place in follow}
    first = first_and_next(month)[0]
    recurrent_weeks = [
        row | {"first_day": first + timedelta(days=7 * row["week"] - 7), "last_day": first + timedelta(days=7 * row["week"] - 1)}
        for row in fetch(db, "SELECT * FROM weeks ORDER BY service, zone_id, day_type, hours, week")
        if cell_of(row) in shown
    ]

    tables = {"areas": area_rows(db), "zones": zones, "zone_hours": zone_hours}
    tables |= {"recurrent_weeks": recurrent_weeks, "first_places": first_places}
    return {name: [complete(row, COLUMNS[name], month, names) for row in rows] for name, rows in tables.items()}


def cell_of(row: dict) -> tuple[int, str, str]:
    """Return the zone, the type of day and the hours."""
    return row["zone_id"], row["day_type"], row["hours"]


def recurrent_cells(tables: dict[str, Rows]) -> set[tuple]:
    """Return the cells with long pickups of both services in each of the four weeks."""
    weeks = {}
    for row in tables["zone_hours"]:
        weeks.setdefault(cell_of(row), []).append(row.get("weeks_long"))
    return {cell for cell, counts in weeks.items() if counts == [4, 4]}


def complete(row: dict, columns: Iterable[str], month: str, names: dict[int, dict]) -> dict:
    """Give the row its month, the names of its zone, its coverage and the precision of the published file."""
    place = names.get(row.get("zone_id"), {})
    row = {"month": month} | {name: place.get(name) for name in ("zone", "borough", "area")} | row
    if row.get("records"):
        row["coverage"] = row["usable"] / row["records"]
    row |= {name: str(row[name]) for name in ("first_day", "last_day") if name in row}
    return {name: rounded(row.get(name), _DECIMALS.get(name)) for name in columns}


def rounded(value, places: int | None):
    return float(round_half_up(repr(float(value)), places)) if places and value is not None else value


# Checking


def check(tables: dict[str, Rows]) -> None:
    """Every record is in one class, and in one row of each level. So no level loses a trip or has one twice."""
    main = [row for row in tables["areas"] if row["rule"] == MAIN]
    for service in ("Uber", "Lyft"):
        mine = {row["area"]: row for row in main if row["service"] == service}
        city = mine.pop(CITY)
        if city["missing"] + city["negative"] + city["usable"] != city["records"] or city["zero"] > city["usable"]:
            raise ValueError(f"The classes of {service} do not add up to its {city['records']:,} records")
        unknown = mine.get(UNKNOWN, dict.fromkeys(city, 0))
        levels = {"areas": (list(mine.values()), 0), "zones": (rows_of(tables["zones"], service), 1)}
        levels["zone_hours"] = rows_of(tables["zone_hours"], service), 1
        if not city["usable"] >= city["over_5_min"] >= city["over_10_min"]:
            raise ValueError(f"{service} has more trips over ten minutes than over five")
        for column in ("records", "negative", "usable", "over_5_min", "over_10_min"):
            for name, (rows, without_unknown) in levels.items():
                if column not in COLUMNS[name]:
                    continue
                found = sum(row[column] for row in rows) + without_unknown * unknown[column]
                # A record without a pickup time has a zone, and no hour.
                expected = city[column] - (lost_hours(tables, service) if (name, column) == ("zone_hours", "records") else 0)
                if found != expected:
                    raise ValueError(f"{name} has {found:,} {column} of {service}, and the city has {expected:,}")


def rows_of(rows: Rows, service: str) -> Rows:
    return [row for row in rows if row["service"] == service]


def lost_hours(tables: dict[str, Rows], service: str) -> int:
    in_zones, in_hours = (sum(row["missing"] for row in rows_of(tables[name], service)) for name in ("zones", "zone_hours"))
    return in_zones - in_hours


def check_percentiles(db: duckdb.DuckDBPyConnection, tables: dict[str, Rows]) -> None:
    """Find the city's percentiles again by counting the trips of each second. Both ways agree to the second."""
    for row in fetch(db, QUERIES["counted_percentiles"]):
        city = one(tables["areas"], service=row["service"], area=CITY, rule=MAIN)
        for column in PERCENTILES:
            if abs(city[column] - row[column]) > 1:
                raise ValueError(f"{column} of {row['service']} is {city[column]}, and counting the seconds gives {row[column]}")


def one(rows: Rows, **keys) -> dict:
    [row] = [row for row in rows if all(row[key] == value for key, value in keys.items())]
    return row


# The published files


def write_tables(tables: dict[str, Rows], folder: Path) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for name, rows in tables.items():
        with (folder / f"{name}.csv").open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output, lineterminator="\n")
            writer.writerow(COLUMNS[name])
            writer.writerows([row[column] for column in COLUMNS[name]] for row in rows)


def read_tables(folder: Path) -> dict[str, Rows]:
    """Read the published tables with their types. An empty cell is a value that the row does not have."""

    def typed(name: str, value: str):
        if name in _TEXT or value == "":
            return value or None
        return float(value) if name in _DECIMALS else int(value)

    tables = {}
    for name in COLUMNS:
        with (folder / f"{name}.csv").open(encoding="utf-8", newline="") as lines:
            tables[name] = [{column: typed(column, value) for column, value in row.items()} for row in csv.DictReader(lines)]
    return tables


# Tables of the pages


def lead(uber: dict, lyft: dict, column: str) -> int:
    """Return by how many seconds Uber was sooner, from the times as the pages show them. Below zero, Lyft was."""
    return whole_seconds(lyft[column]) - whole_seconds(uber[column])


def sooner(uber: dict, lyft: dict, column: str) -> str:
    """Name the service that was sooner. A gap under CLEAR names neither."""
    seconds = lead(uber, lyft, column)
    return "neither" if abs(seconds) < CLEAR else "Uber" if seconds > 0 else "Lyft"


def gap(uber: dict, lyft: dict, column: str) -> str:
    """Say who was sooner and by how many seconds, or that it is too close to say."""
    service = sooner(uber, lyft, column)
    return f"{'too close' if service == 'neither' else service}, {abs(lead(uber, lyft, column))} s"


def pair(rows: Rows, **keys) -> tuple[dict, dict]:
    return one(rows, service="Uber", **keys), one(rows, service="Lyft", **keys)


def area_table(tables: dict[str, Rows]) -> list[str]:
    lines = []
    for area in AREAS:
        both = pair(tables["areas"], area=area, rule=MAIN)
        cells = [cell for column in PERCENTILES for cell in (*(clock(row[column]) for row in both), gap(*both, column))]
        lines.append((area, *cells))
    header = ["Completed trips", "Half took up to, Uber", "Lyft", "Sooner", "Nine in ten took up to, Uber", "Lyft", "Sooner"]
    return markdown(header, lines)


def mix_table(tables: dict[str, Rows]) -> list[str]:
    lines = []
    for title, rule in (("As recorded", MAIN), *((mix, mix) for mix in MIXES)):
        both = pair(tables["areas"], area=CITY, rule=rule)
        lines.append((title, sum(row["usable"] for row in both), gap(*both, "p50_seconds"), gap(*both, "p90_seconds")))
    return markdown(["The whole city", "Trips", "Sooner at the median", "Sooner at the 90th percentile"], lines)


def stable_orders(tables: dict[str, Rows], area: str) -> tuple[dict[str, int], int]:
    """Count the cells of this area in which the order was the same in the four weeks, by that order, and all cells."""
    areas = {row["zone_id"]: row["area"] for row in tables["zones"]}
    cells = {}
    for row in tables["zone_hours"]:
        if row["compared"] == "yes" and areas[row["zone_id"]] == area:
            cells.setdefault(cell_of(row), {})[row["service"]] = row
    weeks = ("weeks_sooner_p50", "weeks_sooner_p90")
    found = [tuple(always_sooner(cell, column) for column in weeks) for cell in cells.values()]
    return {name: found.count(order) for order, name in ORDERS.items()}, len(cells)


def order_table(tables: dict[str, Rows]) -> list[str]:
    lines = []
    for area in AREAS[1:]:
        orders, cells = stable_orders(tables, area)
        lines.append((area, cells, *orders.values(), cells - sum(orders.values())))
    return markdown(["Zone, hours and type of day", "Compared", *ORDERS.values(), "Not the same every week"], lines)


def always_sooner(cell: dict[str, dict], column: str) -> str | None:
    return next((service for service in ("Uber", "Lyft") if cell[service][column] == 4), None)


def left_out(tables: dict[str, Rows]) -> tuple[int, int, int, int]:
    """Return the compared cells and all cells, then the usable trips of each. Unknown places are in neither."""
    rows = tables["zone_hours"]
    kept = [row for row in rows if row["compared"] == "yes"]
    cells = {cell_of(row) for row in rows}
    return len(kept) // 2, len(cells), sum(row["usable"] for row in kept), sum(row["usable"] for row in rows)


def volume_table(tables: dict[str, Rows]) -> list[str]:
    cells, all_cells, trips, all_trips = left_out(tables)
    zones = {row["zone_id"] for row in tables["zones"]}
    kept = {row["zone_id"] for row in tables["zones"] if row["compared"] == "yes"}
    kept_trips, known = (sum(row["usable"] for row in tables["zones"] if row["zone_id"] in which) for which in (kept, zones))
    return markdown(
        ["Compared", "Kept", "Of", "Usable trips kept", "Left out"],
        [
            ("Zones", len(kept), len(zones), kept_trips, percentage(known - kept_trips, known)),
            ("Zones by hours and type of day", cells, all_cells, trips, percentage(all_trips - trips, all_trips)),
        ],
    )


def place_name(row: dict) -> str:
    first, last = row["hours"].split("-")
    return f"{row['zone']}, {row['day_type']}s {first}:00–{last}:00"


def place_table(tables: dict[str, Rows]) -> list[str]:
    lines = []
    for place in named_places(tables):
        keys = {key: place[key] for key in ("zone_id", "day_type", "hours")}
        both = pair(tables["zone_hours"], **keys)
        a_day = [whole_seconds(place[name] / place["days"]) for name in ("usable", "over_10_min")]
        shares = [percentage(row["over_10_min"], row["usable"], 1) for row in both]
        slowest = [clock(row["p90_seconds"]) for row in both]
        weeks = f"{min(row['weeks_long'] for row in both)} of 4"
        coverage = f"{min(row['coverage'] for row in both) * 100:.1f}%"
        lines.append((place_name(place), place["borough"], *a_day, *shares, *slowest, weeks, coverage))
    header = ["Where and when", "Borough", "Trips a day", "Over 10 minutes a day", "Uber, over 10 minutes", "Lyft"]
    return markdown([*header, "Uber, P90", "Lyft, P90", "Weeks", "Coverage"], lines, text_columns=2)


def rule_table(tables: dict[str, Rows]) -> list[str]:
    """Show the city and who is sooner in its parts under every rule. The one for the hours changes only the places."""

    def places(rule: str) -> list[tuple]:
        return [cell_of(row) for row in tables["first_places"] if row["rule"] == rule]

    lines = []
    for rule in (*RULES, REQUEST_CLOCK):
        kept = MAIN if rule == REQUEST_CLOCK else rule
        city = pair(tables["areas"], area=CITY, rule=kept)
        cells = [" and ".join(clock(row[column]) for row in city) for column in PERCENTILES]
        for area in AREAS[1:]:
            both = pair(tables["areas"], area=area, rule=kept)
            cells += [gap(*both, column) for column in PERCENTILES]
        same = "the same" if places(rule) == places(MAIN) else "others"
        lines.append((rule, sum(row["usable"] for row in city), *cells, same))
    header = ["Which trips count", "Trips", "City, median of Uber and Lyft", "City, P90 of Uber and Lyft"]
    header += [f"{area}, {name}" for area in AREAS[1:] for name in ("median", "P90")]
    return markdown([*header, "First three places"], lines)


def balance_table(tables: dict[str, Rows]) -> list[str]:
    lines = []
    for service in ("Uber", "Lyft"):
        row = one(tables["areas"], service=service, area=CITY, rule=MAIN)
        unknown = [r["records"] for r in rows_of(tables["areas"], service) if r["area"] == UNKNOWN]
        counts = (row["records"], row["missing"], row["negative"], row["zero"], row["usable"] - row["zero"], row["usable"])
        lines.append((service, *counts, percentage(row["usable"], row["records"]), sum(unknown)))
    header = ["Service", "Records", "A time missing", "Negative", "Zero", "Positive", "Usable", "Coverage", "Unknown place"]
    return markdown(header, lines)


def page_tables(tables: dict[str, Rows]) -> list[list[str]]:
    """Build every table of the pages that the published files can reproduce without the records."""
    makers = (area_table, mix_table, order_table, volume_table, place_table, rule_table, balance_table)
    return [maker(tables) for maker in makers]


def coverage_line(tables: dict[str, Rows]) -> str:
    """Say how many trips are behind the percentiles of the city."""
    both = pair(tables["areas"], area=CITY, rule=MAIN)
    trips = " and ".join(f"{row['usable']:,} {row['service']} trips" for row in both)
    shares = " and ".join(percentage(row["usable"], row["records"], 1) for row in both)
    return f"The table stands on {trips}, {shares} of their records."


def places_line(tables: dict[str, Rows]) -> str:
    """Say that the services do not drive in the same places. This is why the mix has to be looked at."""
    central, city = (pair(tables["areas"], area=area, rule=MAIN) for area in (AREAS[1], CITY))
    uber, lyft = (percentage(part["usable"], whole["usable"], 0) for part, whole in zip(central, city, strict=True))
    return f"Central Manhattan has {uber} of Uber's trips and {lyft} of Lyft's."


def compared_line(tables: dict[str, Rows]) -> str:
    cells, all_cells, trips, all_trips = left_out(tables)
    return (
        f"{cells:,} of {all_cells:,} combinations of zone, hours and type of day have at least {WEEK_MINIMUM} trips of each "
        f"service in each of four weeks. They have {percentage(trips, all_trips, 1)} of the trips."
    )


def negative_line(tables: dict[str, Rows]) -> str:
    records = sum(row["negative"] for row in pair(tables["areas"], area=CITY, rule=MAIN))
    return f"In {records:,} records the request comes after the pickup."


def most_excluded_line(tables: dict[str, Rows]) -> str:
    """Say where the excluded records weigh most among the rows that are compared."""
    found = []
    for name in ("zones", "zone_hours"):
        rows = [row for row in tables[name] if row["compared"] == "yes"]
        worst = max(rows, key=lambda row: (row["missing"] + row["negative"]) / row["records"])
        share = percentage(worst["missing"] + worst["negative"], worst["records"], 1)
        found.append(f"{share} ({worst['service']} in {place_name(worst) if name == 'zone_hours' else worst['zone']})")
    return f"They are at most {found[0]} of the records of a service in a compared zone, and {found[1]} in a zone in some hours."


def recurrent_line(tables: dict[str, Rows]) -> str:
    """Say how many combinations have long pickups in every week, and what part of them the airports have."""
    cells = recurrent_cells(tables)
    rows = [row for row in tables["zone_hours"] if cell_of(row) in cells]
    airports = sum(row["over_10_min"] for row in rows if row["zone_id"] in AIRPORTS)
    share = percentage(airports, sum(row["over_10_min"] for row in rows), 0)
    zones = len({cell[0] for cell in cells})
    return f"{len(cells)} combinations pass, in {zones} zones, and the two airports have {share} of their long pickups."


def first_place_line(db: duckdb.DuckDBPyConnection, tables: dict[str, Rows]) -> str:
    """Say whether one day carries the first place, and which part of the time came before the driver arrived."""
    place = one(tables["first_places"], rule=MAIN, rank=1)
    [row] = fetch(db, QUERIES["first_place"], **{key: str(place[key]) for key in ("zone_id", "day_type", "hours")})
    times = {name: clock(row[name]) for name in ("uber_arrival", "lyft_arrival", "uber_rest", "lyft_rest")}
    return (
        f"On each of the {place['days']} days, between {row['fewest']:,} and {row['most']:,} trips did. At the median, the "
        f"recorded arrival of the driver came {times['uber_arrival']} after an Uber request and {times['lyft_arrival']} "
        f"after a Lyft one, and the pickup {times['uber_rest']} and {times['lyft_rest']} after the arrival."
    )


def longest_line(db: duckdb.DuckDBPyConnection) -> str:
    """Say how long before its pickup a request can be. A booking of the day before would show here."""
    longest = db.execute("SELECT max(seconds) FROM trips").fetchone()[0]
    return f"No request came more than {longest // 3600} hours and {longest % 3600 // 60 + 1} minutes before its pickup."


def page_sentences(tables: dict[str, Rows]) -> list[str]:
    """Build the sentences whose numbers are in no table of the pages."""
    makers = (coverage_line, places_line, compared_line, negative_line, most_excluded_line, recurrent_line)
    return [maker(tables) for maker in makers]


def negative_table(db: duckdb.DuckDBPyConnection) -> list[str]:
    """Describe the records whose request comes after the pickup, next to the others."""
    lines = []
    for row in fetch(db, QUERIES["negatives"]):
        signs = ("on_minute", "on_five_minutes", "driver_first", "to_airport")
        shares = [percentage(row[sign], row["records"], 1) for sign in signs]
        name = f"{row['service']}, {'negative' if row['negative'] else 'zero or positive'}"
        lines.append((name, row["records"], *shares, f"{row['miles']:.1f}", row["records"] - row["with_arrival"]))
    header = ["Interval", "Records", "Request on a full minute", "On a full five minutes", "Driver there before the request"]
    return markdown([*header, "To an airport", "Miles, mean", "No arrival time"], lines)


# A second month


def named_by_all(pairs: list[tuple[dict, dict]], column: str) -> tuple[str, str]:
    """Return the gaps of these pairs, in words, and the service that every pair names."""
    leads, named = [lead(*both, column) for both in pairs], [sooner(*both, column) for both in pairs]
    seconds = sorted({abs(each) for each in leads})
    size = f"{seconds[0]} to {seconds[-1]} s" if len(seconds) > 1 else f"{seconds[0]} s"
    if len(set(named)) == 1:
        return f"{'too close' if named[0] == 'neither' else named[0]}, {size}", named[0]
    if min(leads) > 0 or max(leads) < 0:
        service = "Uber" if leads[0] > 0 else "Lyft"
        return f"{service}, {size}, too close in {named.count('neither')} of {len(pairs)} mixes", "not in every mix"
    return "depends on the mix", "not in every mix"


def answers(tables: dict[str, Rows], places: Rows) -> list[tuple[str, str, object]]:
    """Answer in one month what the study says about the first one. places are the first three of the first month.

    Each answer has its question, its numbers, and the service, the order or the place that it names."""
    groups = {area: [pair(tables["areas"], area=area, rule=MAIN)] for area in AREAS}
    groups["The same mix on both sides"] = [pair(tables["areas"], area=CITY, rule=mix) for mix in MIXES]
    found = []
    for name, pairs in groups.items():
        for column, part in zip(PERCENTILES, ("half the trips", "nine in ten"), strict=True):
            found.append((f"{name}, {part}", *named_by_all(pairs, column)))
    orders, cells = stable_orders(tables, AREAS[2])
    order = max(orders, key=orders.get)
    question = "Most common order in all four weeks, outside central Manhattan"
    found.append((question, f"{order}: {orders[order]:,} of {cells:,}", order))
    for place in places:
        both = pair(tables["zone_hours"], **{key: place[key] for key in KEYS["zone_hours"][1:]})
        shares = " and ".join(percentage(row["over_10_min"], row["usable"], 1) for row in both)
        weeks = [row["weeks_long"] for row in both]
        shown = "too few trips" if None in weeks else f"{shares}, {min(weeks)} of 4 weeks"
        found.append((place_name(place), shown, weeks == [4, 4]))
    first = next(iter(named_places(tables)), None)
    return [*found, ("First place in the list", place_name(first) if first else "none", first and cell_of(first))]


def named_places(tables: dict[str, Rows]) -> Rows:
    return [row for row in tables["first_places"] if row["rule"] == MAIN]


def repeated(first: dict[str, Rows], second: dict[str, Rows]) -> list[tuple[str, str, str, str]]:
    """Put the answers of two months side by side. They are the same when they name the same service, order or place."""
    places = named_places(first)
    both = zip(answers(first, places), answers(second, places), strict=True)
    return [(question, shown, later, "yes" if names == named else "no") for (question, shown, names), (_, later, named) in both]


def month_of(tables: dict[str, Rows]) -> str:
    return uber_lyft_charts.spoken(tables["areas"][0]["month"])


def repeat_table(first: dict[str, Rows], second: dict[str, Rows]) -> list[str]:
    header = ["What the study says", month_of(first), month_of(second), "The same"]
    return markdown(header, repeated(first, second), text_columns=4)


def repeat_line(first: dict[str, Rows], second: dict[str, Rows]) -> str:
    lines = repeated(first, second)
    return f"{sum(same == 'yes' for *_, same in lines)} of these {len(lines)} answers are the same in {month_of(second)}."


def repeat_tables(first: dict[str, Rows], second: dict[str, Rows]) -> list[list[str]]:
    return [area_table(second), within_table(first, second), repeat_table(first, second)]


def repeat_sentences(first: dict[str, Rows], second: dict[str, Rows]) -> list[str]:
    makers = (repeat_line, recurrent_again_line, airports_line)
    return [coverage_line(second), *(maker(first, second) for maker in makers)]


def within_table(first: dict[str, Rows], second: dict[str, Rows]) -> list[str]:
    """Show what share of the completed trips began within five and within ten minutes of the request."""
    lines = []
    for tables in (first, second):
        both = pair(tables["areas"], area=CITY, rule=MAIN)
        counts = [(row["usable"] - row[over], row["usable"]) for over in ("over_5_min", "over_10_min") for row in both]
        lines.append((month_of(tables), *(percentage(*count, 1) for count in counts)))
    return markdown(["Completed trips that began", "Within 5 minutes, Uber", "Lyft", "Within 10 minutes, Uber", "Lyft"], lines)


def airports_line(first: dict[str, Rows], second: dict[str, Rows]) -> str:
    """Say who has the shorter slow pickups without the two airports. Both months have to name the same service."""
    rule, column = "No pickup at JFK or LaGuardia", "p90_seconds"
    pairs = [pair(tables["areas"], area=CITY, rule=rule) for tables in (first, second)]
    [service] = {sooner(*both, column) for both in pairs}
    before, after = (abs(lead(*both, column)) for both in pairs)
    return (
        f"Without the pickups at JFK and LaGuardia, {service} is still {before} seconds sooner at the 90th percentile in "
        f"{month_of(first)}, and {after} in {month_of(second)}."
    )


def recurrent_again_line(first: dict[str, Rows], second: dict[str, Rows]) -> str:
    """Say how many of the combinations with long pickups come back and where, and how many the second month has."""
    before, after, trips = recurrent_cells(first), recurrent_cells(second), {}
    for row in first["zone_hours"]:
        if cell_of(row) in before & after:
            trips[row["zone"]] = trips.get(row["zone"], 0) + row["over_10_min"]
    *others, last = sorted(trips, key=trips.get, reverse=True)
    return (
        f"Of the {len(before)} combinations with long pickups in every week of {month_of(first)}, {len(before & after)} have "
        f"them in every week of {month_of(second)} too. {month_of(second)} has {len(after)} in all. The zones that come back "
        f"are {', '.join(others)} and {last}."
    )


# The command


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=ROOT / "data", help="folder of the observed files")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--month", choices=MONTHS, default=MONTHS[0], help="one of the two months of the study")
    source.add_argument("--trips", type=Path, help="another high-volume file, named as TLC does. Needs --output")
    parser.add_argument("--zones", type=Path, help="another copy of taxi_zone_lookup.csv, for --trips")
    parser.add_argument("--output", type=Path, help="folder for the tables and pictures, instead of docs/")
    args = parser.parse_args(argv)
    if args.trips and not args.output:
        parser.error("--trips needs --output, so that another file never replaces the published tables")
    took = {}
    start = perf_counter()
    if args.trips:
        trips, zones = args.trips, args.zones or observed_files(args.data)[0]
        with trips.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        known = digest in {entry.sha256 for entry in load_manifest(MANIFEST)}
        print(f"{trips.name}, sha256 {digest}, is {'' if known else 'not '}a version that the study read")
    else:
        trips, zones = observed_files(args.data, args.month)
    took["find and check the files"] = perf_counter() - start
    month = delivery_month(trips.name)
    with duckdb.connect() as db:
        start = perf_counter()
        records = load(db, trips, zones, month)
        took["read"], start = perf_counter() - start, perf_counter()
        again = not args.trips and month != MONTHS[0]
        tables = study(db, month, named_places(read_tables(TABLES / MONTHS[0])) if again else ())
        negatives = negative_table(db)
        said = [first_place_line(db, tables), longest_line(db)] if tables["first_places"] else []
        took["calculate"], start = perf_counter() - start, perf_counter()
        check(tables)
        check_percentiles(db, tables)
        took["check"], start = perf_counter() - start, perf_counter()
        others = other_months(db)
    print(f"{records:,} records, {others:,} with a pickup outside {month}. DuckDB {duckdb.__version__}")
    folder = args.output or TABLES / month
    pictures = args.output or PICTURES
    before = published_bytes(folder, pictures)
    write_tables(tables, folder)
    tables = read_tables(folder)  # What the pages and the pictures show is what the files say.
    months = [tables] if args.output else [read_tables(TABLES / each) for each in MONTHS]
    for name, picture in uber_lyft_charts.draw(months, CLEAR).items():
        (pictures / name).write_text(picture, encoding="utf-8", newline="\n")
    took["write"] = perf_counter() - start
    shown = [*page_tables(tables), negatives]
    if folder == TABLES / MONTHS[0]:
        said += page_sentences(tables)
    for table in [*shown, *([line] for line in said)]:
        print("", *table, sep="\n")
    print("\nSeconds to " + ", ".join(f"{name}: {seconds:.1f}" for name, seconds in took.items()))
    if args.output:
        print(f"Wrote {len(COLUMNS)} tables and 2 pictures to {folder}")
        return
    changed = [name for name, content in published_bytes(folder, pictures).items() if before.get(name) != content]
    print("Every table and picture is the published one." if not changed else f"Changed: {', '.join(changed)}")
    if again:  # Of the second month, the pages show only what is compared with the first one.
        shown, said = [negatives], []
    if different := not_on_the_pages([*shown, *repeat_tables(*months)], [*said, *repeat_sentences(*months)]):
        raise SystemExit("\n".join(["\nThese lines are not on the pages:", *different]))
    print(f"Every line matches {' and '.join(page.name for page in PAGES)}.")


def not_on_the_pages(tables: Iterable[list[str]], sentences: Iterable[str]) -> list[str]:
    """Return the lines of these tables that no page has, and the sentences that no page says."""
    pages = [page.read_text(encoding="utf-8") for page in PAGES]
    lines = {line for page in pages for line in page.splitlines()}
    missing = [line for table in tables for line in table if line not in lines]
    return missing + [sentence for sentence in sentences if not any(sentence in page for page in pages)]


def published_bytes(folder: Path, pictures: Path) -> dict[str, bytes]:
    files = [folder / f"{name}.csv" for name in COLUMNS] + [pictures / name for name in uber_lyft_charts.NAMES]
    return {path.name: path.read_bytes() for path in files if path.exists()}


if __name__ == "__main__":
    main()

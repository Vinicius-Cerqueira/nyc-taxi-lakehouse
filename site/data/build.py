"""Write the numbers of the site from the repository: python site/data/build.py

numbers.toml says where each number is and has no value, so a page of the site cannot disagree with the page that it
quotes. A source that moved stops the build. The same input gives the same bytes."""

from __future__ import annotations

import ast
import csv
import json
import operator
import re
import tomllib
from calendar import month_name
from datetime import date, timedelta
from itertools import groupby, takewhile
from pathlib import Path

SITE = Path(__file__).resolve().parents[1]
NUMBER = r"[+−-]?\d[\d,]*(?:\.\d+)?%?"
WORDS = "zero one two three four five six seven eight nine ten eleven twelve".split()
MANIFESTS = {"yellow": "config/manifest.json", "green": "config/green_manifest.json"}
SERVICES = {"yellow": "street", "green": "green"}  # How the site and days.csv call each service
# Each panel of the question has 21 days, and the chart of the case six on each side. Nobody has to see a date to answer.
WINDOWS = {"a": ("2023-09-12", "2023-10-02"), "b": ("2026-02-12", "2026-03-04")}
CLOSE = {"a": ("2023-09-20", "2023-09-25"), "b": ("2026-02-20", "2026-02-25")}

# The steps of the drill: the row of the page, the log, and the heading of the log with both months
DRILL = (
    ("Run 12", "docs/evidence/12-same-files.txt", None),
    ("Run 13, with the altered file", "docs/evidence/13-correction-published.txt", "The public views after the run"),
    (
        "The first publication, approved again by its number",
        "docs/evidence/13-correction-published.txt",
        "The first publication approved again by its number",
    ),
    ("Run 14, with the file from TLC", "docs/evidence/14-restored.txt", "The public views after the run"),
)


class MissingSource(ValueError):
    """The repository does not have a number where numbers.toml says."""


def text_of(root: Path, name: str) -> str:
    if not (root / name).is_file():
        raise MissingSource(f"{name} is not in the repository")
    return (root / name).read_text(encoding="utf-8")


def cells(line: str) -> list[str]:
    """Split a line of a table. Links, bold text and code are only the look of a value."""
    return [cell.strip(" *`") for cell in re.sub(r"\[([^]]+)]\([^)]*\)", r"\1", line).strip().strip("|").split("|")]


def table(root: Path, page: str, header: str) -> tuple[list[str], list[list[str]]]:
    """Read the names of the columns and the rows of the table whose header starts with these words."""
    lines = text_of(root, page).splitlines()
    found = [number for number, line in enumerate(lines) if line.startswith(header)]
    if len(found) != 1:
        raise MissingSource(f"{page} has {'no' if not found else len(found)} table that starts with {header}")
    rows = takewhile(lambda line: line.startswith("|"), lines[found[0] + 2 :])
    return cells(lines[found[0]]), [cells(row) for row in rows]


def row_of(root: Path, page: str, header: str, row: str | list[str]) -> dict[str, str]:
    """Find one row, by the names of the columns. It can need more than one cell to be the only one."""
    names, rows = table(root, page, header)
    key = [row] if isinstance(row, str) else row
    found = [values for values in rows if values[: len(key)] == key]
    if not found:
        raise MissingSource(f"{page} has no row that starts with {', '.join(key)}")
    return dict(zip(reversed(names), reversed(found[0]), strict=True))  # Of two columns with one name, the first


def cell(root: Path, page: str, header: str, row: str | list[str], column: str) -> str:
    values = row_of(root, page, header, row)
    if column not in values:
        raise MissingSource(f"{page} has no column {column}")
    return values[column]


def between(root: Path, page: str, words: str, kind: str) -> str:
    """Read what a sentence has in place of {}. The words around it must be there once."""
    before, after = (re.escape(part) for part in words.split("{}"))
    found = re.findall(f"{before}({kind}){after}", text_of(root, page))
    if len(found) != 1:
        raise MissingSource(f"{page} has {len(found)} times: {words}")
    return found[0]


def rows_where(root: Path, name: str, where: dict) -> list[dict]:
    """Read the rows of a CSV whose columns have a value, or a value between two."""
    limits = {column: value if isinstance(value, list) else [value, value] for column, value in where.items()}
    lines = csv.DictReader(text_of(root, name).splitlines())
    found = [row for row in lines if all(first <= row[column] <= last for column, (first, last) in limits.items())]
    if not found:
        raise MissingSource(f"{name} has no row where {where}")
    return found


def at_path(root: Path, name: str, path: str):
    """Follow names and positions, such as gaps.0.first."""
    found = json.loads(text_of(root, name))
    for step in path.split("."):
        try:
            found = found[int(step) if isinstance(found, list) else step]
        except (KeyError, IndexError, ValueError):
            raise MissingSource(f"{name} has nothing at {path}") from None
    return found


def calculate(formula: str, known: dict) -> float:
    """Add, subtract, multiply and divide other numbers of the list, and nothing else."""
    operations = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul, ast.Div: operator.truediv}

    def result(node):
        match node:
            case ast.BinOp():
                return operations[type(node.op)](result(node.left), result(node.right))
            case ast.Constant():
                return node.value
            case ast.Name() if node.id in known:
                return known[node.id]["value"]
        raise MissingSource(f"{ast.unparse(node)} is not a number of this list")

    return result(ast.parse(formula, mode="eval").body)


def quantity(text) -> float:
    """Read 166,147,888, +20.1%, −8.3% or US$ 14.64."""
    found = re.fullmatch(rf"(?:US\$ )?{NUMBER}", str(text).strip())
    if not found:
        raise MissingSource(f"{text} is not a number")
    return float(re.sub(r"[US$ +,%]", "", found[0]).replace("−", "-"))


def take(values: list, how: str) -> float:
    """Turn the values that a source gives into one."""
    if how == "count":
        return float(len(values))
    values = [quantity(value) for value in values]
    if how == "only" and len(values) != 1:
        raise MissingSource(f"{len(values)} values, and not one")
    return {"only": values[0], "lowest": min(values), "highest": max(values), "sum": sum(values)}[how]


def raw_value(root: Path, entry: dict, known: dict) -> float | str:
    """Read a number from its source. A month or a time stays as it is written."""
    as_written = entry["show"] in ("month", "clock", "text")
    how = entry.get("take", "only")
    if "of" in entry:
        return calculate(entry["of"], known)
    if "csv" in entry:
        return take([row[entry["column"]] for row in rows_where(root, entry["csv"], entry.get("where", {}))], how)
    if "json" in entry:
        found = at_path(root, entry["json"], entry["path"])
        return found if as_written else take(found if isinstance(found, list) else [found], how)
    page = entry["page"].partition("#")[0]
    if "words" in entry:
        found = between(root, page, entry["words"], r"[^|\n]+?" if as_written else NUMBER)
    elif how == "count":
        return float(len(table(root, page, entry["table"])[1]))
    elif isinstance(entry["column"], list):
        return take([cell(root, page, entry["table"], entry["row"], name) for name in entry["column"]], how)
    else:
        found = cell(root, page, entry["table"], entry["row"], entry["column"])
    return found if as_written else quantity(found)


def shown(value: float | str, show: str) -> str:
    """Write a value as the site shows it."""
    match show:
        case "count":
            return f"{value:,.0f}"
        case "millions":
            return f"{value / 1e6:.0f} million"
        case "change":
            return f"{value:+.1f}%".replace("-", "−")
        case "percent":
            return f"{abs(value):.1f}%"
        case "hundredths":
            return f"{abs(value):.2f}%"
        case "whole":
            return f"{abs(value):.0f}%"
        case "share":
            return f"{value * 100:.0f}%"
        case "money":
            return f"US$ {value:,.2f}"
        case "amount":
            return f"{value:,.2f}"
        case "dollars":
            return f"US$ {value:,.0f}"
        case "word":
            return WORDS[round(value)]
        case "month":
            return f"{month_name[int(value[5:7])]} {value[:4]}"
        case "clock":
            return value[11:16]
        case "text":
            return value
    raise MissingSource(f"no format is called {show}")


def headings(page: str) -> set[str]:
    """Name the headings of a page as GitHub does."""
    lines = re.findall(r"^#{1,6} (.+)$", re.sub(r"```.*?```", "", page, flags=re.DOTALL), flags=re.MULTILINE)
    return {re.sub(r"[^\w\- ]", "", line.lower()).strip().replace(" ", "-") for line in lines}


def source(root: Path, entry: dict) -> dict:
    """Name the page that a receipt opens, at its heading."""
    path, _, anchor = entry.get("page", entry.get("csv", entry.get("json"))).partition("#")
    if anchor and anchor not in headings(text_of(root, path)):
        raise MissingSource(f"{path} has no heading #{anchor}")
    return {"path": path, "anchor": anchor}


def input_files(root: Path, name: str | list[str]) -> list[dict]:
    """Name the files behind a number: all those of a service, or one with the start of its hash."""
    if isinstance(name, list):
        return [file for one in name for file in input_files(root, one)]
    if name == "none":
        return []
    if name.endswith(".csv") and text_of(root, name):
        return [{"text": name, "path": name}]
    services = MANIFESTS if name == "both" else {name: MANIFESTS[name]} if name in MANIFESTS else None
    if services:
        counts = {path: len(at_path(root, path, "files")) for path in services.values()}
        plural = {path: "file" if count == 1 else "files" for path, count in counts.items()}
        return [
            {"text": f"{counts[path]} {service} taxi {plural[path]}", "path": path} for service, path in services.items()
        ]
    path = MANIFESTS[name.partition("_")[0]]
    [found] = [file for file in at_path(root, path, "files") if file["file_name"] == name] or [None]
    if not found:
        raise MissingSource(f"{path} has no {name}")
    return [{"text": f"{name}, SHA-256 {found['sha256'][:8]}", "path": path}]


def check_command(root: Path, command: str) -> str:
    """Refuse a command that names a module the repository does not have."""
    module = re.search(r"python -m ([\w.]+)", command)
    if module and not (root / f"{module[1].replace('.', '/')}.py").is_file():
        raise MissingSource(f"no command {module[1]}")
    return command


def read_numbers(root: Path, entries: dict[str, dict]) -> dict[str, dict]:
    """Read every number of the list, in its order. The ones of a page that is not written yet are left out."""
    known: dict[str, dict] = {}
    for name, entry in entries.items():
        if "waits_for" in entry and not (root / entry["waits_for"]).is_file():
            continue
        try:
            value = raw_value(root, entry, known)
            forms = {"plain": "percent"} if entry["show"] == "change" else {form: form for form in entry.get("also", [])}
            known[name] = {
                "what": entry["what"],
                "kind": entry["kind"],
                "value": value if isinstance(value, str) else round(value, 6),
                "text": shown(value, entry["show"]),
                "forms": {form: shown(value, show) for form, show in forms.items()},
                "parts": [{"label": entries[part]["label"], "text": known[part]["text"]} for part in entry.get("parts", [])],
                "source": source(root, entry),
                "files": input_files(root, entry["files"]),
                "repeat": check_command(root, entry["repeat"]),
            }
        except MissingSource as error:
            raise MissingSource(f"{name}: {error}") from None
    return known


def days_between(first: str, last: str) -> list[str]:
    start, end = date.fromisoformat(first), date.fromisoformat(last)
    return [f"{start + timedelta(days=n)}" for n in range((end - start).days + 1)]


def read_days(root: Path) -> dict:
    """The strip, the two panels of the question and the days of the case, from the daily counts of both services."""
    rows = {row["day"]: row for row in rows_where(root, "docs/missing-days/days.csv", {})}
    gap = at_path(root, "config/known_gaps.json", "gaps.0")  # The one of the case. numbers.toml reads it there too.
    if not WINDOWS["a"][0] <= gap["first"] <= WINDOWS["a"][1]:
        raise MissingSource(f"the first gap of config/known_gaps.json starts on {gap['first']}, and not in panel A")
    lost = days_between(gap["first"][:10], gap["last"][:10])

    def window(first: str, last: str) -> dict:
        days = days_between(first, last)
        levels = {name: [float(rows[day][f"{column}_level"]) for day in days] for name, column in SERVICES.items()}
        return {"first": first, **levels, "lost": [number for number, day in enumerate(days) if day in lost]}

    trips = {day: int(row["provider_1"]) + int(row["provider_2"]) for day, row in rows.items()}
    return {
        "first": min(rows),
        "gap": [lost[0], lost[-1]],
        "trips": list(trips.values()),
        "months": [month_of_days(month, list(days)) for month, days in groupby(trips.items(), lambda item: item[0][:7])],
        "windows": {name: window(*days) for name, days in WINDOWS.items()},
        "close": {name: window(*days) for name, days in CLOSE.items()},
    }


def month_of_days(month: str, days: list[tuple[str, int]]) -> dict:
    """Sum up a month of the strip, so its table has 46 rows and not one for each day."""
    day, lowest = min(days, key=lambda item: item[1])
    return {"month": month, "per_day": round(sum(trips for _, trips in days) / len(days)), "day": day, "lowest": lowest}


def read_months(root: Path) -> list[dict]:
    """The change outside Flex Fare from each month of 2023 to the same month of 2026."""
    header = "| Outside Flex Fare | January |"
    _, *months = table(root, "analysis/missing_days.md", header)[0]
    changes = row_of(root, "analysis/missing_days.md", header, "2023 to 2026")
    return [{"month": month, "change": quantity(changes[month])} for month in months]


def read_records(root: Path) -> list[dict]:
    """The records of each monthly file, and the ones that a filter on the passenger count keeps."""
    page = "analysis/app_trips.md"
    names, rows = table(root, page, "| File | All trips |")
    columns = ("All trips", "Passenger count above zero", "Passenger coverage")
    values = [(row[0], *(quantity(row[names.index(column)]) for column in columns)) for row in rows]
    return [
        {"month": month, "all": int(all_of_them), "counted": int(counted), "coverage": coverage}
        for month, all_of_them, counted, coverage in values
    ]


def log_rows(root: Path, log: str, after: str) -> dict[str, list[str]]:
    """Read the March and April totals that a log shows for each table, below one of its headings."""
    _, found, below = text_of(root, log).partition(f"\n## {after}")
    _, header, block = below.partition("\n== March and April 2023 in US$")
    if not (found and header):
        raise MissingSource(f"{log} has no totals of March and April below {after}")
    lines = [line.split(" | ") for line in block.splitlines()[1:4]]
    return {name: values[-2:] for name, *values in lines}


def read_drill(root: Path) -> list[dict]:
    """What a public reader and the pipeline have for March and April 2023 after each step of the drill.

    The page of the runs has the totals of March. The logs have both months, and must agree with it."""
    page, header = "docs/evidence/README.md", "| After | `public_monthly_trips` |"
    public, pipeline = "public_monthly_trips", "gold_monthly_trips"
    april = cell(root, page, "| After run | March 2023 |", "8", "April 2023").removeprefix("US$ ")
    steps = []
    for row, log, after in DRILL:
        march = {name: cell(root, page, header, row, name).removeprefix("US$ ") for name in (public, pipeline)}
        if after:
            totals = {name: log_rows(root, log, after)[name] for name in march}
            if any(totals[name][0] != march[name] for name in march):
                raise MissingSource(f"{log} and {page} disagree about March after {row}")
        else:
            totals = {name: [march[name], april] for name in march}
        steps.append({"log": log, "public": totals[public], "pipeline": totals[pipeline]})
    return steps


def as_json(content: dict | list) -> bytes:
    """Write one number or one series per line, so a change in a source is a readable change here."""
    line = lambda value: json.dumps(value, ensure_ascii=False)  # noqa: E731
    named = isinstance(content, dict)
    lines = [f"{line(name)}: {line(value)}" for name, value in content.items()] if named else map(line, content)
    first, last = "{}" if named else "[]"
    return f"{first}\n{',\n'.join(lines)}\n{last}\n".encode()


def build(root: Path) -> dict[str, bytes]:
    entries = tomllib.loads((SITE / "data/numbers.toml").read_text(encoding="utf-8"))
    return {
        "numbers.json": as_json(read_numbers(root, entries)),
        "days.json": as_json(read_days(root)),
        "months.json": as_json(read_months(root)),
        "records.json": as_json(read_records(root)),
        "drill.json": as_json(read_drill(root)),
    }


def main() -> None:
    for name, content in build(SITE.parent).items():
        (SITE / "src/data" / name).write_bytes(content)
        print(f"site/src/data/{name}: {len(content):,} bytes")


if __name__ == "__main__":
    main()

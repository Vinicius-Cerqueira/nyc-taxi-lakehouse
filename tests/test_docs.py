"""Keep the pages connected to each other and the README tied to the computed results."""

import re
import struct
import xml.etree.ElementTree as ET
from itertools import takewhile
from pathlib import Path

import pytest

from sdp.config import load_config, load_manifest
from sdp.contracts import contract_for
from validation.reference import REFERENCE

ROOT = Path(__file__).resolve().parents[1]
PAGES = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md")), *sorted((ROOT / "analysis").glob("*.md"))]
LINK = re.compile(r"\]\(([^)\s]+)\)")
DEFINITION = re.compile(r"(?:def|class) |[A-Z_]+ = |-- name: ")
NUMBER = re.compile(r"\d[\d,]*\.\d+%?|\d{1,3}(?:,\d{3})+")


def prose(page: Path) -> str:
    """Drop code blocks, where brackets are code and a # starts a comment."""
    return re.sub(r"```.*?```", "", page.read_text(encoding="utf-8"), flags=re.DOTALL)


def anchors(page: Path) -> set[str]:
    """Name the headings as GitHub does."""
    names = set()
    for heading in re.findall(r"^#{1,6} (.+)$", prose(page), flags=re.MULTILINE):
        text = re.sub(r"[^\w\- ]", "", heading.lower()).strip().replace(" ", "-")
        names.add(text)
    return names


@pytest.mark.parametrize("page", PAGES, ids=lambda page: page.name)
def test_every_internal_link_reaches_a_file_a_heading_or_a_line(page):
    broken = []
    for link in LINK.findall(prose(page)):
        if re.match(r"[a-z]+:", link):
            continue
        name, _, fragment = link.partition("#")
        target = (page.parent / name).resolve() if name else page
        if not target.exists():
            broken.append(link)
        elif line := re.fullmatch(r"L(\d+)(?:-L(\d+))?", fragment):
            # A line link opens a definition. After an edit above it, the link would open something else.
            lines = target.read_text(encoding="utf-8").splitlines()
            first, last = int(line[1]), int(line[2] or line[1])
            if last > len(lines) or not DEFINITION.match(lines[first - 1]):
                broken.append(link)
        elif fragment and fragment not in anchors(target):
            broken.append(link)
    assert broken == []


def test_every_number_in_the_readme_comes_from_a_results_page():
    """Tests and runners tie the analysis pages to the data, and the run page quotes its logs."""
    pages = [page.read_text(encoding="utf-8") for page in PAGES if page.parent.name in ("analysis", "evidence")]
    known = {number for page in pages for number in NUMBER.findall(page)}
    readme = re.sub(r"\]\([^)]*\)", "]", prose(ROOT / "README.md"))
    versions = {"3.12", "4.2"}
    assert set(NUMBER.findall(readme)) - known - versions == set()


def test_every_number_in_the_run_page_comes_from_its_logs():
    folder = ROOT / "docs/evidence"
    logs = "\n".join(log.read_text(encoding="utf-8") for log in folder.glob("*.txt")).replace(",", "")
    page = re.sub(r"\]\([^)]*\)", "]", prose(folder / "README.md"))
    versions = {"1.34", "4.2"}
    found = lambda number: re.search(rf"(?<![\d.]){number.replace(',', '')}0*(?!\d)", logs)  # noqa: E731
    assert {number for number in NUMBER.findall(page) if not found(number)} - versions == set()


def numbers_of(page: str) -> tuple[set[str], set[str]]:
    """Separate the numbers of the computed tables from those of the text. The tables with text in every cell are text."""
    lines = prose(ROOT / page).splitlines()
    cell = r"\**[+−]?[\d.,%-]+\** \|"
    computed = [line for line in lines if re.match(rf"\| ([^|]+ \| {cell}|.*\| {cell}$)", line)]
    text = re.sub(r"\]\([^)]*\)", "]", "\n".join(line for line in lines if line not in computed))
    return set(NUMBER.findall("\n".join(computed))), set(NUMBER.findall(text))


def test_every_number_in_the_answers_comes_from_their_tables():
    known, said = numbers_of("analysis/answers.md")
    known |= {f"{REFERENCE['trips']:,}", second_records(), f"{REFERENCE['total_amount'] / 10**9:.1f}"}
    # The study has the charges of the second records, in millions. 2.9 GB is the size of the files. 392,000 is the
    # estimate of config/known_gaps.json in three digits.
    assert said - known <= {"2.9", "9.7", "392,000"}


GREEN_RECORDS = sum(entry.rows for entry in load_manifest(load_config(ROOT / "config/green.json").manifest))


@pytest.mark.parametrize(
    "page, others",
    [
        ("analysis/ride_key.md", {"2.9", "0.1"}),  # The size of the files, in GB, and the limit of a near pair, in miles
        ("analysis/green.md", {f"{GREEN_RECORDS:,}", "12.5%", "3.12"}),  # The manifest has the first one.
        # The command compares these sentences with the page too. The last four are a limit of the rule, the version of
        # Python, the size of the files and the memory, in GB.
        (
            "analysis/missing_days.md",
            {"392,000", "1,171", "1,821", "1,512", "2,405", "4,633", "5,732", "385,589", "1,400", "1.95%", "0.03%", "12.5%", "12.7%"}
            | {"1,000", "1.5", "3.12", "2.9", "2.3"},
        ),
    ],
)
def test_every_number_in_the_text_of_a_study_comes_from_its_tables(page, others):
    """The command of each study compares its tables with the page, so the text cannot drift away from the data."""
    known, said = numbers_of(page)
    assert said - known == others


# The pictures. They repeat published numbers, so they must not drift away from them.

SVG = {"svg": "http://www.w3.org/2000/svg"}


def table(page: str, header: str) -> dict[str, list[str]]:
    """Read the table that starts with this header, by the name of the row."""
    lines = (ROOT / page).read_text(encoding="utf-8").splitlines()
    start = next(number for number, line in enumerate(lines) if line.startswith(header))
    found = takewhile(lambda line: line.startswith("|"), lines[start:])
    rows = [[cell.strip(" *") for cell in line[1:-1].split("|")] for line in found]
    return {name: values for name, *values in rows}


def compared_years() -> dict[str, list[str]]:
    return table("analysis/answers.md", "| January")


def second_records() -> str:
    """Add up the Flex Fare rides that were sent again as ordinary trips."""
    months = list(table("analysis/app_trips.md", "| File | Flex Fare rides with a second record |").values())[2:]
    return f"{sum(int(row[0].replace(',', '')) for row in months):,}"


def picture(name: str) -> tuple[ET.Element, set[str], str]:
    root = ET.fromstring((ROOT / f"docs/{name}.svg").read_text(encoding="utf-8"))
    assert root.attrib["role"] == "img"
    return root, {text.text for text in root.iterfind(".//svg:text", SVG)}, root.findtext("svg:desc", namespaces=SVG)


def bar(root: ET.Element, name: str) -> dict[str, str]:
    [found] = root.findall(f".//svg:rect[@id='{name}']", SVG)
    return found.attrib


def test_growth_chart_draws_the_three_answers_to_scale():
    root, labels, description = picture("growth")
    years, scales = compared_years(), set()
    names = {"records": "Trip records", "rides": "Estimated rides", "counted": "Records with a passenger count above zero"}
    for name, row in names.items():
        change = years[row][-1]
        drawn = bar(root, name)
        assert change in labels and change in description and drawn["data-change"] == change
        scales.add(round(float(drawn["width"]) / abs(float(change.strip("+−%"))), 1))
        # Growth starts at the zero line and a fall ends there.
        edge = float(drawn["x"]) + (float(drawn["width"]) if change.startswith("−") else 0)
        scales.add(("zero", edge))
    assert len(scales) == 2


def test_green_chart_draws_the_published_changes_to_scale():
    """The two rules, for October and for the ten months, with one scale for all of them."""
    root, labels, description = picture("green")
    rows = table("analysis/green.md", "| Green trip records |")
    scales = set()
    for period, name in (("October", "october"), ("January–October", "ten-months")):
        for rule, group in (("every record", "records"), ("passenger count above zero", "counted")):
            change = rows[f"{period}, {rule}"][3]
            [drawn] = root.findall(f".//svg:path[@id='{group}-{name}']", SVG)
            assert change in labels and change in description and drawn.attrib["data-change"] == change
            points = [float(x) for x in re.findall(r"[MHQ](\d+)", drawn.attrib["d"])]
            zero, end = points[0], min(points) if change.startswith("−") else max(points)
            scales.add((zero, round(abs(end - zero) / abs(float(change.strip("+−%"))))))
    assert len(scales) == 1


def test_every_page_names_the_filter_behind_the_fall():
    """Dropping only the missing counts keeps the zeros and gives another number. A reader has to know which one it is."""
    fall = compared_years()["Records with a passenger count above zero"][-1].strip("−")
    for page in ("README.md", "analysis/answers.md", "analysis/app_trips.md", "docs/growth.svg"):
        text = (ROOT / page).read_text(encoding="utf-8")
        assert re.search(rf"passenger count above zero[^|\n]{{1,100}}{fall}", text), page


def test_flex_fare_chart_draws_the_published_rides_to_scale():
    root, labels, description = picture("app-trips")
    years, scales = compared_years(), set()
    rides, others = years["Estimated rides"], years["Estimated rides outside Flex Fare"]
    for change in (rides[-1], others[-1]):
        assert change in labels and change in description
    for year, column in (("2023", 0), ("2026", -2)):
        total, outside = (int(row[column].replace(",", "")) for row in (rides, others))
        assert f"{year}: {total / 1e6:.1f} million rides" in labels
        for group, count in (("flex", total - outside), ("others", outside)):
            drawn = bar(root, f"{group}-{year}")
            assert int(drawn["data-rides"]) == count and f"{count / 1e6:.1f} million" in labels
            scales.add(round(float(drawn["width"]) / count * 1e6, 1))
    assert len(scales) == 1


def test_sharing_image_repeats_the_size_of_the_lakehouse():
    _, labels, _ = picture("social-preview")
    files = [entry.file_name for entry in load_manifest(load_config(ROOT / "config/sdp.json").manifest)]
    schemas = {contract_for(name).first_month for name in files}
    text = " ".join(labels)
    for fact in (f"{REFERENCE['trips'] / 1e6:.0f} million", f"{len(files)} files", f"{len(schemas)} schemas"):
        assert fact in text
    assert second_records() in text


def test_sharing_image_has_the_size_that_github_asks_for():
    """GitHub and LinkedIn take a PNG. It is a render of the SVG checked above."""
    image = (ROOT / "docs/social-preview.png").read_bytes()
    assert image.startswith(b"\x89PNG\r\n\x1a\n")
    assert struct.unpack(">II", image[16:24]) == (1280, 640)
    assert len(image) < 1_000_000

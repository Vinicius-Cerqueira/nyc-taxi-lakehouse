"""Keep the pages connected to each other and the README tied to the computed results."""

import re
from pathlib import Path

import pytest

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


def test_every_number_in_the_readme_comes_from_an_analysis_page():
    """Tests and runners tie the analysis pages to the data. This ties the README to those pages."""
    pages = [page.read_text(encoding="utf-8") for page in PAGES if page.parent.name == "analysis"]
    known = {number for page in pages for number in NUMBER.findall(page)}
    readme = re.sub(r"\]\([^)]*\)", "]", prose(ROOT / "README.md"))
    versions = {"3.12", "4.2"}
    assert set(NUMBER.findall(readme)) - known - versions == set()

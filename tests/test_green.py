"""The green taxi study on small files with known answers, on its published page and on the cached files."""

import hashlib
import json
import re
from dataclasses import replace
from pathlib import Path

import pytest
from conftest import REQUESTED, green_trip, trip
from conftest import TestEnvironment as Environment

duckdb = pytest.importorskip("duckdb")
from analysis import green
from sdp.config import load_config, load_manifest

ROOT = Path(__file__).resolve().parents[1]
CFG = load_config(ROOT / "config/green.json")
LYFT = {"request_source": "HV0005"}


@pytest.fixture
def env(tmp_path):
    return Environment(tmp_path, "default", "local")


@pytest.fixture
def db():
    with duckdb.connect() as connection:
        yield connection


@pytest.fixture
def counted(env, db):
    """Two years of two months. The June files of 2026 are the first ones that say who sent a request."""

    def day(month, hour, **changes):
        return green_trip(f"{month}-10 {hour:02d}:00:00", 10.0, **changes)

    deliveries = {
        "2025-05": [day("2025-05", 8), day("2025-05", 9), day("2025-05", 10, passengers=0), day("2025-05", 11, **REQUESTED)],
        "2025-06": [day("2025-06", 8), day("2025-06", 9), green_trip("2025-05-31 23:59:59", 10.0)],
        "2026-05": [day("2026-05", 8), day("2026-05", 9, **REQUESTED), day("2026-05", 10, **REQUESTED)],
        "2026-06": [day("2026-06", 8), day("2026-06", 9, **REQUESTED, **LYFT), day("2026-06", 10, **REQUESTED, request_source="A")],
    }
    green.start(db)
    for month, rows in deliveries.items():
        path = env.source(month, rows, service="green")
        green.count_file(db, str(path), path.name)
    flex = {"payment_type": 0, "passenger_count": None}
    yellow = env.source("2026-06", [trip("2026-06-10 08:00:00", 9.0), trip("2026-06-10 09:00:00", 9.0) | flex | LYFT])
    green.count_file(db, str(yellow), yellow.name)
    return db


def test_last_month_is_compared_by_pickup_and_by_file(counted):
    assert green.question_table(counted, "2026-06", ("2026-06",))[2:] == [
        "| June, every record | 2 | 3 | +1 | +50.0% | 3 | 3 | +0.0% |",
        "| June, passenger count above zero | 2 | 1 | −1 | −50.0% | 3 | 1 | −66.7% |",
    ]
    assert green.question_table(counted, "2026-06", ("2026-05", "2026-06"))[2:] == [
        "| May–June, every record | 7 | 6 | −1 | −14.3% | 7 | 6 | −14.3% |",
        "| May–June, passenger count above zero | 5 | 2 | −3 | −60.0% | 5 | 2 | −60.0% |",
    ]


def test_change_is_split_by_what_the_passenger_count_says(counted):
    """The parts add up to the change of all records, so nothing is left unexplained."""
    assert green.part_table(counted, "2026-06", ("2026-05", "2026-06")) == [
        "| Passenger count, May–June | 2025 | 2026 | Change |",
        "| --- | ---: | ---: | ---: |",
        "| Above zero | 5 | 2 | −3 |",
        "| Zero | 1 | 0 | −1 |",
        "| Missing | 1 | 4 | +3 |",
        "| All records | 7 | 6 | **−1** |",
    ]


def test_passenger_count_below_zero_has_its_own_row(env, db):
    """It would otherwise be lost from the parts, and they would not add up."""
    green.start(db)
    path = env.source("2026-06", [green_trip("2026-06-10 08:00:00", 9.0, passengers=-1)], service="green")
    green.count_file(db, str(path), path.name)
    page = green.part_table(db, "2026-06", ("2026-06",))
    assert "| Below zero | 0 | 1 | +1 |" in page and "| All records | 0 | 1 | **+1** |" in page


def test_same_request_has_another_payment_type_in_each_service(counted):
    """The rule for yellow Flex Fare, payment type 0, finds none of the green trips that Lyft sent."""
    assert green.sender_table(counted, "2026-06", "HV0005") == [
        "| `HV0005` in the file of 2026-06 | Records | `payment_type` = 0 | `payment_type` missing | Passenger count missing |",
        "| --- | ---: | ---: | ---: | ---: |",
        "| Yellow | 1 | 1 | 0 | 1 |",
        "| Green | 1 | 0 | 1 | 1 |",
    ]


def test_senders_of_green_trips_are_listed_from_the_first_file_that_names_them(counted):
    assert green.source_table(counted, ["2025-06", "2026-05", "2026-06"]) == [
        "| `request_source` | Meaning | 2026-06 |",
        "| --- | --- | ---: |",
        "| A | Company's own app | 1 |",
        "| HV0005 | Lyft | 1 |",
        "| empty | Not recorded | 1 |",
    ]


def test_first_green_flex_fare_record_stops_the_command(env, db):
    """The page says that no green record has payment type 0. The day one arrives, the conclusion has to be reviewed."""
    green.start(db)
    path = env.source("2026-06", [green_trip("2026-06-10 08:00:00", 9.0, payment=0)], service="green")
    green.count_file(db, str(path), path.name)
    with pytest.raises(ValueError, match="1 green record has payment_type 0"):
        green.check_claims(db, ["2026-06"])


def test_month_without_a_record_is_named_instead_of_shown_as_zero(counted):
    green.check_claims(counted, ["2025-05", "2025-06", "2026-05", "2026-06"])
    with pytest.raises(ValueError, match="no green record with a pickup in 2026-07"):
        green.check_claims(counted, ["2026-06", "2026-07"])


def test_missing_value_and_missing_field_are_not_the_same(counted):
    page = green.field_table(counted, "2026-06")
    assert page[0] == "| Records without a value | Yellow, known sender | Yellow, no sender | Green, known sender | Green, no sender |"
    assert "| All records in the file | 1 | 1 | 2 | 1 |" in page
    assert "| `passenger_count` | 1 | 0 | 2 | 0 |" in page
    assert "| `payment_type` | 0 | 0 | 2 | 0 |" in page
    assert "| `trip_type` | no field | no field | 2 | 0 |" in page
    assert "| `airport_fee` | 0 | 0 | no field | no field |" in page


def test_months_follow_the_pickup_and_say_when_nobody_could_know_the_sender(counted):
    assert green.month_table(counted, ["2025-05", "2026-05", "2026-06"])[2:] == [
        "| 2025-05 | 5 | 3 | 1 | 1 | 60.0% | 1 | no field | 1 |",
        "| 2026-05 | 3 | 1 | 0 | 2 | 33.3% | 2 | no field | 0 |",
        "| 2026-06 | 3 | 1 | 0 | 2 | 33.3% | 2 | 2 | 0 |",
    ]


def test_file_with_another_schema_is_named_before_it_is_counted(env, db):
    """A merged read would hide a renamed column behind missing values."""
    green.start(db)
    path = env.source("2026-05", [green_trip("2026-05-10 08:00:00", 9.0)], schema="2026-06", service="green")
    with pytest.raises(ValueError, match="green_tripdata_2026-05.parquet: unexpected column: request_source"):
        green.count_file(db, str(path), path.name)
    assert db.sql("SELECT count(*) FROM records").fetchone() == (0,)


def test_schema_of_the_footer_speaks_the_language_of_the_contracts(env, db):
    """Every service and schema, the null type of the oldest green files included."""
    for service, make in (("yellow", trip), ("green", green_trip)):
        for month in ("2022-12", "2023-02", "2025-01", "2026-06"):
            path = env.source(month, [make(f"{month}-10 10:00:00", 9.0)], service=service)
            green.check_schema(db, str(path), path.name)


def test_observed_version_is_checked_even_before_anyone_approves_it(env):
    path = env.source("2026-05", [green_trip("2026-05-10 08:00:00", 9.0)], service="green")
    env.write_manifest({}, pending={"2026-05": path}, service="green")
    [entry] = load_manifest(env.manifest_of("green"))
    assert green.observed_file(entry, env.source_dir) == path
    with pytest.raises(ValueError, match="differs from the manifest"):
        green.observed_file(replace(entry, sha256=hashlib.sha256(b"other").hexdigest()), env.source_dir)


def test_status_line_counts_what_is_still_waiting_for_an_approval(env):
    path = env.source("2026-05", [green_trip("2026-05-10 08:00:00", 9.0)], service="green")
    env.write_manifest({}, pending={"2026-05": path}, service="green")
    [entry] = load_manifest(env.manifest_of("green"))
    assert green.status_line([entry]) == "1 green files observed: 0 approved, 1 pending."


# The published page. These checks need no TLC file.


PAGE = (ROOT / "analysis/green.md").read_text(encoding="utf-8")


def published(start: str) -> list[list[str]]:
    """Read the rows of the table with this header. Numbers lose their commas."""
    lines = PAGE.splitlines()
    first = next(number for number, line in enumerate(lines) if line.startswith(start))
    rows = []
    for line in lines[first + 2 :]:
        if not line.startswith("|"):
            break
        rows.append([cell.strip(" *").replace(",", "") for cell in line[1:-1].split("|")])
    return rows


def number(text: str) -> int:
    return int(text.replace("−", "-"))


def test_parts_of_the_page_add_up_to_the_whole_change():
    for period in ("October", "January–October"):
        *parts, whole = [[number(cell) for cell in row[1:]] for row in published(f"| Passenger count, {period} |")]
        assert [sum(column) for column in zip(*parts, strict=True)] == whole
        assert all(after - before == change for before, after, change in (*parts, whole))


def test_months_of_the_page_add_up_to_its_years():
    months = published("| Pickup month |")
    assert [row[0] for row in months] == CFG.months()
    last = CFG.months()[-1]
    for column, line in ((1, "Trip records"), (2, "Records with a passenger count above zero")):
        totals = {}
        for row in months:
            if row[0][5:] <= last[5:]:
                totals[row[0][:4]] = totals.get(row[0][:4], 0) + int(row[column])
        [years] = [row for row in published("| January–October, by pickup |") if row[0] == line]
        assert [int(cell) for cell in years[1:5]] == list(totals.values())
    for row in months:
        assert int(row[1]) == sum(int(cell) for cell in row[2:5])


def test_yellow_numbers_of_the_page_are_the_published_ones():
    answers = (ROOT / "analysis/answers.md").read_text(encoding="utf-8")
    for line in published("| January–October, both services |"):
        source = "Trip records" if line[0] == "Every record" else "Records with a passenger count above zero"
        years = next(row for row in answers.splitlines() if row.startswith(f"| {source} |"))  # The first table with it
        cells = [cell.strip(" *").replace(",", "") for cell in years[1:-1].split("|")]
        assert line[1:3] == cells[3:5]


def test_page_says_how_many_versions_are_approved():
    """Exploration and approval are two things. When somebody approves the files, this sentence has to change."""
    entries = load_manifest(CFG.manifest)
    assert green.status_line(entries) in PAGE
    assert f"{sum(entry.rows for entry in entries):,}" in PAGE


def test_command_recomputes_the_page_from_the_cached_files(capsys):
    """Every table, the yellow files included, in about two minutes."""
    yellow = [f["file_name"] for f in json.loads((ROOT / "config/manifest.json").read_text(encoding="utf-8"))["files"]]
    if not all((ROOT / "data" / name).exists() for name in [*yellow, *CFG.expected_files()]):
        pytest.skip("Run python -m analysis.reproduce and python -m analysis.green to cache the TLC files")
    green.main(["--all"])
    assert re.search(r"Every line matches green\.md\.", capsys.readouterr().out)

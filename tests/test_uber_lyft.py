"""The Uber and Lyft study on small files with known answers, on its published tables, pages and pictures.

Nothing here needs the network. The last test reads the real file, if it is in data/."""

import copy
import csv
import re
import shutil
from datetime import date, timedelta
from pathlib import Path

import pytest
from conftest import HVFHV_SCHEMA, ride, write_rides

duckdb = pytest.importorskip("duckdb")
from analysis import uber_lyft, uber_lyft_charts
from sdp.config import load_manifest
from sdp.contracts import HVFHV_OBSERVED, contract_for

ROOT = Path(__file__).resolve().parents[1]
UBER, LYFT = "HV0003", "HV0005"
LOOKUP = """"LocationID","Borough","Zone","service_zone"
39,"Brooklyn","Canarsie","Boro Zone"
74,"Manhattan","East Harlem North","Boro Zone"
132,"Queens","JFK Airport","Airports"
138,"Queens","LaGuardia Airport","Airports"
236,"Manhattan","Upper East Side North","Yellow Zone"
237,"Manhattan","Upper East Side South","Yellow Zone"
264,"Unknown","N/A","N/A"
265,"N/A","Outside of NYC","N/A"
"""


@pytest.fixture
def db():
    with duckdb.connect() as connection:
        yield connection


@pytest.fixture
def load(db, tmp_path):
    """Load these records as the October 2026 file, with a small table of zones."""

    def read(rows, lookup=LOOKUP):
        zones = tmp_path / "zones.csv"
        zones.write_text(lookup, encoding="utf-8")
        uber_lyft.load(db, write_rides(tmp_path / "fhvhv_tripdata_2026-10.parquet", rows), zones, "2026-10")
        return db

    return read


def days_of(month: str) -> list[date]:
    first, after = uber_lyft.first_and_next(month)
    return [first + timedelta(days=n) for n in range((after - first).days)]


def every_day(seconds: int = 310, zone: int = 237, month: str = "2026-10") -> list[dict]:
    """One trip of each company on every day, so that the month is complete."""
    return [ride(f"{day} 12:00:00", seconds, company, zone) for day in days_of(month) for company in (UBER, LYFT)]


def busy(company: str, zone: int, seconds: list[int], hour: int = 21, weekdays: bool = True, month: str = "2026-10") -> list[dict]:
    """Repeat these intervals on every day of one type, 200 trips or more in each of the four weeks."""
    days = [day for day in days_of(month) if (day.isoweekday() < 6) == weekdays]
    times = -(-200 // (len(seconds) * (5 if weekdays else 2)))
    return [
        ride(f"{day} {hour:02d}:{n % 60:02d}:{i % 60:02d}", wait, company, zone)
        for day in days for n in range(times) for i, wait in enumerate(seconds)
    ]  # fmt: skip


def only(rows: list[dict], **keys) -> dict:
    [row] = [row for row in rows if all(row[key] == value for key, value in keys.items())]
    return row


# One record


def test_every_record_has_one_class_and_negatives_stay_negative(load):
    at = "2026-10-05 08:00:00"
    db = load([ride(at, 0), ride(at, 100), ride(at, 300), ride(at, -60), ride(at, None)])
    [row] = uber_lyft.summarize(db, ["service"])
    assert {name: row[name] for name in ("records", "missing", "negative", "zero", "positive", "usable")} == {
        "records": 5, "missing": 1, "negative": 1, "zero": 1, "positive": 2, "usable": 3,
    }  # fmt: skip
    assert row["p50_seconds"] == 100  # Of 0, 100 and 300. A zero counts, and a negative interval is not one.
    assert db.sql("SELECT min(seconds) FROM trips").fetchone() == (-60,)


def test_record_without_a_pickup_time_is_in_the_balance_and_in_no_hour(load):
    lost = ride("2026-10-05 08:00:00", 60) | {"pickup_datetime": None}
    db = load([ride("2026-10-05 08:00:00", 60), lost])
    assert [(row["records"], row["missing"]) for row in uber_lyft.summarize(db, ["service"])] == [(2, 1)]
    assert db.sql("SELECT day_type, hours, week FROM trips WHERE pickup_day IS NULL").fetchall() == [(None, None, None)]
    assert [row["records"] for row in uber_lyft.summarize(db, ["day_type", "hours"], "hours IS NOT NULL")] == [1]


def test_both_clocks_are_cut_to_whole_seconds(load):
    """Four pickups of October 2026 have a fraction of a second. Both engines have to agree on them."""
    request = ride("2026-10-05 08:00:05.100000", 0) | {"request_datetime": ride("2026-10-05 08:00:00.900000", 0)["pickup_datetime"]}
    assert load([request]).sql("SELECT seconds FROM trips").fetchone() == (5,)


def test_five_and_ten_minutes_belong_to_the_trips_that_began_within_them(load):
    db = load([ride("2026-10-05 08:00:00", wait) for wait in (0, 300, 301, 600, 601)])
    [row] = uber_lyft.summarize(db, ["service"])
    assert (row["usable"], row["over_5_min"], row["over_10_min"]) == (5, 3, 1)


@pytest.mark.parametrize("waits, p50, p90", [(range(11), 5, 9), ([10, 20], 15, 19), ([7], 7, 7), ([60] * 9 + [1000], 60, 154)])
def test_percentiles_interpolate_between_the_two_nearest_trips(load, waits, p50, p90):
    [row] = uber_lyft.summarize(load([ride("2026-10-05 08:00:00", wait) for wait in waits]), ["service"])
    assert (row["p50_seconds"], row["p90_seconds"]) == pytest.approx((p50, p90))


def test_hours_days_and_weeks_follow_the_local_pickup(load):
    db = load([
        ride("2026-10-02 23:59:59", 60), ride("2026-10-03 00:00:00", 60), ride("2026-10-05 06:00:00", 60),
        ride("2026-10-28 15:59:59", 60), ride("2026-10-31 20:00:00", 60),
    ])  # fmt: skip
    found = db.sql("SELECT day_type, hours, week FROM trips ORDER BY pickup_day, hours").fetchall()
    assert found == [
        ("weekday", "20-24", 1), ("weekend", "00-06", 1), ("weekday", "06-10", 1), ("weekday", "10-16", 4), ("weekend", "20-24", None),
    ]  # fmt: skip


# The source


def test_unknown_place_stays_in_the_city_and_out_of_the_zones(load):
    """265 is outside the city, and the table has no 999. Neither can be in a ranking of zones."""
    at = "2026-10-05 08:00:00"
    db = load([*every_day(), ride(at, 60, zone=236), ride(at, 9000, zone=265), ride(at, 9000, zone=999)])
    tables = uber_lyft.study(db, "2026-10")
    areas = {row["area"]: row["records"] for row in tables["areas"] if row["service"] == "Uber" and row["rule"] == uber_lyft.MAIN}
    assert areas == {"New York City": 34, "Central Manhattan": 32, "Unknown place": 2}
    assert {row["zone_id"] for row in tables["zones"]} == {236, 237}
    assert sum(row["records"] for row in tables["zones"] if row["service"] == "Uber") == 32


def test_zone_that_repeats_in_the_lookup_stops_before_it_multiplies_trips(load):
    with pytest.raises(ValueError, match="the table of zones has 236 more than once"):
        load([ride("2026-10-05 08:00:00", 60)], LOOKUP + '236,"Manhattan","Again","Yellow Zone"\n')


def test_join_with_the_zones_keeps_every_record(load):
    rows = [*every_day(), ride("2026-10-05 08:00:00", 60, zone=999)]
    assert load(rows).sql("SELECT count(*) FROM trips").fetchone() == (len(rows),)


def test_month_with_a_missing_day_stops_the_study(load):
    """A month without the last Lyft day would compare different days."""
    db = load([row for row in every_day() if (row["pickup_datetime"].day, row["hvfhs_license_num"]) != (31, LYFT)])
    with pytest.raises(ValueError, match="Lyft has no trip on 2026-10-31"):
        uber_lyft.study(db, "2026-10")


def test_company_that_the_page_does_not_name_stops_the_study(load):
    with pytest.raises(ValueError, match="HV0004 is neither Uber nor Lyft"):
        load([ride("2026-10-05 08:00:00", 60, "HV0004")])


def test_pickups_of_another_month_are_counted_apart(load):
    db = load([ride("2026-10-05 08:00:00", 60), ride("2026-09-30 23:59:59", 60), ride("2026-11-01 00:00:00", 60)])
    assert db.sql("SELECT count(*) FROM trips").fetchone() == (1,)
    assert uber_lyft.other_months(db) == 2


def test_file_with_another_schema_is_refused(db, tmp_path):
    changed = [(name, kind) for name, kind in HVFHV_SCHEMA if name != "request_datetime"]
    path = write_rides(tmp_path / "fhvhv_tripdata_2026-10.parquet", [ride("2026-10-05 08:00:00", 60)], changed)
    (tmp_path / "zones.csv").write_text(LOOKUP, encoding="utf-8")
    with pytest.raises(ValueError, match="missing column: request_datetime"):
        uber_lyft.load(db, path, tmp_path / "zones.csv", "2026-10")


def test_lakehouse_still_refuses_this_kind_of_file():
    """The study observed one schema. Nobody approved it, so the pipeline has no contract for it."""
    assert [(name, kind) for name, kind in HVFHV_OBSERVED.columns.items()][:2] == [("hvfhs_license_num", "STRING"), ("dispatching_base_num", "STRING")]
    with pytest.raises(ValueError, match="nobody approved a schema"):
        contract_for("fhvhv_tripdata_2026-10.parquet")
    assert {entry.status for entry in load_manifest(uber_lyft.MANIFEST)} == {"pending"}


# The comparison


def test_coverage_says_what_part_of_the_records_is_behind_a_percentile(load):
    """Three of four records are usable, so the percentile is about three quarters of the trips."""
    at = "2026-10-05 08:00:00"
    areas = uber_lyft.study(load([*every_day(), *[ride(at, wait, zone=236) for wait in [-60] * 11 + [60] * 2]]), "2026-10")["areas"]
    uber = only(areas, service="Uber", area="New York City", rule=uber_lyft.MAIN)
    assert (uber["records"], uber["negative"], uber["usable"], uber["coverage"]) == (44, 11, 33, 0.75)


def test_place_with_few_trips_keeps_its_counts_and_gets_no_percentile(load):
    """199 trips in one week are too few for a 90th percentile."""
    enough = busy(UBER, 138, [60] * 40) + busy(LYFT, 138, [60] * 40)
    few = busy(UBER, 39, [60] * 40) + busy(LYFT, 39, [60] * 40)[1:]
    cells = uber_lyft.study(load([*every_day(), *enough, *few]), "2026-10")["zone_hours"]
    kept, dropped = (only(cells, service="Lyft", zone_id=zone, day_type="weekday", hours="20-24") for zone in (138, 39))
    assert (kept["compared"], kept["usable"], kept["p90_seconds"]) == ("yes", 880, 60)
    assert (dropped["compared"], dropped["usable"], dropped["p90_seconds"]) == ("no", 879, None)


def test_order_counts_the_weeks_in_which_each_service_was_sooner(load):
    """Uber has the lower median and Lyft the lower P90, as in most of the city. Equal weeks belong to nobody."""
    slow_tail, steady = [100] * 34 + [900] * 6, [200] * 40
    cells = uber_lyft.study(load([*every_day(), *busy(UBER, 138, slow_tail), *busy(LYFT, 138, steady)]), "2026-10")["zone_hours"]
    uber, lyft = (only(cells, service=name, zone_id=138) for name in ("Uber", "Lyft"))
    assert (uber["weeks_sooner_p50"], uber["weeks_sooner_p90"], uber["weeks_long"]) == (4, 0, 0)
    assert (lyft["weeks_sooner_p50"], lyft["weeks_sooner_p90"], lyft["weeks_long"]) == (0, 4, 0)
    same = uber_lyft.study(load([*every_day(), *busy(UBER, 138, steady), *busy(LYFT, 138, steady)]), "2026-10")["zone_hours"]
    assert [row["weeks_sooner_p50"] for row in same if row["compared"] == "yes"] == [0, 0]


def test_mix_of_zones_can_create_the_contrast_of_the_city(load):
    """In each zone Uber is sooner. It drives more where pickups are slow, so the city says the opposite."""
    fast, slow = 236, 138
    rows = busy(UBER, fast, [100] * 60) + busy(UBER, slow, [500] * 160)
    rows += busy(LYFT, fast, [120] * 160) + busy(LYFT, slow, [520] * 40)
    areas = uber_lyft.study(load([*every_day(), *rows]), "2026-10")["areas"]

    def median(service, rule):
        return only(areas, service=service, area="New York City", rule=rule)["p50_seconds"]

    assert (median("Uber", uber_lyft.MAIN), median("Lyft", uber_lyft.MAIN)) == (500, 120)
    for rule in uber_lyft.MIXES:
        assert median("Uber", rule) < median("Lyft", rule), rule


def test_same_mix_gives_both_services_the_weights_of_all_trips(load):
    """By hand: 3 of 4 trips are in the slow zone, so its interval is the median of both."""
    rows = [ride("2026-10-05 21:00:00", 100, zone=236)] * 1 + [ride("2026-10-05 21:00:00", 500, zone=138)] * 1
    rows += [ride("2026-10-05 21:00:00", 90, LYFT, zone=236)] * 1 + [ride("2026-10-05 21:00:00", 600, LYFT, zone=138)] * 5
    found = {row["service"]: (row["p50_seconds"], row["p90_seconds"]) for row in uber_lyft.same_mix(load(rows), next(iter(uber_lyft.MIXES)))}
    assert found == {"Uber": (500, 500), "Lyft": (600, 600)}


def test_rules_for_bookings_drop_only_what_they_name(load):
    at = "2026-10-05 08:07:00"
    rows = [
        ride(at, 420),  # Requested at 08:00:00
        ride(at, 419),
        ride(at, 300) | {"on_scene_datetime": ride("2026-10-05 08:01:00", 0)["pickup_datetime"]},  # Before the request
        ride(at, -30),
        ride(at, 200, wav_request_flag="Y"),
        ride(at, 210, zone=132),
        ride(at, 210, zone=138),
        ride(at, 210, zone=None),
    ]
    db = load(rows)
    kept = {name: db.sql(f"SELECT count(*) FROM trips WHERE {condition}").fetchone()[0] for name, condition in uber_lyft.RULES.items()}
    assert kept == {
        "Every usable interval": 7,
        "No request on a full five minutes": 6,
        "No driver there before the request": 6,
        "Neither of them": 5,
        "Negative intervals stay in the order": 8,
        "No shared, wheelchair or MTA request": 6,
        "No pickup at JFK or LaGuardia": 5,
    }


def test_first_places_are_slow_for_both_services_in_every_week(load):
    """One cell per zone, by long pickups per day. A zone that is slow for one service only is left out."""
    half, tenth = [60] * 20 + [700] * 20, [60] * 36 + [700] * 4
    rows = busy(UBER, 138, half) + busy(LYFT, 138, half) + busy(UBER, 138, half, 17) + busy(LYFT, 138, [60] * 30 + [700] * 10, 17)
    rows += busy(UBER, 39, half * 2, 8) + busy(LYFT, 39, half, 8) + busy(UBER, 74, half * 4) + busy(LYFT, 74, tenth)
    tables = uber_lyft.study(load([*every_day(), *rows]), "2026-10")
    first = [row for row in tables["first_places"] if row["rule"] == uber_lyft.MAIN]
    assert [(row["rank"], row["zone"], row["hours"], row["days"], row["per_day"]) for row in first] == [
        (1, "Canarsie", "06-10", 22, 60.0),
        (2, "LaGuardia Airport", "20-24", 22, 40.0),
    ]
    assert {(row["zone_id"], row["hours"]) for row in tables["recurrent_weeks"]} == {(39, "06-10"), (138, "16-20"), (138, "20-24")}
    assert len(tables["recurrent_weeks"]) == 3 * 2 * 4


def test_second_month_keeps_the_weeks_of_the_places_that_the_first_one_named(load):
    """A place that is not slow again has to be seen too. It does not enter the count of slow ones."""
    rows = busy(UBER, 138, [700] * 40) + busy(LYFT, 138, [700] * 40) + busy(UBER, 39, [60] * 40, 8) + busy(LYFT, 39, [60] * 40, 8)
    canarsie = {"zone_id": 39, "day_type": "weekday", "hours": "06-10"}
    tables = uber_lyft.study(load([*every_day(), *rows]), "2026-10", [canarsie])
    assert {row["zone_id"] for row in tables["recurrent_weeks"]} == {39, 138} and len(tables["recurrent_weeks"]) == 2 * 2 * 4
    assert uber_lyft.recurrent_cells(tables) == {(138, "weekday", "20-24")}


def test_levels_add_up_or_the_study_stops(load):
    tables = uber_lyft.study(load([*every_day(), ride("2026-10-05 08:00:00", -5, zone=265)]), "2026-10")
    uber_lyft.check(tables)
    tables["zone_hours"][0]["records"] += 1
    with pytest.raises(ValueError, match="zone_hours has .* records of .*, and the city has"):
        uber_lyft.check(tables)


# The command


def small_month(folder: Path, month: str) -> tuple[Path, Path]:
    """Write a complete small month, as somebody would pass it to the command."""
    rows = every_day(month=month) + busy(UBER, 138, [60] * 20 + [700] * 20, month=month)
    for company in (UBER, LYFT):
        rows += busy(company, 132, [60] * 20 + [700] * 20, 21, False, month) + busy(company, 39, [60] * 40, 8, True, month)
    zones = folder / "taxi_zone_lookup.csv"
    zones.write_text(LOOKUP, encoding="utf-8")
    trips = folder / f"fhvhv_tripdata_{month}.parquet"
    return write_rides(trips, rows + busy(LYFT, 138, [60] * 25 + [800] * 15, month=month)), zones


@pytest.fixture
def local_month(tmp_path):
    return small_month(tmp_path, "2026-10")


def test_running_again_writes_the_same_bytes(local_month, tmp_path, capsys):
    trips, zones = local_month
    outputs = []
    for _ in range(2):
        uber_lyft.main(["--trips", str(trips), "--zones", str(zones), "--output", str(tmp_path / "out")])
        outputs.append({path.name: path.read_bytes() for path in sorted((tmp_path / "out").iterdir())})
    assert outputs[0] == outputs[1]
    assert {f"{name}.csv" for name in uber_lyft.COLUMNS} | {"uber-lyft.svg", "uber-lyft-places.svg"} == set(outputs[0])
    assert "is not a version that the study read" in capsys.readouterr().out


def test_another_file_never_replaces_the_published_tables(local_month):
    trips, zones = local_month
    with pytest.raises(SystemExit):
        uber_lyft.main(["--trips", str(trips), "--zones", str(zones)])


@pytest.mark.parametrize("month", uber_lyft.MONTHS)
def test_each_month_of_the_study_has_its_own_file(month, tmp_path, monkeypatch):
    """Both files have about 500 MB, so a month never asks for the other one."""
    asked = []
    monkeypatch.setattr("analysis.uber_lyft.local_file", lambda entry, *_, **__: asked.append(entry.file_name) or tmp_path)
    uber_lyft.observed_files(tmp_path, month)
    assert asked == [f"fhvhv_tripdata_{month}.parquet", "taxi_zone_lookup.csv"]


@pytest.mark.parametrize("others", [["--month", "2026-08"], ["--month", "2026-09", "--trips", "fhvhv_tripdata_2026-09.parquet"]])
def test_month_outside_the_study_needs_a_file_and_a_folder(others):
    with pytest.raises(SystemExit) as stopped:
        uber_lyft.main(others)
    assert stopped.value.code == 2


def test_second_month_writes_its_own_tables_and_then_shows_both(tmp_path, monkeypatch):
    """The tables of the first month stay, and so does the picture that has only that month."""
    files = small_month(tmp_path, "2026-09")
    monkeypatch.setattr("analysis.uber_lyft.observed_files", lambda *_: files)
    for name in ("TABLES", "PICTURES"):
        monkeypatch.setattr(uber_lyft, name, Path(shutil.copytree(getattr(uber_lyft, name), tmp_path / name)))
    again = (uber_lyft.TABLES / "2026-09", uber_lyft.PICTURES / "uber-lyft-places.svg")
    before = {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file() and not {path, path.parent} & {*again}}
    monkeypatch.setattr("analysis.uber_lyft.repeat_tables", lambda first, second: [[second["areas"][0]["month"]]])
    monkeypatch.setattr("analysis.uber_lyft.repeat_sentences", lambda first, second: [f"After {first['areas'][0]['month']}"])
    with pytest.raises(SystemExit, match="(?s)not on the pages:.*After 2026-10"):
        uber_lyft.main(["--month", "2026-09"])
    assert {path: path.read_bytes() for path in before} == before
    assert "Canarsie, weekdays, 06–10 h, September, Uber: 0%, 0%, 0%, 0%." in again[1].read_text(encoding="utf-8")
    weeks = uber_lyft.read_tables(again[0])["recurrent_weeks"]
    assert [(row["first_day"], row["last_day"]) for row in weeks[:4]] == [
        ("2026-09-01", "2026-09-07"), ("2026-09-08", "2026-09-14"), ("2026-09-15", "2026-09-21"), ("2026-09-22", "2026-09-28"),
    ]  # fmt: skip


def test_another_month_does_not_download_the_published_one(local_month, tmp_path, monkeypatch):
    """Only the table of zones is missing, and an observed file has about 500 MB."""
    trips, zones = local_month
    asked = []
    monkeypatch.setattr("analysis.uber_lyft.local_file", lambda entry, *_, **__: asked.append(entry.file_name) or zones)
    uber_lyft.main(["--trips", str(trips), "--data", str(tmp_path / "cache"), "--output", str(tmp_path / "out")])
    assert asked == ["taxi_zone_lookup.csv"]


def test_cached_files_are_enough_without_a_network(tmp_path, monkeypatch):
    def refuse(*_, **__):
        raise AssertionError("no request expected")

    monkeypatch.setattr("analysis.reproduce.urlopen", refuse)
    for entry in load_manifest(uber_lyft.MANIFEST):
        (tmp_path / entry.file_name).write_bytes(b"other bytes")
    with pytest.raises(ValueError, match="differs from the manifest"):
        uber_lyft.observed_files(tmp_path, uber_lyft.MONTHS[0])


# What is published


@pytest.fixture(scope="module")
def months():
    return {month: uber_lyft.read_tables(uber_lyft.TABLES / month) for month in uber_lyft.MONTHS}


@pytest.fixture(scope="module")
def published(months):
    """The month that the study and both pictures show."""
    return months[uber_lyft.MONTHS[0]]


@pytest.mark.parametrize("month", uber_lyft.MONTHS)
def test_published_tables_add_up_and_have_one_row_per_key(months, month):
    uber_lyft.check(months[month])
    for name, rows in months[month].items():
        keys = [tuple(row[key] for key in uber_lyft.KEYS[name]) for row in rows]
        assert len(keys) == len(set(keys)) and {row["month"] for row in rows} == {month}, name
        with (uber_lyft.TABLES / month / f"{name}.csv").open(encoding="utf-8", newline="") as lines:
            assert next(csv.reader(lines)) == list(uber_lyft.COLUMNS[name])


def test_page_of_the_tables_counts_the_rows_of_both_months(months):
    described = (uber_lyft.TABLES / "README.md").read_text(encoding="utf-8")
    for name in uber_lyft.COLUMNS:
        links = " | ".join(f"[{len(tables[name]):,}]({month}/{name}.csv)" for month, tables in months.items())
        assert re.search(rf"^\| `{name}` \| .* \| {re.escape(links)} \|$", described, re.MULTILINE), links


def test_tables_of_the_pages_come_from_the_published_tables(months, published):
    tables = [*uber_lyft.page_tables(published), *uber_lyft.repeat_tables(*months.values())]
    sentences = [*uber_lyft.page_sentences(published), *uber_lyft.repeat_sentences(*months.values())]
    assert uber_lyft.not_on_the_pages(tables, sentences) == []


def spoken_text(page: Path) -> tuple[str, str]:
    """Separate the tables of a page from its text. The command checks the sentence about the arrival of the driver."""
    lines = page.read_text(encoding="utf-8").splitlines()
    text = [line for line in lines if not line.startswith("|") and "the recorded arrival of the driver came" not in line]
    return "\n".join(line for line in lines if line.startswith("|")), "\n".join(text)


@pytest.fixture(scope="module")
def pictures(months):
    return uber_lyft_charts.draw(list(months.values()), uber_lyft.CLEAR)


def test_every_number_in_the_text_has_a_source(months, published, pictures):
    """The text is written by hand. A number that the results no longer give could stay there after the data changed."""
    numbers = re.compile(r"(?<![:\d])\d+:\d\d(?![:\d])|\d{1,3}(?:,\d{3})+|\d+(?:\.\d+)?%")
    tables = "\n".join(spoken_text(page)[0] for page in uber_lyft.PAGES)
    sentences = [*uber_lyft.page_sentences(published), *uber_lyft.repeat_sentences(*months.values())]
    known = set(numbers.findall("\n".join([tables, *sentences, *pictures.values()])))
    known.add(f"{uber_lyft.ZONE_MINIMUM:,}")
    # The groups that validation.compare_uber_lyft compared, and the taxi trips of the older test of the overlap
    others = {"uber_lyft.md": set(), "hvfhv-pilot.md": {"31,447", "28,883", "269,428"}}
    for page in uber_lyft.PAGES:
        assert set(numbers.findall(spoken_text(page)[1])) - known == others[page.name], page.name


def test_what_is_said_instead_of_a_picture_has_its_numbers(pictures):
    """A reader who does not see the picture gets the same numbers, in the study and in the README."""
    for page in (uber_lyft.PAGES[0], ROOT / "README.md"):
        for words, name in re.findall(r"!\[([^\]]+)\]\((?:\.\./)?docs/(uber-lyft[^)]*\.svg)\)", page.read_text(encoding="utf-8")):
            said, drawn = (set(re.findall(r"\d+(?:[:,]\d+)*%?", source)) for source in (words, pictures[name]))
            assert said and said <= drawn, (page.name, name)


def test_pictures_are_drawn_from_the_published_tables(pictures):
    """The same rows give the same bytes, so a picture cannot show another number than the tables."""
    for name, picture in pictures.items():
        assert (ROOT / "docs" / name).read_text(encoding="utf-8") == picture, name


def test_picture_of_the_percentiles_says_which_service_was_sooner(published, pictures):
    picture = pictures["uber-lyft.svg"]
    for area in ("New York City", "Central Manhattan", "Everywhere else"):
        for column in ("p50_seconds", "p90_seconds"):
            times = {s: only(published["areas"], service=s, area=area, rule=uber_lyft.MAIN)[column] for s in ("Uber", "Lyft")}
            named = "close" if abs(times["Uber"] - times["Lyft"]) < 10 else min(times, key=times.get)
            for service, seconds in times.items():
                bar = re.search(rf'data-bar="{area}/{column}/{service}" data-seconds="([\d.]+)" data-sooner="(\w+)" width="([\d.]+)"', picture)
                assert float(bar[1]) == seconds and bar[2] == ("close" if named == "close" else "yes" if service == named else "no")
                assert float(bar[3]) == pytest.approx(seconds * uber_lyft_charts.PIXELS_PER_SECOND, abs=0.01)
                assert f">{uber_lyft.clock(seconds)}<" in picture
    assert picture.count(">sooner<") == 5 and picture.count(">too close<") == picture.count(">to call<") == 1


@pytest.mark.parametrize("column, x", [("p50_seconds", 24), ("p90_seconds", 290)])
@pytest.mark.parametrize("seconds, close", [(9, True), (10, False)])
def test_picture_gives_both_times_the_same_weight_when_nobody_is_named(published, column, x, seconds, close):
    """Under ten seconds no time is bold, nobody is sooner, and the label stays inside the picture."""
    again = copy.deepcopy(published)
    for service, extra in (("Uber", 0), ("Lyft", seconds)):
        for area in uber_lyft.AREAS:
            only(again["areas"], service=service, area=area, rule=uber_lyft.MAIN)[column] = 690.0 + extra
    picture = uber_lyft_charts.draw([again], uber_lyft.CLEAR)["uber-lyft.svg"]
    weights = [set(re.findall(rf'font-weight="(\d+)"[^>]*>{time}<', picture)) for time in ("11:30", uber_lyft.clock(690 + seconds))]
    assert (weights[0] == weights[1]) == close
    labels = [float(at) for at in re.findall(r'<text x="([\d.]+)"[^>]*>too close<', picture)]
    mine = [at for at in labels if at > x + 690 * uber_lyft_charts.PIXELS_PER_SECOND]
    assert len(mine) == (3 if close else 0) and all(at + 80 <= 640 for at in mine)
    assert ("Too close to call: less than 10 seconds apart." in picture) == bool(labels)


def test_picture_of_the_places_has_the_share_of_every_week(months, published, pictures):
    """Two services in four weeks of both months for each place, with one scale for all of them."""
    picture, scales = pictures["uber-lyft-places.svg"], set()
    first = [row for row in published["first_places"] if row["rule"] == uber_lyft.MAIN]
    marks = re.findall(r'data-mark="(\S+)" data-share="([\d.]+)" data-above="([\d.]+)"', picture)
    shown = {key: (float(share), float(above)) for key, share, above in marks}
    assert len(shown) == len(marks) == len(first) * 2 * 2 * 4
    for place in first:
        cell = {key: place[key] for key in ("zone_id", "day_type", "hours")}
        slow = {}
        for month, tables in months.items():
            for row in tables["recurrent_weeks"]:
                if all(row[key] == value for key, value in cell.items()):
                    key = f"{month}/{'/'.join(map(str, cell.values()))}/{row['service']}/{row['week']}"
                    share, above = shown[key]
                    assert share == pytest.approx(row["over_10_min"] / row["usable"], abs=1e-4)
                    assert above == pytest.approx(share * uber_lyft_charts.PIXELS_PER_SHARE, abs=0.1)
                    slow[month, row["week"]] = slow.get((month, row["week"]), True) and row["over_10_min"] * 5 >= row["usable"]
            for service in ("Uber", "Lyft"):
                row = only(tables["zone_hours"], service=service, **cell)
                assert f">{service} {uber_lyft.percentage(row['over_10_min'], row['usable'], 0)}<" in picture
        assert len(slow) == 8 and f">slow in {sum(slow.values())} of 8 weeks<" in picture
        # Each mark is that far above the line at the bottom of its own panel.
        panel = re.search(rf'<g data-panel="{"/".join(map(str, cell.values()))}" data-bottom="(\d+)">(.*?)</g>', picture, re.DOTALL)
        for y, above in re.findall(r'(?:cy="|d="M[\d.]+ )([\d.]+)[^>]*data-above="([\d.]+)"', panel[2]):
            scales.add(round(int(panel[1]) - float(y) - float(above)))
    assert scales <= {0, 9}  # A diamond starts at its top, nine pixels above its middle.


def test_picture_of_one_month_has_its_four_weeks(published):
    """This is what somebody gets for a month that the study does not have."""
    picture = uber_lyft_charts.draw([published], uber_lyft.CLEAR)["uber-lyft-places.svg"]
    assert len(re.findall("data-mark=", picture)) == 3 * 2 * 4 and ">slow in 4 of 4 weeks<" in picture
    # One text holds the name and the hours, so a wide name pushes the hours away and never covers them.
    assert re.search(r">LaGuardia Airport<tspan [^>]*>weekdays, 20–24 h</tspan></text>", picture)
    [x] = re.findall(r'<text x="([\d.]+)"[^>]*>1 in 5<', picture)
    assert uber_lyft_charts.FIRST < float(x) < uber_lyft_charts.FIRST + 3 * uber_lyft_charts.WEEK  # Under the weeks, and not in the names


# A second month


@pytest.fixture
def again(published):
    """October once more, as a second month that gives every answer again. Each test changes one thing in it."""
    return copy.deepcopy(published)


def compared(first, second) -> dict[str, tuple[str, str, str]]:
    """Read the comparison of two months by the question of each line."""
    _, _, *lines = uber_lyft.repeat_table(first, second)
    rows = [[cell.strip() for cell in line.strip("|").split("|")] for line in lines]
    return {question: (before, after, same) for question, before, after, same in rows}


LAGUARDIA = {"zone_id": 138, "day_type": "weekday", "hours": "20-24"}


def test_month_with_the_same_results_gives_every_answer_again(published, again):
    found = compared(published, again)
    assert len(found) == 13 and {same for *_, same in found.values()} == {"yes"}
    assert found["New York City, half the trips"] == ("Uber, 24 s", "Uber, 24 s", "yes")
    assert found["Everywhere else, half the trips"] == ("too close, 9 s", "too close, 9 s", "yes")
    assert found["The same mix on both sides, nine in ten"][0] == "Lyft, 65 to 75 s"
    assert found["LaGuardia Airport, weekdays 20:00–24:00"][0] == "65.9% and 48.1%, 4 of 4 weeks"
    assert uber_lyft.repeat_line(published, again) == "13 of these 13 answers are the same in October 2026."


@pytest.mark.parametrize(
    "seconds, service, shown",
    [(0, "neither", "too close, 0 s"), (9, "neither", "too close, 9 s"), (10, "Uber", "Uber, 10 s")]
    + [(-9, "neither", "too close, 9 s"), (-10, "Lyft", "Lyft, 10 s")],
)
def test_gap_under_ten_seconds_names_no_service(seconds, service, shown):
    """Each company sends its own times. This limit was fixed before the second month was read, and every table has it."""
    times = {"p50_seconds": 270.0}, {"p50_seconds": 270.0 + seconds}, "p50_seconds"
    assert (uber_lyft.sooner(*times), uber_lyft.gap(*times)) == (service, shown)


@pytest.mark.parametrize(
    "question, table, rows, value, shown",
    [
        ("New York City, half the trips", "areas", {"service": "Uber", "area": "New York City", "rule": uber_lyft.MAIN},
         {"p50_seconds": 290.0}, "too close, 4 s"),
        ("New York City, nine in ten", "areas", {"service": "Lyft", "area": "New York City", "rule": uber_lyft.MAIN},
         {"p90_seconds": 700.0}, "Uber, 62 s"),
        ("Everywhere else, half the trips", "areas", {"service": "Lyft", "area": "Everywhere else", "rule": uber_lyft.MAIN},
         {"p50_seconds": 297.0}, "Uber, 12 s"),
        ("The same mix on both sides, half the trips", "areas", {"service": "Uber", "rule": "Lyft's mix"},
         {"p50_seconds": 400.0}, "depends on the mix"),
        ("The same mix on both sides, half the trips", "areas", {"service": "Uber", "rule": "Lyft's mix"},
         {"p50_seconds": 285.0}, "Uber, 9 to 25 s, too close in 1 of 4 mixes"),
        ("Most common order in all four weeks, outside central Manhattan", "zone_hours", {"service": "Uber", "compared": "yes"},
         {"weeks_sooner_p50": 0}, "Lyft at both: 110 of 1,281"),
        ("LaGuardia Airport, weekdays 20:00–24:00", "zone_hours", {"service": "Lyft"} | LAGUARDIA,
         {"weeks_long": 3}, "65.9% and 48.1%, 3 of 4 weeks"),
        ("LaGuardia Airport, weekdays 20:00–24:00", "zone_hours", LAGUARDIA, {"weeks_long": None}, "too few trips"),
        ("First place in the list", "first_places", {"rule": uber_lyft.MAIN, "rank": 1},
         {"zone_id": 132, "zone": "JFK Airport", "day_type": "weekend"}, "JFK Airport, weekends 20:00–24:00"),
    ],
)  # fmt: skip
def test_answer_that_changes_is_the_only_one_that_is_not_the_same(published, again, question, table, rows, value, shown):
    changed = [row for row in again[table] if all(row[key] == wanted for key, wanted in rows.items())]
    assert changed
    for row in changed:
        row |= value
    found = compared(published, again)
    assert [name for name, (*_, same) in found.items() if same == "no"] == [question]
    assert found[question][1] == shown
    assert uber_lyft.repeat_line(published, again) == "12 of these 13 answers are the same in October 2026."


def test_month_without_a_slow_place_has_no_first_one(published, again):
    again["first_places"] = []
    assert compared(published, again)["First place in the list"][1:] == ("none", "no")


def test_combinations_that_are_slow_again_are_counted(published, again):
    """Two of October's combinations are slow in the second month too, and another one is new."""
    slow = {(86, "weekday", "06-10"), (138, "weekday", "20-24"), (138, "weekday", "06-10")}
    for row in again["zone_hours"]:
        row["weeks_long"] = 4 if (row["zone_id"], row["day_type"], row["hours"]) in slow else 0
    assert uber_lyft.recurrent_again_line(published, again) == (
        "Of the 25 combinations with long pickups in every week of October 2026, 2 have them in every week of October 2026 "
        "too. October 2026 has 3 in all. The zones that come back are LaGuardia Airport and Far Rockaway."
    )


def test_no_combination_has_the_opposite_order_in_every_week(months):
    """Both pages say so: Lyft ahead at the median and Uber at the 90th percentile in all four weeks."""
    for tables in months.values():
        found = [uber_lyft.stable_orders(tables, area)[0] for area in uber_lyft.AREAS[1:]]
        assert [orders["Lyft at the median, Uber at P90"] for orders in found] == [0, 0]


@pytest.mark.parametrize("month", uber_lyft.MONTHS)
def test_command_recomputes_everything_from_the_cached_files(month, capsys):
    """Every table, both pictures and what both pages say, from all the records of the month."""
    if not (ROOT / "data" / f"fhvhv_tripdata_{month}.parquet").exists():
        pytest.skip(f"Run python -m analysis.uber_lyft --month {month} to cache the high-volume file")
    uber_lyft.main(["--month", month])
    said = capsys.readouterr().out
    assert "Every table and picture is the published one." in said
    assert "Every line matches uber_lyft.md and hvfhv-pilot.md." in said

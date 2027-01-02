"""Flex Fare trips on small counterexamples and on optional, cached TLC files."""

import json
import re
import threading
from dataclasses import replace
from datetime import date
from http.server import BaseHTTPRequestHandler, HTTPServer
from itertools import takewhile
from pathlib import Path

import pytest
from conftest import TestEnvironment as Environment
from conftest import trip

duckdb = pytest.importorskip("duckdb")
from analysis import app_trips
from sdp.gaps import load_known_gaps

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def db():
    with duckdb.connect() as connection:
        yield connection


@pytest.fixture
def publish(tmp_path):
    """Write synthetic files in place of the public ones, and pin them."""
    env = Environment(tmp_path, "default", "local")

    def write(deliveries):
        files = []
        for month, rows in deliveries.items():
            path = env.source(month, rows)
            size = path.stat().st_size
            files.append(app_trips.PublicFile(month, path.as_posix(), len(rows), size, f"etag-{month}"))
        return files

    return write


def flex(pickup, source="HV0003", **changes):
    """Build a Flex Fare record. Providers send it without a passenger count."""
    record = trip(pickup, 20.0, passengers=None)
    return record | {"payment_type": 0, "request_source": source} | changes


def test_every_row_counts_once_in_the_month_of_its_file(db, publish):
    repeated = trip("2023-01-31 23:50:00", 10.0, passengers=2)
    app_trips.count_months(
        db,
        publish(
            {
                "2023-01": [
                    repeated,
                    repeated,
                    trip("2023-01-05 10:00:00", 8.0, passengers=0),
                    flex("2023-01-06 10:00:00"),
                ],
                "2023-02": [trip("2023-01-31 23:59:59", 9.0)],  # A January pickup in the February file
            }
        ),
    )
    # A recorded zero is not a passenger count. The occupancy metric leaves it out too.
    assert db.sql(
        "SELECT month, trips, flex_fare, others, with_passengers FROM months ORDER BY month"
    ).fetchall() == [
        ("2023-01", 4, 1, 3, 2),
        ("2023-02", 1, 0, 1, 1),
    ]


@pytest.mark.parametrize(
    "row",
    [
        trip("2023-02-01 10:00:00", 10.0, passengers=None),
        # Without a payment type, = 0 is unknown, and a filter would let the row pass.
        trip("2023-02-01 10:00:00", 10.0, passengers=None) | {"payment_type": None},
        flex("2023-02-01 10:00:00", passenger_count=1),
    ],
    ids=["missing_on_a_metered_trip", "missing_without_a_payment_type", "present_on_flex_fare"],
)
def test_passenger_count_is_missing_exactly_on_flex_fare(db, publish, row):
    files = publish({"2023-01": [flex("2023-01-01 10:00:00")], "2023-02": [row]})
    with pytest.raises(ValueError, match=r"passenger_count.*\['2023-02'\]"):
        app_trips.count_months(db, files)


def test_trip_without_a_payment_type_is_outside_flex_fare(db, publish):
    unknown = trip("2023-02-01 10:00:00", 10.0, passengers=2) | {"payment_type": None}
    app_trips.count_months(db, publish({"2023-02": [unknown]}))
    assert db.sql("SELECT trips, flex_fare, others FROM months").fetchall() == [(1, 0, 1)]


def test_file_with_other_rows_than_its_pin_is_named(db, publish):
    january, february = publish(
        {month: [trip(f"{month}-01 10:00:00", 10.0)] for month in ("2023-01", "2023-02")}
    )
    with pytest.raises(ValueError, match=r"2023-02.*pinned 7.*read 1"):
        app_trips.count_months(db, [january, replace(february, rows=7)])


def test_years_are_compared_up_to_the_last_month_and_add_up_across_batches(db, publish):
    metered, app = trip("2023-06-01 10:00:00", 10.0), flex("2023-06-01 10:00:00")
    files = publish(
        {
            "2023-01": [metered, metered, app],
            "2023-06": [metered],
            "2023-07": [metered] * 5,
            "2026-01": [metered, app],
            "2026-06": [app, app],
        }
    )
    app_trips.count_months(db, files[:2])
    app_trips.count_months(db, files[2:])
    assert db.sql("FROM same_months ORDER BY year").fetchall() == [("2023", 4, 1, 3, 3), ("2026", 4, 3, 1, 1)]


def test_requests_are_counted_by_sender_in_every_month(db, publish):
    """A company can start to send requests later. Call centers and missing values stay visible."""
    june, july = "2026-06-10 10:00:00", "2026-07-10 10:00:00"
    app_trips.count_months(
        db,
        publish(
            {
                "2026-06": [flex(june), flex(june), flex(june, "CC"), flex(june, None), trip(june, 10.0)],
                "2026-07": [flex(july), *[flex(july, "HV0005")] * 3],
            }
        ),
    )
    assert app_trips.source_table(db) == [
        "| `request_source` | Meaning | 2026-06 | 2026-07 | Share in 2026-07 |",
        "| --- | --- | ---: | ---: | ---: |",
        "| HV0005 | Lyft | 0 | 3 | 75.0% |",
        "| HV0003 | Uber | 2 | 1 | 25.0% |",
        "| CC | Call center | 1 | 0 | 0.0% |",
        "| empty | Not recorded | 1 | 0 | 0.0% |",
    ]


def test_request_source_on_a_metered_trip_contradicts_the_page(db, publish):
    day = "2026-06-10 10:00:00"
    files = publish({"2026-06": [flex(day), trip(day, 10.0) | {"request_source": "HV0003"}]})
    app_trips.count_months(db, files)
    with pytest.raises(ValueError, match="request_source.*1 trip"):
        app_trips.study_rides(db, files)


def test_look_alikes_match_zones_distance_and_time_and_count_once(db, publish):
    def pair(origin, pickup="12:00:00", **other):
        """One Flex Fare trip at noon and one metered trip, alone in their pickup zone."""
        metered = trip(f"2026-06-10 {pickup}", 15.0)
        return [
            flex("2026-06-10 12:00:00", PULocationID=origin),
            metered | {"PULocationID": origin} | other,
        ]

    late_dropoff = trip("2026-06-10 12:20:00", 15.0)["tpep_dropoff_datetime"]
    rows = [
        *pair(1, "12:01:00"),
        *pair(1, "11:59:00")[1:],  # A second candidate for the same Flex Fare trip
        *pair(2, "12:01:01"),
        *pair(3, trip_distance=1.75),
        *pair(4, DOLocationID=1),
        *pair(5, trip_distance=1.55, tpep_dropoff_datetime=late_dropoff),
        *pair(6, "12:10:30"),
        flex("2026-06-10 12:00:00", PULocationID=7),
        flex("2026-06-10 12:00:00", PULocationID=7),
    ]
    files = publish({"2026-06": rows})
    app_trips.count_months(db, files)
    app_trips.study_rides(db, files)
    assert db.sql(
        "SELECT shift, same_pickup, same_trip FROM look_alikes ORDER BY abs(shift), shift"
    ).fetchall() == [
        (0, 2, 1),  # Zones 1 and 5. Only zone 1 also ends at the same time.
        (-10, 0, 0),
        (10, 1, 1),  # Zone 6
        (-30, 0, 0),
        (30, 0, 0),
    ]


def test_ride_with_two_records_has_the_same_provider_times_zones_and_distance(db, publish):
    july = "2026-07-13 10:00:00"
    other_zone = trip(july, 15.0) | {"PULocationID": 9}
    files = publish(
        {
            "2026-06": [flex("2026-06-10 10:00:00"), trip("2026-06-10 10:00:01", 15.0)],
            "2026-07": [
                flex(july),
                trip(july, 15.0),  # Another charge, payment type and passenger count, but the same ride
                flex(july, VendorID=2),
                flex(july, PULocationID=3),
                other_zone,
            ],
        }
    )
    app_trips.count_months(db, files)
    app_trips.study_rides(db, files)
    assert app_trips.twice_table(db)[2:] == [
        "| 2026-06 | 0 | 0.0% | 0.0% |",
        "| 2026-07 | 1 | 33.3% | 20.0% |",
    ]


def test_every_record_is_a_ride_or_has_a_reason(db, publish):
    charge, app = trip("2023-01-05 10:00:00", 30.0), flex("2023-01-05 11:00:00")
    refund, second = {"total_amount": -30.0}, trip("2023-01-05 11:00:00", 25.0)
    files = publish(
        {
            "2023-01": [
                charge,
                charge | refund,  # A refund copies the times and zones of its ride.
                charge | {"VendorID": 2},
                charge | {"DOLocationID": 1} | refund,  # A refund whose charge is not in the file is still a ride.
                app,
                app | {"total_amount": 40.0},  # The same ride with another total
            ],
            "2026-01": [app, app, app, second, second | refund, charge, charge],
        }
    )
    app_trips.count_rides(db, files)
    columns = "month, records, refunds, repeats, second_records, rides, other_rides"
    assert db.sql(f"SELECT {columns} FROM rides_once ORDER BY month").fetchall() == [
        ("2023-01", 6, 1, 1, 0, 4, 3),
        ("2026-01", 7, 1, 3, 1, 2, 1),
    ]


def test_republished_files_are_all_named(monkeypatch):
    pinned = [app_trips.PublicFile(f"2023-0{month}", "", 10, 1000, f"etag-{month}") for month in range(1, 5)]
    served = {
        "2023-01": ("etag-1", 1000),
        "2023-02": ("new", 1000),
        "2023-03": ("etag-3", 999),
        "2023-04": ("etag-4", 1000),
    }
    monkeypatch.setattr(app_trips, "served_version", lambda file: served[file.month])
    with pytest.raises(ValueError, match="republished") as error:
        app_trips.check_versions(pinned)
    message = str(error.value)
    assert "2023-02" in message and "2023-03" in message
    assert "2023-01" not in message and "2023-04" not in message
    served.update({"2023-02": ("etag-2", 1000), "2023-03": ("etag-3", 1000)})
    app_trips.check_versions(pinned)


@pytest.fixture
def server():
    """Serve headers only. A GET would fail, because no body may be downloaded to compare versions."""
    answers = {"status": 200, "requests": []}

    class Handler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            answers["requests"].append(self.path)
            self.send_response(answers["status"])
            self.send_header("ETag", '"abc-3"')
            self.send_header("Content-Length", "47673370")
            self.end_headers()

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as httpd:
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{httpd.server_port}/yellow_tripdata_2023-01.parquet"
        answers["file"] = app_trips.PublicFile("2023-01", url, 1, 47673370, "abc-3")
        yield answers
        httpd.shutdown()


def test_served_version_reads_headers_without_quotes(server):
    assert app_trips.served_version(server["file"]) == ("abc-3", 47673370)
    assert server["requests"] == ["/yellow_tripdata_2023-01.parquet"]


def test_tables_show_shares_changes_and_what_is_left_without_doubtful_rows(db, publish):
    old, new = trip("2023-01-05 10:00:00", 30.0), trip("2026-01-05 10:00:00", 30.0)
    files = publish(
        {
            "2023-01": [
                *(old | {"PULocationID": zone} for zone in range(1, 10)),
                flex("2023-01-05 11:00:00"),
            ],
            "2026-01": [
                *(new | {"PULocationID": zone} for zone in range(1, 8)),
                new | {"PULocationID": 1, "total_amount": -30.0, "passenger_count": 0},
                *[flex("2026-01-05 11:00:00")] * 2,
                *(flex("2026-01-05 12:00:00", PULocationID=zone) for zone in (1, 2)),
            ],
        }
    )
    app_trips.count_months(db, files)
    app_trips.count_rides(db, files)
    assert app_trips.year_table(db)[2:] == [
        "| 2023 | 10 | 1 | 10.0% | 9 | 9 |",
        "| 2026 | 12 | 4 | 33.3% | 8 | 7 |",
        "| **2023 to 2026** | **+20.0%** | **4.0x** | | **−11.1%** | **−22.2%** |",
    ]
    assert app_trips.month_table(db)[2:] == [
        "| 2023-01 | 10 | 1 | 10.0% | 9 | 9 | 90.0% |",
        "| 2026-01 | 12 | 4 | 33.3% | 8 | 7 | 58.3% |",
    ]
    # Without the refund and the repeated row, both years have ten rides, and 9 outside Flex Fare became 7.
    assert app_trips.ride_table(db)[2:] == [
        "| 2023 | 10 | 0 | 0 | 0 | 10 | 9 |",
        "| 2026 | 12 | 1 | 1 | 0 | 10 | 7 |",
        "| **2023 to 2026** | **+20.0%** | | | | **+0.0%** | **−22.2%** |",
    ]


@pytest.fixture
def page(publish, monkeypatch, tmp_path):
    """Point the command at synthetic files, with an empty page that a test can fill in."""
    files = publish(
        {
            "2023-06": [trip("2023-06-05 10:00:00", 30.0), flex("2023-06-05 11:00:00")],
            "2024-07": [trip("2024-07-05 10:00:00", 30.0)] * 7,
            "2026-06": [trip("2026-06-05 10:00:00", 30.0), *[flex("2026-06-05 11:00:00", "CC")] * 2],
        }
    )
    page = tmp_path / "app_trips.md"
    page.write_text("", encoding="utf-8")
    monkeypatch.setattr(app_trips, "FILES", tuple(files))
    monkeypatch.setattr(app_trips, "PAGE", page)
    monkeypatch.setattr(app_trips, "from_cache", list)
    monkeypatch.setattr(app_trips, "connect", duckdb.connect)  # The real one loads the HTTP extension.
    monkeypatch.setattr(app_trips, "served_version", lambda file: (file.etag, file.bytes))
    return page


@pytest.mark.parametrize("arguments", [[], ["--all"]])
def test_command_compares_every_computed_line_with_the_page(page, capsys, arguments):
    with pytest.raises(SystemExit, match="not on the page"):
        app_trips.main(arguments)
    printed = capsys.readouterr().out
    assert "| CC | Call center | 2 | 100.0% |" in printed
    # The default run asks the server for a few months. Comparing the years needs all of them.
    assert "| 2023-06 | 2 |" in printed
    for line in ("| 2024-07 | 7 |", "| January–June |", "Second records"):
        assert (line in printed) == ("--all" in arguments)
    page.write_text(printed, encoding="utf-8")
    app_trips.main(arguments)
    page.write_text(printed.replace("| 2026-06 | 3 |", "| 2026-06 | 4 |"), encoding="utf-8")
    with pytest.raises(SystemExit, match=r"\| 2026-06 \| 3 \|"):
        app_trips.main(arguments)


def test_refused_request_asks_the_reader_to_wait(server, monkeypatch):
    server["status"] = 403
    monkeypatch.setattr(app_trips, "FILES", (server["file"],))
    monkeypatch.setattr(app_trips, "connect", duckdb.connect)
    with pytest.raises(SystemExit, match="(?s)Wait a few minutes.*403"):
        app_trips.main([])


# The published page. These checks need no TLC file.


def published(first_header, second_header="All trips"):
    """Read one table of the page as rows of cells. Counts become integers."""
    lines = (ROOT / "analysis/app_trips.md").read_text(encoding="utf-8").splitlines()
    headers = (f"| {first_header} | {second_header} |", f"| {first_header} |")
    tables = [i for i, line in enumerate(lines) if line.startswith(headers[first_header != "File"])]
    start = tables[0]
    table = takewhile(lambda line: line.startswith("|"), lines[start + 2 :])
    rows = [[cell.strip() for cell in line[1:-1].split("|")] for line in table]
    return [[int(c.replace(",", "")) if re.fullmatch(r"[\d,]+", c) else c for c in row] for row in rows]


def same_months(year):
    """Add up all trips, Flex Fare, the others and the counted ones up to the last month of the page."""
    table = published("File")
    months = [row for row in table if row[0][:4] == year and row[0][5:] <= table[-1][0][5:]]
    assert len(months) == int(table[-1][0][5:])
    return [sum(row[column] for row in months) for column in (1, 2, 4, 5)]


def percent(value, places=1):
    return f"{value:.{places}f}%"


def test_monthly_table_covers_every_pinned_file():
    rows = published("File")
    assert [(row[0], row[1]) for row in rows] == [(file.month, file.rows) for file in app_trips.FILES]
    assert len(rows) == 46 and rows[0][0] == "2023-01" and rows[-1][0] == "2026-10"
    for _, trips, app, share, others, counted, coverage in rows:
        assert app + others == trips
        assert share == percent(100 * app / trips)
        assert coverage == percent(100 * counted / trips)


def test_years_add_up_the_monthly_table():
    *years, last = published("January–October")
    assert [row[0] for row in years] == [2023, 2024, 2025, 2026]
    for year, trips, app, share, others, counted in years:
        assert [trips, app, others, counted] == same_months(str(year))
        assert share == percent(100 * app / trips)
    (old, old_app, *old_rest), (new, new_app, *new_rest) = same_months("2023"), same_months("2026")
    fallen = [f"**−{percent(100 - 100 * b / a)}**" for a, b in zip(old_rest, new_rest, strict=True)]
    assert last[1:] == [f"**+{percent(100 * new / old - 100)}**", f"**{new_app / old_app:.1f}x**", "", *fallen]
    assert date(2023, 11, 1) - date(2023, 1, 1) == date(2026, 11, 1) - date(2026, 1, 1)


def test_every_number_in_the_text_comes_from_a_table():
    page = (ROOT / "analysis/app_trips.md").read_text(encoding="utf-8")
    text = "\n".join(line for line in page.splitlines() if not line.startswith("|"))
    months = {row[0]: row for row in published("File")}
    (old, _, old_others, old_counted), (new, _, new_others, new_counted) = same_months("2023"), same_months("2026")
    pairs = [(months[f"2023-{m:02}"], months[f"2026-{m:02}"]) for m in range(1, 11)]
    last = months["2026-10"]
    limit = json.loads((ROOT / "config/sdp.json").read_text(encoding="utf-8"))["min_passenger_coverage"]
    first_low = next(row for row in months.values() if row[5] < limit * row[1])
    assert first_low[0] == "2024-03" and f"coverage is {limit:.0%}. " in text and "in March 2024" in text

    # Who sent the requests
    sources = published("`request_source`")
    sent = {row[0]: row[2:-1] for row in sources}
    for number, month in enumerate(("2026-06", "2026-07", "2026-08", "2026-09", "2026-10")):
        assert sum(counts[number] for counts in sent.values()) == months[month][2]
    assert [row[-1] for row in sources] == [percent(100 * row[-2] / last[2]) for row in sources]
    large = sent["HV0003"][-1] + sent["HV0005"][-1]

    # Rides with two records
    twice = published("File", "Flex Fare rides with a second record")
    assert [row[2:] for row in twice] == [
        [percent(100 * rides / months[month][2]), percent(100 * rides / months[month][1])] for month, rides, *_ in twice
    ]
    second = sum(row[1] for row in twice)
    clocks = published("Flex Fare clock")
    assert [row[2] for row in clocks] == [percent(100 * row[1] / last[2], 2) for row in clocks]
    assert [row[4] for row in clocks] == [percent(100 * row[3] / last[2], 2) for row in clocks]
    left_by_chance = clocks[0][3] - twice[-1][1]
    assert left_by_chance < min(row[3] for row in clocks[1:])

    by_year = {row[0]: row[1:] for row in published("Year")}
    for records, refunds, repeats, again, rides, _ in list(by_year.values())[:-1]:
        assert records == refunds + repeats + again + rides
    first, final, changes = by_year[2023], by_year[2026], by_year["**2023 to 2026**"]
    assert (first[0], final[0], final[3], first[3]) == (old, new, second, 0)
    assert changes[4:] == [
        f"**+{percent(100 * final[4] / first[4] - 100)}**",
        f"**−{percent(100 - 100 * final[5] / first[5])}**",
    ]
    [gap] = [gap for gap in load_known_gaps(ROOT / "config/known_gaps.json") if gap.first.year == 2023]
    falls = sorted(100 - 100 * b[4] / a[4] for a, b in pairs)
    expected = {
        percent(100 * new / (old + gap.missing_records[1]) - 100),  # With the gap of September 2023 filled
        percent(falls[1]),  # The other nine months fell at least this much outside Flex Fare.
        percent(100 * new / old - 100),
        percent(100 - 100 * new_counted / old_counted),
        percent(100 - 100 * new_others / old_others),  # Dropping only the missing counts drops the Flex Fare trips.
        percent(min(100 * b[1] / a[1] - 100 for a, b in pairs)),
        percent(falls[0]),
        f"{large:,}",
        f"{last[1]:,}",
        percent(100 * large / last[1]),
        f"{clocks[0][3]:,}",
        f"{twice[-1][1]:,}",
        f"{left_by_chance:,}",
        changes[4].strip("*+"),
        changes[5].strip("*−"),
        f"{second:,}",
        "16,086",  # Checked against the cached May file below
        "15,913",  # And these against the files of September and October 2024
        months["2023-05"][6],
        last[6],
        first_low[6],
        f"{sum(row[1] for row in months.values()):,}",
    }
    assert set(re.findall(r"\d+\.\d+%|\d{1,3}(?:,\d{3})+", text)) == expected


def cached(file):
    """Point a public file at its local copy."""
    return replace(file, url=(ROOT / "data" / Path(file.url).name).as_posix())


needs_tlc_files = pytest.mark.skipif(
    not all(Path(cached(file).url).exists() for file in app_trips.FILES),
    reason="Run python -m analysis.reproduce to cache the TLC files",
)


@needs_tlc_files
def test_cached_files_give_the_published_lines(db):
    files = [cached(file) for file in app_trips.FILES]
    app_trips.count_months(db, files)
    app_trips.study_rides(db, [file for file in files if file.month >= app_trips.FIRST_WITH_SOURCE])
    computed = app_trips.year_table(db) + app_trips.month_table(db)
    computed += app_trips.source_table(db) + app_trips.twice_table(db) + app_trips.look_alike_table(db)
    page = (ROOT / "analysis/app_trips.md").read_text(encoding="utf-8").splitlines()
    assert [line for line in computed if line not in page] == []


@needs_tlc_files
def test_second_records_are_what_the_page_describes(db):
    """One provider, from one day on, with the same fare. Each ride has exactly one second record."""
    records, charges, days = 0, 0, []
    for file in [cached(file) for file in app_trips.FILES if file.month >= "2026-07"]:
        app_trips.select(db, [file])
        rides, providers, first_day, same_fare, others, charged = db.sql("""
            SELECT count(DISTINCT flex.ride), list(DISTINCT VendorID), min(tpep_pickup_datetime)::DATE,
                   bool_and(flex.fare_amount = other.fare_amount), count(DISTINCT other.ride),
                   sum(other.total_amount::DECIMAL(18, 2))
            FROM (SELECT row_number() OVER () AS ride, * FROM trips WHERE payment_type = 0) AS flex
            JOIN (SELECT row_number() OVER () AS ride, * FROM trips WHERE payment_type <> 0) AS other
            USING (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance)
        """).fetchone()
        assert (providers, same_fare, others) == ([1], True, rides)
        records, charges, days = records + rides, charges + charged, [*days, first_day]
    assert records == 387_200 and min(days) == date(2026, 7, 13)
    page = (ROOT / "analysis/app_trips.md").read_text(encoding="utf-8")
    assert f"US$ {charges / 10**6:.1f} million" in page


@needs_tlc_files
@pytest.mark.parametrize(
    "month, rides, in_the_week, provider, first, last",
    [
        ("2024-09", 8885, 8885, 2, date(2024, 9, 16), date(2024, 9, 22)),
        ("2024-10", 7028, 7025, 2, date(2024, 10, 14), date(2024, 10, 20)),
        ("2026-05", 16086, 16086, 1, date(2026, 5, 10), date(2026, 5, 16)),
    ],
)
def test_repeated_weeks_are_what_the_page_describes(db, month, rides, in_the_week, provider, first, last):
    """15,913 rides in two weeks of 2024, and 16,086 in one week of 2026."""
    file = next(cached(file) for file in app_trips.FILES if file.month == month)
    app_trips.count_rides(db, [file])
    assert db.sql("SELECT repeats, second_records FROM rides_once").fetchall() == [(rides, 0)]
    fares = "count(*) FILTER (most = 2 * least), count(*) FILTER (least < most / 2)"
    found = db.execute(
        f"""
        WITH again AS (
            SELECT min(total_amount)::DECIMAL(9, 2) AS least, max(total_amount)::DECIMAL(9, 2) AS most
            FROM trips
            WHERE VendorID = ? AND tpep_pickup_datetime::DATE BETWEEN ? AND ? AND NOT total_amount < 0
            GROUP BY tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance
            HAVING count(*) = 2
        )
        SELECT count(*), {fares} FROM again
        """,
        [provider, first, last],
    ).fetchone()
    count, doubled, much_lower = found
    assert count == in_the_week
    # In 2026 one record has twice the total. In 2024 one of them has little more than the surcharges.
    assert doubled == count if month == "2026-05" else much_lower > 0.9 * count

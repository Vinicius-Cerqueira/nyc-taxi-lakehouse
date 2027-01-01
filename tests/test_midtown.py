"""Daily event balances on small counterexamples and optional, pinned TLC files."""

import hashlib
import xml.etree.ElementTree as ET
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path

import pytest
from conftest import TestEnvironment as Environment

duckdb = pytest.importorskip("duckdb")
from analysis import midtown


@pytest.fixture
def db():
    with duckdb.connect() as connection:
        yield connection


def ride(pickup, dropoff, origin=1, destination=2):
    return {
        "tpep_pickup_datetime": datetime.fromisoformat(pickup) if pickup else None,
        "tpep_dropoff_datetime": datetime.fromisoformat(dropoff) if dropoff else None,
        "PULocationID": origin,
        "DOLocationID": destination,
    }


def fleet(day):
    # Each hour of all three window choices has both events outside Midtown.
    return [
        ride(f"{day} {hour:02}:01", f"{day} {hour:02}:02") for hour in (6, 7, 8, 9, 10, 18, 19, 20, 21, 22)
    ]


def sample(tmp_path, start, end, deliveries):
    env = Environment(tmp_path, "default", "local")
    files = [env.source(month, rows) for month, rows in deliveries.items()]
    versions = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in files}
    return midtown.Sample(env.source_dir, date.fromisoformat(start), date.fromisoformat(end), versions)


def test_own_clocks_half_open_windows_repeats_and_late_delivery(db, tmp_path):
    # Both copies arrive in March. Silver's pickup filter would discard both.
    inbound = ride("2024-02-28 23:50", "2024-02-29 07:00", 2, 161)
    march = [
        inbound,
        inbound,
        ride("2024-02-29 09:59:59.999999", "2024-02-29 10:00", 161, 161),
        ride("2024-02-29 19:00", "2024-02-29 19:01", 161, 2),
        ride("2024-02-29 21:59:59.999999", "2024-02-29 22:00", 161, 161),
        ride("2024-02-29 22:00", "2024-03-02 07:00", 161, 161),
    ]
    inputs = sample(
        tmp_path,
        "2024-02-29",
        "2024-03-02",
        {
            "2024-02": fleet("2024-02-29"),
            "2024-03": march + fleet("2024-03-01"),
        },
    )
    midtown.analyze(db, inputs)
    assert db.sql("""
        SELECT day, am_pickups, am_dropoffs, pm_pickups, pm_dropoffs, am, pm, reversal
        FROM daily WHERE scenario = 'base' ORDER BY day
    """).fetchall() == [
        (inputs.start, 1, 2, 2, 0, -1, 2, True),
        (date(2024, 3, 1), 0, 0, 0, 0, 0, 0, False),
    ]
    assert db.sql("""
        SELECT scenario, am, pm FROM daily WHERE day = '2024-02-29' ORDER BY scenario
    """).fetchall() == [
        ("base", -1, 2),
        ("earlier", -2, 1),
        ("later", 0, 1),
        ("positive", -1, 2),
    ]

    # The balances still agree after a compensating duplicate. The four counts must not.
    db.execute("UPDATE daily SET am_pickups = am_pickups + 1, am_dropoffs = am_dropoffs + 1")
    with pytest.raises(ValueError, match="Daily mismatch"):
        midtown.check_daily(db)


def test_gap_is_unknown_even_if_the_other_window_would_rule_out_a_reversal(db, tmp_path):
    rows = fleet("2023-05-01")
    rows[2]["DOLocationID"] = 264  # TLC code 264 (Unknown) at 08:00 must not count as geographic coverage.
    rows.append(ride("2023-05-01 19:00", "2023-05-01 19:30", 1, 161))
    rows += fleet("2023-05-03")
    inputs = sample(tmp_path, "2023-05-01", "2023-05-04", {"2023-05": rows})
    midtown.analyze(db, inputs)
    assert db.sql("SELECT am, pm, reversal FROM daily WHERE scenario = 'base' ORDER BY day").fetchall() == [
        (None, -1, None),
        (None, None, None),
        (0, 0, False),
    ]
    assert db.sql("""
        SELECT dates, paired, reversals, median_am, median_pm
        FROM summary WHERE scenario = 'base' AND month IS NULL
    """).fetchall() == [(3, 1, None, None, None)]


def test_cli_prints_null_and_exits_on_inconclusive_gap(tmp_path, monkeypatch, capsys):
    rows = fleet("2023-05-01")
    rows[2]["DOLocationID"] = None
    inputs = sample(tmp_path, "2023-05-01", "2023-05-02", {"2023-05": rows})
    monkeypatch.setattr(midtown, "REFERENCE", inputs)
    with pytest.raises(SystemExit, match="Inconclusive: missing window coverage"):
        midtown.main(["reference", "--daily"])
    output = capsys.readouterr().out
    assert "Base case matches the independent recount." in output
    assert "2023-05-01\tNULL\tNULL" in output


def _svg_strips():
    svg_path = Path(__file__).resolve().parents[1] / "docs/midtown-reversals.svg"
    root = ET.fromstring(svg_path.read_text(encoding="utf-8"))
    ns = {"svg": "http://www.w3.org/2000/svg"}
    assert root.attrib.get("role") == "img"
    assert root.find("svg:title", ns) is not None and root.find("svg:desc", ns) is not None
    labels = {text.text for text in root.iterfind(".//svg:text", ns)}
    strips = {}
    for group in root.findall(".//svg:g[@id]", ns):
        name, days, fills = group.attrib["id"], [], {True: set(), False: set()}
        for bar in group.findall("svg:rect", ns):
            reversal = bar.attrib["data-reversal"] == "true"
            days.append((bar.attrib["data-date"], reversal, bar.findtext("svg:title", namespaces=ns)))
            fills[reversal].add(bar.attrib["fill"])
        # Readers see the label and the fill, not the data attributes.
        unit = "weekdays" if name.endswith("weekdays") else "weekend days"
        assert f"{sum(day[1] for day in days)} of {len(days)} {unit}" in labels
        assert fills[True] <= {"#c98500", "#1baf7a"}
        assert fills[False] <= {"#41596d", "#0e1e2c"}  # Gray, or the background inside an outline
        strips[name] = days
    return strips


def test_svg_unit_strips_match_published_counts_and_accessibility():
    strips = _svg_strips()
    assert {name: (sum(day[1] for day in days), len(days)) for name, days in strips.items()} == {
        "ref-weekdays": (107, 108),
        "ref-weekends": (14, 43),
        "pilot-weekdays": (45, 45),
        "pilot-weekends": (13, 17),
        "recent-weekdays": (42, 43),
        "recent-weekends": (11, 18),
    }
    weekdays = [day for name, days in strips.items() if name.endswith("weekdays") for day in days]
    assert [day for day, reversal, _ in weekdays if not reversal] == ["2023-05-29", "2026-05-25"]


def test_duration_filter_rechecks_coverage_and_each_event_can_stand_alone(db, tmp_path):
    rows = fleet("2023-05-01")
    rows[1]["tpep_dropoff_datetime"] = rows[1]["tpep_pickup_datetime"]
    rows += [
        ride("2023-05-01 19:15", "2023-05-01 19:14", 161, 2),
        ride("2023-05-01 20:15", None, 161, None),
        ride(None, "2023-05-01 09:30", None, 161),
    ]
    midtown.analyze(db, sample(tmp_path, "2023-05-01", "2023-05-02", {"2023-05": rows}))
    assert db.sql("""
        SELECT scenario, am, pm, reversal FROM daily WHERE scenario IN ('base', 'positive') ORDER BY scenario
    """).fetchall() == [("base", -1, 2, True), ("positive", None, 0, None)]


def test_no_pairing_across_dates_and_no_reversal_on_ties(db, tmp_path):
    rows = (
        fleet("2023-04-01")
        + fleet("2023-04-02")
        + [
            ride("2023-04-01 08:00", "2023-04-01 08:10", 1, 161),
            ride("2023-04-02 19:00", "2023-04-02 19:10", 161, 2),
        ]
    )
    midtown.analyze(db, sample(tmp_path, "2023-04-01", "2023-04-03", {"2023-04": rows}))
    assert db.sql("""
        SELECT weekday, dates, paired, reversals FROM summary WHERE scenario = 'base' AND month IS NULL
    """).fetchall() == [(False, 2, 2, 0)]


@pytest.mark.parametrize("fault", ["unlisted", "missing", "wrong_hash", "repeated_hash"])
def test_missing_or_replaced_files_stop_before_counting(db, tmp_path, fault):
    # The neighboring delivery alone would supply full hourly coverage.
    inputs = sample(
        tmp_path,
        "2024-02-29",
        "2024-03-02",
        {
            "2024-02": fleet("2024-02-29") + fleet("2024-03-01"),
            "2024-03": [],
        },
    )
    name = "yellow_tripdata_2024-03.parquet"
    if fault == "unlisted":
        inputs = replace(inputs, versions={n: h for n, h in inputs.versions.items() if n != name})
    elif fault == "missing":
        (inputs.directory / name).unlink()
    else:
        february = "yellow_tripdata_2024-02.parquet"
        (inputs.directory / name).write_bytes((inputs.directory / february).read_bytes())
        if fault == "repeated_hash":
            inputs.versions[name] = inputs.versions[february]
    with pytest.raises((ValueError, FileNotFoundError), match=name):
        midtown.analyze(db, inputs)


def test_file_replaced_after_its_hash_cannot_back_the_result(db, tmp_path, monkeypatch):
    inputs = sample(
        tmp_path,
        "2024-02-29",
        "2024-03-02",
        {
            "2024-02": fleet("2024-02-29"),
            "2024-03": fleet("2024-03-01"),
        },
    )
    february, march = [inputs.directory / name for name in inputs.versions]
    amended = fleet("2024-02-29") + [ride("2024-02-29 07:00", "2024-02-29 07:15", 1, 161)]
    replacement = Environment(tmp_path / "correction", "default", "local").source("2024-02", amended)
    digest = hashlib.file_digest

    def replace_during_next_hash(source, algorithm):
        if source.name == str(march):
            replacement.replace(february)
        return digest(source, algorithm)

    monkeypatch.setattr(hashlib, "file_digest", replace_during_next_hash)
    with pytest.raises(ValueError, match="yellow_tripdata_2024-02.parquet.*changed"):
        midtown.analyze(db, inputs)


# Each count tuple holds dates, reversals and dates whose result differs from the base case.
# Weekdays give the same counts in all four scenarios. An exception lists four event counts and two balances.
@pytest.mark.parametrize(
    ("inputs", "strip", "weekdays", "weekends", "medians", "exceptions", "weekend_months"),
    [
        (
            midtown.REFERENCE,
            "ref",
            (108, 107, 0),
            {"base": (43, 14, 0), "earlier": (43, 18, 10), "later": (43, 18, 10), "positive": (43, 14, 0)},
            (-752, 805.5),
            [(date(2023, 5, 29), 168, 107, 467, 249, 61, 218)],
            [
                ("2023-01", 5, 9),
                ("2023-02", 2, 8),
                ("2023-03", 3, 8),
                ("2023-04", 3, 10),
                ("2023-05", 1, 8),
            ],
        ),
        (
            midtown.PILOT,
            "pilot",
            (45, 45, 0),
            {"base": (17, 13, 0), "earlier": (17, 12, 3), "later": (17, 12, 3), "positive": (17, 13, 0)},
            (-756, 775),
            [],
            [("2024-12", 8, 9), ("2025-01", 5, 8)],
        ),
        (
            midtown.RECENT,
            "recent",
            (43, 42, 0),
            {"base": (18, 11, 0), "earlier": (18, 11, 2), "later": (18, 13, 6), "positive": (18, 10, 1)},
            (-782, 984),
            [(date(2026, 5, 25), 169, 121, 422, 281, 48, 141)],
            [("2026-05", 5, 10), ("2026-06", 6, 8)],
        ),
    ],
    ids=["reference", "pilot", "recent"],
)
def test_cached_daily_recount_and_published_counts(
    db, inputs, strip, weekdays, weekends, medians, exceptions, weekend_months
):
    if not all((inputs.directory / name).exists() for name in inputs.versions):
        pytest.skip("Run python -m analysis.reproduce to cache the TLC files")
    midtown.analyze(db, inputs)
    assert db.sql("SELECT count(*) FROM summary WHERE paired != dates").fetchone() == (0,)
    results = db.sql("""
        SELECT scenario, weekday, dates, reversals, changed_dates FROM summary WHERE month IS NULL
    """).fetchall()
    assert len(results) == 8
    for scenario, weekday, *counts in results:
        assert tuple(counts) == (weekdays if weekday else weekends[scenario])
    actual_medians = db.sql("""
        SELECT median_am, median_pm FROM summary WHERE scenario = 'base' AND weekday AND month IS NULL
    """).fetchone()
    assert actual_medians == medians
    actual_exceptions = db.sql("""
        SELECT day, am_pickups, am_dropoffs, pm_pickups, pm_dropoffs, am, pm
        FROM daily WHERE scenario = 'base' AND weekday AND NOT reversal
    """).fetchall()
    assert actual_exceptions == exceptions
    actual_weekends = db.sql("""
        SELECT month, reversals, dates FROM summary
        WHERE scenario = 'base' AND NOT weekday AND month IS NOT NULL ORDER BY month
    """).fetchall()
    assert actual_weekends == weekend_months
    strips = _svg_strips()
    for is_weekday, suffix in ((True, "weekdays"), (False, "weekends")):
        days = db.sql(
            "SELECT day::VARCHAR, reversal, am, pm FROM daily WHERE scenario = 'base' AND weekday = ? ORDER BY day",
            params=[is_weekday],
        ).fetchall()
        assert strips[f"{strip}-{suffix}"] == [
            (day, reversal, f"{day} · AM {am:+d}, PM {pm:+d}") for day, reversal, am, pm in days
        ]


def test_ten_months_of_2026_meet_the_thresholds_that_were_set_before(db):
    """The page asked for 80% of the weekdays and 20 points more than on weekends."""
    inputs = midtown.TEN_MONTHS
    if not all((inputs.directory / name).exists() for name in inputs.versions):
        pytest.skip("Run python -m analysis.reproduce to cache the TLC files")
    midtown.analyze(db, inputs)
    rows = db.sql("""
        SELECT weekday, dates, paired, reversals FROM summary WHERE scenario = 'base' AND month IS NULL ORDER BY weekday
    """).fetchall()
    assert rows == [(False, 87, 87, 62), (True, 217, 217, 214)]
    weekends, weekdays = 62 / 87, 214 / 217
    assert weekdays >= 0.8 and weekdays - weekends >= 0.2
    exceptions = "SELECT day FROM daily WHERE scenario = 'base' AND weekday AND NOT reversal ORDER BY day"
    days = [day for (day,) in db.sql(exceptions).fetchall()]
    assert days == [date(2026, 1, 1), date(2026, 5, 25), date(2026, 9, 7)]  # New Year, Memorial Day, Labor Day
    page = (Path(__file__).resolve().parents[1] / "analysis/midtown.md").read_text(encoding="utf-8")
    assert "214 of 217 weekdays, or 98.6%" in page and "62 of 87 weekend days, or 71.3%" in page

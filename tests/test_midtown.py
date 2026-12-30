"""Daily event balances on small counterexamples and optional, pinned TLC files."""

import hashlib
import xml.etree.ElementTree as ET
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path

import pytest
from conftest import TestEnvironment as Environment

duckdb = pytest.importorskip("duckdb")
from analysis import midtown  # noqa: E402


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
    strips = {}
    for group in root.findall(".//svg:g[@id]", ns):
        strips[group.attrib["id"]] = [
            (rect.attrib["data-date"], rect.attrib["data-reversal"] == "true")
            for rect in group.findall("svg:rect", ns)
        ]
    return strips


def test_svg_unit_strips_match_published_counts_and_accessibility():
    strips = _svg_strips()
    assert set(strips) == {"ref-weekdays", "ref-weekends", "pilot-weekdays", "pilot-weekends"}
    assert len(strips["ref-weekdays"]) == 108 and sum(r for _, r in strips["ref-weekdays"]) == 107
    assert [d for d, r in strips["ref-weekdays"] if not r] == ["2023-05-29"]
    assert len(strips["ref-weekends"]) == 43 and sum(r for _, r in strips["ref-weekends"]) == 14
    assert len(strips["pilot-weekdays"]) == 45 and sum(r for _, r in strips["pilot-weekdays"]) == 45
    assert len(strips["pilot-weekends"]) == 17 and sum(r for _, r in strips["pilot-weekends"]) == 13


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


@pytest.mark.parametrize(
    ("inputs", "weekdays", "weekends", "shifted", "medians"),
    [
        (midtown.REFERENCE, (108, 107, 0), (43, 14, 0), (43, 18, 10), (-752, 805.5)),
        (midtown.PILOT, (45, 45, 0), (17, 13, 0), (17, 12, 3), (-756, 775)),
    ],
    ids=["reference", "pilot"],
)
def test_cached_daily_recount_and_published_counts(db, inputs, weekdays, weekends, shifted, medians):
    if not inputs.directory.exists():
        pytest.skip(f"Optional local sample, see analysis/midtown.md ({inputs.directory.name})")
    midtown.analyze(db, inputs)
    assert db.sql("SELECT count(*) FROM summary WHERE paired != dates").fetchone() == (0,)
    results = db.sql("""
        SELECT scenario, weekday, dates, reversals, changed_dates FROM summary WHERE month IS NULL
    """).fetchall()
    assert len(results) == 8
    for scenario, weekday, dates, reversals, changed in results:
        expected = weekends if scenario in ("base", "positive") else shifted
        assert (dates, reversals, changed) == (weekdays if weekday else expected)
    actual_medians = db.sql("""
        SELECT median_am, median_pm FROM summary WHERE scenario = 'base' AND weekday AND month IS NULL
    """).fetchone()
    assert actual_medians == medians
    exceptions = db.sql("""
        SELECT day, am_pickups, am_dropoffs, pm_pickups, pm_dropoffs, am, pm
        FROM daily WHERE scenario = 'base' AND weekday AND NOT reversal
    """).fetchall()
    weekend_months = db.sql("""
        SELECT month, reversals, dates FROM summary
        WHERE scenario = 'base' AND NOT weekday AND month IS NOT NULL ORDER BY month
    """).fetchall()
    if inputs == midtown.REFERENCE:
        assert exceptions == [(date(2023, 5, 29), 168, 107, 467, 249, 61, 218)]
        assert weekend_months == [
            ("2023-01", 5, 9),
            ("2023-02", 2, 8),
            ("2023-03", 3, 8),
            ("2023-04", 3, 10),
            ("2023-05", 1, 8),
        ]
        prefix = "ref"
    else:
        assert exceptions == []
        assert weekend_months == [("2024-12", 8, 9), ("2025-01", 5, 8)]
        prefix = "pilot"
    strips = _svg_strips()
    for is_weekday, suffix in ((True, "weekdays"), (False, "weekends")):
        expected_days = db.sql(
            "SELECT day::VARCHAR, reversal FROM daily WHERE scenario = 'base' AND weekday = ? ORDER BY day",
            params=[is_weekday],
        ).fetchall()
        assert strips[f"{prefix}-{suffix}"] == expected_days

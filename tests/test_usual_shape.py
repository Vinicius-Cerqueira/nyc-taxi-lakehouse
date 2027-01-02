"""The three measures of a month on a small file with known answers, and the published table on the real files."""

import pytest
from conftest import TestEnvironment as Environment
from conftest import trip

duckdb = pytest.importorskip("duckdb")
from analysis import usual_shape


def test_quietest_hour_airports_and_distance_of_a_month(tmp_path):
    """Every hour of March 1 has two trips and 4:00 has one. Three leave an airport, and one goes to one."""
    rows = [trip(f"2025-03-01 {hour:02d}:{minute:02d}:00", 10.0) for hour in range(24) for minute in (0, 1)]
    del rows[9]  # The second trip of 4:00
    for row in rows[:3]:
        row["PULocationID"] = 132
    rows[3]["DOLocationID"] = 138
    rows += [trip("2025-03-09 03:00:00", 10.0), trip("2025-03-02 02:00:00", 10.0), trip("2025-02-28 04:00:00", 10.0)]
    path = Environment(tmp_path, "default", "shape").source("2025-03", rows)
    with duckdb.connect() as db:
        month = usual_shape.measure(db, path, "tpep_pickup_datetime", "2025-03")
    assert (month["quietest"], month["providers"], month["ratio"], month["distance"]) == (4, [], 3.0, 1.5)
    assert (month["skipped"], month["before"], month["trips"]) == (0, 1, 49)  # A week before the skipped night is March 2, with one trip at 2:00
    later = month | {"distance": 2.4, "ratio": 2.0}
    lines = usual_shape.table({"yellow": [month, later]})
    assert "| Pickups for each drop-off at JFK and LaGuardia | 2 to 3 |" in lines
    assert "| Largest move of the median distance from the month before | 60.0% |" in lines


FILES = [usual_shape.ROOT / "data" / name for cfg in usual_shape.CONFIGS.values() for name in cfg.expected_files()]


@pytest.mark.skipif(not all(path.exists() for path in FILES), reason="Run python -m analysis.usual_shape to cache the files")
def test_page_has_the_table_of_the_real_files():
    usual_shape.main()

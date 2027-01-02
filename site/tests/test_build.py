"""The numbers of the site come from the repository, and a source that moved stops the build.

The expected values are worked out by hand on small files. Run: python -m unittest discover -s site/tests"""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SITE = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("build", SITE / "data/build.py")
build = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build)

PAGE = """# Results

The comparison passed its 23 criteria. Going back took 32 seconds, and then 32 seconds again.

| January–October | 2023 | 2026 | 2023 to 2026 |
| --- | ---: | ---: | ---: |
| [Trip records](other.md) | 1,000 | 1,250 | **+25.0%** |
| Above zero | 900 | 810 | **−10.0%** |

| File | Pickup month | Trips |
| --- | --- | ---: |
| 2023-04 | 2023-03 | 41 |
| 2023-04 | 2023-05 | 46 |
"""
DAYS = "day,green_level\n2023-09-21,0.990\n2023-09-22,0.971\n2023-09-23,0.929\n2023-09-24,0.886\n2023-09-25,0.880\n"
GAPS = {"gaps": [{"first": "2023-09-21 13:07", "missing_records": [10, 25, 40]}]}
MANIFEST = {"files": [{"file_name": "yellow_2023-04.parquet", "sha256": "95c01c53c865", "status": "approved"}]}
COMMON = {"what": "A number", "kind": "measured", "files": "yellow", "repeat": "python -m analysis.results"}


class Numbers(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        for name, text in {
            "results.md": PAGE,
            "days.csv": DAYS,
            "gaps.json": json.dumps(GAPS),
            "config/manifest.json": json.dumps(MANIFEST),
            "analysis/results.py": "",
        }.items():
            (self.root / name).parent.mkdir(exist_ok=True)
            (self.root / name).write_text(text, encoding="utf-8")

    def read(self, **entries):
        return build.read_numbers(self.root, {name: COMMON | entry for name, entry in entries.items()})

    def assertStops(self, message, **entry):
        with self.assertRaisesRegex(build.MissingSource, message):
            self.read(wrong=entry)

    def test_a_cell_is_found_by_the_header_the_row_and_the_column(self):
        cell = {"page": "results.md#results", "table": "| January", "column": "2023 to 2026", "show": "change"}
        found = self.read(growth=cell | {"row": "Trip records"}, filtered=cell | {"row": "Above zero"})
        self.assertEqual((found["growth"]["value"], found["growth"]["text"]), (25.0, "+25.0%"))
        self.assertEqual(found["growth"]["forms"], {"plain": "25.0%"})
        self.assertEqual((found["filtered"]["value"], found["filtered"]["text"]), (-10.0, "−10.0%"))
        self.assertEqual(found["growth"]["source"], {"path": "results.md", "anchor": "results"})

    def test_a_row_can_need_two_cells(self):
        entry = {"page": "results.md", "table": "| File", "row": ["2023-04", "2023-03"], "column": "Trips"}
        self.assertEqual(self.read(late=entry | {"show": "count"})["late"]["text"], "41")

    def test_a_sentence_gives_the_number_between_its_words(self):
        entry = {"page": "results.md", "words": "passed its {} criteria", "show": "count"}
        self.assertEqual(self.read(criteria=entry)["criteria"]["value"], 23)

    def test_the_days_of_a_csv_give_their_lowest_and_highest_value(self):
        days = {"csv": "days.csv", "where": {"day": ["2023-09-22", "2023-09-24"]}, "column": "green_level"}
        found = self.read(
            low=days | {"take": "lowest", "show": "share"}, high=days | {"take": "highest", "show": "share"}
        )
        self.assertEqual((found["low"]["text"], found["high"]["text"]), ("89%", "97%"))

    def test_a_json_path_gives_a_value_a_time_or_a_length(self):
        found = self.read(
            missing={"json": "gaps.json", "path": "gaps.0.missing_records.1", "show": "count"},
            stop={"json": "gaps.json", "path": "gaps.0.first", "show": "clock"},
            files={"json": "config/manifest.json", "path": "files", "take": "count", "show": "count"},
        )
        self.assertEqual([entry["text"] for entry in found.values()], ["25", "13:07", "1"])

    def test_a_calculation_uses_the_other_numbers(self):
        cell = {"page": "results.md", "table": "| January", "row": "Trip records", "show": "count"}
        found = self.read(
            first=cell | {"column": "2023"},
            last=cell | {"column": "2026"},
            missing={"json": "gaps.json", "path": "gaps.0.missing_records.1", "show": "count"},
            filled={"of": "100 * (last / (first + missing) - 1)", "show": "change"} | {"page": "results.md"},
        )
        self.assertAlmostEqual(found["filled"]["value"], 21.9512, places=4)  # 1,250 / 1,025
        self.assertEqual(found["filled"]["text"], "+22.0%")

    def test_a_number_that_waits_for_a_page_is_left_out_until_it_exists(self):
        entry = {"page": "later.md", "words": "{} commits", "show": "count", "waits_for": "later.md"}
        self.assertEqual(self.read(commits=entry), {})
        (self.root / "later.md").write_text("It has 12 commits.", encoding="utf-8")
        self.assertEqual(self.read(commits=entry)["commits"]["value"], 12)

    def test_an_input_file_keeps_its_hash(self):
        entry = {"page": "results.md", "words": "its {} criteria", "show": "count"}
        found = self.read(all=entry, one=entry | {"files": "yellow_2023-04.parquet"})
        self.assertEqual(found["all"]["files"], [{"text": "1 yellow taxi file", "path": "config/manifest.json"}])
        self.assertEqual(found["one"]["files"][0]["text"], "yellow_2023-04.parquet, SHA-256 95c01c53")
        two = self.read(two=entry | {"files": ["yellow_2023-04.parquet", "days.csv"]})["two"]["files"]
        self.assertEqual([file["path"] for file in two], ["config/manifest.json", "days.csv"])

    def test_what_is_missing_has_a_name(self):
        cell = {"page": "results.md", "table": "| January", "row": "Trip records", "column": "2026", "show": "count"}
        self.assertStops(r"wrong: results\.md has no row that starts with Rides", **cell | {"row": "Rides"})
        self.assertStops(r"wrong: results\.md has no column 2027", **cell | {"column": "2027"})
        self.assertStops(r"wrong: results\.md has no table that starts with \| June", **cell | {"table": "| June"})
        self.assertStops(r"wrong: gone\.md is not in the repository", **cell | {"page": "gone.md"})
        sentence = {"page": "results.md", "show": "count"}
        self.assertStops(r"wrong: results\.md has 0 times: lost {} trips", **sentence, words="lost {} trips")
        self.assertStops(r"wrong: results\.md has 2 times: {} seconds", **sentence, words="{} seconds")
        day = {"csv": "days.csv", "column": "green_level", "show": "share"}
        self.assertStops(r"wrong: days\.csv has no row", **day, where={"day": "2022-01-01"})
        self.assertStops(r"wrong: gaps\.json has nothing at gaps\.3", json="gaps.json", path="gaps.3.first", show="clock")
        self.assertStops(r"wrong: .*is not a number", **cell | {"table": "| File", "row": "2023-04", "column": "File"})
        self.assertStops(r"wrong: no command analysis\.gone", **cell | {"repeat": "python -m analysis.gone"})
        self.assertStops(r"wrong: results\.md has no heading #nowhere", **cell | {"page": "results.md#nowhere"})


class Formats(unittest.TestCase):
    def test_each_format(self):
        for show, value, text in [
            ("count", 166147888.0, "166,147,888"),
            ("millions", 166147888.0, "166 million"),
            ("change", -8.3, "−8.3%"),
            ("change", 20.1, "+20.1%"),
            ("percent", 4.734, "4.7%"),
            ("hundredths", 1.95, "1.95%"),
            ("whole", 88.6, "89%"),
            ("share", 0.886, "89%"),
            ("money", 94634029.66, "US$ 94,634,029.66"),
            ("amount", 94634029.66, "94,634,029.66"),
            ("dollars", 2.0, "US$ 2"),
            ("word", 5.77, "six"),
            ("month", "2024-03", "March 2024"),
            ("clock", "2023-09-21 13:07", "13:07"),
        ]:
            with self.subTest(show=show):
                self.assertEqual(build.shown(value, show), text)


class DeclaredGaps(unittest.TestCase):
    """The list of the repository can grow, and the case is still about its first gap."""

    LATER = {"service": "green", "first": "2026-05-26 00:00", "last": "2026-05-31 23:59"}

    def days_after(self, change):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for name in ("config/known_gaps.json", "docs/missing-days/days.csv"):
                (root / name).parent.mkdir(parents=True)
                (root / name).write_bytes((SITE.parent / name).read_bytes())
            listed = json.loads((root / "config/known_gaps.json").read_text(encoding="utf-8"))
            change(listed["gaps"])
            (root / "config/known_gaps.json").write_text(json.dumps(listed), encoding="utf-8")
            return build.read_days(root)

    def test_one_more_gap_changes_nothing(self):
        self.assertEqual(self.days_after(lambda gaps: gaps.append(self.LATER)), build.read_days(SITE.parent))

    def test_another_first_gap_stops_the_build(self):
        with self.assertRaisesRegex(build.MissingSource, "starts on 2026-05-26 00:00, and not in panel A"):
            self.days_after(lambda gaps: gaps.insert(0, self.LATER))


class Repository(unittest.TestCase):
    def test_the_committed_files_are_what_the_repository_gives(self):
        """Run python site/data/build.py after a change in a page, and commit what it writes."""
        for name, content in build.build(SITE.parent).items():
            with self.subTest(file=name):
                self.assertEqual((SITE / "src/data" / name).read_bytes(), content)

    def test_the_strip_has_every_day_and_the_question_the_same_number_of_days(self):
        days = json.loads(build.build(SITE.parent)["days.json"])
        self.assertEqual((days["first"], len(days["trips"])), ("2023-01-01", 1400))
        for window in days["windows"].values():
            self.assertEqual((len(window["yellow"]), len(window["green"])), (21, 21))
        # The gap began in the afternoon of September 21, ten days after the first bar of panel A, on September 12.
        self.assertEqual((days["windows"]["a"]["lost"], days["windows"]["b"]["lost"]), ([9, 10, 11, 12], []))

    def test_the_study_and_the_bars_agree_about_the_green_taxis(self):
        """The text quotes the page, and the panels draw the daily file."""
        built = build.build(SITE.parent)
        numbers, windows = json.loads(built["numbers.json"]), json.loads(built["days.json"])["windows"]
        green = [100 * windows["a"]["green"][day] for day in (10, 11, 12)]  # September 22, 23 and 24
        self.assertAlmostEqual(numbers["green_low"]["value"], min(green), delta=0.051)
        self.assertAlmostEqual(numbers["green_high"]["value"], max(green), delta=0.051)
        self.assertAlmostEqual(numbers["storm_green"]["value"], 100 * windows["b"]["green"][11], delta=0.051)
        self.assertEqual(numbers["storm_yellow"]["value"], windows["b"]["yellow"][11])

    def test_the_drill_moves_march_by_two_dollars_and_never_april(self):
        steps = json.loads(build.build(SITE.parent)["drill.json"])
        cents = lambda text: int(text.replace(",", "").replace(".", ""))  # noqa: E731
        march = [[cents(step[reader][0]) for reader in ("public", "pipeline")] for step in steps]
        first = march[0][0]
        self.assertEqual(march, [[first, first], [first + 200, first + 200], [first, first + 200], [first, first]])
        self.assertEqual(len({step[reader][1] for step in steps for reader in ("public", "pipeline")}), 1)

    def test_every_file_of_the_filter_has_its_parts(self):
        records = json.loads(build.build(SITE.parent)["records.json"])
        self.assertEqual((len(records), records[0]["month"], records[-1]["month"]), (46, "2023-01", "2026-10"))
        for month in records:
            self.assertAlmostEqual(100 * month["counted"] / month["all"], month["coverage"], delta=0.051)


if __name__ == "__main__":
    unittest.main()

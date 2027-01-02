"""The days that a source lost, and a count of its trips that does not come from its files.

Comparing every row with a file proves the copy, and not the file. TLC never restored the days in known_gaps.json, so the
tables keep what the files have, and whoever compares two periods can see which one is short."""

from __future__ import annotations

import csv
import json
from calendar import monthrange
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from statistics import median

from sdp.services import SERVICES

FARE_TYPES = ("flex_fare", "other")  # As in gold_monthly_trips
ESTIMATES = ("missing_records", "missing_rides", "missing_with_passengers")
# Points between a month's difference from TLC's report and the usual one. With 2, the loss of the green files in May 2026
# would pass.
INDICATOR_LIMIT = Decimal("1.5")
Estimate = tuple[int, int, int]  # The lowest, the middle and the highest one


@dataclass(frozen=True)
class KnownGap:
    """Trips of some providers that started between two moments of a month, in local time, and are not in the files."""

    service: str
    fare_type: str
    vendor_ids: tuple[int, ...]
    first: datetime
    last: datetime
    missing_records: Estimate
    missing_rides: Estimate
    missing_with_passengers: Estimate
    evidence: str  # Page of the repository that shows it
    observed_on: date
    files: tuple[tuple[str, str], ...]  # Name and SHA-256 of each file in which the trips were missing

    def __post_init__(self):
        if self.service not in SERVICES:
            raise ValueError(f"A known gap has an unknown service: {self.service}")
        if self.fare_type not in FARE_TYPES:
            raise ValueError(f"A known gap has an unknown type of fare: {self.fare_type}")
        if not self.vendor_ids:
            raise ValueError("A known gap names no provider")
        if self.last < self.first:
            raise ValueError(f"The known gap of {self.first} ends before it starts")
        if (self.first.year, self.first.month) != (self.last.year, self.last.month):
            raise ValueError("A known gap stays inside one month. Declare each month with an estimate of its own")
        if not self.files:
            raise ValueError("A known gap names no file")
        for name in ESTIMATES:
            values = getattr(self, name)
            if len(values) != 3 or list(values) != sorted(values):
                raise ValueError(f"{name} must be the lowest, the middle and the highest estimate")

    def days(self) -> list[date]:
        """List the calendar days that it touches, even for some hours."""
        return [self.first.date() + timedelta(days=n) for n in range((self.last.date() - self.first.date()).days + 1)]


def load_known_gaps(path: str | Path) -> list[KnownGap]:
    """Read the reviewed list. Settings without one have no known gap."""
    if not path:
        return []
    gaps = []
    for item in json.loads(Path(path).read_text(encoding="utf-8"))["gaps"]:
        moments = {name: datetime.fromisoformat(item[name]) for name in ("first", "last")}
        estimates = {name: tuple(item[name]) for name in ESTIMATES}
        others = {"vendor_ids": tuple(item["vendor_ids"]), "observed_on": date.fromisoformat(item["observed_on"])}
        others["files"] = tuple(item["files"].items())
        gaps.append(KnownGap(**item | moments | estimates | others))
    return gaps


def split_by_version(
    gaps: Sequence[KnownGap], approved: Iterable[tuple[str, str]]
) -> tuple[list[KnownGap], list[KnownGap]]:
    """Separate the gaps of these file versions from the ones that somebody has to measure again.

    A corrected file can bring the trips, and the estimate would then count them twice. Going back to the earlier file
    brings its gap back too. A file that is not in use says nothing, so a new month changes no gap."""
    versions = dict(approved)
    changed = [gap for gap in gaps if any(versions.get(name, sha256) != sha256 for name, sha256 in gap.files)]
    return [gap for gap in gaps if gap not in changed], changed


def days_with_gap(gaps: list[KnownGap], service: str, month: str, fare_type: str | None = None) -> int:
    """Count the days of a pickup month with trips that the files miss. A day in two gaps counts once."""
    found = [gap for gap in gaps if gap.service == service and fare_type in (None, gap.fare_type)]
    return len({day for gap in found for day in gap.days() if f"{day:%Y-%m}" == month})


def load_indicators(path: str | Path) -> dict[tuple[str, str], float]:
    """Read TLC's trips per day by service and month, copied from its monthly report.

    https://www.nyc.gov/assets/tlc/downloads/csv/data_reports_monthly.csv, sha256 48e065fd315d on January 2, 2027."""
    if not path:
        return {}
    with Path(path).open(encoding="utf-8", newline="") as lines:
        return {(row["service"], row["month"]): float(row["trips_per_day"]) for row in csv.DictReader(lines)}


def compare_with_indicator(
    trips: dict[str, int], indicators: dict[tuple[str, str], float], service: str
) -> tuple[list[tuple[str, Decimal, Decimal]], list[str], list[str]]:
    """Compare the trips per day of consecutive months with TLC's own number, in percent.

    Return the months whose difference left the median of the three months before by more than the limit, each with both
    values. Then the months without a number of TLC, and the ones that have no three months before to be judged by."""
    months, difference = sorted(trips), {}
    for month in months:
        if official := indicators.get((service, month)):
            days = monthrange(int(month[:4]), int(month[5:]))[1]
            difference[month] = (Decimal(trips[month]) / days / Decimal(official) - 1) * 100
    away, unjudged = [], []
    for number, month in enumerate(months[3:], start=3):
        before = [difference[other] for other in months[number - 3 : number] if other in difference]
        if month in difference and len(before) < 3:
            unjudged.append(month)
        elif month in difference and abs(difference[month] - median(before)) > INDICATOR_LIMIT:
            away.append((month, difference[month], median(before)))
    return away, [month for month in months if month not in difference], unjudged

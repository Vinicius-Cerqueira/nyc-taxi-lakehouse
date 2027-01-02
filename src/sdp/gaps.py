"""The days that a source lost, and a count of its trips that does not come from its files.

Comparing every row with a file proves the copy, and not the file. TLC never restored the days in known_gaps.json, so the
tables keep what the files have, and whoever compares two periods can see which one is short."""

from __future__ import annotations

import csv
import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

from sdp.services import SERVICES

FARE_TYPES = ("flex_fare", "other")  # As in gold_monthly_trips
ESTIMATES = ("missing_records", "missing_rides", "missing_with_passengers")
Estimate = tuple[int, int, int]  # The lowest, the middle and the highest one


@dataclass(frozen=True)
class KnownGap:
    """Trips of some providers that started between two moments, in local time, and are not in the files."""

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

    def __post_init__(self):
        if self.service not in SERVICES:
            raise ValueError(f"A known gap has an unknown service: {self.service}")
        if self.fare_type not in FARE_TYPES:
            raise ValueError(f"A known gap has an unknown type of fare: {self.fare_type}")
        if not self.vendor_ids:
            raise ValueError("A known gap names no provider")
        if self.last < self.first:
            raise ValueError(f"The known gap of {self.first} ends before it starts")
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
        gaps.append(KnownGap(**item | moments | estimates | others))
    return gaps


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

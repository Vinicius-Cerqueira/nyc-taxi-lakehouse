"""Count the trips of each day, and find the days on which a provider went quiet and the other service did not.

Every other check compares a table with its file. A file that was published short passes all of them. Two providers send
most trips of both services, so one service is the control of the other."""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from statistics import median

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.gaps import KnownGap
from sdp.services import SERVICES, YELLOW, Service

DAILY_VOLUME = {"pickup_day": "DATE", "VendorID": "BIGINT", "fare_type": "STRING", "records": "BIGINT"}
# A quiet provider has less than the first share of its usual trips, and the other service at least the second share of its
# own. In the files of 2023 to 2026 these numbers find the four days of September 2023 and no other, and so does a first
# share of 50%. With a minimum of 200 trips a day, two small providers add four days. The files do not say what happened.
LOW, NORMAL, MINIMUM, WEEKS = 0.4, 0.75, 1000, 4


# In Spark, for the pipeline


def build_daily_volume(silver: DataFrame, service: Service = YELLOW) -> DataFrame:
    """Count the trip records of each provider by local pickup day and type of fare.

    Nothing here blocks the pipeline. TLC never restored the days of September 2023, so a rule that blocks would hide
    that month for ever. One service alone also cannot tell a lost day from a storm."""
    day = F.col(service.pickup).cast("date").alias("pickup_day")
    # As in gold_monthly_trips, a trip without a payment type is not Flex Fare.
    fare_type = F.when(F.col("payment_type") == 0, "flex_fare").otherwise("other").alias("fare_type")
    return silver.groupBy(day, "VendorID", fare_type).agg(F.count(F.lit(1)).alias("records"))


# In plain Python, for the comparison of both services


@dataclass(frozen=True)
class QuietDay:
    """A day on which a provider almost stopped. Both levels are shares of the usual trips."""

    day: date
    service: str
    provider: int
    level: float
    control: float  # Of the other service, all its providers together


def quiet_days(
    volumes: list[dict], first: date, last: date, low: float = LOW, normal: float = NORMAL, minimum: int = MINIMUM
) -> list[QuietDay]:
    """Find the days on which a provider almost stopped while the other service went on, in both directions.

    volumes has the rows of daily_volume of both services, each with its service. Only trips outside Flex Fare count. A
    storm or a holiday moves both services, so without the other one there is nothing to say."""
    providers, services = defaultdict(Counter), defaultdict(Counter)
    for row in volumes:
        if row["fare_type"] == "other":
            providers[row["service"], row["VendorID"]][row["pickup_day"]] += row["records"]
            services[row["service"]][row["pickup_day"]] += row["records"]

    def usual(trips: Counter, day: date) -> float:
        """Take the median of the same weekday in the weeks around. A day of the window without rows had no trips."""
        around = (day + timedelta(weeks=n) for n in range(-WEEKS, WEEKS + 1) if n)
        return median([trips[other] for other in around if first <= other <= last] or [0])

    quiet = []
    for (service, provider), trips in providers.items():
        [other] = SERVICES.keys() - {service}
        for day in (first + timedelta(days=n) for n in range((last - first).days + 1)):
            expected, expected_control = usual(trips, day), usual(services[other], day)
            if expected < minimum or not expected_control:
                continue
            level, control = trips[day] / expected, services[other][day] / expected_control
            if level < low and control >= normal:
                quiet.append(QuietDay(day, service, provider, level, control))
    return sorted(quiet, key=lambda one: (one.day, one.service, str(one.provider)))


def undeclared(quiet: list[QuietDay], gaps: list[KnownGap]) -> list[str]:
    """Write a line for each quiet day that the reviewed list does not have."""
    declared = {
        (gap.service, provider, day)
        for gap in gaps
        if gap.fare_type == "other"
        for provider in gap.vendor_ids
        for day in gap.days()
    }
    return [
        f"{one.service} provider {one.provider} on {one.day}: {one.level:.0%} of its usual trips, "
        f"and the other service had {one.control:.0%} of its own"
        for one in quiet
        if (one.service, one.provider, one.day) not in declared
    ]

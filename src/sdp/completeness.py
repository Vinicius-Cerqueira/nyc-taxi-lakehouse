"""Count the trips of each day, so that a day that the source lost can be seen.

Every other check compares a table with its file. A file that was published short passes all of them."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.services import YELLOW, Service

DAILY_VOLUME = {"pickup_day": "DATE", "VendorID": "BIGINT", "fare_type": "STRING", "records": "BIGINT"}


def build_daily_volume(silver: DataFrame, service: Service = YELLOW) -> DataFrame:
    """Count the trip records of each provider by local pickup day and type of fare.

    Nothing here blocks the pipeline. TLC never restored the days of September 2023, so a rule that blocks would hide
    that month for ever. One service alone also cannot tell a lost day from a storm."""
    day = F.col(service.pickup).cast("date").alias("pickup_day")
    # As in gold_monthly_trips, a trip without a payment type is not Flex Fare.
    fare_type = F.when(F.col("payment_type") == 0, "flex_fare").otherwise("other").alias("fare_type")
    return silver.groupBy(day, "VendorID", fare_type).agg(F.count(F.lit(1)).alias("records"))

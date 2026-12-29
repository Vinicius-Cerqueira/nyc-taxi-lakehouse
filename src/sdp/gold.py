"""Define the five consumer columns and release them only after validation succeeds."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.bronze import REQUIRED_COLUMNS
from sdp.silver import SILVER_COLUMNS

GOLD_COLUMNS = REQUIRED_COLUMNS


def build_gold(silver: DataFrame, released: DataFrame) -> DataFrame:
    """Project the five columns only after the in-query publication check succeeds.

    A join could be optimized away for an empty Silver. The union keeps validation in
    a separate branch that adds no rows when it succeeds."""
    gate = released.where(~F.col("released")).select(
        *[F.lit(None).cast(SILVER_COLUMNS[c]).alias(c) for c in GOLD_COLUMNS]
    )
    return silver.select(*GOLD_COLUMNS).unionByName(gate)

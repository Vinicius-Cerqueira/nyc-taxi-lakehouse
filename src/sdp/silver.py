"""Select the trips of the current file versions by local pickup time, preserving duplicate rows.

Silver raises no error. An incremental refresh can run a check on rows that the same query then leaves out, such
as those of a replaced file. The validation judges the result instead."""

from __future__ import annotations

from datetime import date
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from sdp.bronze import LINEAGE_COLUMNS
from sdp.services import YELLOW, Service

VERSION = ["source_file", "sha256"]
SILVER_COLUMNS = YELLOW.silver_columns
BIGINT_LIMIT = float(2**63)


def published(start: date, service: Service = YELLOW) -> Column:
    """Select the pickups from the first published day on, in local time.

    There is no end date. It would change the definition of every view each month, and a changed definition is
    a full refresh. A few trips can therefore show up before the file of their month."""
    return F.col(service.pickup) >= F.lit(f"{start} 00:00:00").cast("timestamp_ntz")


def is_whole(name: str) -> Column:
    """Say whether a BIGINT can hold the value without losing anything. A missing value is fine."""
    value = F.col(name)
    return value.isNull() | (~F.isnan(value) & (F.abs(value) < BIGINT_LIMIT) & (value % 1 == 0))


def whole_counts(service: Service = YELLOW) -> Column:
    return reduce(Column.__and__, map(is_whole, service.counts))


def build_silver(bronze: DataFrame, replaced: DataFrame, start: date, service: Service = YELLOW) -> DataFrame:
    """Keep the trips of every version that no later approval replaced.

    A count that is not a whole number becomes NULL here. The validation then blocks the file."""
    rows = bronze.where(published(start, service)).join(replaced.select(*VERSION), VERSION, "left_anti")
    columns = [
        (F.when(is_whole(name), F.col(name).cast(kind)) if name in service.counts else F.col(name).cast(kind)).alias(name)
        for name, kind in service.silver_columns.items()
    ]
    return rows.select(*columns, *LINEAGE_COLUMNS)

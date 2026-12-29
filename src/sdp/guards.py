"""Express data failures inside a query so an invalid result cannot replace published data."""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F


def guard_filter(failures: list[tuple[Column, Column]]) -> Column:
    """Build a filter that raises the first applicable error.

    Treat NULL as false explicitly so optimizer rewrites cannot trigger a spurious error."""
    if not failures:
        return F.lit(True)
    expression = None
    for condition, message in failures:
        condition = F.coalesce(condition, F.lit(False))
        expression = (
            F.when(condition, F.raise_error(message))
            if expression is None
            else expression.when(condition, F.raise_error(message))
        )
    return expression.otherwise(F.lit(True))

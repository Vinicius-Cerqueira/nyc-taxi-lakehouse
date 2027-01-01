"""Acceptance checks used by the SDP verification job.

Compare fixed references only with the file versions they were computed on. Report missing
evidence as inconclusive instead of counting it as a passed check."""

from __future__ import annotations

import json
import os
from functools import reduce
from typing import Callable, Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.config import PublicationBlocked
from sdp.contracts import delivery_month
from validation.reference import GOLD_CONTRACT, REFERENCE


class ChecksStopped(Exception):
    """A check failed and the next ones would read the wrong rows. The JSON is still saved."""


class AcceptanceReport:
    def __init__(self, **metadata_fields):
        self.result = {**metadata_fields, "criteria": [], "inconclusive": [], "details": {}}
        self.same_versions = False  # True when the manifest approves the versions behind REFERENCE

    def check(self, name: str, reference, actual, matches: bool | None = None) -> bool:
        matches = (reference == actual) if matches is None else matches
        self.result["criteria"].append(
            {"criterion": name, "reference": str(reference), "observed": str(actual), "match": bool(matches)}
        )
        print(f"[{'OK' if matches else 'MISMATCH'}] {name}: reference {reference} | observed {actual}")
        return bool(matches)

    def require(self, name: str, reference, actual) -> None:
        if not self.check(name, reference, actual):
            raise ChecksStopped(name)

    def guard(self, name: str, function: Callable, *inputs):
        """Run a guard that also blocks the report job. If it blocks, keep its reasons and stop."""
        result, reasons = None, []
        try:
            result = function(*inputs)
        except PublicationBlocked as error:
            reasons = error.reasons
        self.require(name, [], reasons)
        return result

    def check_reference(self, name: str, key: str, actual) -> None:
        """An approved correction can change a total, so a fixed value says nothing about it."""
        reference = REFERENCE[key]
        if self.same_versions:
            self.check(name, reference, actual)
        else:
            self.inconclusive(name, f"observed {actual}, but the reference {reference} is for other versions")

    def inconclusive(self, name: str, reason: str) -> None:
        """Record a check that could not run. It neither passes nor fails the job."""
        self.result["inconclusive"].append({"criterion": name, "reason": reason})
        print(f"[INCONCLUSIVE] {name}: {reason}")

    def detail(self, name: str, value) -> None:
        self.result["details"][name] = value
        print(f"--- {name}")
        for row in value if isinstance(value, list) else [value]:
            print("   ", row)

    def mismatches(self) -> list[str]:
        return [c["criterion"] for c in self.result["criteria"] if not c["match"]]

    def finish(self, output: str | None = None) -> None:
        """Save the JSON report before failing the job on any discrepancy."""
        mismatches = self.mismatches()
        self.result["mismatches"] = mismatches
        print(
            f"criteria: {len(self.result['criteria'])}; mismatches: {len(mismatches)}; "
            f"inconclusive: {len(self.result['inconclusive'])}"
        )
        if output:
            folder = os.path.dirname(output)
            if folder:
                os.makedirs(folder, exist_ok=True)
            with open(output, "w", encoding="utf-8") as fh:
                json.dump(self.result, fh, ensure_ascii=False, indent=2, default=str)
            print(f"result saved to {output}")
        if mismatches:
            raise SystemExit(f"mismatched criteria: {mismatches}")


# Rows from the source files to Gold

NUMBERS = ("bigint", "double")


def window(cfg) -> str:
    return f"tpep_pickup_datetime >= TIMESTAMP_NTZ '{cfg.start} 00:00:00'"


def count_outside_window(df: DataFrame, cfg) -> int:
    """Count missing pickups and the ones before the first published day."""
    return df.where(f"NOT coalesce({window(cfg)}, false)").count()


def source_trips(spark, paths: Sequence[str], cfg, columns: Sequence[str] = tuple(GOLD_CONTRACT)) -> DataFrame:
    """Read the consumer columns straight from the approved Parquets, with the month of each file.

    This path uses no pipeline transformation and no cast, so a value that the pipeline truncated stays
    visible. Read each file on its own, because their physical types differ. A column that a file does not
    have is NULL."""
    files = []
    for path in paths:
        source = spark.read.parquet(path)
        present = {name.lower() for name in source.columns}
        files.append(
            source.where(window(cfg)).select(
                *(c if c.lower() in present else F.lit(None).cast(GOLD_CONTRACT[c]).alias(c) for c in columns),
                F.lit(delivery_month(os.path.basename(path))).alias("file_month"),
            )
        )
    return reduce(DataFrame.unionByName, files)


def source_monthly_trips(spark, paths: Sequence[str], cfg) -> DataFrame:
    """Recount the monthly Gold table straight from the approved Parquets.

    The rules are written out again on purpose. A shared helper would repeat a mistake on both sides. Gold
    aggregates each ride, and this numbers its records instead: the charges first, Flex Fare before the others
    and the lowest charge before the higher ones."""
    ride = ("VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID", "trip_distance")
    columns = (*ride, "payment_type", "passenger_count", "total_amount")
    source_trips(spark, paths, cfg, columns).createOrReplaceTempView("source_trips_to_recount")
    same_ride = ", ".join(("file_month", *ride))
    return spark.sql(f"""
        WITH trips AS (
            SELECT *, substring(CAST(tpep_pickup_datetime AS STRING), 1, 7) AS pickup_month,
                   payment_type <=> 0                                       AS is_flex,
                   coalesce(total_amount < 0, false)                        AS is_refund,
                   CAST(total_amount AS DECIMAL(38,6))                      AS amount
            FROM source_trips_to_recount
        ), numbered AS (
            SELECT *, max(is_flex) OVER (PARTITION BY {same_ride})          AS flex_ride,
                   row_number() OVER (PARTITION BY {same_ride} ORDER BY is_refund, NOT is_flex, amount) AS place
            FROM trips
        ), summed AS (
            SELECT pickup_month, is_flex, flex_ride,
                   count(*)                                                           AS trips,
                   count_if(place = 1)                                                AS rides,
                   sum(amount)                                                        AS total_amount,
                   count_if(passenger_count > 0)                                      AS trips_with_passenger_count,
                   CAST(sum(if(passenger_count > 0, passenger_count, 0)) AS BIGINT)   AS passengers,
                   count_if(file_month <> pickup_month)                               AS trips_from_other_files,
                   count_if(place > 1 AND NOT is_refund)                              AS trips_recorded_twice,
                   sum(if(place > 1 AND NOT is_refund, amount, 0))                    AS amount_recorded_twice
            FROM numbered
            GROUP BY ALL
        ), both AS (
            SELECT pickup_month, is_flex AS flex, trips, 0 AS rides, total_amount, trips_with_passenger_count,
                   passengers, trips_from_other_files, 0 AS trips_recorded_twice, 0 AS amount_recorded_twice
            FROM summed
            UNION ALL
            SELECT pickup_month, flex_ride, 0, rides, NULL, 0, 0, 0, trips_recorded_twice, amount_recorded_twice
            FROM summed
        )
        SELECT pickup_month, if(flex, 'flex_fare', 'other')          AS fare_type,
               sum(trips)                                            AS trips,
               sum(rides)                                            AS rides,
               CAST(sum(total_amount) AS DECIMAL(38,6))              AS total_amount,
               sum(trips_with_passenger_count)                       AS trips_with_passenger_count,
               sum(passengers)                                       AS passengers,
               sum(trips_from_other_files)                           AS trips_from_other_files,
               sum(trips_recorded_twice)                             AS trips_recorded_twice,
               CAST(sum(amount_recorded_twice) AS DECIMAL(38,6))     AS amount_recorded_twice
        FROM both
        GROUP BY ALL
    """)


def month_signatures(rows: DataFrame, columns: Sequence[str] = tuple(GOLD_CONTRACT)) -> dict[str, tuple]:
    """Summarize all the rows of each pickup month in a count and a sum of hashes.

    Equal collections of rows give equal sums in any order, repeated rows included. A lost trip replaced by
    a copy of another one changes the sum, although the count and the charges stay the same. Unlike a
    comparison row by row, this needs no shuffle. Numbers are compared as DOUBLE, because the files store
    the same field with different types, and a hash skips NULL, so say separately which fields are NULL."""
    types = dict(rows.dtypes)
    values = [F.col(c).cast("double") if types[c] in (*NUMBERS, "int") else F.col(c) for c in columns]
    nulls = [F.col(c).isNull() for c in columns]
    month = F.substring(F.col("tpep_pickup_datetime").cast("string"), 1, 7)
    signature = F.sum(F.xxhash64(*values, *nulls).cast("decimal(38,0)"))
    totals = rows.groupBy(month.alias("month")).agg(F.count(F.lit(1)).alias("trips"), signature.alias("sum"))
    return {row["month"]: (row["trips"], row["sum"]) for row in totals.collect()}


def source_details(signatures: dict[str, tuple], months: DataFrame) -> dict:
    """Write what the files hold as text for the JSON. The publication compares its copies with it."""
    return {
        "source_trips": {month: [str(value) for value in signatures[month]] for month in sorted(signatures)},
        "source_months": sorted([str(value) for value in row] for row in months.collect()),
    }


def compare_trips(
    expected: DataFrame,
    actual: DataFrame,
    columns: Sequence[str] = tuple(GOLD_CONTRACT),
    before: dict[str, tuple] | None = None,
) -> dict:
    """Find the months whose rows differ, then count the missing and unexpected rows of those months only.

    before has the signatures of the expected rows, when somebody already computed them."""
    before = before or month_signatures(expected, columns)
    after = month_signatures(actual, columns)
    months = sorted(month for month in before.keys() | after.keys() if before.get(month) != after.get(month))
    if not months:
        return {"months": [], "missing": 0, "unexpected": 0, "samples": []}
    in_months = F.substring(F.col("tpep_pickup_datetime").cast("string"), 1, 7).isin(months)
    left, right = (df.where(in_months).select(*columns) for df in (expected, actual))
    return {"months": months, **multiset_difference(left, right)}


def multiset_difference(expected: DataFrame, actual: DataFrame) -> dict:
    """Count row copies present on one side only. NULLs compare as equal.

    One aggregation over signed copies needs a single shuffle, unlike EXCEPT ALL in both directions."""
    signed = expected.withColumn("copies", F.lit(1)).unionByName(actual.withColumn("copies", F.lit(-1)))
    different = signed.groupBy(*expected.columns).agg(F.sum("copies").alias("copies")).where("copies != 0")
    totals = different.agg(
        F.coalesce(F.sum(F.greatest("copies", F.lit(0))), F.lit(0)).alias("missing"),
        F.coalesce(F.sum(F.greatest(-F.col("copies"), F.lit(0))), F.lit(0)).alias("unexpected"),
    ).first()
    samples = [str(r) for r in different.limit(5).collect()] if any(totals) else []
    return {"missing": totals["missing"], "unexpected": totals["unexpected"], "samples": samples}


# Replay check


def check_last_load(
    report: AcceptanceReport,
    completed: Sequence[dict],
    read_history: Callable[[], list[dict]],
    versions_at: Callable[[int], dict[tuple[str, str], int]],
    current: dict[tuple[str, str], int],
) -> None:
    """Check that the latest update added the new file versions and nothing else to Bronze.

    versions_at returns the rows of each file version in an older version of the table. Without new files,
    this is the replay check: no row may be added."""
    if len(completed) < 2:
        report.inconclusive("last load", "fewer than two completed updates")
        return
    previous = completed[-2]
    try:
        history = read_history()
        report.detail("bronze_history", [dict(h, timestamp=str(h["timestamp"])) for h in history[:10]])
        earlier = [h["version"] for h in history if h["timestamp"] <= previous["end"]]
        if not earlier:
            report.inconclusive("last load", "the Bronze history no longer covers the previous update")
            return
        before = versions_at(max(earlier))
    except Exception as error:  # Permissions, retention and time travel all fail here.
        report.inconclusive("last load", f"Bronze history unavailable: {str(error)[:300]}")
        return
    new = sorted(name for name, _ in current.keys() - before.keys())
    report.detail("last_load", {"previous_update": previous["id"], "new_file_versions": new or "none"})
    changed = sorted(name for (name, sha) in before if current.get((name, sha)) != before[(name, sha)])
    report.check("last load: the file versions that were already in Bronze have the same rows", [], changed)

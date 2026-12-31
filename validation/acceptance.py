"""Acceptance checks used by the SDP verification job.

Compare fixed references only with the file versions they were computed on. Report missing
evidence as inconclusive instead of counting it as a passed check."""

from __future__ import annotations

import json
import os
from functools import reduce
from typing import Callable, Hashable, Sequence, TypeVar

from pyspark.sql import functions as F

from sdp.config import PublicationBlocked
from sdp.silver import pickup_window
from validation.reference import GOLD_CONTRACT, REFERENCE

T = TypeVar("T")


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


# Pickup window


def count_outside_window(df, cfg) -> int:
    """Count missing pickups and timestamps outside [start, end)."""
    return df.where(~F.coalesce(pickup_window(cfg), F.lit(False))).count()


# Rows from the source files to Gold


def source_trips(spark, paths: Sequence[str], cfg, columns: Sequence[str] = tuple(GOLD_CONTRACT)):
    """Read the consumer columns and pickup window straight from the approved Parquets.

    This path uses no pipeline transformation and no cast. Spark widens the types when it unions
    the files and Gold, so a value truncated by the pipeline stays visible as a difference."""
    window = (
        f"tpep_pickup_datetime >= TIMESTAMP_NTZ '{cfg.start} 00:00:00' "
        f"AND tpep_pickup_datetime < TIMESTAMP_NTZ '{cfg.end} 00:00:00'"
    )
    # Read each file on its own. Their physical types differ between months.
    files = [spark.read.parquet(path).select(*columns).where(window) for path in paths]
    return reduce(lambda a, b: a.unionByName(b), files)


def source_monthly_trips(spark, paths: Sequence[str], cfg):
    """Recount the monthly Gold table straight from the approved Parquets.

    The rules are written out again on purpose. A shared helper would repeat a mistake on both sides."""
    columns = ("tpep_pickup_datetime", "payment_type", "passenger_count", "total_amount")
    source_trips(spark, paths, cfg, columns).createOrReplaceTempView("source_trips_to_recount")
    return spark.sql("""
        SELECT substring(CAST(tpep_pickup_datetime AS STRING), 1, 7)    AS pickup_month,
               if(payment_type = 0, 'flex_fare', 'other')               AS channel,
               count(*)                                                 AS trips,
               sum(CAST(total_amount AS DECIMAL(38,6)))                 AS total_amount,
               count_if(passenger_count IS NULL OR passenger_count = 0) AS trips_without_passenger_count
        FROM source_trips_to_recount
        GROUP BY 1, 2
    """)


def multiset_difference(expected, actual) -> dict:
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


# Replay checks


def staged_flows(update: dict) -> frozenset | None:
    """Return the Bronze flows of an update, one per staged version.

    Equal sets show the same files in landing. They do not show which version was approved."""
    return frozenset(f for f in update["flows"] if f.startswith("bronze_")) or None


def idempotency_pair(runs: Sequence[T], entries: Callable[[T], Hashable | None]) -> tuple[T, T] | None:
    """Select the endpoints of the final consecutive runs with identical inputs.

    Return None when the inputs are unknown or only one run qualifies."""
    if not runs:
        return None
    target_inputs = entries(runs[-1])
    if target_inputs is None:
        return None
    start = len(runs) - 1
    while start > 0 and entries(runs[start - 1]) == target_inputs:
        start -= 1
    if start == len(runs) - 1:
        return None
    return runs[start], runs[-1]


def check_replay(
    report: AcceptanceReport,
    completed: Sequence[dict],
    read_history: Callable[[], list[dict]],
    rows_at_version: Callable[[int], int],
    current_rows: Callable[[], int],
) -> None:
    """Check that replaying the same staged versions appended nothing to Bronze.

    This says nothing about Gold. The comparison with the source files covers its contents."""
    pair = idempotency_pair(completed, staged_flows)
    if not pair:
        report.inconclusive(
            "replay", "fewer than two consecutive completed updates with the same staged versions"
        )
        return
    first, last = pair
    report.detail("replay_compared_pair", {"first": first["id"], "last": last["id"]})
    written = {f: n for f, n in last["output_rows"].items() if f.startswith("bronze_")}
    report.detail("rows_written_by_bronze_flows_in_last_update", written)
    # On Databricks a flow without new files reports no row count. The history below decides either way.
    reported = [rows for rows in written.values() if rows is not None]
    if reported:
        report.check("replay: no Bronze flow reported new rows in the last update", 0, sum(reported))

    name = "replay: Bronze unchanged since the first update"
    try:
        history = read_history()
        report.detail("bronze_history", [dict(h, timestamp=str(h["timestamp"])) for h in history])
        earlier = [h["version"] for h in history if h["timestamp"] <= first["end"]]
        if not earlier:
            report.inconclusive(name, "the Bronze history no longer covers the first update")
            return
        rows_before = rows_at_version(max(earlier))
    except Exception as error:  # Permissions, retention and time travel all fail here.
        report.inconclusive(name, f"Bronze history unavailable: {str(error)[:300]}")
        return
    report.detail("bronze_version_at_end_of_first_update", max(earlier))
    report.check("replay: no new Bronze rows", rows_before, current_rows())
    later = [h for h in history if h["timestamp"] > first["end"] and h["rows_written"]]
    report.check("replay: no Bronze row writes after the first update", 0, len(later))

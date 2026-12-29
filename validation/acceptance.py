"""Acceptance checks used by the SDP verification job.

Compare pickup times on approved versions only. Report missing evidence as inconclusive
instead of counting it as a passed check."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from typing import Callable, Hashable, Sequence, TypeVar

T = TypeVar("T")
GOLD_CONTRACT = {
    "VendorID": "bigint",
    "passenger_count": "bigint",
    "total_amount": "double",
    "tpep_pickup_datetime": "timestamp_ntz",
    "tpep_dropoff_datetime": "timestamp_ntz",
}


class AcceptanceReport:
    def __init__(self, **metadata_fields):
        self.result = {**metadata_fields, "criteria": [], "inconclusive": [], "details": {}}

    def check(self, name: str, reference, actual, matches: bool | None = None) -> bool:
        matches = (reference == actual) if matches is None else matches
        self.result["criteria"].append(
            {"criterion": name, "reference": str(reference), "observed": str(actual), "match": bool(matches)}
        )
        print(f"[{'OK' if matches else 'MISMATCH'}] {name}: reference {reference} | observed {actual}")
        return bool(matches)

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


# Pickup time checks


NO_PICKUP = "(no pickup)"


def pyarrow_histogram(path: str) -> dict[str, int]:
    """Count rows by local date and hour in the Parquet file without converting time zones."""
    import numpy as np
    import pyarrow.parquet as pq

    column = pq.read_table(path, columns=["tpep_pickup_datetime"]).column(0)
    assert column.type.tz is None, f"timestamp with a time zone in {path}"
    per_hour = {"s": 3_600, "ms": 3_600_000, "us": 3_600_000_000, "ns": 3_600_000_000_000}[column.type.unit]
    values = column.drop_null().cast("int64").to_numpy(zero_copy_only=False)
    buckets, counts = np.unique(np.floor_divide(values, per_hour), return_counts=True)
    epoch = datetime(1970, 1, 1)
    hist = {
        (epoch + timedelta(hours=int(b))).strftime("%Y-%m-%d %H"): int(c) for b, c in zip(buckets, counts, strict=True)
    }
    if column.null_count:
        hist[NO_PICKUP] = int(column.null_count)
    return hist


def spark_histogram(spark, df, tz_name: str) -> dict[str, dict[str, int]]:
    """Count pickups by file and hour, restoring the original Spark session time zone."""
    from pyspark.sql import functions as F

    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", tz_name)
    try:
        rows = (
            df.groupBy("source_file", F.date_format("tpep_pickup_datetime", "yyyy-MM-dd HH").alias("h"))
            .count()
            .collect()
        )
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)
    by_file: dict[str, dict[str, int]] = {}
    for r in rows:
        by_file.setdefault(r["source_file"], {})[r["h"] or NO_PICKUP] = r["count"]
    return by_file


def compare_histograms(
    references: dict[str, dict[str, int]], spark_by_zone: dict[str, dict[str, dict[str, int]]]
) -> list[dict]:
    """Compare Spark and PyArrow histograms per file and session time zone."""
    comparison = []
    for file_name, reference in references.items():
        for tz_name, hist in spark_by_zone.items():
            actual = hist.get(file_name, {})
            different = sorted(k for k in set(reference) | set(actual) if reference.get(k) != actual.get(k))
            comparison.append(
                {
                    "file_name": file_name,
                    "session_time_zone": tz_name,
                    "date_hour_buckets": len(reference),
                    "rows": sum(reference.values()),
                    "differing_buckets": len(different),
                    "differing_samples": different[:5],
                }
            )
    return comparison


# Pickup window


def count_outside_window(df, cfg) -> int:
    """Count missing pickups and timestamps outside [start, end)."""
    from pyspark.sql import functions as F

    from sdp.silver import pickup_window

    return df.where(~F.coalesce(pickup_window(cfg), F.lit(False))).count()


# Rows from the source files to Gold


def source_trips(spark, paths: Sequence[str], cfg):
    """Read the consumer columns and pickup window straight from the approved Parquets.

    This path uses no pipeline transformation and no cast. Spark widens the types when it unions
    the files and Gold, so a value truncated by the pipeline stays visible as a difference."""
    from functools import reduce

    window = (
        f"tpep_pickup_datetime >= TIMESTAMP_NTZ '{cfg.start} 00:00:00' "
        f"AND tpep_pickup_datetime < TIMESTAMP_NTZ '{cfg.end} 00:00:00'"
    )
    # Read each file on its own. Their physical types differ between months.
    files = [spark.read.parquet(path).select(*GOLD_CONTRACT).where(window) for path in paths]
    return reduce(lambda a, b: a.unionByName(b), files)


def multiset_difference(expected, actual) -> dict:
    """Count row copies present on one side only. NULLs compare as equal.

    One aggregation over signed copies needs a single shuffle, unlike EXCEPT ALL in both directions."""
    from pyspark.sql import functions as F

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
    name = "replay: Bronze flows wrote no rows in the last update"
    if not written or None in written.values():
        report.inconclusive(name, "at least one Bronze flow reported no row metric")
    else:
        report.check(name, 0, sum(written.values()))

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

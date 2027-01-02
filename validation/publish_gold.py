"""Publish the Gold tables after the comparison with the files, or approve an earlier publication again.

The comparison looked at Gold, and Gold can change after it. So this task checks the copies that it publishes, row by
row of each month, against what the comparison read from the files. When the public copies already have those rows, it
confirms them and copies nothing. --approve goes back to a publication that is still there.

The public months also say on how many days the source lost trips. This task takes them from the reviewed list and never
looks for such days. It runs before the green job, so a new month has nothing to be compared with yet."""

from __future__ import annotations

import argparse
import contextlib
import json
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from pyspark.sql import SparkSession

from sdp import publication
from sdp.config import Config, add_options, approved_files, config_from, load_manifest
from sdp.gaps import load_known_gaps, split_by_version
from sdp.identity import print_code_identity
from validation.acceptance import AcceptanceReport, ChecksStopped, month_signatures, source_details
from validation.reference import versions_digest


def different(files: Iterable, copies: Iterable) -> list[str]:
    """Return what is not the same on both sides, with the value of each one. Repeated rows count."""
    files, copies = Counter(map(str, files)), Counter(map(str, copies))
    return sorted((files - copies) + (copies - files))


@dataclass(frozen=True)
class Copies:
    """A publication, compared with the files."""

    number: int
    size: dict[str, int]
    wrong: dict[str, list[str]]  # For each criterion, what is not the same as in the files


def check_copies(spark: SparkSession, cfg: Config, number: int, details: dict) -> Copies:
    trips, months = publication.copies(spark, cfg, number)
    copied = source_details(month_signatures(trips), months)
    counts = [int(count) for count, _ in copied["source_trips"].values()]
    size = {"trips": sum(counts), "months": len(counts), "monthly_rows": len(copied["source_months"])}
    wrong_trips = different(details["source_trips"].items(), copied["source_trips"].items())
    wrong_months = different(details["source_months"], copied["source_months"])
    return Copies(number, size, {
        "copied trips = trips of the approved files": wrong_trips,
        "copied months = recount of the approved files": wrong_months,
    })  # fmt: skip


def publish(spark: SparkSession, report: AcceptanceReport, cfg: Config, evidence: dict, started_at: int) -> None:
    """Copy both tables, check the copies and approve them. Any failure leaves the last approval in place.

    The same files usually give the same rows. Then the run confirms the last publication under its own number. With
    one more copy from each of these runs, the publication that somebody wants to go back to would soon be gone."""
    details, versions = evidence["details"], approved_files(cfg, load_manifest(cfg.manifest))
    report.require("the comparison with the files found no difference", [], evidence["mismatches"])
    compared = [tuple(version) for version in details["approved_versions"]]
    report.require("the comparison was about the approved files", [], different(versions, compared))

    # Another version of the file may have the trips, and the public months would still call themselves short.
    gaps, changed = split_by_version(load_known_gaps(cfg.known_gaps), versions)
    report.require("every declared gap was measured in the approved files", [], [n for gap in changed for n, _ in gap.files])

    publication.prepare(spark, cfg)
    publication.publish_gaps(spark, cfg, gaps)
    digest, last = versions_digest(versions), publication.last_approval(spark, cfg)
    public = check_copies(spark, cfg, last["publication"], details) if last and last["versions"] == digest else None
    if public and not any(public.wrong.values()):
        copies, reason = public, "the same rows again"
    else:
        publication.copy(spark, cfg, started_at)
        copies, reason = check_copies(spark, cfg, started_at, details), "compared with the files"
    report.detail("publication", {"number": copies.number, "copied": copies is not public, **copies.size})
    for criterion, rows in copies.wrong.items():
        report.require(criterion, [], rows)
    newest = publication.approve(spark, cfg, copies.number, started_at, digest, reason)
    report.require("this run is the newest approval", True, newest)
    report.detail("publications that can be approved again", publication.forget(spark, cfg, started_at))


def approve_again(spark: SparkSession, report: AcceptanceReport, cfg: Config, number: int, started_at: int) -> None:
    """Go back to an earlier publication, or forward again. Only one that passed its own checks can be approved."""
    versions = publication.approved_before(spark, cfg, number)
    report.require(f"publication {number} was approved before", True, versions is not None)
    empty = [rows.isEmpty() for rows in publication.copies(spark, cfg, number)]
    report.require(f"the trips of publication {number} are still there", [False, False], empty)
    newest = publication.approve(spark, cfg, number, started_at, versions, "approved again by its number")
    report.require("this run is the newest approval", True, newest)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_options(parser)
    parser.add_argument("--evidence", help="JSON that the comparison of the same run saved")
    parser.add_argument("--approve", default="", help="number of an earlier publication to make public again")
    parser.add_argument("--started-at", type=int, help="start of the job run, in milliseconds. The default is now.")
    parser.add_argument("--output", default=None)
    args = parser.parse_args(argv)
    identity = print_code_identity(args.root)
    cfg, started_at = config_from(args), args.started_at or int(time.time() * 1000)
    spark = SparkSession.builder.getOrCreate()
    report = AcceptanceReport(code_identity=identity, spark_version=spark.version)
    with contextlib.suppress(ChecksStopped):
        if args.approve:
            approve_again(spark, report, cfg, int(args.approve), started_at)
        else:
            publish(spark, report, cfg, json.loads(Path(args.evidence).read_text(encoding="utf-8")), started_at)
    report.finish(args.output)

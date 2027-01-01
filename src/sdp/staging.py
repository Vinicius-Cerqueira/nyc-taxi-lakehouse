"""Verify each TLC file and publish the approved versions before the pipeline task.

Auto Loader reads the files from the landing volume. If this task fails, the pipeline does not start."""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import SparkSession

from sdp.approvals import publish_approvals
from sdp.config import add_options, config_from
from sdp.identity import print_code_identity
from sdp.landing import stage_approved_files

log = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    add_options(parser)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    print_code_identity(args.root)
    cfg = config_from(args)
    spark = SparkSession.builder.getOrCreate()
    log.info("spark.version=%s", spark.version)
    staged = stage_approved_files(spark, cfg)
    for staging in staged:
        log.info(
            "Staged %s sha256=%s rows=%s path=%s",
            staging.file_name,
            staging.sha256,
            staging.file_rows,
            staging.path,
        )
    log.info("Approved versions that changed: %s of %s", publish_approvals(spark, cfg, staged), len(staged))

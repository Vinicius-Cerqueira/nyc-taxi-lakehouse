"""Download and verify each TLC file before the SDP refresh task.

Auto Loader reads the approved files from the landing volume. A failed staging task prevents the refresh."""

from __future__ import annotations

import argparse
import logging
import os

from pyspark.sql import SparkSession

from sdp.config import load_config
from sdp.identity import print_code_identity
from sdp.landing import stage_approved_files

log = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True)
    parser.add_argument("--config", default="config/sdp.json")
    parser.add_argument("--schema", help="catalog.schema of the target, instead of the one in the config")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    print_code_identity(args.root)
    cfg = load_config(os.path.join(args.root, args.config), schema=args.schema)
    spark = SparkSession.builder.getOrCreate()
    log.info("spark.version=%s", spark.version)
    for staging in stage_approved_files(spark, cfg):
        log.info(
            "Staged %s sha256=%s rows=%s path=%s",
            staging.file_name,
            staging.sha256,
            staging.file_rows,
            staging.path,
        )

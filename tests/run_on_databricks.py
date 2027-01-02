"""Run pytest on Databricks and save the JUnit report in the test volume.

The optional test pipeline ID enables end-to-end SDP updates."""

import argparse
import os
import sys

import pyspark
import pytest
from pyspark.sql import SparkSession

from sdp.identity import print_code_identity, print_test_identity


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True)
    parser.add_argument("--base", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--junit", required=True)
    parser.add_argument("--filter-expr", default="")
    parser.add_argument("--test-pipeline", default="")
    args = parser.parse_args(argv)

    # conftest.py reads these when pytest imports it.
    os.environ["NYC_TAXI_TEST_BASE"] = args.base
    os.environ["NYC_TAXI_TEST_SCHEMA"] = args.schema
    if args.test_pipeline:
        os.environ["NYC_TAXI_SDP_TEST_PIPELINE"] = args.test_pipeline
    os.chdir(args.root)

    print_code_identity(args.root)
    print_test_identity(args.root)
    print(f"spark.version={SparkSession.builder.getOrCreate().version}")
    print(f"pyspark.__version__={pyspark.__version__}")
    print(f"python={sys.version.split()[0]} pytest={pytest.__version__}")
    try:
        import databricks.sdk

        print(f"databricks-sdk={databricks.sdk.version.__version__}")
    except Exception as error:
        print(f"databricks-sdk unavailable: {error}")

    options = ["-v", "-rA", "-p", "no:cacheprovider", f"--junitxml={args.junit}"]
    if args.filter_expr.strip():
        options += ["-k", args.filter_expr.strip()]
    exit_code = int(pytest.main([*options, "tests"]))
    print(f"pytest finished with exit code {exit_code}")
    if exit_code != 0:
        raise SystemExit(exit_code)

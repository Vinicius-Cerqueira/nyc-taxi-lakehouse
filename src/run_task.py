"""Start one task of a Databricks job.

A spark_python_task runs this file by path and does not install the project. No other job file has to
put the project on the import path."""

import argparse
import importlib
import sys

TASKS = {
    "stage": "sdp.staging",
    "accept": "validation.check_acceptance",
    "report": "analysis.run_analysis",
    "publish_gold": "validation.publish_gold",
    "publish": "validation.publish_service_months",
    "test": "tests.run_on_databricks",
}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task", choices=TASKS)
    parser.add_argument("--root", required=True, help="folder where the bundle deployed the project")
    args, options = parser.parse_known_args(argv)
    sys.dont_write_bytecode = True  # Keep caches out of the deployed folder.
    sys.path[:0] = [args.root, f"{args.root}/src"]
    importlib.import_module(TASKS[args.task]).main(["--root", args.root, *options])


if __name__ == "__main__":
    main()

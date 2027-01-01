"""Start a job task by file path, as Databricks does, from a folder where nothing is installed."""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from run_task import TASKS

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("task", ["stage", "accept", "report", "publish", "publish_gold"])
def test_task_imports_the_deployed_project_by_path(tmp_path, task):
    deployed = tmp_path / "files"
    for folder in ("src", "analysis", "validation"):
        shutil.copytree(ROOT / folder, deployed / folder, ignore=shutil.ignore_patterns("__pycache__"))
    result = subprocess.run(
        [sys.executable, "-E", str(deployed / "src/run_task.py"), task, "--root", str(deployed)],
        cwd=tmp_path,
        # On Databricks a child process cannot open Spark. A wrong configuration must show up before that.
        env=os.environ | {"SPARK_REMOTE": "unix:///no-spark-here"},
        check=False,
        capture_output=True,
        encoding="utf-8",
        timeout=120,
    )
    # The project loads and prints its fingerprint. It then stops at the configuration, which is not there.
    assert result.returncode != 0
    assert "code identity: sha256=" in result.stdout, result.stderr
    assert "sdp.json" in result.stderr
    assert str(deployed / "src" / "sdp" / "config.py") in result.stderr
    assert not list(deployed.rglob("__pycache__"))


def test_bundle_tasks_and_entry_points_agree():
    bundle = (ROOT / "databricks.yml").read_text(encoding="utf-8")
    started = re.findall(r"python_file: \./src/run_task\.py\n +parameters:\n +- (\w+)\n", bundle)
    assert len(started) == bundle.count("run_task.py") and set(started) == set(TASKS)

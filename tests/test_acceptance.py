"""Test exit codes, JSON persistence and input matching without Spark."""

from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from sdp.config import PublicationBlocked
from validation import acceptance
from validation.acceptance import AcceptanceReport, ChecksStopped, check_last_load

ROOT = Path(__file__).resolve().parents[1]
CHARGES = "total amount (monthly Gold)"

# Supply a correct count and a candidate total.
SCRIPT = (
    """
import sys
from decimal import Decimal
from validation.acceptance import AcceptanceReport
c = AcceptanceReport()
c.check("trips in the published months (Gold)", 151038929, 151038929)
c.check(%r, Decimal("4234080975.49"), Decimal(sys.argv[2]))
c.finish(sys.argv[1])
print("after finish")
"""
    % CHARGES
)


@pytest.mark.parametrize(
    "actual, exit_code, mismatches",
    [
        ("4234080975.49", 0, []),
        ("4234080975.50", 1, [CHARGES]),  # One cent above the expected value
    ],
    ids=["all_match", "one_cent"],
)
def test_acceptance_writes_json_before_failing(tmp_path, actual, exit_code, mismatches):
    output = tmp_path / "checks" / "acceptance.json"
    paths = [str(ROOT), str(ROOT / "src"), os.environ.get("PYTHONPATH", "")]
    test_env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONPATH=os.pathsep.join(c for c in paths if c))
    process = subprocess.run(
        [sys.executable, "-B", "-c", SCRIPT, str(output), actual],
        env=test_env,
        check=False,
        capture_output=True,
        encoding="utf-8",
        timeout=300,
    )

    assert process.returncode == exit_code, process.stderr
    result = json.loads(output.read_text(encoding="utf-8"))  # Saved on success and failure
    assert [c["match"] for c in result["criteria"]] == [True, exit_code == 0]
    assert result["mismatches"] == mismatches
    assert ("after finish" in process.stdout) == (exit_code == 0)
    assert ("mismatched criteria" in process.stderr) == (exit_code != 0)


def test_acceptance_job_ends_with_finish():
    """The job must let the report object write JSON and set the exit status."""
    tree = ast.parse((ROOT / "validation" / "check_acceptance.py").read_text(encoding="utf-8"))
    [main] = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "main"]
    assert ast.unparse(main.body[-1]) == "report.finish(args.output)"
    calls = {ast.unparse(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}
    assert "json.dump" not in calls and "open" not in calls


@pytest.mark.parametrize(
    "same_versions, observed, mismatches, inconclusive",
    [(True, 5, [], 0), (True, 6, ["rows"], 0), (False, 6, [], 1)],
    ids=["match", "mismatch", "other_versions"],
)
def test_fixed_reference_applies_only_to_the_versions_it_was_computed_on(
    monkeypatch, same_versions, observed, mismatches, inconclusive
):
    """An approved correction may change a total. A different total on the same bytes is a defect."""
    monkeypatch.setattr(acceptance, "REFERENCE", {"file_rows": 5})
    report = AcceptanceReport()
    report.same_versions = same_versions
    report.check_reference("rows", "file_rows", observed)
    assert report.mismatches() == mismatches
    assert len(report.result["inconclusive"]) == inconclusive


def test_guard_keeps_the_reasons_and_stops_the_checks_after_it():
    def blocked(month):
        raise PublicationBlocked([f"no data for {month}"])

    report = AcceptanceReport()
    assert report.guard("months", len, ["2023-01"]) == 1
    with pytest.raises(ChecksStopped):
        report.guard("charges", blocked, "2023-05")
    assert report.mismatches() == ["charges"]
    assert report.result["criteria"][-1]["observed"] == "['no data for 2023-05']"


# What the latest update added to Bronze

MARCH, APRIL, CORRECTED = ("march", "a"), ("april", "a"), ("april", "b")
HISTORY = [{"version": 1, "timestamp": 5, "rows_written": 7}, {"version": 2, "timestamp": 15, "rows_written": 4}]


def _last_load(now, history=HISTORY, updates=2):
    """The first update loaded March and April. now holds the rows of each version after the second one."""
    runs = [{"id": i, "end": i * 10} for i in range(1, updates + 1)]

    def read_history():
        if isinstance(history, Exception):
            raise history
        return history

    def versions_at(version):
        assert version == 1  # The last version before the second update
        return {MARCH: 3, APRIL: 4}

    report = AcceptanceReport()
    check_last_load(report, runs, read_history, versions_at, now)
    details = report.result["details"].get("last_load", {})
    observed = [c["observed"] for c in report.result["criteria"]]
    return observed, details.get("new_file_versions"), len(report.result["inconclusive"])


@pytest.mark.parametrize(
    "now, changed, new",
    [
        ({MARCH: 3, APRIL: 4}, "[]", "none"),
        ({MARCH: 3, APRIL: 4, CORRECTED: 4}, "[]", ["april"]),
        ({MARCH: 3, APRIL: 8}, "['april']", "none"),  # April was loaded a second time.
        ({MARCH: 3, CORRECTED: 4}, "['april']", ["april"]),  # A correction must not remove the old version.
    ],
    ids=["replay", "correction", "loaded_twice", "version_lost"],
)
def test_last_load_adds_new_versions_and_touches_no_other(now, changed, new):
    assert _last_load(now) == ([changed], new, 0)


@pytest.mark.parametrize(
    "scenario", [{"history": PermissionError("no access")}, {"history": []}, {"updates": 1}], ids=str
)
def test_last_load_without_evidence_is_inconclusive(scenario):
    """Missing history is not a count of zero."""
    assert _last_load({MARCH: 3, APRIL: 4}, **scenario) == ([], None, 1)

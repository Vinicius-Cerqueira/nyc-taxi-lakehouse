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
from validation.acceptance import (
    AcceptanceReport,
    ChecksStopped,
    check_replay,
    idempotency_pair,
    staged_flows,
)

ROOT = Path(__file__).resolve().parents[1]
MEAN = "average of the five monthly totals (US$, 2 decimal places)"

# Supply a correct count and a candidate monthly average.
SCRIPT = (
    """
import sys
from decimal import Decimal
from validation.acceptance import AcceptanceReport
c = AcceptanceReport()
c.check("rows in the period (published Gold)", 16186282, 16186282)
c.check(%r, Decimal("90120269.65"), Decimal(sys.argv[2]))
c.finish(sys.argv[1])
print("after finish")
"""
    % MEAN
)


@pytest.mark.parametrize(
    "actual, exit_code, mismatches",
    [
        ("90120269.65", 0, []),
        ("90120269.66", 1, [MEAN]),  # One cent above the expected value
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


# Selecting runs for idempotency checks

A, B = "bronze_2023_01_aaaaaaaaaaaa_1", "bronze_2023_01_bbbbbbbbbbbb_2"


def _update(id_, *bronze):
    return {"id": id_, "flows": {**{f: "COMPLETED" for f in bronze}, "silver_trips": "COMPLETED"}}


@pytest.mark.parametrize(
    "sequence, pair",
    [
        ([(1, A), (2, A, B), (3, A, B)], (2, 3)),  # A correction followed by a replay
        ([(1, A), (2, A)], (1, 2)),
        ([(1, A), (2, A), (3, A)], (1, 3)),
        ([(1, A), (2, A, B)], None),  # Only one update with new inputs
        (
            [(1, A), (2, A, B), (3, A), (4, A)],
            (3, 4),
        ),  # Use the last consecutive runs, not the first matching input.
        ([(1, A)], None),
        ([], None),
        ([(1,), (2,)], None),  # No flow list means there is no evidence of identical inputs.
    ],
    ids=["a_b_b", "a_a", "a_a_a", "a_b", "a_b_a_a", "one", "none", "no_flows"],
)
def test_sdp_idempotency_pair(sequence, pair):
    updates = [_update(i, *flows) for i, *flows in sequence]
    selected = idempotency_pair(updates, staged_flows)
    assert (None if selected is None else tuple(u["id"] for u in selected)) == pair


def test_staged_flows_do_not_identify_the_approved_version():
    """Approving B and then restoring A keeps both flows, so equal flows cannot prove equal results."""
    b_approved, a_restored = _update(1, A, B), _update(2, A, B)
    assert staged_flows(b_approved) == staged_flows(a_restored)


# Evidence of a replay without new Bronze rows

BRONZE_HISTORY = [{"version": 1, "timestamp": 5, "rows_written": 3}]


def _replay(rows=0, history=BRONZE_HISTORY, current_rows=3, updates=2):
    """Replay the same staged versions. Flow A reports rows and flow B never reports a count."""
    output = {A: rows, B: None}
    runs = [dict(_update(i, A, B), end=i * 10, output_rows=output) for i in range(1, updates + 1)]

    def read_history():
        if isinstance(history, Exception):
            raise history
        return history

    report = AcceptanceReport()
    check_replay(report, runs, read_history, lambda version: 3, lambda: current_rows)
    return [c["match"] for c in report.result["criteria"]], len(report.result["inconclusive"])


@pytest.mark.parametrize(
    "scenario, matches, inconclusive",
    [
        ({}, [True, True, True], 0),
        ({"rows": 3}, [False, True, True], 0),
        ({"current_rows": 6}, [True, False, True], 0),
        (
            {"history": [*BRONZE_HISTORY, {"version": 2, "timestamp": 15, "rows_written": 3}]},
            [True, True, False],
            0,
        ),
        ({"rows": None}, [True, True], 0),  # Databricks reports no count for a flow without new files.
        ({"rows": None, "current_rows": 6}, [False, True], 0),
        ({"rows": None, "history": PermissionError("no access")}, [], 1),  # Not a count of zero.
        ({"history": PermissionError("no access")}, [True], 1),
        ({"history": []}, [True], 1),
        ({"updates": 1}, [], 1),
    ],
    ids=[
        "clean",
        "flow_wrote_rows",
        "more_rows_now",
        "later_write",
        "no_metric",
        "no_metric_and_more_rows_now",
        "no_metric_and_no_history",
        "history_unavailable",
        "history_expired",
        "single_update",
    ],
)
def test_replay_reports_missing_evidence_instead_of_success(scenario, matches, inconclusive):
    assert _replay(**scenario) == (matches, inconclusive)

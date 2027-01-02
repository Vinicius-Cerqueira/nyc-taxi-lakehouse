"""Compare the code fingerprint with a known sha256sum result from the same sample files, and follow what the tasks run."""

import ast
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from run_task import TASKS
from sdp.identity import code_identity, print_test_identity, source_files

ROOT = Path(__file__).resolve().parents[1]
TESTS = "dec44ad1dd8251d5465aa35d4fdba9a52262c385be136dd89420e144f615bd98"


@pytest.fixture
def sample(tmp_path):
    files = {
        "src/a.py": b"print(1)\n",
        "src/package/b.py": b"print(2)\n",
        "config/c.json": b"{}\n",
        "config/d.csv": b"month,trips\n",  # The report reads one.
        "validation/e.sql": b"SELECT 1\n",
        "analysis/report.py": b"print(3)\n",
        "databricks.yml": b"bundle: {}\n",
        "analysis/study.py": b"print(4)\n",  # No job runs a study.
        "tests/test_f.py": b"print(5)\n",  # Has an identity of its own
        "src/notes.md": b"excluded\n",  # Excluded extension
        "README.md": b"excluded\n",  # Outside the tracked directories
    }
    for path, content in files.items():
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_bytes(content)
    return str(tmp_path)


def test_code_identity_matches_sha256sum(sample):
    assert source_files(sample) == [
        "analysis/report.py",
        "config/c.json",
        "config/d.csv",
        "databricks.yml",
        "src/a.py",
        "src/package/b.py",
        "validation/e.sql",
    ]
    assert code_identity(sample) == {
        "sha256": "d28d7182515f3f2f9314eef4cbd82e9047ebf661f7f1aa6bbcdb469e57f73e54",
        "files": 7,
    }


def test_tests_have_an_identity_of_their_own(sample, capsys):
    assert print_test_identity(sample) == {"sha256": TESTS, "files": 1}
    assert capsys.readouterr().out == f"test identity: sha256={TESTS} files=1\n"


def test_job_of_the_tests_prints_both_identities(sample, capsys, monkeypatch):
    import run_on_databricks

    session = SimpleNamespace(builder=SimpleNamespace(getOrCreate=lambda: SimpleNamespace(version="4.2.0")))
    monkeypatch.setattr(run_on_databricks, "SparkSession", session)
    monkeypatch.setattr(run_on_databricks.pytest, "main", lambda options: 0)
    for name in ("NYC_TAXI_TEST_BASE", "NYC_TAXI_TEST_SCHEMA"):
        monkeypatch.setenv(name, "")  # The job sets them. They must not stay for the other tests.
    monkeypatch.chdir(sample)
    run_on_databricks.main(["--root", sample, "--base", "base", "--schema", "schema", "--junit", "junit.xml"])
    first, second, *_ = capsys.readouterr().out.splitlines()
    assert first.startswith("code identity: sha256=d28d7182") and first.endswith(" files=7")
    assert second == f"test identity: sha256={TESTS} files=1"


# What the tasks run. Nobody has to remember the list in src/sdp/identity.py.


def module_file(name: str) -> str | None:
    """Find a module of this project. sdp is in src/, and the other packages are folders of the root."""
    path = name.replace(".", "/")
    places = [f"{folder}{path}{end}" for folder in ("src/", "") for end in (".py", "/__init__.py")]
    return next((place for place in places if (ROOT / place).is_file()), None)


def imported(tree: ast.AST) -> set[str]:
    """Name every module that this code can load, and the packages above it. `from a import b` can load a.b."""
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            assert not node.level, "This test does not follow relative imports."
            names |= {f"{node.module}.{alias.name}" for alias in node.names}
    return {name.rsplit(".", parts)[0] for name in names for parts in range(name.count(".") + 1)}


def named(texts) -> set[str]:
    """Find the project files among these texts, by their path or by their name alone."""
    names = {text.strip("/") for text in texts if isinstance(text, str) and re.fullmatch(r"[\w./-]+\.\w+", text)}
    folders = ("", *(f"{path.name}/" for path in ROOT.iterdir() if path.is_dir()))
    return {folder + name for name in names for folder in folders if (ROOT / (folder + name)).is_file()}


def files_of(task: str) -> set[str]:
    """Follow the imports of a task. Add the files that its code names, and the ones that its settings name."""
    modules, waiting, texts = set(), {TASKS[task]}, set()
    while waiting:
        path = module_file(waiting.pop())
        if path is None or path in modules:
            continue
        modules.add(path)
        tree = ast.parse((ROOT / path).read_text(encoding="utf-8"))
        waiting |= imported(tree)
        if path != "src/sdp/identity.py":  # Its list is what this test judges.
            texts |= {node.value for node in ast.walk(tree) if isinstance(node, ast.Constant)}
    read = named(texts)
    for settings in [path for path in read if path.endswith(".json")]:
        read |= named(json.loads((ROOT / settings).read_text(encoding="utf-8")).values())
    return modules | read


def test_identity_covers_what_the_tasks_run_and_no_study():
    """A new study must not make the evidence of the pipeline look old. A new module of a task must."""
    reached = set().union(*(files_of(task) for task in TASKS if task != "test"))
    covered = set(source_files(str(ROOT)))
    assert sorted(reached - covered) == []
    assert {path for path in covered if path.startswith("analysis/")} == {path for path in reached if path.startswith("analysis/")}
    # A walk that finds nothing would pass too.
    assert {"analysis/answers.sql", "config/tlc_indicators.csv", "src/sdp/landing.py", "validation/recount.py"} <= reached

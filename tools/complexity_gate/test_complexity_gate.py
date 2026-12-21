"""The gate against a real git repository: growth fails, shrinking and no base pass."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import complexity_gate  # noqa: E402


def _snapshot(**scores: int) -> list[dict]:
    return [
        {
            "path": "a.py",
            "file_name": "a.py",
            "functions": [{"name": n, "complexity": c} for n, c in scores.items()],
        }
    ]


def _commit(repo: Path, snapshot: list[dict]) -> None:
    (repo / "complexipy-snapshot.json").write_text(json.dumps(snapshot))
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-qm", "snapshot"], cwd=repo, check=True)


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for var in ("COMPLEXITY_BASE", "GITHUB_BASE_REF"):
        monkeypatch.delenv(var, raising=False)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=tmp_path, check=True)
    for key, value in (
        ("user.email", "t@example.com"),
        ("user.name", "t"),
        ("commit.gpgsign", "false"),
    ):
        subprocess.run(["git", "config", key, value], cwd=tmp_path, check=True)
    _commit(tmp_path, _snapshot(big=40, mid=20))
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.mark.parametrize(
    ("head", "expected"),
    [
        (_snapshot(big=40, mid=20), 0),  # unchanged
        (_snapshot(big=30), 0),  # one improved, one fixed
        (_snapshot(big=41, mid=20), 1),  # a recorded score rose
        (_snapshot(big=40, mid=20, new=16), 1),  # an entry was added
    ],
)
def test_growth_against_base(repo: Path, head: list[dict], expected: int) -> None:
    (repo / "complexipy-snapshot.json").write_text(json.dumps(head))
    assert complexity_gate.main(["guard", "--base", "HEAD"]) == expected


def test_growth_lists_each_problem() -> None:
    assert complexity_gate.growth({"a::f": 20}, {"a::f": 25, "a::g": 16}) == [
        "raised: a::f from 20 to 25",
        "added: a::g at 16",
    ]


def test_no_base_passes(repo: Path) -> None:
    assert complexity_gate.resolve_base(None) is None  # no origin remote
    assert complexity_gate.main(["guard"]) == 0


def test_base_without_a_snapshot_passes(repo: Path) -> None:
    subprocess.run(["git", "rm", "-q", "complexipy-snapshot.json"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-qm", "drop"], cwd=repo, check=True)
    (repo / "complexipy-snapshot.json").write_text(json.dumps(_snapshot(big=99)))
    assert complexity_gate.main(["guard", "--base", "HEAD"]) == 0


def test_missing_snapshot_is_an_error(repo: Path) -> None:
    (repo / "complexipy-snapshot.json").unlink()
    assert complexity_gate.main(["guard", "--base", "HEAD"]) == 2


def test_check_keeps_the_snapshots_final_newline(
    repo: Path, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """complexipy writes it without one; end-of-file-fixer would add it back on every run."""
    bin_dir = tmp_path_factory.mktemp("bin")
    fake = bin_dir / "complexipy"
    fake.write_text("#!/bin/sh\nprintf '[]' > complexipy-snapshot.json\nexit 1\n")
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    assert complexity_gate.main(["check", "a.py"]) == 1  # complexipy's exit status passes through
    assert (repo / "complexipy-snapshot.json").read_text() == "[]\n"


def test_score_marks_functions_over_the_limit_and_writes_nothing(repo: Path) -> None:
    pytest.importorskip("complexipy")
    (repo / "pyproject.toml").write_text("[tool.complexipy]\nmax-complexity-allowed = 2\n")
    (repo / "m.py").write_text(
        "def flat(x):\n    return x\n\n\n"
        "def nested(x):\n    if x:\n        for y in x:\n            if y:\n"
        "                return y\n"
    )
    before = (repo / "complexipy-snapshot.json").read_text()
    assert complexity_gate.main(["score", "m.py"]) == 1  # nested is new over the limit
    assert (repo / "complexipy-snapshot.json").read_text() == before


def test_verdicts() -> None:
    assert complexity_gate._verdict(10, 15, None) == ""
    assert "FAILS" in complexity_gate._verdict(20, 15, None)
    assert "FAILS: raised from 18" in complexity_gate._verdict(20, 15, 18)
    assert "allowed" in complexity_gate._verdict(20, 15, 20)

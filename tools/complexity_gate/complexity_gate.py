#!/usr/bin/env python3
"""The cognitive-complexity gate: complexipy against a snapshot that only shrinks.

`check [files]` runs complexipy (settings in [tool.complexipy]). It fails a function over the limit
that isn't in complexipy-snapshot.json, and one in it whose score rose. When a function improves,
complexipy lowers or drops its entry, and pre-commit then fails the run until the smaller snapshot
is committed. complexipy writes the file without a final newline, so `check` adds one; otherwise it
and end-of-file-fixer would undo each other on every run.

`score files` prints every function's score and how the gate sees it (allowed by the snapshot, or
failing), read through complexipy's API so the snapshot isn't rewritten: the refactor skill scores
its candidates with it.

`guard` closes the one gap complexipy leaves: regenerating the snapshot (`--snapshot-create`) to
let a new or worse function through. Compared with the base branch, no entry may be added and no
recorded score may rise. Base, in order: --base, $COMPLEXITY_BASE, the pull request's base branch
in GitHub Actions ($GITHUB_BASE_REF, fetched at depth 1), then the merge base with origin/main or
origin/master. With none, it passes with a notice: there is nothing to compare with.

Standard library only, but for `score`. Exit 0: pass; 1: the gate failed; 2: bad input.
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

SNAPSHOT = "complexipy-snapshot.json"


def _git(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], capture_output=True, text=True, check=False)


def check(files: list[str], snapshot: Path) -> int:
    complexipy = shutil.which("complexipy")
    if complexipy is None:
        print("complexity gate: complexipy isn't installed in this environment (uv sync)")
        return 2
    result = subprocess.run([complexipy, "--force-exclude", "--failed", *files], check=False)
    if snapshot.exists() and not snapshot.read_bytes().endswith(b"\n"):
        with snapshot.open("a") as handle:
            handle.write("\n")
    return result.returncode


def limit() -> int:
    settings = (
        tomllib.loads(Path("pyproject.toml").read_text()).get("tool", {}).get("complexipy", {})
    )
    return int(settings.get("max-complexity-allowed", 15))


def _verdict(score: int, ceiling: int, recorded: int | None) -> str:
    """How the gate sees one function: '' under the limit, else allowed or why it fails."""
    if score <= ceiling:
        return ""
    if recorded is None:
        return " FAILS: over the limit and not in the snapshot"
    if score > recorded:
        return f" FAILS: raised from {recorded}"
    return f" over, allowed: recorded at {recorded}"


def score(files: list[str], snapshot: Path) -> int:
    try:  # imported here: only this command needs the project environment
        complexipy = importlib.import_module("complexipy")
    except ImportError:
        print("complexity gate: complexipy isn't installed in this environment (uv sync)")
        return 2
    recorded = flatten(json.loads(snapshot.read_text())) if snapshot.exists() else {}
    ceiling, failing = limit(), 0
    for path in files:
        functions = complexipy.file_complexity(path, with_plans=False).functions
        for function in sorted(functions, key=lambda f: f.line_start):
            key = f"{Path(path).as_posix()}::{function.name}"
            verdict = _verdict(function.complexity, ceiling, recorded.get(key))
            failing += "FAILS" in verdict
            print(f"{path}:{function.line_start} {function.name} {function.complexity}{verdict}")
    return 1 if failing else 0


def flatten(entries: list[dict[str, Any]]) -> dict[str, int]:
    """Map 'path::function' to its recorded complexity."""
    return {
        f"{entry['path']}::{function['name']}": int(function["complexity"])
        for entry in entries
        for function in entry.get("functions", [])
    }


def growth(base: dict[str, int], head: dict[str, int]) -> list[str]:
    """Every entry added since the base, and every recorded score that rose."""
    problems = []
    for key, score in sorted(head.items()):
        before = base.get(key)
        if before is None:
            problems.append(f"added: {key} at {score}")
        elif score > before:
            problems.append(f"raised: {key} from {before} to {score}")
    return problems


def resolve_base(explicit: str | None) -> str | None:
    if base := explicit or os.environ.get("COMPLEXITY_BASE"):
        return base
    github_base = os.environ.get("GITHUB_BASE_REF")
    if github_base and _git("fetch", "-q", "--depth=1", "origin", github_base).returncode == 0:
        return "FETCH_HEAD"
    for candidate in ("origin/main", "origin/master"):
        merge_base = _git("merge-base", "HEAD", candidate)
        if merge_base.returncode == 0:
            return merge_base.stdout.strip()
    return None


def snapshot_at(ref: str, path: Path) -> list[dict[str, Any]] | None:
    """The snapshot as committed at ref; None when the ref has none."""
    shown = _git("show", f"{ref}:{path.as_posix()}")
    if shown.returncode != 0:
        return None
    entries: list[dict[str, Any]] = json.loads(shown.stdout)
    return entries


def guard(base: str | None, snapshot: Path) -> int:
    if not snapshot.exists():
        print(f"complexity gate: no {snapshot}; record one with `complexipy --snapshot-create`")
        return 2
    base_ref = resolve_base(base)
    if base_ref is None:
        print("complexity gate: no base branch to compare with; snapshot growth not checked")
        return 0
    base_entries = snapshot_at(base_ref, snapshot)
    if base_entries is None:
        print(f"complexity gate: {base_ref} has no {snapshot}; this change adds the baseline")
        return 0
    problems = growth(flatten(base_entries), flatten(json.loads(snapshot.read_text())))
    if problems:
        print(f"complexity gate: the snapshot grew against {base_ref}. Refactor, don't record:")
        print("\n".join(f"  {problem}" for problem in problems))
    return 1 if problems else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="complexipy against a snapshot that only shrinks")
    parser.add_argument("--snapshot", type=Path, default=Path(SNAPSHOT), help="from the repo root")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="run complexipy on files").add_argument("files", nargs="*")
    commands.add_parser("score", help="print each function's score").add_argument(
        "files", nargs="+"
    )
    guard_parser = commands.add_parser("guard", help="refuse snapshot growth against the base")
    guard_parser.add_argument("--base", help="git ref to compare with")
    args = parser.parse_args(argv)
    if args.command == "check":
        return check(args.files, args.snapshot)
    if args.command == "score":
        return score(args.files, args.snapshot)
    return guard(args.base, args.snapshot)


if __name__ == "__main__":
    sys.exit(main())

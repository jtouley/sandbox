# Complexity gate

A cognitive-complexity ceiling for Python repos, built to stop AI-written sprawl before it reaches a PR, plus
the refactor loop that answers it. Built on [complexipy](https://github.com/rohaquinlop/complexipy), a fast,
Rust-based implementation of SonarSource's
[Cognitive Complexity](https://www.sonarsource.com/docs/CognitiveComplexity.pdf).

Coding agents pass unit tests and still leave sprawl behind: defensive nesting, helpers called once, an
abstraction for every case they thought of. Cognitive complexity scores what a reader has to hold in their head:
each branch, each loop, and each level of nesting inside them. A hard per-function ceiling in CI is an objective
circuit breaker. The agent has to refactor its own sprawl, because a passing test run is no longer enough.

## What's here

| File | What it does |
|---|---|
| `install.sh` | Puts the gate into a uv + pre-commit repo; running it again changes nothing already there |
| `complexity_gate.py` | `check`: the hook (complexipy against the snapshot). `guard`: the snapshot didn't grow against the base. `score`: every function's score, without touching the snapshot |
| `skill/complexity-refactor/SKILL.md` | The Claude Code skill: three refactors at low, medium and high effort, one pruned synthesis, gated |
| `test_complexity_gate.py` | Tests for the script, against real git repositories |

## How the gate works

1. **A limit per function**: `max-complexity-allowed` in `[tool.complexipy]`, 15 by default (SonarQube's).
2. **A baseline that only shrinks**: `complexipy-snapshot.json` records every function already over the limit
   on the day the gate goes in. complexipy fails a function over the limit that isn't recorded, and a recorded
   one whose score rose. A legacy function can't get worse, and a new one can't arrive over the limit. Moving or
   renaming a recorded function makes it a new one, so code that gets touched gets refactored.
3. **Ratchet down**: when a recorded function improves, complexipy lowers or drops its entry. That changes a
   tracked file, so pre-commit fails the run until the smaller snapshot is committed, in CI too.
4. **No regrowth**: `complexity_gate.py guard` compares the snapshot with the base branch (the PR's base in
   GitHub Actions, otherwise the merge base with `origin/main`) and fails if any entry was added or any score
   rose. That closes the one gap: regenerating the snapshot with `--snapshot-create`.

Both hooks are local `language: system` hooks run with `uv run`, so the repo's lock file pins complexipy.
Any CI that runs `pre-commit run --all-files` runs the gate with nothing else to set up. A full run takes about
2 seconds on a 100k-line repo.

## Install into a repo

```bash
tools/complexity_gate/install.sh ../my-repo            # limit 15
tools/complexity_gate/install.sh ../my-repo 15 'eval/sealed/**' 'tests/fixtures/**'   # extra excludes
```

It needs `pyproject.toml` and `.pre-commit-config.yaml` in the repo, with `repos:` as the config's last top-level
key. It adds:

- `complexipy==9.0.0` to the dev group;
- `[tool.complexipy]` in `pyproject.toml`;
- `scripts/complexity_gate.py`;
- the two hooks;
- `.claude/skills/complexity-refactor/`;
- `complexipy-snapshot.json`.

Commit them together. Check the repo's own rules before you push: a `.gitignore` that keeps skills out, docs that
list the hooks, or a changelog.

## The refactor loop

When the gate fails a function, the skill runs three refactors in parallel, each in its own git worktree, and
each differing only in reasoning effort:

- **Low effort** writes the flattest, most direct code, and can drop edge cases.
- **High effort** keeps every edge case, and tends to add indirection.
- **The synthesis** takes the high run's edge-case handling and fits it into the low run's structure.

The trap is *additive merging*, where the synthesis keeps the abstractions from all three runs. So the synthesis
prompt optimizes for the lowest **total** score (the function plus its new helpers), keeps the high run's edge
cases, and starts from the flattest passing candidate. A helper from another run comes in only if it lowers the
total. The gate then accepts the synthesis only if it is under the limit, the tests pass, and its total is no
worse than the best candidate's. Otherwise it goes back for another round, up to three, and after that the best
candidate wins. The total matters because splitting a 40 into four 10s passes a per-function limit and spares
the reader nothing.

## What it caught

Measured on two repos on 21 Dec 2026, at a limit of 15.

| | coffee-data-tracker | health-data-registry |
|---|---|---|
| Python | 276 files, 105k lines | 414 files, 162k lines |
| Functions recorded over the limit | 170 | 257 |
| `check`, cold / warm cache | 1.7 s / 235 ms | ~2 s / 266 ms |
| Recent merged commits it would have blocked | 53 of 94 that touched Python | 42 of 83 |

The worst functions: `app/main.py:create_app` at 438 (its routes are nested functions, and they count toward
it) and `tools.py:suggest_datasets` at 209. Among the blocks the replay found:

- coffee's `admin/main.py:create_app` arrived at 125 and went to 233 in a later commit the same day;
- health's `revisions.py:_pairs` arrived new at 91;
- health's `tools.py:get_aligned_with_gbd` went from 98 to 156.

The loop, with Haiku subagents for all four runs, on three functions in each repo:

| function | before | low / medium / high total | synthesis total |
|---|---|---|---|
| coffee `chain.require` | 20 | 16 / 15 / 17 | 15 |
| coffee `PlatformLimiter.record` | 30 | 25 / 25 / 25 | 21 |
| coffee `bag_weight.product_grams` | 62 | 51 / 54 / 56 | 47 |
| health `revisions.summary` | 23 | 9 / 9 / 10 | 9 |
| health `html_table._header` | 27 | 18 / 18 / 15 | 10 |
| health `https_file._table` | 44 | 31 / 33 / 33 | 27 |

- Every candidate passed its tests, lint, and mypy.
- The synthesis never lost to its inputs, and it always kept fewer helpers than the run it started from.
- The low/high split showed up less than expected. The candidates mostly converged, and on `_header` the
  high-effort run had the leanest structure.

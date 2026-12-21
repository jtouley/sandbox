---
name: complexity-refactor
description: Bring a Python function under the cognitive-complexity gate (complexipy) by running three refactors at low, medium and high reasoning effort and synthesizing one that has the lowest score and keeps the high-effort run's edge cases. Use when the complexipy hook or CI fails a function, or when asked to refactor a function the gate flags.
---

# Complexity refactor: three efforts, one synthesis, gated

The gate (`complexipy` in pre-commit and CI, limit in `[tool.complexipy] max-complexity-allowed`) fails a
function that is new and over the limit, or recorded in `complexipy-snapshot.json` and got worse. This skill is
the loop that answers it. Each effort level tends to fail in its own way:

- **Low effort** writes the most direct code: flat and readable, but it can drop edge cases.
- **High effort** keeps every edge case, but tends to add indirection: helpers called once, strategy objects,
  config dataclasses, defensive nesting.
- **Synthesis** keeps the high run's edge-case handling and fits it into the low run's flat structure. Its usual
  failure is **additive merging**, where it keeps the abstractions from all three runs. The rules in step 4 are
  there to stop that.

## Inputs

- The targets: `path::function` for each one the gate fails. Get them from `uv run complexipy <file>`, which marks
  them FAILED and prints `Snapshot watermark: ...` lines.
- The limit: `max-complexity-allowed` from `pyproject.toml`.
- The model for the subagents: `haiku` unless the user names another. The three candidates differ only in
  effort (`low`, `medium`, `high`); the synthesis runs at `medium`.

## 1. Pin down the behaviour

Find the tests that exercise the target: grep `tests/` for the function name and its module, then run them and
record that they pass. If none exercise it, a first subagent writes characterization tests against the code as
it stands now. They must pass before any refactor starts, and they are committed with the refactor. A refactor
with no tests on it is not checked by this loop. Say so, and stop.

## 2. Three candidates, in parallel, each in its own worktree

```bash
for e in low medium high; do git worktree add -q "../$(basename "$PWD")-cc-$e" HEAD; done
```

Then (`uv sync --frozen -q` in each worktree first) send one Agent call per effort, all three in the same message,
with `model` set to the subagent model and `effort` set to the level. Every one gets the same prompt:

> In `<worktree>`, refactor `<path>::<function>` so its cognitive complexity (complexipy) is at most `<limit>`,
> without changing its behaviour or signature. You may add helper functions in the same module; each must also
> be at most `<limit>`. Don't edit tests, `complexipy-snapshot.json`, or lint configuration, and add no `noqa`,
> `type: ignore` or complexity-ignore comments. Run `uv run python scripts/complexity_gate.py score <path>`
> and `<test command>`. Reply with the score of the function and of each helper you added, the test result,
> and nothing else. Leave the change uncommitted.

## 3. Score them yourself

Don't take a subagent's reported numbers. In each worktree, run `uv run python scripts/complexity_gate.py score
<path>` (every function's score, over-limit ones marked; unlike a bare `complexipy` run it leaves the snapshot
alone). Compare its list with the same command on the unchanged file to find the new helpers. Run the tests, and
fill in this table:

| run | target | worst helper | total (target + new helpers) | new helpers | new classes | tests |
|-----|--------|--------------|------------------------------|-------------|-------------|-------|

**Total** is the real measure. Splitting a 40 into four 10s passes a per-function limit and leaves the reader
just as much to hold in their head. A candidate **passes** when every function it touches is at most the limit
and the tests pass.

## 4. Synthesize, with pruning rules

Create a fourth worktree and send one Agent call (the subagent model, `effort: medium`) with the three diffs,
the table, and this prompt:

> Write one version of `<function>` in `<worktree>` from these three candidates.
> Objective: the lowest **total** cognitive complexity (the function plus any helpers you keep), with every
> function at most `<limit>`.
> Constraint: keep every edge-case behaviour the high-effort candidate handles: each guard, empty or None input,
> error path and boundary. The tests must pass.
> Pruning rules:
> - Start from the structure of the candidate with the lowest passing total, or the low-effort one if none passed.
> - Bring in a helper, class, or parameter from another candidate only if it lowers the total. If it doesn't,
>   inline it.
> - Add no new classes, protocols, registries, or config objects. Delete any helper called only once that just
>   renames an expression.
> - Keep no more helpers than the candidate you started from, unless each extra one lowers the total.
> Run `scripts/complexity_gate.py score <path>` and the tests, then reply with the scores and the test result.

## 5. The gate, and the loop

Score the synthesis exactly as in step 3. It is accepted when:

1. it passes (every function at most the limit, tests green), and
2. its total is at most the lowest passing candidate's total, so the synthesis never comes out worse than the
   runs it was built from.

If it isn't accepted, send the failing condition and the numbers back to the same synthesis agent (SendMessage)
for another round, up to **3 rounds**. After that, take the lowest-total passing candidate. If no candidate
passes, stop and report the table: the function needs a person, or tests that pin it down better.

## 6. Land it

Apply the accepted diff to the branch, then:

- run `uv run python scripts/complexity_gate.py check <path>`, which drops the function from the snapshot (or
  lowers its score);
- run the repo's own checks: its hooks, the tests, and the type checker;
- commit the refactor together with the updated snapshot. Never regenerate the snapshot with `--snapshot-create`:
  that is how a baseline grows, and `snapshot_guard` refuses it in CI;
- remove the worktrees: `git worktree remove --force ../<repo>-cc-<e>`.

Report the table for each target, which run won, the synthesis round count, and the before/after scores.

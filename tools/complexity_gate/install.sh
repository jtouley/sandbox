#!/usr/bin/env bash
# Install the cognitive-complexity gate into a uv-managed Python repo that runs pre-commit in CI.
#
#   tools/complexity_gate/install.sh <repo> [limit] [exclude-glob ...]
#
#   limit         max cognitive complexity per function (default 15, SonarQube's default)
#   exclude-glob  paths complexipy skips, e.g. 'eval/sealed/**' (always adds '.venv/**')
#
# It adds complexipy to the dev group (pinned), a [tool.complexipy] table, scripts/complexity_gate.py, two local
# pre-commit hooks that run it, and the refactor skill (.claude/skills/), then records
# today's over-limit functions as the baseline (complexipy-snapshot.json). Running it again changes nothing that
# is already there, except that it records the baseline again only if there isn't one yet.
set -euo pipefail

COMPLEXIPY_VERSION="9.0.0"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="${1:?usage: install.sh <repo> [limit] [exclude-glob ...]}"
limit="${2:-15}"
shift $(( $# >= 2 ? 2 : 1 ))
cd "$repo"

for f in pyproject.toml .pre-commit-config.yaml; do
  [ -f "$f" ] || { echo "install.sh: $repo has no $f; the gate needs both" >&2; exit 2; }
done

# 1. complexipy, pinned, in the project's dev environment (the hooks run it with `uv run`).
if ! grep -q '"complexipy' pyproject.toml; then
  uv add --quiet --dev "complexipy==${COMPLEXIPY_VERSION}"
fi

# 2. Configuration.
if ! grep -q '^\[tool.complexipy\]' pyproject.toml; then
  excludes='".venv/**"'
  for glob in "$@"; do excludes+=", \"${glob}\""; done
  cat >> pyproject.toml <<EOF

# Cognitive complexity gate (complexipy). Functions over the limit when the gate arrived are recorded in
# complexipy-snapshot.json and may not get worse; new ones may not cross it. The snapshot only shrinks: improving
# a function lowers or drops its entry, and scripts/complexity_gate.py guard refuses growth against the base.
# .claude/skills/complexity-refactor is the loop for bringing a function under the limit.
[tool.complexipy]
paths = ["."]
max-complexity-allowed = ${limit}
exclude = [${excludes}]
EOF
fi

# 3. The script both hooks run.
mkdir -p scripts
cp "$here/complexity_gate.py" scripts/complexity_gate.py && chmod +x scripts/complexity_gate.py

# 4. Hooks. Appended as the last entries under `repos:`, which must be the file's last top-level key.
if ! grep -q 'id: complexipy$' .pre-commit-config.yaml; then
  last_key="$(grep -E '^[A-Za-z_]+:' .pre-commit-config.yaml | tail -1 | cut -d: -f1)"
  if [ "$last_key" != "repos" ]; then
    echo "install.sh: 'repos:' isn't the last top-level key of .pre-commit-config.yaml; add the hooks from" >&2
    echo "  $here/README.md by hand, then run this again" >&2
    exit 2
  fi
  cat >> .pre-commit-config.yaml <<'EOF'

  # Cognitive complexity gate ([tool.complexipy] in pyproject.toml). complexipy fails a new function over the
  # limit and a recorded one that got worse, and rewrites complexipy-snapshot.json when one improves, which fails
  # the run until the smaller snapshot is committed (in CI too). The guard refuses a snapshot that grew.
  - repo: local
    hooks:
      - id: complexipy
        name: cognitive complexity (complexipy; complexipy-snapshot.json only shrinks)
        entry: uv run --frozen python scripts/complexity_gate.py check
        language: system
        types: [python]
        stages: [pre-commit]
        require_serial: true  # one process at a time writes the snapshot
      - id: complexity-snapshot-guard
        name: complexity snapshot didn't grow against the base branch
        entry: python3 scripts/complexity_gate.py guard
        language: system
        files: ^complexipy-snapshot\.json$
        stages: [pre-commit]
        pass_filenames: false
EOF
fi

# 5. The refactor loop, as a Claude Code skill.
mkdir -p .claude/skills/complexity-refactor
cp "$here/skill/complexity-refactor/SKILL.md" .claude/skills/complexity-refactor/SKILL.md

# 6. The baseline: every function over the limit today.
if [ ! -f complexipy-snapshot.json ]; then
  uv run --frozen complexipy --snapshot-create -q >/dev/null || true
  echo >> complexipy-snapshot.json
fi
recorded="$(python3 -c 'import json; print(sum(len(e["functions"]) for e in json.load(open("complexipy-snapshot.json"))))')"
echo "complexity gate installed in $repo: limit ${limit}, ${recorded} functions recorded over it in complexipy-snapshot.json"

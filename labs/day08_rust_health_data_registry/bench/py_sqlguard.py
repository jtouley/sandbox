"""Run the ORIGINAL Python guard_sql on queries and print one JSON verdict per line.

Usage (from the original checkout, so its package and tests import):
    # the test-suite cases, with the test's name
    uv run --frozen python <this file> cases <out.json>
    # {"sql": ...} per line -> verdict per line
    uv run --frozen python <this file> verdicts <in.jsonl>

The harness tables and joins are the fuzz harness's (fuzz/fuzz_sql_guard.py); no engine runs,
nothing is fetched."""

from __future__ import annotations

import inspect
import json
import sys
import time

from health_data_registry.sql_guard import SqlRefused, guard_sql

TABLES = {
    "deaths": frozenset({"state", "year", "cause", "deaths"}),
    "pop": frozenset({"state", "year", "population"}),
    "vax": frozenset({"state", "year", "rate"}),
}
JOINS = frozenset({frozenset({"deaths", "pop"})})


def verdict(sql: str, max_rows: int | None) -> dict:
    try:
        q = guard_sql(sql, allowed_tables=TABLES, declared_joins=JOINS, max_rows=max_rows)
        return {"accepted": True, "code": None, "limit": q.limit, "tables": sorted(q.tables)}
    except SqlRefused as e:
        return {"accepted": False, "code": e.code, "limit": None, "tables": []}
    except Exception as e:  # noqa: BLE001 - a crash is a finding, reported as such
        return {"accepted": False, "code": f"crash:{type(e).__name__}", "limit": None, "tables": []}


def test_cases() -> list[dict]:
    """Every string a guard-only parametrized test of tests/test_sql_guard.py feeds the guard."""
    sys.path.insert(0, ".")
    import tests.test_sql_guard as t

    out = []
    for name, fn in inspect.getmembers(t, inspect.isfunction):
        if not name.startswith("test_guard") or "con" in inspect.signature(fn).parameters:
            continue
        for mark in getattr(fn, "pytestmark", []):
            if mark.name != "parametrize":
                continue
            names = [
                n.strip()
                for n in (
                    mark.args[0].split(",") if isinstance(mark.args[0], str) else mark.args[0]
                )
            ]
            if names[0] != "sql":
                continue
            for value in mark.args[1]:
                sql = value if len(names) == 1 else value[0]
                if hasattr(sql, "values"):  # pytest.param
                    sql = sql.values[0]
                out.append({"test": name, "sql": sql, **verdict(sql, 5000)})
    return out


def main() -> None:
    mode, path = sys.argv[1], sys.argv[2]
    max_rows = int(sys.argv[3]) if len(sys.argv) > 3 else 100
    if mode == "cases":
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(test_cases(), fh, indent=1)
            fh.write("\n")
        return
    rows = [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]
    start = time.perf_counter()
    results = [{"sql": r["sql"], **verdict(r["sql"], max_rows)} for r in rows]
    elapsed = time.perf_counter() - start
    for r in results:
        print(json.dumps(r))
    print(json.dumps({"_elapsed_s": elapsed, "_n": len(rows)}), file=sys.stderr)


if __name__ == "__main__":
    main()

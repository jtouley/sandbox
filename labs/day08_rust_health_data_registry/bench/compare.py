"""Compare the original's answers with the port's, line by line, and print the counts and every
mismatch.

    python3 compare.py stats <python.jsonl> <rust.jsonl>   # floats to 1e-9 relative, 1e-12 absolute
    python3 compare.py guard <python.jsonl> <rust.jsonl>   # accepted, code, limit and tables
    python3 compare.py fetch <python.jsonl> <rust.jsonl>   # URL and address verdicts

For the guard, a mismatch is a different verdict (one side runs a query the other refuses) or, on an
accepted query, a different limit or table list; every one is listed. Where both refuse with
different codes, the pairs are counted and one example of each is shown: the query is refused either
way, only the reason's label differs.

Standard library only; it reads two files and writes nothing.
"""

import json
import math
import sys

# Codes the port reports differently because sqlparser has no grammar for the construct (the guard
# refuses both ways: parse_error in Rust where Python says bad_limit or forbidden_construct).
KNOWN = {("bad_limit", "parse_error"), ("forbidden_construct", "parse_error")}


def load(path):
    return [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]


def close(a, b, rel=1e-9, abs_=1e-12):
    if math.isnan(a) and math.isnan(b):
        return True
    if math.isinf(a) or math.isinf(b):
        return a == b
    return abs(a - b) <= max(rel * max(abs(a), abs(b)), abs_)


def main():  # noqa: PLR0912 - one branch per mode and field
    mode, py, rs = sys.argv[1], load(sys.argv[2]), load(sys.argv[3])
    assert len(py) == len(rs), f"{len(py)} answers against {len(rs)}"
    bad, known, worst, codes = [], 0, 0.0, {}
    for i, (p, r) in enumerate(zip(py, rs, strict=False)):
        if mode == "stats":
            if ("error" in p) != ("error" in r):
                bad.append((i, p, r))
                continue
            if "error" in p:
                continue
            ok = (
                len(p["out"]) == len(r["out"])
                and all(close(a, b) for a, b in zip(p["out"], r["out"], strict=False))
                and p["text"] == r["text"]
            )
            for a, b in zip(p["out"], r["out"], strict=False):
                if a != b and max(abs(a), abs(b)) > 0:
                    worst = max(worst, abs(a - b) / max(abs(a), abs(b)))
            if not ok:
                bad.append((i, p, r))
        elif mode == "guard":
            if p["accepted"] != r["accepted"] or (
                p["accepted"] and (p["limit"], p["tables"]) != (r["limit"], r["tables"])
            ):
                bad.append((i, p, r))
            elif not p["accepted"] and p["code"] != r["code"]:
                key = (p["code"], r["code"])
                known += key in KNOWN
                codes.setdefault(key, [0, p["sql"]])[0] += 1
        elif p != r:
            bad.append((i, p, r))
    summary = {"mode": mode, "n": len(py), "mismatches": len(bad), "max_relative_difference": worst}
    if mode == "guard":
        summary |= {
            "rust_runs_python_refuses": sum(r["accepted"] for _, _, r in bad),
            "rust_refuses_python_runs": sum(p["accepted"] for _, p, _ in bad),
            "both_refuse_other_code": sum(n for n, _ in codes.values()),
            "of_which_known": known,
        }
    print(json.dumps(summary))
    for (pc, rc), (n, sql) in sorted(codes.items(), key=lambda kv: -kv[1][0]):
        print(f"  both refuse, python {pc} / rust {rc}: {n}, e.g. {json.dumps(sql)[:120]}")
    for i, p, r in bad:
        print(f"  #{i}: python={json.dumps(p)[:300]}\n        rust  ={json.dumps(r)[:300]}")


if __name__ == "__main__":
    main()

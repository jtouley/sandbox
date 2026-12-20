"""Deterministic stats calls, and the ORIGINAL Python's answers to them, for the Rust parity check.

    # write the calls (seeded; no data involved)
    uv run --frozen python <this file> calls <out.jsonl>
    # answer each call with stats.py, one JSON line each
    uv run --frozen python <this file> run <calls.jsonl>

Each answer is {"fn", "out": [floats...], "text": [...]} or {"fn", "error": "StatsError"}; the Rust
side (`hdr stats --jsonl`) prints the same shape, and bench/compare.py compares the floats to 1e-9
(relative)."""

from __future__ import annotations

import dataclasses
import datetime as dt
import json
import random
import sys
import time

from health_data_registry import stats


def calls(n: int = 400) -> list[dict]:
    rng = random.Random(20261220)
    out: list[dict] = []
    for count in [0, 1, 2, 5, 9, 21, 57, 100, 1000, 25_000]:
        for level in (0.9, 0.95, 0.99):
            out.append({"fn": "poisson_exact_ci", "args": [count, level]})
    for _ in range(n):
        a, b = rng.randint(0, 400), rng.randint(0, 400)
        pa, pb = rng.uniform(1e4, 5e6), rng.uniform(1e4, 5e6)
        out.append({"fn": "crude_rate", "args": [a, pa, 100_000.0, 0.95]})
        out.append({"fn": "rate_ratio", "args": [a, pa, b, pb, 0.95]})
        out.append({"fn": "rate_ratio_exact", "args": [a, pa, b, pb, 0.95]})
        out.append({"fn": "rate_difference", "args": [a, pa, b, pb, 100_000.0, 0.95]})
        x = rng.randint(0, 60)
        out.append({"fn": "binomial_exact_ci", "args": [x, x + rng.randint(0, 200), 0.95]})
        out.append({"fn": "normal_quantile", "args": [rng.uniform(1e-6, 1 - 1e-6)]})
        out.append(
            {"fn": "chi2_quantile", "args": [rng.uniform(0.001, 0.999), rng.uniform(0.5, 300)]}
        )
        out.append({"fn": "t_quantile", "args": [rng.uniform(0.001, 0.999), rng.uniform(1, 120)]})
        out.append({"fn": "gamma_cdf", "args": [rng.uniform(0, 80), rng.uniform(0.2, 60)]})
        out.append(
            {
                "fn": "beta_inc",
                "args": [rng.uniform(0.2, 40), rng.uniform(0.2, 40), rng.uniform(0, 1)],
            }
        )
    for _ in range(n // 4):
        k = rng.randint(3, 12)
        years = [2010.0 + i for i in range(k)]
        counts = [float(rng.randint(0, 500)) for _ in years]
        pops = [rng.uniform(1e5, 1e7) for _ in years]
        out.append({"fn": "poisson_trend", "args": [years, counts, pops, 0.95]})
        out.append({"fn": "poisson_trend", "args": [years, counts, None, 0.95]})
        vals = [rng.uniform(0.5, 50) for _ in years]
        out.append(
            {"fn": "least_squares_trend", "args": [years, vals, rng.random() < 0.5, None, 0.95]}
        )
        ivs = [[v * 0.8, v * 1.25] for v in vals]
        out.append({"fn": "least_squares_trend", "args": [years, vals, True, ivs, 0.95]})
        groups = rng.randint(2, 11)
        out.append(
            {
                "fn": "direct_standardize",
                "args": [
                    [rng.randint(0, 300) for _ in range(groups)],
                    [rng.uniform(1e4, 1e6) for _ in range(groups)],
                    [rng.uniform(1, 100) for _ in range(groups)],
                    100_000.0,
                    0.95,
                ],
            }
        )
        out.append(
            {
                "fn": "historical_limits",
                "args": [
                    float(rng.randint(0, 200)),
                    [float(rng.randint(0, 200)) for _ in range(rng.randint(2, 15))],
                ],
            }
        )
        a, b = rng.uniform(1, 100), rng.uniform(1, 100)
        out.append(
            {
                "fn": "ratio_of_estimates",
                "args": [a, [a * 0.7, a * 1.4], b, [b * 0.8, b * 1.3], 0.95],
            }
        )
        out.append(
            {
                "fn": "difference_of_estimates",
                "args": [a, [a * 0.7, a * 1.4], b, [b * 0.8, b * 1.3], 0.95],
            }
        )
    day = dt.date(1990, 1, 1)
    for i in range(0, 15000, 7):
        d = day + dt.timedelta(days=i + rng.randint(0, 6))
        out.append({"fn": "mmwr_week", "args": [d.year, d.month, d.day]})
    out.append({"fn": "crude_rate", "args": [5, 0.0, 100_000.0, 0.95]})  # refused: no population
    out.append(
        {"fn": "poisson_trend", "args": [[2020.0, 2021.0], [1.0, 2.0], None, 0.95]}
    )  # refused: too short
    return out


def flat(v) -> tuple[list[float], list[str]]:
    if dataclasses.is_dataclass(v):
        nums = [
            x
            for x in dataclasses.astuple(v)
            if isinstance(x, int | float) and not isinstance(x, bool)
        ]
        text = [x for x in dataclasses.astuple(v) if isinstance(x, str)]
        bools = [float(x) for x in dataclasses.astuple(v) if isinstance(x, bool)]
        return [float(x) for x in nums] + bools, text
    if isinstance(v, tuple | list):
        return [float(x) for x in v], []
    return [float(v)], []


def run(call: dict) -> dict:
    fn, args = call["fn"], list(call["args"])
    try:
        if fn == "mmwr_week":
            v = stats.mmwr_week(dt.date(*args))
        elif fn == "least_squares_trend":
            t, vals, log, ivs, level = args
            v = stats.least_squares_trend(
                t,
                vals,
                log_scale=log,
                intervals=[tuple(x) for x in ivs] if ivs else None,
                level=level,
            )
        elif fn in ("ratio_of_estimates", "difference_of_estimates"):
            a, ai, b, bi, level = args
            v = getattr(stats, fn)(a, tuple(ai), b, tuple(bi), level)
        else:
            v = getattr(stats, fn)(*args)
    except stats.StatsError:
        return {"fn": fn, "error": "StatsError"}
    nums, text = flat(v)
    return {"fn": fn, "out": nums, "text": text}


def main() -> None:
    mode, path = sys.argv[1], sys.argv[2]
    if mode == "calls":
        with open(path, "w", encoding="utf-8") as fh:
            for c in calls():
                fh.write(json.dumps(c) + "\n")
        return
    rows = [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]
    start = time.perf_counter()
    results = [run(r) for r in rows]
    elapsed = time.perf_counter() - start
    for r in results:
        print(json.dumps(r))
    print(json.dumps({"_elapsed_s": elapsed, "_n": len(rows)}), file=sys.stderr)


if __name__ == "__main__":
    main()

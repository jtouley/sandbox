"""Time the original's guard and stats functions on the same inputs as the Rust criterion benches.

    uv run --frozen python py_micro.py      # in the original's checkout

Prints one {"name", "us_per_call"} line per function: the best of 5 timeit repeats, each long enough
for ~0.2 s. Run it from a directory outside the original's tests so only the package is imported."""

import json
import timeit

from health_data_registry import stats
from health_data_registry.sql_guard import guard_sql

TABLES = {
    "deaths": frozenset({"state", "year", "cause", "deaths"}),
    "pop": frozenset({"state", "year", "population"}),
    "vax": frozenset({"state", "year", "rate"}),
}
JOINS = frozenset({frozenset({"deaths", "pop"})})
SIMPLE = "SELECT state, sum(deaths) AS n FROM deaths GROUP BY state ORDER BY n DESC LIMIT 10"
CTE = (
    "WITH t AS (SELECT state, year FROM pop) SELECT t.state, count(*) FROM t JOIN deaths d "
    "ON d.state = t.state AND d.year = t.year GROUP BY ALL"
)
REFUSED = "SELECT d.state FROM deaths d, vax v WHERE d.state = v.state"
W11 = [w for _, _, w in stats.US2000_STD_11]
C11 = [3, 1, 4, 10, 20, 31, 45, 52, 60, 70, 40]
P11 = [1.2e4, 5e4, 1.3e5, 1.4e5, 1.4e5, 1.6e5, 1.3e5, 9e4, 6e4, 4e4, 1.5e4]


def guard(sql):
    try:
        guard_sql(sql, allowed_tables=TABLES, declared_joins=JOINS, max_rows=100)
    except Exception:  # noqa: BLE001 - the refused case is timed too
        pass


CASES = {
    "guard: group by": lambda: guard(SIMPLE),
    "guard: cte join": lambda: guard(CTE),
    "guard: undeclared join (refused)": lambda: guard(REFUSED),
    "poisson_exact_ci(21)": lambda: stats.poisson_exact_ci(21, 0.95),
    "poisson_exact_ci(5000)": lambda: stats.poisson_exact_ci(5000, 0.95),
    "poisson_trend(6 points)": lambda: stats.poisson_trend(
        [2015, 2016, 2017, 2018, 2019, 2020], [40, 44, 47, 55, 58, 61], None, 0.95
    ),
    "direct_standardize(11 groups)": lambda: stats.direct_standardize(C11, P11, W11, 1e5, 0.95),
    "rate_ratio_exact(3,12)": lambda: stats.rate_ratio_exact(3, 4e4, 12, 1e5, 0.95),
}

for name, fn in CASES.items():
    t = timeit.Timer(fn)
    n, _ = t.autorange()
    best = min(t.repeat(5, n)) / n
    print(json.dumps({"name": name, "us_per_call": round(best * 1e6, 2)}))

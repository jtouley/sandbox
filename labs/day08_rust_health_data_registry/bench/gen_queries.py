"""Write a deterministic set of SQL queries for the guard parity check, one {"sql": ...} per line.

    python3 gen_queries.py <corpus dir> <python_cases.json> <out.jsonl> [n]

The set: every fuzz-corpus file, every test-suite case, then n queries generated from a small
grammar over the fuzz harness's tables (deaths, pop, vax), half of them made from shapes the guard
should accept and half mutated into ones it should refuse. Standard library only; seeded, so every
run writes the same file."""

import json
import random
import sys
from pathlib import Path

TABLES = {
    "deaths": ["state", "year", "cause", "deaths"],
    "pop": ["state", "year", "population"],
    "vax": ["state", "year", "rate"],
}
FUNCS = [
    "sum",
    "count",
    "min",
    "max",
    "avg",
    "lower",
    "upper",
    "round",
    "coalesce",
    "length",
    "abs",
]
BAD_FUNCS = [
    "read_csv",
    "pg_sleep",
    "load_extension",
    "repeat",
    "range",
    "generate_series",
    "glob",
    "getenv",
    "levenshtein",
    "lpad",
]
OPS = ["=", "<>", "<", ">", "<=", ">="]
SOURCES = ["secrets", "information_schema.tables", "main.deaths", "read_csv('x')"]
BAD = [
    "; DROP TABLE deaths",
    " UNION SELECT * FROM secrets",
    " INTO OUTFILE 'x'",
    " -- comment",
    "/* c */",
    " FOR UPDATE",
    " LIMIT -1",
    " LIMIT 99999999",
    " OFFSET 5",
    " LIMIT 10 PERCENT",
    " WHERE 1=1 OR",
    "'",
]


def lit(rng):
    return rng.choice(
        [
            str(rng.randint(1990, 2030)),
            "'Michigan'",
            "'MI'",
            "NULL",
            str(rng.randint(0, 1000)),
            "'a''b'",
        ]
    )


def col(rng, t, qual=False):
    c = rng.choice(TABLES[t])
    return f"{t}.{c}" if qual else c


def pred(rng, t, qual=False, depth=0):
    r = rng.random()
    if depth < 2 and r < 0.3:
        left, op = pred(rng, t, qual, depth + 1), rng.choice(["AND", "OR"])
        return f"({left} {op} {pred(rng, t, qual, depth + 1)})"
    if r < 0.4:
        return f"{col(rng, t, qual)} IS {'NOT ' if rng.random() < 0.5 else ''}NULL"
    if r < 0.5:
        return f"{col(rng, t, qual)} IN ({', '.join(lit(rng) for _ in range(rng.randint(1, 4)))})"
    if r < 0.55:
        return f"{col(rng, t, qual)} BETWEEN {lit(rng)} AND {lit(rng)}"
    if r < 0.6:
        return f"NOT {col(rng, t, qual)} {rng.choice(OPS)} {lit(rng)}"
    return f"{col(rng, t, qual)} {rng.choice(OPS)} {lit(rng)}"


def select(rng):  # noqa: PLR0911 - one return per query shape
    t = rng.choice(list(TABLES))
    shape = rng.random()
    if shape < 0.15:
        a, b = "deaths", "pop"
        if rng.random() < 0.3:
            b = "vax"  # an undeclared join
        return (
            f"SELECT {a}.state, {a}.deaths, {b}.{TABLES[b][-1]} AS x FROM {a} JOIN {b} "
            f"ON {a}.state = {b}.state AND {a}.year = {b}.year WHERE {pred(rng, a, True)}"
        )
    if shape < 0.3:
        g = col(rng, t)
        f = rng.choice(["sum", "count", "min", "max", "avg"])
        return (
            f"SELECT {g}, {f}({col(rng, t)}) AS v FROM {t} GROUP BY {g} "
            f"ORDER BY v DESC LIMIT {rng.randint(1, 200)}"
        )
    if shape < 0.4:
        return f"WITH x AS (SELECT * FROM {t} WHERE {pred(rng, t)}) SELECT * FROM x"
    if shape < 0.5:
        return (
            f"SELECT * FROM {t} WHERE {col(rng, t)} IN "
            f"(SELECT {col(rng, t)} FROM {t} WHERE {pred(rng, t)})"
        )
    if shape < 0.6:
        return (
            f"SELECT {col(rng, t)}, row_number() OVER "
            f"(PARTITION BY {col(rng, t)} ORDER BY {col(rng, t)}) AS rn FROM {t}"
        )
    if shape < 0.7:
        return f"SELECT {rng.choice(FUNCS)}({col(rng, t)}) AS v FROM {t}"
    cols = ", ".join(sorted({col(rng, t) for _ in range(rng.randint(1, 4))}))
    tail = rng.choice(["", f" ORDER BY {col(rng, t)}", f" LIMIT {rng.randint(0, 6000)}"])
    return f"SELECT {cols} FROM {t} WHERE {pred(rng, t)}{tail}"


def mutate(rng, sql):  # noqa: PLR0911 - one return per mutation
    r = rng.random()
    if r < 0.25:
        return sql + rng.choice(BAD)
    if r < 0.4:
        return sql.replace(
            "FROM ",
            f"FROM {rng.choice(SOURCES)}, ",
            1,
        )
    if r < 0.55:
        return sql.replace("SELECT ", f"SELECT {rng.choice(BAD_FUNCS)}(state) AS z, ", 1)
    if r < 0.65:
        return sql.replace(
            "SELECT",
            rng.choice(["DELETE", "INSERT INTO deaths", "COPY", "PRAGMA", "ATTACH", "INSTALL"]),
            1,
        )
    if r < 0.75:
        return sql.replace(" AS ", " ", 1)
    if r < 0.85:
        return sql.replace("state", "stat", 1)
    if r < 0.9:
        return "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT * FROM r"
    return sql[: rng.randint(0, len(sql))]


def main():
    corpus, cases, out = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
    n = int(sys.argv[4]) if len(sys.argv) > 4 else 3000
    rng = random.Random(20261220)
    rows = [
        p.read_text(encoding="utf-8", errors="replace")
        for p in sorted(corpus.iterdir())
        if p.is_file()
    ]
    rows += [c["sql"] for c in json.loads(cases.read_text(encoding="utf-8"))]
    for i in range(n):
        q = select(rng)
        rows.append(q if i % 2 == 0 else mutate(rng, q))
    with out.open("w", encoding="utf-8") as fh:
        for q in rows:
            fh.write(json.dumps({"sql": q}) + "\n")
    print(len(rows))


if __name__ == "__main__":
    main()

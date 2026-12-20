<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Day 08: health-data-registry's read path in Rust, served from Go](#day-08-health-data-registrys-read-path-in-rust-served-from-go)
  - [Build, test, run](#build-test-run)
  - [Architecture](#architecture)
  - [What was ported, module by module](#what-was-ported-module-by-module)
  - [Parity with the original](#parity-with-the-original)
  - [Rust vs Python here](#rust-vs-python-here)
    - [Measured](#measured)
    - [The bug classes the types rule out here](#the-bug-classes-the-types-rule-out-here)
    - [Where Python and dbt are still better](#where-python-and-dbt-are-still-better)
  - [Two choices](#two-choices)
  - [Layout](#layout)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Day 08: health-data-registry's read path in Rust, served from Go

A development port of the core of [health-data-registry](https://github.com/jtouley/health-data-registry), a
read-only MCP server that answers clinicians' questions about infectious disease from public CDC and Census data.
The question was simple: **where is Rust actually better than Python here, and where isn't it?** The port answers it
with measurements. Every number below was measured on the same 4-core machine against the original Python, run
from its own checkout with `uv run`.

It is a dev environment, not a replacement. It never touches Hugging Face or the cloud, its lakes are local and
gitignored, and it holds no data except the original's tiny synthetic fixtures.

## Build, test, run

You need Rust stable (built here with 1.97), Go 1.25 (with `GOTOOLCHAIN=auto`, an older `go` fetches it), and, for the
parity benches, a checkout of the original with `uv`.

```sh
make build                       # cargo build --release (hdr CLI, libhdr_ffi.a), then the Go server
make test ORIGINAL=<checkout>    # cargo test (incl. all 72 of the original's catalog files), then go test
make lint                        # cargo fmt --check, clippy -D warnings, gofmt, go vet
make bench ORIGINAL=<checkout>   # criterion + the original's timeit, then every parity run below
make serve                       # the MCP server on stdio, over a lake built from the synthetic fixtures
```

`JOBS` (default 2) caps cargo's parallel jobs. The CLI on its own:

```sh
hdr validate --root <checkout>                                # load and cross-check catalog, contracts, semantic
hdr guard-sql --jsonl queries.jsonl --max-rows 100            # the SQL guard's verdicts, one line per query
hdr refresh-from-fixture --root R --lake L --dataset ID --file records.ndjson
hdr series --root R --lake L --locations Michigan,Ohio "Candida auris, clinical"
hdr rate   --root R --lake L --year 2024 --locations Michigan "Candida auris, clinical"
hdr refresh --root R --lake L cdc_nndss_weekly --max-rows 5   # live: one public-domain Socrata source
```

The Go server runs on stdio by default. With `-http 127.0.0.1:8765` it serves read-only Streamable HTTP instead:
stateless, POST only, a 1 MiB body cap, server timeouts, and no request content in any log.

## Architecture

```mermaid
flowchart LR
    client["MCP client"] -->|stdio or Streamable HTTP| go["Go: hdr-mcp<br/>go-sdk v1.9.1<br/>6 read-only tools"]
    go -->|"cgo: JSON in, JSON out<br/>hdr_open / hdr_call / hdr_free"| ffi["hdr-ffi<br/>(staticlib, catch_unwind)"]
    ffi --> query["hdr-query<br/>get_series, get_rate,<br/>query_sql, provenance"]
    query --> registry["hdr-registry<br/>catalog, contracts,<br/>semantic models"]
    query --> sqlguard["hdr-sqlguard<br/>sqlparser-rs"]
    query --> stats["hdr-stats"]
    query --> parquet[("local lake<br/>Parquet + manifest")]
    cli["hdr CLI (clap)"] --> query
    cli --> store["hdr-store<br/>raw, snapshots, LATEST,<br/>fetch log, staging,<br/>fetch guard, robots"]
    store --> parquet
    store -->|"feature live: HTTPS only,<br/>robots.txt, 10 s pace,<br/>50-request cap"| cdc["data.cdc.gov"]
    registry --> sqlguard
```

## What was ported, module by module

| Python module | Rust crate | Ported | Not ported |
|---|---|---|---|
| `registry.py` (3,746 lines) | `hdr-registry` (2,237) | Strict loading of catalog entries and semantic models (`deny_unknown_fields` on every struct) and of ODCS contracts (a hand parser with the original's column checks). Most of `_cross_check`: hosts, licences, tiers, synonyms, `totalRows` predicates (through the SQL guard), dimensions, entities, measures, series, flags, label crosswalks, the notIncidence and incidenceCounterpart rules. Same pass/fail on all 72 of the original's files. | `caseStatusByCondition`, coverage, load metadata, owner decisions, go-live and contract history (ADR 0026), the conformed-dimension and adapter config-block schemas (kept as untyped YAML values) |
| `sql_guard.py` (1,560) | `hdr-sqlguard` (2,477) | The whole guard on sqlparser-rs 0.64: one SELECT, allowlisted functions, names, unbounded and slow functions, scopes and columns, declared joins, LIMIT injection and clamping, regenerated SQL. The 181 test-suite cases, the 12-file fuzz corpus, and a proptest. The `totalRows` predicate checker. | Nothing in the guard. sqlparser has no grammar for 4 constructs, which it refuses as `parse_error` (listed below) |
| `stats.py` (629) | `hdr-stats` (956) | Every function, with an exact (Neumaier) `fsum`, so results match to 1e-12 | |
| `store.py`, `staging.py`, `fetch.py`, `crawl.py`, `access.py`, `adapters/socrata.py` | `hdr-store` (2,108) | Raw objects by sha256, snapshot ids, manifest (every field, strict), LATEST, the fetch log byte for byte. The typed projection from staging.py. `validate_url` and `is_public_address`. CPython 3.13's robots.txt parser, exactly. Socrata paging and its method digest. A polite getter (`live` feature only). | The DuckDB file, the quality rules, `raw_records/`, every adapter but Socrata, the listing crawler, persisted pace and host locks, the government-host policy (the getter honours robots.txt on every host, which is stricter) |
| `query.py`, `tools.py`, `analysis.py` | `hdr-query` (1,527) | `get_series` (the running total read at its latest week, restatements beside it, flags kept), `get_rate` (Census denominator, exact Poisson interval), `list_sources`, `describe_dataset`, `get_provenance`, and a guarded single-table `query_sql`. Provenance on every answer (hard rule 8). A `-` or `U` is never turned into 0. | The other 13 tools, semantic-model metric compilation, CSV output, the place resolver beyond US aliases |
| `server.py`, `hosted.py` | Go: `go/` (259) | stdio and read-only Streamable HTTP, six tools, plain-words refusals, panics turned into refusals on both sides of the boundary | Prompts and helpers, the hourly counters, deadlines, hub releases |
| `cli.py` | `hdr-cli` (545) | `validate`, `guard-sql`, `guard-fetch`, `stats`, `refresh-from-fixture`, `refresh`, `series`, `rate`, `tool` | Everything else |
| dbt project (`transform/`) | none | | All of it: see below |

## Parity with the original

The original ran from its own checkout (`uv run --frozen`), and the port ran on the same inputs. `bench/compare.py`
prints the counts and lists every mismatch.

| Check | Inputs | Result |
|---|---|---|
| Stats (`bench/py_stats.py`) | 6,975 seeded calls over every function | **0 mismatches**, max relative difference 1.98e-12 |
| SQL guard (`bench/gen_queries.py`) | 5,193 queries: the fuzz corpus, the 181 test cases, and 5,000 generated (half valid shapes, half mutated) | **0 queries the port runs that the original refuses.** 18 the port refuses that the original runs (below). 393 refused by both with a different code |
| Fetch guard (`bench/py_fetchguard.py`) | 5,886 URLs and addresses: edge cases, special ranges and 5,800 seeded random IPv4 and IPv6 addresses | **0 mismatches** |
| Registry | all 72 catalog entries, contracts and semantic models | same pass/fail; the mutation tests refuse what the original refuses |
| Live refresh (`cdc_nndss_weekly`, 5 rows) | one Socrata page from data.cdc.gov, each side its own fetch | **identical raw bytes (sha256 `7d890668…`), the same snapshot-id hash, 5 rows each, the same Parquet schema, 0 differing rows**, the same fetch-log URL |

The parity runs found three bugs in the port, now fixed and covered by tests. It accepted a `JOIN` with no `ON` (DuckDB
refuses those). It accepted a field read from a struct value (`{'a': 1}.a`). And it gave two malformed URLs
different refusal codes: `urlsplit` splits the port at the first colon and reads no scheme from `//host`.

They also found two places where the original's guard lets a query through that DuckDB then fails on:
- **Column check inside a CTE.** `WITH x AS (SELECT * FROM vax WHERE stat < 1) SELECT * FROM x` passes, though
  `stat` is not a column; the same `WHERE` outside a CTE is refused as `unknown_column`. This accounts for 15 of the
  18 queries.
- **A typo read as an alias.** `SELECT * FRO` passes with no tables, because sqlglot reads `FRO` as an alias.

Neither reads data it shouldn't, because DuckDB refuses the query, but the clinician gets the engine's refusal
instead of the guard's "columns with a close name" hint.

The 393 queries refused by both with a different code are almost all mutated statements, such as `DELETE state, …
FROM pop`. sqlglot calls these `parse_error`, while sqlparser parses them far enough to say `not_select`,
`forbidden_function` or `too_large`. 34 are the 4 documented grammar gaps: `LIMIT … PERCENT`, `TABLESAMPLE`,
`USING SAMPLE` and `AT (VERSION => …)`, which sqlparser refuses as `parse_error` where the original says `bad_limit` or
`forbidden_construct`.

The live check followed the original's terms of access:
- the same user agent;
- robots.txt read and honoured;
- 10 s between requests to a host, the original's floor, here applied to every host;
- HTTPS to the catalogued host only;
- a 50-request cap.

The Rust runs sent 4 requests in all (robots.txt and one page, twice), and the original sent its own. Its fetch log
records only the data page, so whether it also read robots.txt wasn't checked. Nothing fetched is committed; the
lakes are gitignored.

## Rust vs Python here

### Measured

| | Python (original) | Rust (or Go + Rust) | Ratio |
|---|---|---|---|
| SQL guard, one GROUP BY query | 745 µs | 22 µs (criterion) | 34x |
| SQL guard, CTE with a join | 1,554 µs | 44 µs | 35x |
| SQL guard, refused undeclared join | 436 µs | 11 µs | 39x |
| 5,193 guard verdicts, whole process | 4.24 s, 93.5 MB | 0.17 s, 24.5 MB | 26x faster, 3.8x less memory |
| `poisson_exact_ci(21)` | 51 µs | 2.9 µs | 18x |
| `rate_ratio_exact(3, 12)` | 656 µs | 64 µs | 10x |
| `poisson_trend` (6 points) | 42 µs | 13 µs | 3x |
| `direct_standardize` (11 groups) | 141 µs | 6.2 µs | 23x |
| 6,975 stats calls, whole process | 12.0 s, 35.8 MB | 2.95 s, 18.3 MB | 4x |
| Load the 72-file registry, in process | 1.08–1.19 s (`load_registry`) | 83 ms (criterion) | 13x |
| `validate`, whole process | 2.7–5.2 s, 186 MB (does more checks) | 0.17 s, 17.5 MB | 16x+ |
| MCP server start to `initialize` answer, full registry | 3.69 s median, 190 MB | 0.10 s, 25.5 MB | 37x |
| … over the 4 fixture datasets | | 0.014 s | |
| Deployable size | a Python 3.13 venv with its locked dependencies | `hdr` 19.7 MB, `hdr-mcp` 33.9 MB (static, stripped) | |
| Build | none | release with thin LTO: 3m44s cold on 2 jobs, 1m41s after a one-line change; Go 2.2 s | Python wins |
| Lines (non-blank), the two modules ported whole | `sql_guard.py` 1,560, `stats.py` 629 | 2,477 and 956 | Rust ≈ 1.5x |
| Lines (non-blank), the whole port | | 10,025 Rust + 259 Go, plus 1,468 lines of Rust tests and 191 of Go | |

Where the time goes: the stats run spends 11.9 of Python's 12.0 s inside the calls, so its 4x is compute, not
start-up. The guard and the registry are parser-bound, and that is where the 13 to 39 times gains are.

### The bug classes the types rule out here

- **A missing field or a typo in a catalog file.** Every catalog and semantic-model struct is
  `deny_unknown_fields`. Enumerations are closed types, so an unknown `refresh: weakly` fails at load, with no
  validator to forget.
- **`-` becoming 0.** A cell is `enum Cell { Null, Text, Int, Float, … }`. A flag is never a number, and code can't
  sum a cell without matching on it.
- **A refusal that escapes as a stack trace.** Every tool returns a `Result<_, Refusal>`. `catch_unwind` at the C
  boundary turns any panic into a plain-words refusal, and Go's `recover` does the same on its side. The tests check
  that a forced panic reaches the client as words.
- **An unhandled SQL node.** The guard matches sqlparser's AST exhaustively, so a node kind it doesn't know falls
  into a refusing wildcard arm. In the original that safety comes from a hand-kept allowlist of sqlglot classes.
- **Shared state across threads.** The engine's caches sit behind a `Mutex`, and `hdr-ffi` asserts at compile time
  that the engine is `Send + Sync`, so a field that isn't would fail the build before Go calls one engine from many
  goroutines.

### Where Python and dbt are still better

- **The transform layer.** dbt on DuckDB generates staging from contracts, turns every contract rule into a named
  test, and gives lineage, docs and a release gate. Re-implementing that in Rust would discard a tool the project's
  reviewers and skills already know. The right split is the one this port takes: Rust for the hot, safety-critical
  read path, dbt for the transforms.
- **The clinician helpers and tool texts** (`helpers.py`, the generated docs, plugin and template). These are prose
  that changes weekly. Python's lack of a compile step, and the existing `make docs` generator, beat a 2-minute
  release build.
- **DuckDB itself.** The original's `query_sql` runs any guarded SELECT, with joins, windows and CTEs. The port runs a
  single-table subset and refuses the rest. Rebuilding a SQL engine to drop one dependency is a poor trade.
- **Iteration speed.** Edit-to-run is instant in Python and 1 to 4 minutes for a release build here, slower still on
  a shared 4-core machine.

## Two choices

**A C ABI, not a JSON subprocess.**
- **What crosses.** `hdr-ffi` exports `hdr_open`, `hdr_call`, `hdr_tools`, `hdr_free` and `hdr_close`
  (`crates/hdr-ffi/include/hdr.h`). Only JSON text and one opaque handle cross, so there is no shared struct layout
  to keep in step and the Go side knows no Rust types.
- **Why not a subprocess.** A JSON subprocess would mean a second process to supervise, a framing protocol, and a
  pipe round trip on every call. It would also need its own story for concurrency and crashes.
- **What the C ABI costs.** cgo, a 210 MB intermediate static library (stripped away in the final 33.9 MB binary),
  and a Go build that needs the Rust build first.
- **What it gives.** One process, a 14 ms start over the fixtures, and calls that can run on one engine from many
  goroutines.
- **How a crash is contained.** A panic is caught in Rust with `catch_unwind`, so it never unwinds into Go.

**No DuckDB.**
- **What replaces it.** The read path reads Parquet with arrow-rs and runs a small evaluator (`hdr-query/src/eval.rs`)
  over the guarded AST.
- **Why.** The DuckDB crate would add a C++ build of several minutes and most of the binary's size, on a shared
  machine. It would also make the guard's job harder to see: here the guard's output *is* the plan.
- **What it costs.** No multi-table SQL; such queries are refused as `not_supported_here`. No DuckDB file in
  snapshots either. The original writes one; the port writes only Parquet, whose sha256 is in the manifest and is
  checked on every read.

## Layout

```text
crates/hdr-registry   catalog, contracts, semantic models; tests/fixtures/ holds copies of 4 of the original's
                      entries (Apache-2.0)
crates/hdr-sqlguard   the guard; tests/python_cases.json and tests/corpus/ from the original's tests and fuzz corpus
crates/hdr-stats      statistics
crates/hdr-store      lake, staging, fetch guard, robots.txt, Socrata, the live getter (feature "live")
crates/hdr-query      the read path and the tool dispatcher
crates/hdr-ffi        the C ABI (include/hdr.h)
crates/hdr-cli        the hdr command
go/                   the MCP server (cmd/hdr-mcp, internal/core over cgo, internal/server)
fixtures/lake_input/  synthetic records from the original's smoke fixtures (bench/make_fixtures.py)
bench/                parity drivers and timers; each takes the original's checkout and file paths as arguments
```

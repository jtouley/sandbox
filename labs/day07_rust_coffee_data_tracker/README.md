<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Day 7: coffee-data-tracker in Rust (and a little Go)](#day-7-coffee-data-tracker-in-rust-and-a-little-go)
  - [Build, test, run](#build-test-run)
  - [Architecture](#architecture)
  - [What was ported, module by module](#what-was-ported-module-by-module)
  - [Tests and parity](#tests-and-parity)
  - [Rust vs Python here (measured)](#rust-vs-python-here-measured)
  - [The live check](#the-live-check)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Day 7: coffee-data-tracker in Rust (and a little Go)

A development port of [coffee-data-tracker](https://github.com/jtouley/coffee-data-tracker)'s Python core into a Rust
workspace, with a small Go service on top. It is meant to show where Rust helps this codebase and where it
doesn't, with measured numbers. It uses no cloud service and never writes to the Hugging Face lake. Its lake is a
local directory.

## Build, test, run

You need Rust 1.85 or later, Go 1.24 and [uv](https://docs.astral.sh/uv/). uv is used only for the parity bench,
which runs the original Python next to the port.

```sh
make build      # cargo build --release -j 2, then the two Go binaries into target/go/
make test       # cargo test, then go test ./...
make lint       # cargo fmt --check, clippy -D warnings, go vet, gofmt
make bench      # criterion micro-benchmarks, then `make parity`
make parity     # Rust against the original Python functions (REPO=path/to/coffee-data-tracker)
make demo       # synthetic fixtures -> local lake -> weekly marts (data/, gitignored)
make api        # demo, then the read-only API on http://127.0.0.1:8080
```

The CLI is called `coffee`:

```sh
coffee classify products.jsonl        # {title, product_type, tags, body} per line -> decision, origin, process
coffee ingest --fixtures fixtures/stores --lake data/lake
coffee lake ls --lake data/lake
coffee weekly --lake data/lake --out data/marts
coffee crawl --roasters <roasters.csv> --shared-hosts <shared_hosts.csv> --dry-run   # what a live pass would fetch
coffee parity classify|extract|bag|shopify|woo                                      # used by bench/parity.py
```

The API's routes are `GET /healthz`, `/api/roasters[/{id}]`, `/api/coffees[/{id}]` (filters `roaster`, `origin`,
`process`, `q`, `current`, `max_price`) and `/api/price-events` (`coffee`, `roaster`, `event`, `since`). Every
list takes `limit` (at most 500) and `offset`. Any method other than GET and HEAD gets a 405. `coffee-mcp` offers
the same data over stdio as three MCP tools: `list_roasters`, `search_coffees` and `price_events`.

## Architecture

```mermaid
flowchart LR
    subgraph rust["Rust workspace (crates/)"]
        core["coffee-core<br/>models, classifier, origins,<br/>bag weights, rules extraction"]
        crawl["coffee-crawl<br/>PoliteClient, robots.txt, Pace,<br/>Shopify + WooCommerce adapters"]
        lake["coffee-lake<br/>append-only local Parquet"]
        cli["coffee-cli<br/>classify, ingest, lake ls,<br/>weekly, crawl, parity"]
    end
    fixtures[("fixtures/stores<br/>synthetic store JSON")] --> cli
    stores(("store catalogs<br/>(one capped live pass)")) -. robots.txt first,<br/>paced, logged .-> crawl
    crawl --> cli
    core --> crawl
    core --> cli
    cli --> lake
    lake --> cli
    cli -->|weekly| marts[("data/marts/*.json")]
    marts --> api["Go: coffee-api<br/>net/http, read-only"]
    marts --> mcp["Go: coffee-mcp<br/>MCP over stdio"]
    py["original Python<br/>(read-only checkout)"] -. bench/parity.py .-> cli
```

The Go side reads JSON marts, not Parquet. A Parquet reader in Go means a third-party module tree (Arrow or
parquet-go). JSON keeps the API on the standard library alone, and the MCP server on the standard library plus the
MCP SDK. The marts are small: one row per coffee, roaster and price event.

## What was ported, module by module

| Python (`src/coffeedata/`) | Rust | State |
|---|---|---|
| `models.py` | `coffee-core/models.rs` | Ported: CatalogItem's title cleaning and body hash, `payload_hash` (canonical JSON, Python float repr), `parse_grams`, shots and equipment. Invalid states are unrepresentable: `SafeId`, `Shot` through `TryFrom`, and a grinder scale that exists only on a grinder |
| `classify.py` | `coffee-core/classify.rs` | Ported: all 13 exclusion rules in order, the signal count and wholesale. Not ported: the owner's keyword filters (they need casefold and NFKC) |
| `extract.py` | `coffee-core/extract.rs` | Rules only: origins, regions, process, roast, varietals, elevation, notes, `needs_llm`. The LLM extraction is not ported |
| `origins.py`, `text.py`, `bag_weight.py`, `rules.py` | same names | Ported in full; rule settings are typed (`RuleType`, `ParamValue`) |
| `http.py` (PoliteClient, RobotsRules) | `coffee-crawl/client.rs`, `robots.rs` | Ported: robots.txt for `RegistryCoffeeBot` and `coffee-data` (RFC 9309: longest match, allow on a tie, `*` and `$`, no backtracking), Crawl-delay capped at 60 s, 401 or 403 disallows everything, other 4xx means no rules, and 5xx, 429 or a challenge on robots.txt means nothing is fetched. Stricter than the original: no retries, redirects stay on the store's site, and any 401, 403, 429, 430, 503 or challenge closes the store for the run. Not ported: stored robots copies, request stats, schedule-only hosts and deadlines |
| `ratelimit.py` | `coffee-crawl/pace.rs` | `Pace` (at least 1 s per host) and the Shopify `PlatformLimiter` (1.5 requests a second, 8 at once). A challenge halts the platform for the run (the original pauses it for 14 minutes). Not ported: per-host mode and burst detection |
| `netguard.py` | `coffee-crawl/netguard.rs` | Ported: `ip_literal`, `on_site`, `address_allowed` (with embedded IPv4), and a resolver that vets every address |
| `adapters/shopify.py`, `adapters/woocommerce.py` | `shopify.rs`, `woocommerce.rs` | Parsers ported exactly (see parity). Fetch: Shopify pages until an empty or repeated page; WooCommerce pages, `per_page` caps, X-WP-Total, bulk variation prices and one-by-one lookups. Not ported: page blocks and resume, smaller pages after a timeout |
| `lake.py` | `coffee-lake` | Four tables (snapshots, fetches without its nested diagnostics, bodies, enrichments) in the original's layout, `{table}/run_date=.../batch=....parquet`, zstd. Not ported: the other tables, DuckDB, the remote lake |
| dbt `fct_price_event`, dims | `coffee-cli/weekly.rs` | A mini weekly: the `price_event` macro's new, relisted, price, availability and removed, plus small dim_coffee and dim_roaster. Not ported: dbt itself, its gates and contracts |
| app, admin, site, enrichment jobs, crawl orchestration | | Not ported. The admin control plane (audited, reversible state changes in Go and Postgres) was optional and was skipped rather than half-done |

## Tests and parity

- **Rust:** 58 tests, all passing: 27 in coffee-core, 26 in coffee-crawl, 3 in coffee-lake and 2 in coffee-cli.
  coffee-crawl also has 1 ignored network test, a TLS check through the session's proxy. The crawler's tests run
  against a mock store on 127.0.0.1. They cover robots.txt groups and both product tokens, robots.txt answers
  (503, 429, Cloudflare and SiteGround challenges, 202, 403, 404), refusals that are never retried, the exact
  user agent, Crawl-delay and its 60 s cap, the 1 s default pace, the request budget, off-site redirects, the
  address policy, both adapters, and a mock CONNECT proxy.
- **Go:** 7 tests: the API through `httptest`, the marts loader, and the MCP tools over the SDK's in-memory
  transport. `go vet` is clean.
- **Parity:** `bench/parity.py` runs the original Python functions and the Rust binary in separate processes on
  the same inputs and compares every output. The inputs are seeded synthetic products and synthetic Shopify and
  WooCommerce payloads. With `--fixtures`, it also reads the original repo's labelled train and validation inputs
  in place, never its test sets. Result: **0 differing outputs on every set**: 20,000 synthetic products for each
  of the 5 kinds, plus 1,196 classifier fixtures and 688 bag-weight fixtures.

## Rust vs Python here (measured)

Measured on 2026-12-20 on a shared 4-core Linux container. Another build was running, and the load average was
2.6 to 5.4, so treat the timings as rough. Python 3.14 with the original's code; Rust 1.97, release build.

**Speed and memory on the same inputs.** `bench/parity.py`, 3 passes each, mean compute time. Rust's time includes
compiling its regexes on first use.

| Set | Kind | Items | Python | Rust | Speedup | Peak RSS Python / Rust |
|---|---|---|---|---|---|---|
| synthetic | classify | 20,000 | 0.669 s | 0.096 s | 7.0x | 90 / 84 MiB |
| synthetic | extract (rules) | 20,000 | 2.672 s | 0.420 s | 6.4x | 109 / 97 MiB |
| synthetic | bag weight | 20,000 | 0.872 s | 0.295 s | 3.0x | 85 / 57 MiB |
| synthetic | Shopify parse | 20,000 | 0.883 s | 0.262 s | 3.4x | 226 / 301 MiB |
| synthetic | WooCommerce parse | 20,000 | 1.017 s | 0.319 s | 3.2x | 255 / 435 MiB |
| fixtures | classify | 1,196 | 0.065 s | 0.044 s | 1.5x | 46 / 21 MiB |
| fixtures | extract (rules) | 1,196 | 0.726 s | 0.224 s | 3.2x | 47 / 22 MiB |
| fixtures | bag weight | 688 | 0.086 s | 0.039 s | 2.2x | 45 / 17 MiB |

Peak RSS is each process's own VmHWM, inputs included. The Rust harness holds every input as a `serde_json::Value`
tree, which is larger than Python's dicts for the big payloads. That's why Rust uses more memory on the two adapter
rows. It is a harness cost, not the crawler's: the crawler parses one page at a time.

Criterion per call (`cargo bench -p coffee-core`):

| Benchmark | Time |
|---|---|
| `classify::decision`, 4 products | 11.9 µs |
| `extract::rules`, 4 products | 22.4 µs |
| `bag_weight::product_grams` | 44.9 µs |
| `html_to_text`, 1.6 KB | 17.0 µs |
| `payload_hash` | 1.15 µs |

**Startup:** `coffee --help` takes 4 ms. A Python process that imports `coffeedata.classify`, `extract` and
`bag_weight` takes 142 to 151 ms.

**Binary size:** the `coffee` binary is 21.5 MB (16.8 MB stripped), linking only libc, libm and libgcc_s dynamically, with
no runtime. `coffee-api` is 9.1 MB and `coffee-mcp` is 8.5 MB.

**Compile time with `-j 2`:**

| Build | Time |
|---|---|
| Clean release workspace (parquet and arrow are most of it) | 203 s |
| Release rebuild after touching one coffee-core or coffee-crawl file (thin LTO relinks) | 77 s |
| Clean debug build | 89 s |
| Go API, clean module cache | 10.9 s |
| Go MCP server, after the API | 2.8 s |

Python has no build step. This is Rust's biggest cost in a loop of editing and checking rules.

**Lines of code** (non-blank, non-comment; Rust without its tests). Python counts are for the modules ported,
docstrings left out:

| Area | Python | Rust | Notes |
|---|---|---|---|
| Models, classifier, extraction, origins, bag weight, rules, text | 1,748 | 2,305, plus 327 in `py.rs` | `py.rs` reproduces Python's `re`, `str.title`, `splitlines`, banker's rounding and float repr, so the outputs match exactly |
| Client, robots, pacing, netguard, adapters | 1,835 | 1,423 | the Rust client does less (no retries, stored robots copies or stats) |
| Lake | 1,211 | 416 | four tables, no DuckDB or remote |

**Bugs the types rule out here:**
- A classifier decision is an enum (`Excluded(rule)` or `Signals(n)`). Its `is_coffee` and its reason string come
  from that one value, where Python returns a `(bool, str)` pair that can disagree.
- `Pace` has no constructor below 1 s outside a test build, and only a `slower` method. Pacing can't be loosened by
  a refactor that misses a call site.
- There is no user-agent setter, and a test asserts the exact string on every request.
- The loopback network policy exists only in test builds.
- A lake row type names its table (`Row::TABLE`), so snapshot rows can't be written as fetches. `BatchId::parse`
  and `SafeId` keep `../` out of file names.
- A shot's ranges are checked once in `TryFrom`, and a grinder scale exists only on a grinder.
- An ambiguous bag weight is a `Result` the caller must handle, not an exception it can forget.

**Found along the way:**
- **Lake overwrite race (original).** `lake.write` checks `exists()` and then renames over the path, so a file
  created in between is replaced. The Rust lake publishes with `hard_link`, which fails if the name exists, and
  then makes the file read-only.
- **Missing handle (original).** The Shopify parser builds `.../products/None` when a product has no handle. It is
  kept here for parity and noted.
- **Regex engines (port).** `fancy-regex`, needed for look-arounds, ran the country alternation about 230 times
  slower than the `regex` crate (146 µs against 0.64 µs; Python's `re` took 36.5 µs). Plain patterns now go to
  `regex`, and look-around patterns run only after a `regex` prefilter.
- **Proxy request line (Rust stack).** The live check found that ureq 2 sends `GET https://host/path` inside a
  CONNECT tunnel. The crawler moved to ureq 3, and a test drives it through a mock CONNECT proxy.

**Where Python is still better here:**
- **dbt and SQL.** The transform layer, its gates and its contracts are dbt on DuckDB, and DuckDB in Rust means a
  bundled C++ build.
- **Notebooks and exploration.**
- **LLM SDKs.** The enrichment job uses the Anthropic SDK and structured outputs from Python.
- **pydantic's coercion**, which the port reproduces by hand.
- **Iteration speed** on heuristics, which must be measured on held-out data anyway: a 77 s rebuild against no
  build at all.

Rust pays off on the hot, stable, pure functions (classify, extract and parse, 3 to 7 times faster, with 4 ms
startup and one static binary), and on guarantees the crawler must never break. The tests hold those guarantees.

## The live check

The owner allowed one small live pass after the mock-server tests passed. It went through this crate's politeness
layer only:
- robots.txt for both product tokens;
- a challenge, 403 or 429 is a refusal;
- at least 1 s per host, 1.5 requests a second on Shopify, and Crawl-delay up to 60 s;
- the exact user agent;
- catalog endpoints only, with every request logged to a gitignored file.

The pass took 5 roasters from the registry CSV, chosen by a salted hash with the platforms taken in turn. All were
on Shopify or WooCommerce, none opted out, none an alias, and none on a shared not-a-roaster host. The admin's
per-roaster crawl switches couldn't be read from this session. The Python crawler was not run against these sites,
and no crawled data is committed.

| | Count |
|---|---|
| Requests, all hosts (cap 200) | 12 |
| Wall time | 13.7 s |
| Shopify stores read whole | 3 of 3 (167 products) |
| WooCommerce stores read | 0 of 2 |

- **WooCommerce store 1: challenged.** Its robots.txt came back with a challenge. That counts as a refusal, so
  nothing else on the host was asked for.
- **WooCommerce store 2: broken redirect.** Its catalog answered with a redirect to a malformed host. The client
  refused it as off-site and stopped. The cause was ureq 2's request line through the proxy (see above), now fixed
  and tested. The store was not asked again: the check allowed one pass.

Against a read-only local copy of the same roasters' latest lake snapshot (run 2026-12-14, six days earlier):

| Measure | Result |
|---|---|
| Shopify product ids found by both | 166 of 167 live and 173 in the lake |
| Sizes found by both | 894 |
| Same price | 894 of 894 |
| Same currency | 894 of 894 |

One product was replaced at one store, and another store listed 6 fewer products than its lake fetch. Six days of
catalog change could explain both. That isn't verified.

# The lab's build, test, lint and bench. ORIGINAL is a checkout of the Python health-data-registry (for parity
# runs and the full-registry test); JOBS caps cargo's parallel jobs on a shared machine.
ORIGINAL ?= ../../../health-data-registry
JOBS ?= 2
CARGO := cargo
HDR := target/release/hdr
# Parity and dev lakes live in these fixed, gitignored folders under the lab, never anywhere else.
BENCH := lake-bench
DEV := lake-dev

.PHONY: all help build test test-rust test-go lint bench bench-micro bench-parity serve clean

all: build

help:
	@echo "make build | test | lint | bench | serve | clean   (ORIGINAL=$(ORIGINAL) JOBS=$(JOBS))"

build:
	$(CARGO) build -j $(JOBS) --release -p hdr-cli -p hdr-ffi
	cd go && go build -trimpath -ldflags="-s -w" -o hdr-mcp ./cmd/hdr-mcp

test: test-rust test-go

test-rust:
	HDR_ORIGINAL=$(abspath $(ORIGINAL)) $(CARGO) test -j $(JOBS) --workspace

# The Go tests call the real Rust core and build their lake with the hdr CLI, so they need the release build.
test-go: build
	cd go && go test -count=1 ./...

lint:
	$(CARGO) fmt --all --check
	$(CARGO) clippy -j $(JOBS) --workspace --all-targets -- -D warnings
	cd go && test -z "$$(gofmt -l .)" && go vet ./...

bench: bench-micro bench-parity

bench-micro:
	HDR_ORIGINAL=$(abspath $(ORIGINAL)) $(CARGO) bench -j $(JOBS) --workspace -- --warm-up-time 1 --measurement-time 3
	cd $(ORIGINAL) && uv run --frozen python $(CURDIR)/bench/py_micro.py

# Every parity run: the original's answers, the port's, and compare.py's counts with each mismatch listed.
bench-parity: build
	mkdir -p $(BENCH)
	python3 bench/gen_queries.py crates/hdr-sqlguard/tests/corpus crates/hdr-sqlguard/tests/python_cases.json $(BENCH)/queries.jsonl 5000
	cd $(ORIGINAL) && python3 $(CURDIR)/bench/measure.py py_guard -- uv run --frozen python $(CURDIR)/bench/py_sqlguard.py verdicts $(CURDIR)/$(BENCH)/queries.jsonl 100 > $(CURDIR)/$(BENCH)/guard_py.jsonl
	python3 bench/measure.py rs_guard -- $(HDR) guard-sql --jsonl $(BENCH)/queries.jsonl --max-rows 100 > $(BENCH)/guard_rs.jsonl
	python3 bench/compare.py guard $(BENCH)/guard_py.jsonl $(BENCH)/guard_rs.jsonl
	cd $(ORIGINAL) && uv run --frozen python $(CURDIR)/bench/py_stats.py calls $(CURDIR)/$(BENCH)/stats_calls.jsonl
	cd $(ORIGINAL) && python3 $(CURDIR)/bench/measure.py py_stats -- uv run --frozen python $(CURDIR)/bench/py_stats.py run $(CURDIR)/$(BENCH)/stats_calls.jsonl > $(CURDIR)/$(BENCH)/stats_py.jsonl
	python3 bench/measure.py rs_stats -- $(HDR) stats --jsonl $(BENCH)/stats_calls.jsonl > $(BENCH)/stats_rs.jsonl
	python3 bench/compare.py stats $(BENCH)/stats_py.jsonl $(BENCH)/stats_rs.jsonl
	python3 bench/py_fetchguard.py cases $(BENCH)/fetch.jsonl
	cd $(ORIGINAL) && uv run --frozen python $(CURDIR)/bench/py_fetchguard.py verdicts $(CURDIR)/$(BENCH)/fetch.jsonl > $(CURDIR)/$(BENCH)/fetch_py.jsonl
	$(HDR) guard-fetch --jsonl $(BENCH)/fetch.jsonl > $(BENCH)/fetch_rs.jsonl
	python3 bench/compare.py fetch $(BENCH)/fetch_py.jsonl $(BENCH)/fetch_rs.jsonl
	cd $(ORIGINAL) && python3 $(CURDIR)/bench/measure.py py_validate -- uv run --frozen health-data-registry validate > /dev/null
	python3 bench/measure.py rs_validate -- $(HDR) validate --root $(abspath $(ORIGINAL)) > /dev/null
	python3 bench/dev_lake.py $(HDR) $(BENCH)/devlake
	python3 bench/startup.py go_rust_server 5 -- go/hdr-mcp -root $(abspath $(ORIGINAL)) -lake $(BENCH)/devlake
	mkdir -p $(BENCH)/pyserve
	cd $(ORIGINAL) && HDR_LAKE=$(CURDIR)/$(BENCH)/pyserve python3 $(CURDIR)/bench/startup.py python_server 3 -- uv run --frozen health-data-registry serve

# The development server on stdio over the synthetic fixtures.
serve: build
	python3 bench/dev_lake.py $(HDR) $(DEV)
	go/hdr-mcp -root crates/hdr-registry/tests/fixtures -lake $(DEV)

clean:
	$(CARGO) clean
	git clean -fdX -- go/hdr-mcp $(DEV) $(BENCH) lake-live

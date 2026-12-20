# The Rust port of coffee-data-tracker, and its Go API. Two build jobs: the machine is shared.
JOBS ?= 2
CARGO := cargo
GO := cd go && GOTOOLCHAIN=local go
# The original Python repository, for the parity bench (only read, never changed).
REPO ?= ../../../coffee-data-tracker

.PHONY: all build test lint bench parity demo api clean

all: lint test

build:
	$(CARGO) build --release -j $(JOBS)
	$(GO) build -o ../target/go/coffee-api ./cmd/coffee-api
	$(GO) build -o ../target/go/coffee-mcp ./cmd/coffee-mcp

test:
	$(CARGO) test -j $(JOBS)
	$(GO) test ./...

lint:
	$(CARGO) fmt --check
	$(CARGO) clippy -j $(JOBS) --all-targets -- -D warnings
	$(GO) vet ./...
	test -z "$$(cd go && gofmt -l .)"

# Criterion micro-benchmarks, then Rust against the original Python functions on the same inputs.
bench:
	$(CARGO) bench -j $(JOBS) -p coffee-core
	$(MAKE) parity

parity:
	$(CARGO) build --release -j $(JOBS) -p coffee-cli
	uv run --no-project --with pydantic --with httpx python bench/parity.py --repo $(REPO) --fixtures

# The synthetic fixtures into a local lake, the weekly marts, then the API on http://127.0.0.1:8080.
demo: build
	./target/release/coffee ingest --fixtures fixtures/stores --lake data/lake
	./target/release/coffee lake ls --lake data/lake
	./target/release/coffee weekly --lake data/lake --out data/marts

api: demo
	./target/go/coffee-api -marts data/marts

# Build outputs only: the local lake and marts under data/ are left for you to delete.
clean:
	$(CARGO) clean

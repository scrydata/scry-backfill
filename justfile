# Scry-Backfill - Database Replication System
# Development commands using just (https://github.com/casey/just)

# Use PowerShell on Windows, bash on Unix
set shell := ["powershell.exe", "-c"]

# List available commands
default:
    @just --list

# Build the project
build:
    cargo build --workspace

# Build with optimizations
build-release:
    cargo build --release --workspace

# Run all tests (unit only, fast)
test:
    cargo test --lib --workspace

# Run unit tests only (alias for test)
test-unit:
    cargo test --lib --workspace

# Run integration tests (requires Docker)
test-integration:
    cargo test --workspace -- --include-ignored

# Run all tests including integration
test-all:
    cargo test --workspace -- --include-ignored

# Run a specific test by name
test-specific TEST:
    cargo test --workspace {{TEST}}

# Run the PostgreSQL backfill tool
run *ARGS:
    cargo run -p scry-backfill-pg -- {{ARGS}}

# Run with release optimizations
run-release *ARGS:
    cargo run --release -p scry-backfill-pg -- {{ARGS}}

# Check code without building
check:
    cargo check --workspace

# Run clippy linter
lint:
    cargo clippy --workspace

# Fix clippy warnings automatically where possible
lint-fix:
    cargo clippy --workspace --fix --allow-dirty --allow-staged

# Format code
fmt:
    cargo fmt

# Check formatting without modifying files
fmt-check:
    cargo fmt --check

# Run all quality checks (fmt, clippy, test)
ci: fmt-check lint test

# Clean build artifacts
clean:
    cargo clean

# Update dependencies
update:
    cargo update

# Generate and open documentation
doc:
    cargo doc --open --no-deps --workspace

# Watch for changes and run tests
watch-test:
    cargo watch -x "test --lib --workspace"

# Watch for changes and check
watch-check:
    cargo watch -x "check --workspace"

# Generate coverage report (70% target)
coverage:
    cargo llvm-cov --workspace --lcov --output-path lcov.info

# Generate and open HTML coverage report
coverage-html:
    cargo llvm-cov --workspace --html && cargo llvm-cov --workspace --open

# CLI commands - validate configuration
validate-config *ARGS:
    cargo run -p scry-backfill-pg -- validate-config {{ARGS}}

# CLI commands - check database connections
check-connections *ARGS:
    cargo run -p scry-backfill-pg -- check-connections {{ARGS}}

# CLI commands - show replication slot status
slot-status *ARGS:
    cargo run -p scry-backfill-pg -- slot-status {{ARGS}}

# Start local Postgres instances for testing (requires Docker)
postgres-up:
    docker run --name scry-backfill-source -e POSTGRES_PASSWORD=password -e POSTGRES_DB=sourcedb -p 5432:5432 -d postgres:16-alpine
    docker run --name scry-backfill-target -e POSTGRES_PASSWORD=password -e POSTGRES_DB=targetdb -p 5433:5432 -d postgres:16-alpine

# Stop local Postgres instances
postgres-down:
    docker stop scry-backfill-source scry-backfill-target; docker rm scry-backfill-source scry-backfill-target

# View source Postgres logs
postgres-logs-source:
    docker logs -f scry-backfill-source

# View target Postgres logs
postgres-logs-target:
    docker logs -f scry-backfill-target

# ============================================================================
# Benchmarks
# ============================================================================

# Run all benchmarks (requires Docker for e2e)
bench:
    cargo bench -p scry-test-receiver

# Run static parsing benchmarks (no Docker required)
bench-parsing:
    cargo bench -p scry-test-receiver --bench parsing_bench

# Run parsing benchmark by batch size (10, 100, 1000, 10000 events)
bench-parsing-batch-size:
    cargo bench -p scry-test-receiver --bench parsing_bench -- "parsing/batch_size"

# Run parsing benchmark by operation type (insert vs mixed)
bench-parsing-ops:
    cargo bench -p scry-test-receiver --bench parsing_bench -- "parsing/operation_type"

# Run parsing benchmark by column complexity
bench-parsing-columns:
    cargo bench -p scry-test-receiver --bench parsing_bench -- "parsing/column_complexity"

# Run sustained throughput benchmark (100K events)
bench-parsing-sustained:
    cargo bench -p scry-test-receiver --bench parsing_bench -- "parsing/sustained"

# Run parsing benchmark by text column size
bench-parsing-text-size:
    cargo bench -p scry-test-receiver --bench parsing_bench -- "parsing/text_size"

# Run end-to-end benchmarks (requires Docker)
bench-e2e:
    cargo bench -p scry-test-receiver --bench e2e_bench

# Run database seeding benchmark (requires Docker)
bench-seeding:
    cargo bench -p scry-test-receiver --bench e2e_bench -- "e2e/seeding"

# Run COPY snapshot benchmark (requires Docker)
bench-copy-snapshot:
    cargo bench -p scry-test-receiver --bench e2e_bench -- "e2e/copy_snapshot"

# Run throughput comparison: receiver vs backfill (requires Docker)
bench-comparison:
    cargo bench -p scry-test-receiver --bench e2e_bench -- "e2e/throughput_comparison"

# Run full roundtrip benchmark (requires Docker)
bench-roundtrip:
    cargo bench -p scry-test-receiver --bench e2e_bench -- "e2e/roundtrip"

# Quick benchmark run with reduced samples
bench-quick FILTER="":
    cargo bench -p scry-test-receiver -- {{FILTER}} --quick

# ============================================
# Docker Commands
# ============================================

# Build Docker image (run from parent directory to include scry-protocol)
docker-build:
    Push-Location ..; docker build -t scry-backfill -f scry-backfill/Dockerfile .; Pop-Location

# Build Docker image with no cache
docker-build-no-cache:
    Push-Location ..; docker build --no-cache -t scry-backfill -f scry-backfill/Dockerfile .; Pop-Location

# Run Docker container
docker-run:
    docker run --rm -it -p 9090:9090 scry-backfill

# Tag and push to registry (requires REGISTRY env var)
docker-push TAG="latest":
    docker tag scry-backfill ${env:REGISTRY}/scry-backfill:{{TAG}}; docker push ${env:REGISTRY}/scry-backfill:{{TAG}}

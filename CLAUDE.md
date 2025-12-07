# scry-backfill

Database replication system for creating test copies of production databases.

## Quick Start

```bash
cargo build --release
./target/release/scry-backfill-pg --config scry-backfill.toml
```

## Architecture

- **scry-backfill-core**: Shared abstractions (traits, config, resilience, observability)
- **scry-backfill-pg**: PostgreSQL implementation (logical replication, COPY snapshot)

## Sister Repositories

- `../scry` - Database proxy that captures query events
- `../scry-protocol` - Shared event types and serialization (FlexBuffers)

## Key Commands

```bash
# Run with default config
cargo run -p scry-backfill-pg

# Run unit tests (fast, <10s)
cargo test --lib --workspace

# Run all tests including integration (requires Docker)
cargo test --workspace -- --include-ignored

# Check formatting and lints
cargo fmt --check && cargo clippy --workspace

# Build release
cargo build --release --workspace

# Coverage report (70% target)
cargo llvm-cov --workspace --lcov --output-path lcov.info
```

## Current Status

- [x] Workspace setup
- [x] Configuration system (12-factor, env vars, TOML file support)
- [x] Core traits (BackfillProtocol, SourceConnector, TargetWriter)
- [x] Resilience layer (retry with exponential backoff, circuit breaker)
- [x] Rate limiter (token bucket with dual row/byte limits)
- [x] Postgres source connector (stub - connect, list tables, metadata)
- [x] Postgres target writer (stub - connect, progress persistence)
- [ ] Hybrid orchestrator
- [ ] Event receiver (HTTP/2)
- [ ] Dead letter queue
- [x] Observability (metrics, health checks - stubs)
- [x] CLI binary (validate-config, check-connections, slot-status)

## Configuration

Environment variables use `SCRY_BACKFILL_` prefix with `__` for nesting:
- `SCRY_BACKFILL_SOURCE__HOST` - Source database host
- `SCRY_BACKFILL_SOURCE__PASSWORD` - Source database password (secret)
- `SCRY_BACKFILL_TARGET__HOST` - Target database host
- `SCRY_BACKFILL_AUTH_TOKEN` - Event receiver auth token
- `SCRY_BACKFILL_RATE_LIMITER__MAX_ROWS_PER_SECOND` - Rate limit
- `SCRY_BACKFILL_LOG` - Log level filter (e.g., "info,scry_backfill=debug")

## Testing

- **Unit tests**: `cargo test --lib --workspace` (no Docker, <10s)
- **Integration tests**: `cargo test -- --ignored` (requires Docker)
- **Coverage target**: 70%+

## Error Handling

- Never use `unwrap()` or `expect()` in production code
- Use `anyhow::Context` for error propagation
- Custom error types with `thiserror`
- Clippy lints enforced: `unwrap_used`, `expect_used`, `panic` = deny

## Notes

<!-- Add implementation notes, gotchas, and decisions here -->

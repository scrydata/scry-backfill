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
cargo test --workspace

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

### Core Infrastructure (Complete)
- [x] Workspace setup
- [x] Configuration system (12-factor, env vars, TOML file support)
- [x] Core traits (BackfillProtocol, SourceConnector, TargetWriter)
- [x] Resilience layer (retry with exponential backoff, circuit breaker)
- [x] Rate limiter (token bucket with dual row/byte limits)
- [x] Observability (metrics, health checks - stubs)
- [x] CLI binary (validate-config, check-connections, slot-status)

### PostgreSQL Implementation (Complete)
- [x] Type system (`types.rs`) - OID constants, binary encode/decode for all major types
- [x] pgoutput decoder (`pgoutput.rs`) - Full logical decoding protocol
- [x] COPY binary decoder (`copy_decoder.rs`) - Streaming snapshot reads
- [x] COPY binary writer (`copy_writer.rs`) - High-performance bulk writes
- [x] DDL generation (`ddl.rs`) - CREATE TABLE, INSERT, UPDATE, DELETE, UPSERT
- [x] Replication management (`replication.rs`) - Slot create/drop/status
- [x] Source connector (`source/mod.rs`) - snapshot_table(), start_cdc(), stop_cdc()
- [x] Target writer (`target/mod.rs`) - write_batch(), apply_change(), ensure_table()

### Orchestrator (Complete)
- [x] Hybrid orchestrator - Wire up source/target with orchestration loop
- [x] Graceful shutdown handling with checkpoint persistence
- [x] Resume from checkpoint support
- [x] Table filtering (include/exclude lists)
- [x] Rate limiting integration

### Unified FlatBuffers Event Format (Complete)
Converting all event sources to use a unified FlatBuffers format for database-agnostic replication.

**Plan**: `C:\Users\xenob\.claude\plans\purring-percolating-wozniak.md`

**Status**:
- [x] FlatBuffers schema (`../scry-protocol/schema/database_event.fbs`)
- [x] Build infrastructure (`../scry-protocol/build.rs`, Cargo.toml)
- [x] Core types (`../scry-protocol/src/database_event/types.rs`)
- [x] Event builders (`../scry-protocol/src/database_event/builder.rs`)
- [x] Event serialization/deserialization (`../scry-protocol/src/database_event/reader.rs`)
- [x] Type tag mapping (`scry-backfill-pg/src/types.rs` - `oid::to_type_tag()`, `oid::from_type_tag()`)
- [x] COPY decoder emits `DatabaseEvent` (`copy_decoder.rs` - `decode_event()`, `CopyTableContext`)
- [x] pgoutput decoder emits `DatabaseEvent` (`pgoutput.rs` - `decode_to_database_events()`)
- [x] Target writer accepts `DatabaseEvent` (`target/mod.rs` - `apply_database_event()`, `write_database_events_batch()`)
- [x] Orchestrator supports new streams (`main.rs` - `snapshot_table_with_events()`)

**Key Design**: Store PostgreSQL binary format bytes directly in `ColumnValue.data` field for zero-copy COPY path performance. Binary data is preserved end-to-end from source COPY to target COPY without intermediate decode/encode cycles.

### Remaining Work
- [ ] Full CDC streaming - Requires COPY BOTH protocol (see Known Limitations)
- [ ] Event receiver (HTTP/2) - For real-time CDC events from scry proxy
- [ ] Dead letter queue - For failed change events
- [ ] Integration tests with testcontainers

## PostgreSQL Module Structure

```
scry-backfill-pg/src/
├── main.rs              # CLI entry point
├── protocol.rs          # BackfillProtocol implementation (stub)
├── types.rs             # PostgreSQL type OIDs, binary encode/decode (~900 lines)
├── source/
│   ├── mod.rs           # PostgresSourceConnector implementation
│   ├── copy_decoder.rs  # COPY binary format streaming decoder
│   ├── pgoutput.rs      # pgoutput logical decoding protocol decoder
│   └── replication.rs   # Replication slot management
└── target/
    ├── mod.rs           # PostgresTargetWriter implementation
    ├── copy_writer.rs   # COPY IN binary format writer
    └── ddl.rs           # DDL generation utilities
```

## Key Implementation Details

### Snapshot (COPY Protocol)
- Uses `COPY table TO STDOUT WITH (FORMAT binary)` for efficient bulk reads
- Streaming decoder that yields rows as they arrive (no full table buffering)
- Supports exported snapshots for consistency with replication slot

### CDC (pgoutput)
- Full decoder for PostgreSQL's built-in logical decoding plugin
- Handles all message types: Begin, Commit, Relation, Insert, Update, Delete, Truncate
- Caches relation metadata for efficient row decoding
- Preserves transaction boundaries (Begin/Commit events)

### Type Handling
- Binary format encode/decode for: bool, int2/4/8, float4/8, text, bytea, uuid, json/jsonb, timestamp, timestamptz, date, numeric, arrays
- Type OID constants matching PostgreSQL system catalogs
- Proper handling of NULL values

### Bulk Writes
- Uses `COPY table FROM STDIN WITH (FORMAT binary)` for maximum performance
- Buffered writes with configurable flush threshold
- 5-10x faster than individual INSERT statements

### CDC Apply
- Transaction boundary preservation (BEGIN/COMMIT wrapping)
- Prepared statement pattern for INSERT/UPDATE/DELETE
- Primary key-based row identification for UPDATE/DELETE

## Known Limitations

### CDC Streaming
Full CDC streaming requires PostgreSQL's `COPY BOTH` mode (bidirectional streaming), which tokio-postgres doesn't expose directly. The current implementation provides:
- Complete replication slot management
- Full pgoutput message decoder (tested with captured binary data)
- Framework for integration with `postgres_replication` crate or custom protocol handler

To complete CDC streaming, either:
1. Use the `postgres_replication` crate which wraps libpq
2. Implement a custom protocol handler using raw TCP sockets
3. Wait for tokio-postgres to add COPY BOTH support

### Dead Code Warnings
Some components show dead code warnings because they are prepared for future features (full CDC streaming, DLQ, text parsing). The orchestrator is now wired up and snapshot mode is fully functional.

## Configuration

Environment variables use `SCRY_BACKFILL_` prefix with `__` for nesting:
- `SCRY_BACKFILL_SOURCE__HOST` - Source database host
- `SCRY_BACKFILL_SOURCE__PASSWORD` - Source database password (secret)
- `SCRY_BACKFILL_TARGET__HOST` - Target database host
- `SCRY_BACKFILL_AUTH_TOKEN` - Event receiver auth token
- `SCRY_BACKFILL_RATE_LIMITER__MAX_ROWS_PER_SECOND` - Rate limit
- `SCRY_BACKFILL_LOG` - Log level filter (e.g., "info,scry_backfill=debug")

## Testing

- **Unit tests**: `cargo test --workspace` (96 tests, no Docker, <1s)
- **Integration tests**: `cargo test -- --ignored` (requires Docker)
- **Coverage target**: 70%+

### Test Coverage by Module
- `scry-backfill-core`: 45 tests (config, resilience, rate limiter, protocol types, orchestrator)
- `scry-backfill-pg`: 51 tests (types, copy decoder/writer, pgoutput, ddl, replication)

## Error Handling

- Never use `unwrap()` or `expect()` in production code
- Use `anyhow::Context` for error propagation
- Custom error types with `thiserror`
- Clippy lints enforced: `unwrap_used`, `expect_used`, `panic` = deny

## Notes

### Implementation Decisions
- **pgoutput over wal2json**: pgoutput is PostgreSQL's built-in plugin (PG10+), no extension installation needed, binary format is more efficient
- **Binary COPY format**: 5-10x faster than text format, native type handling
- **Transaction preservation**: Source transactions are replayed atomically on target
- **Auto table creation**: Tables are created from source metadata, sequences handled separately

### Next Steps to Complete
1. ~~Implement the hybrid orchestrator in `main.rs` to wire up source/target~~ ✓
2. ~~Add graceful shutdown handling with checkpoint persistence~~ ✓
3. Add full CDC streaming using `postgres_replication` crate or custom protocol handler
4. Implement the event receiver for real-time CDC from scry proxy
5. Add integration tests with testcontainers-modules for PostgreSQL
6. Implement dead letter queue for failed change events

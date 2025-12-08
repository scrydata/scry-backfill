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

### Integration Tests (Complete)
Comprehensive integration tests using testcontainers for PostgreSQL:
- [x] Test infrastructure (`tests/common/mod.rs`) - PostgresContainer, helpers
- [x] Connection tests (`integration_connection.rs`) - Lifecycle, reconnection, concurrent
- [x] Type system tests (`integration_types.rs`) - All PostgreSQL types end-to-end
- [x] COPY protocol tests (`integration_copy.rs`) - Binary read/write, roundtrip
- [x] Target writer tests (`integration_target.rs`) - ensure_table, apply_change, transactions
- [x] Schema tests (`integration_schema.rs`) - Constraints, indexes, foreign keys
- [x] Replication tests (`integration_replication.rs`) - Slot management, WAL position
- [x] End-to-end tests (`integration_e2e.rs`) - Full snapshot workflow

### Remaining Work
- [ ] Full CDC streaming - Requires COPY BOTH protocol (see Known Limitations)
- [ ] Event receiver (HTTP/2) - For real-time CDC events from scry proxy
- [ ] Dead letter queue - For failed change events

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

## Known Limitations and Caveats

### CDC Streaming
Full CDC streaming requires PostgreSQL's `COPY BOTH` mode (bidirectional streaming), which tokio-postgres doesn't expose directly. The current implementation provides:
- Complete replication slot management
- Full pgoutput message decoder (tested with captured binary data)
- Framework for integration with `postgres_replication` crate or custom protocol handler

To complete CDC streaming, either:
1. Use the `postgres_replication` crate which wraps libpq
2. Implement a custom protocol handler using raw TCP sockets
3. Wait for tokio-postgres to add COPY BOTH support

### Logical Replication Requirements
- **wal_level=logical**: PostgreSQL must be configured with `wal_level=logical` for replication slot creation and CDC
- **Snapshot export**: Not available via SQL functions (`pg_create_logical_replication_slot`). Full snapshot export with consistent point requires the replication protocol which tokio-postgres doesn't support
- **Slot management**: Uses SQL functions instead of replication protocol commands due to tokio-postgres limitations

### PostgreSQL Type Handling

#### Fully Supported Types
- **Boolean**: `BOOL`
- **Integers**: `INT2`, `INT4`, `INT8` (SMALLINT, INTEGER, BIGINT)
- **Floating point**: `FLOAT4`, `FLOAT8` (REAL, DOUBLE PRECISION)
- **Text**: `TEXT`, `VARCHAR`, `CHAR`, `BPCHAR`, `NAME`
- **Binary**: `BYTEA`
- **UUID**: `UUID`
- **JSON**: `JSON`, `JSONB`
- **Date/Time**: `DATE`, `TIMESTAMP`, `TIMESTAMPTZ`
- **Numeric**: `NUMERIC`/`DECIMAL` (see caveat below)
- **Arrays**: Single-dimensional arrays of supported types

#### NUMERIC Type Caveat
NUMERIC values are decoded from PostgreSQL binary format (base-10000 digits) to string representation, then re-encoded to binary for target. This works correctly for typical values but:
- Extreme precision values (thousands of digits) may have edge cases
- NaN, Infinity special values are handled
- The roundtrip is: binary → string → binary (not zero-copy)

#### Generated Columns Caveat
- **PostgreSQL 12+ required**: `GENERATED ALWAYS AS` columns require PostgreSQL 12 or later
- Tests automatically skip on older PostgreSQL versions

#### JSONB Parameters Caveat
When using JSONB with tokio-postgres parameters:
- Must use `serde_json::Value`, not `String`
- Direct string-to-JSONB conversion fails with "cannot convert between String and jsonb"

#### Partially Supported Types (Stored as Raw Bytes)
These types are copied byte-for-byte without interpretation. They work for homogeneous PostgreSQL-to-PostgreSQL replication but are not decoded/validated:
- **Multi-dimensional arrays**: Stored as bytes, not fully decoded
- **MONEY**: Currency type
- **TIME**: Time without timezone
- **TIMETZ**: Time with timezone
- **INTERVAL**: Time intervals
- **Network types**: `CIDR`, `INET`, `MACADDR`, `MACADDR8`
- **Geometric types**: `POINT`, `LINE`, `LSEG`, `BOX`, `PATH`, `POLYGON`, `CIRCLE`
- **Bit strings**: `BIT`, `VARBIT`
- **XML**: XML data type
- **Range types**: `INT4RANGE`, `INT8RANGE`, `NUMRANGE`, `TSRANGE`, `TSTZRANGE`, `DATERANGE`
- **Custom/composite types**: User-defined types

#### Unsupported Types
- **Large objects**: `OID` references to large objects (pg_largeobject)
- **Full-text search**: `TSVECTOR`, `TSQUERY` (can be added if needed)

### Schema Handling

#### Supported
- Multiple schemas
- Foreign key constraints (created after data load)
- Unique constraints and indexes
- Check constraints
- NOT NULL constraints
- Default values
- Quoted identifiers (case-sensitive names, reserved words)

#### Caveats
- **Sequences**: Created but values not synchronized (use `setval()` after snapshot)
- **Partitioned tables**: Parent table only, partitions handled separately
- **Materialized views**: Not replicated (must be refreshed on target)
- **Triggers**: Disabled during COPY, must be re-enabled
- **Row-level security**: Policies not replicated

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
- **Integration tests**: `cargo test --workspace -- --include-ignored` (requires Docker)
- **Coverage target**: 70%+

### Test Coverage by Module
- `scry-backfill-core`: 45 tests (config, resilience, rate limiter, protocol types, orchestrator)
- `scry-backfill-pg`: 51 unit tests + 68 integration tests

### Integration Test Structure
```
scry-backfill-pg/tests/
├── common/mod.rs             # Test infrastructure (PostgresContainer, SQL helpers)
├── integration_connection.rs # Connection lifecycle, concurrent connections
├── integration_types.rs      # All PostgreSQL types (bool, int, float, text, bytea, uuid, json, arrays, timestamps)
├── integration_copy.rs       # COPY binary protocol read/write, roundtrip verification
├── integration_target.rs     # Target writer operations, transactions, progress tracking
├── integration_schema.rs     # Foreign keys, constraints, indexes, quoted identifiers
├── integration_replication.rs # Replication slot management, WAL position tracking
└── integration_e2e.rs        # Full end-to-end snapshot workflows
```

### Running Integration Tests
```bash
# Run all tests including integration (requires Docker)
cargo test --workspace -- --include-ignored

# Run specific integration test file
cargo test --test integration_connection -- --include-ignored

# Run with output for debugging
cargo test --test integration_e2e -- --include-ignored --nocapture
```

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
3. ~~Add integration tests with testcontainers-modules for PostgreSQL~~ ✓
4. Add full CDC streaming using `postgres_replication` crate or custom protocol handler
5. Implement the event receiver for real-time CDC from scry proxy
6. Implement dead letter queue for failed change events

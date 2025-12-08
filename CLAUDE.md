# scry-backfill

Database replication system for creating test copies of production databases.

## Quick Start

```bash
# Build
cargo build --release

# Run with default config
./target/release/scry-backfill-pg --config scry-backfill.toml

# Or with environment variables
export SCRY_BACKFILL_SOURCE__HOST="prod-db.example.com"
export SCRY_BACKFILL_SOURCE__PASSWORD="secret"
export SCRY_BACKFILL_TARGET__HOST="test-db.example.com"
export SCRY_BACKFILL_TARGET__PASSWORD="secret"
./target/release/scry-backfill-pg
```

## Complete Workflow Example

### 1. Configure Source PostgreSQL

Ensure the source database has logical replication enabled:

```sql
-- postgresql.conf (requires restart)
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4

-- Create replication user
CREATE USER replication_user WITH REPLICATION PASSWORD 'secret';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO replication_user;
```

### 2. Create Configuration File

```toml
# scry-backfill.toml

[backfill]
mode = "hybrid"  # "snapshot", "cdc", or "hybrid"
include_tables = []  # Empty = all tables
exclude_tables = ["_audit_log", "_migrations"]
checkpoint_interval_secs = 10

[source]
host = "prod-db.example.com"
port = 5432
database = "production"
user = "replication_user"
# password via env: SCRY_BACKFILL_SOURCE__PASSWORD
replication_slot = "scry_backfill"
publication_name = "scry_backfill"

[target]
host = "test-db.example.com"
port = 5432
database = "test_copy"
user = "admin"
# password via env: SCRY_BACKFILL_TARGET__PASSWORD

[rate_limiter]
enabled = true
max_rows_per_second = 10000
max_bytes_per_second = 10485760  # 10 MB/s

[wal_monitor]
enabled = true
check_interval_secs = 30
disk_warning_threshold_percent = 70
disk_critical_threshold_percent = 85
max_wal_bytes_warning = 10737418240   # 10 GB
max_wal_bytes_critical = 53687091200  # 50 GB
```

### 3. Run the Backfill

```bash
# Set passwords via environment
export SCRY_BACKFILL_SOURCE__PASSWORD="prod_password"
export SCRY_BACKFILL_TARGET__PASSWORD="test_password"

# Check connectivity first
./target/release/scry-backfill-pg check-connections

# Validate configuration
./target/release/scry-backfill-pg validate-config

# Run the backfill (hybrid mode: snapshot then CDC)
./target/release/scry-backfill-pg run

# Monitor slot status
./target/release/scry-backfill-pg slot-status

# View progress checkpoint
./target/release/scry-backfill-pg checkpoint

# Cleanup when done
./target/release/scry-backfill-pg cleanup
```

### 4. Monitor Progress

The system logs structured events:

```
INFO Starting PostgreSQL backfill orchestrator mode=Hybrid
INFO Setting up replication...
INFO Snapshot position captured position="0/16B9188"
INFO Starting table snapshot table=public.users
INFO Table snapshot completed table=public.users rows=50000 bytes=4500000
INFO Snapshot complete, transitioning to CDC streaming from_lsn="0/16B9188" snapshot_tables=5
INFO Starting CDC streaming from="0/16B9188"
INFO CDC checkpoint position="0/16BC000" events=1234 total_events=5678 transactions=45
```

## Architecture

- **scry-backfill-core**: Shared abstractions (traits, config, resilience, observability)
- **scry-backfill-pg**: PostgreSQL implementation (logical replication, COPY snapshot, CDC streaming)

## Sister Repositories

- `../scry` - Database proxy that captures query events
- `../scry-protocol` - Shared event types and serialization (FlatBuffers)

## Key Commands

```bash
# Run with default config
cargo run -p scry-backfill-pg

# Run unit tests (fast, <1s)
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
- [x] Observability (metrics with CDC-specific fields, health checks)
- [x] CLI binary (validate-config, check-connections, slot-status, checkpoint, cleanup)

### PostgreSQL Implementation (Complete)
- [x] Type system (`types.rs`) - OID constants, binary encode/decode for all major types
- [x] pgoutput decoder (`pgoutput.rs`) - Full logical decoding protocol
- [x] COPY binary decoder (`copy_decoder.rs`) - Streaming snapshot reads
- [x] COPY binary writer (`copy_writer.rs`) - High-performance bulk writes
- [x] DDL generation (`ddl.rs`) - CREATE TABLE, INSERT, UPDATE, DELETE, UPSERT
- [x] Replication management (`replication.rs`) - Slot create/drop/status, CDC streaming
- [x] Source connector (`source/mod.rs`) - snapshot_table(), start_cdc(), stop_cdc()
- [x] Target writer (`target/mod.rs`) - write_batch(), apply_change(), ensure_table()

### CDC Streaming (Complete)
- [x] CDC client (`cdc_client.rs`) - PostgreSQL replication protocol implementation
- [x] WAL monitor (`wal_monitor.rs`) - Background WAL retention monitoring
- [x] Slot-based consistency - Create slot BEFORE snapshot to hold WAL
- [x] Seamless snapshot-to-CDC transition
- [x] WAL retention safeguards (configurable thresholds, auto-cleanup on critical)
- [x] Full observability (mode indicator, lag metrics, throughput, keepalives, restarts)
- [x] Transaction boundary preservation (Begin/Commit events)

### Orchestrator (Complete)
- [x] Hybrid orchestrator - Wire up source/target with orchestration loop
- [x] Graceful shutdown handling with checkpoint persistence
- [x] Resume from checkpoint support
- [x] Table filtering (include/exclude lists)
- [x] Rate limiting integration
- [x] WAL monitor integration with emergency shutdown on critical alerts

### Unified FlatBuffers Event Format (Complete)
- [x] FlatBuffers schema (`../scry-protocol/schema/database_event.fbs`)
- [x] COPY decoder emits `DatabaseEvent`
- [x] pgoutput decoder emits `DatabaseEvent`
- [x] Target writer accepts `DatabaseEvent`
- [x] Zero-copy binary passthrough for PG-to-PG replication

### Integration Tests (Complete)
- [x] Test infrastructure (`tests/common/mod.rs`) - PostgresContainer, CdcPostgresContainer
- [x] Connection tests (`integration_connection.rs`)
- [x] Type system tests (`integration_types.rs`)
- [x] COPY protocol tests (`integration_copy.rs`)
- [x] Target writer tests (`integration_target.rs`)
- [x] Schema tests (`integration_schema.rs`)
- [x] Replication tests (`integration_replication.rs`)
- [x] End-to-end tests (`integration_e2e.rs`)
- [x] CDC tests (`integration_cdc.rs`) - Slot creation, publication, streaming lifecycle
- [x] WAL monitor tests (`integration_wal_monitor.rs`)

### Remaining Work
- [ ] Event receiver (HTTP/2) - For real-time CDC events from scry proxy
- [ ] Dead letter queue - For failed change events
- [ ] Prometheus metrics endpoint - Currently using atomic counters

## PostgreSQL Module Structure

```
scry-backfill-pg/src/
├── main.rs              # CLI entry point & PostgresOrchestrator
├── protocol.rs          # BackfillProtocol implementation
├── types.rs             # PostgreSQL type OIDs, binary encode/decode (~900 lines)
├── source/
│   ├── mod.rs           # PostgresSourceConnector implementation
│   ├── cdc_client.rs    # CDC streaming client (replication protocol)
│   ├── copy_decoder.rs  # COPY binary format streaming decoder
│   ├── pgoutput.rs      # pgoutput logical decoding protocol decoder
│   ├── replication.rs   # Replication slot management & stream
│   └── wal_monitor.rs   # Background WAL retention monitoring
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

### CDC Streaming
- Implements PostgreSQL replication protocol directly (no libpq dependency)
- Handles XLogData and PrimaryKeepalive messages
- Sends StandbyStatusUpdate feedback for LSN acknowledgment
- Reconnection with backoff on stream errors

### WAL Retention Monitoring
- Background task monitors `pg_wal_lsn_diff()` and disk usage via `sysinfo`
- Warning threshold: logs warning, emits metric
- Critical threshold: drops replication slot, saves progress, exits with error
- Prevents disk exhaustion from slow consumers

### Type Handling
- Binary format encode/decode for: bool, int2/4/8, float4/8, text, bytea, uuid, json/jsonb, timestamp, timestamptz, date, numeric, arrays
- Zero-copy binary passthrough for all PostgreSQL types in COPY path
- TOAST unchanged values handled correctly in CDC UPDATE operations

### Bulk Writes
- Uses `COPY table FROM STDIN WITH (FORMAT binary)` for maximum performance
- Buffered writes with configurable flush threshold
- 5-10x faster than individual INSERT statements

### CDC Apply
- Transaction boundary preservation (BEGIN/COMMIT wrapping)
- Prepared statement pattern for INSERT/UPDATE/DELETE
- Primary key-based row identification for UPDATE/DELETE

## Configuration

Environment variables use `SCRY_BACKFILL_` prefix with `__` for nesting:
- `SCRY_BACKFILL_SOURCE__HOST` - Source database host
- `SCRY_BACKFILL_SOURCE__PASSWORD` - Source database password (secret)
- `SCRY_BACKFILL_TARGET__HOST` - Target database host
- `SCRY_BACKFILL_BACKFILL__MODE` - Operation mode (snapshot, cdc, hybrid)
- `SCRY_BACKFILL_RATE_LIMITER__MAX_ROWS_PER_SECOND` - Rate limit
- `SCRY_BACKFILL_WAL_MONITOR__ENABLED` - Enable WAL monitoring
- `SCRY_BACKFILL_WAL_MONITOR__DISK_CRITICAL_THRESHOLD_PERCENT` - Critical disk threshold
- `SCRY_BACKFILL_LOG` - Log level filter (e.g., "info,scry_backfill=debug")

## Testing

- **Unit tests**: `cargo test --workspace` (57+ tests, no Docker, <1s)
- **Integration tests**: `cargo test --workspace -- --include-ignored` (requires Docker)
- **Coverage target**: 70%+

### Integration Test Structure
```
scry-backfill-pg/tests/
├── common/mod.rs             # Test infrastructure (PostgresContainer, CdcPostgresContainer)
├── integration_connection.rs # Connection lifecycle, concurrent connections
├── integration_types.rs      # All PostgreSQL types end-to-end
├── integration_copy.rs       # COPY binary protocol read/write
├── integration_target.rs     # Target writer operations, transactions
├── integration_schema.rs     # Foreign keys, constraints, indexes
├── integration_replication.rs # Replication slot management
├── integration_e2e.rs        # Full end-to-end snapshot workflows
├── integration_cdc.rs        # CDC streaming tests
└── integration_wal_monitor.rs # WAL monitor tests
```

## Error Handling

- Never use `unwrap()` or `expect()` in production code
- Use `anyhow::Context` for error propagation
- Custom error types with `thiserror`
- Clippy lints enforced: `unwrap_used`, `expect_used`, `panic` = deny

## Known Limitations

### Logical Replication Requirements
- **wal_level=logical**: PostgreSQL must be configured with `wal_level=logical`
- **Permissions**: User needs REPLICATION attribute and SELECT on tables

### Schema Handling Caveats
- **Sequences**: Created but values not synchronized (use `setval()` after snapshot)
- **Partitioned tables**: Parent table only, partitions handled separately
- **Materialized views**: Not replicated (must be refreshed on target)
- **Triggers**: Disabled during COPY, must be re-enabled
- **Row-level security**: Policies not replicated

### Unsupported Types
- **Large objects**: `OID` references to pg_largeobject
- **Full-text search**: `TSVECTOR`, `TSQUERY` (can be added if needed)

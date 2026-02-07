# scry-backfill

Database replication system that streams PostgreSQL data to scry-platform for shadow database testing.

## Architecture Overview

```
Source PostgreSQL → scry-backfill → Producer (HTTP/2)
                                    └─→ scry-platform → Queue → CDC Processor → Shadow DB
```

Events are streamed via HTTP/2 to scry-platform using the FlatBuffers `DatabaseEventBatch` format.

## Quick Start

```bash
# Build
cargo build --release

# Run with default config
./target/release/scry-backfill-pg --config scry-backfill.toml

# Or with environment variables
export SCRY_BACKFILL_SOURCE__HOST="prod-db.example.com"
export SCRY_BACKFILL_SOURCE__PASSWORD="secret"
export SCRY_BACKFILL_PRODUCER__SHADOW_ID="my-shadow-db"
export SCRY_BACKFILL_PRODUCER__ENDPOINT="http://scry-platform:8080/events/cdc/binary"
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
# checkpoint_path = "/var/lib/scry-backfill/checkpoint.json"  # Optional, auto-detected

[source]
host = "prod-db.example.com"
port = 5432
database = "production"
user = "replication_user"
# password via env: SCRY_BACKFILL_SOURCE__PASSWORD
replication_slot = "scry_backfill"
publication_name = "scry_backfill"

[producer]
shadow_id = "my-shadow-db"  # Required - identifies the shadow instance
endpoint = "http://scry-platform:8080/events/cdc/binary"
# auth_token via env: SCRY_BACKFILL_PRODUCER__AUTH_TOKEN
connect_timeout_secs = 30
request_timeout_secs = 60
max_retries = 3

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

[resilience]
connection_retry_timeout_secs = 60  # How long to retry connecting to source DB
```

### 3. Run the Backfill

```bash
# Set passwords via environment
export SCRY_BACKFILL_SOURCE__PASSWORD="prod_password"
export SCRY_BACKFILL_PRODUCER__SHADOW_ID="my-shadow"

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

The system logs structured events with clear phase transitions:

```
INFO Starting scry-backfill-pg mode=Hybrid source_host="prod-db" shadow_id="my-shadow"
INFO === Starting Fresh Backfill ===
INFO   1. Schema/DDL extraction
INFO   2. Snapshot tables (FK constraints disabled)
INFO   3. Re-enable FK constraints
INFO   4. CDC streaming
INFO Setting up replication...
INFO Snapshot position captured position="0/16B9188"
INFO === PHASE: Schema/DDL Extraction ===
INFO Extracting DDL... category="Schema"
INFO Sending DDL statements category="Schema" count=2
INFO Extracting DDL... category="Table"
INFO Sending DDL statements category="Table" count=15
INFO === Schema/DDL extraction complete ===
INFO === PHASE: Snapshot ===
INFO Disabling foreign key constraints...
INFO Starting table snapshot table=public.users
INFO Table snapshot completed table=public.users rows=50000
INFO Re-enabling foreign key constraints...
INFO === Snapshot complete, transitioning to CDC streaming ===
INFO === PHASE: CDC Streaming from 0/16B9188 ===
INFO CDC checkpoint position="0/16BC000" events=1234 transactions=45
```

## Sister Repositories

- `../scry` - Database proxy that captures query events
- `../scry-protocol` - Shared event types and serialization (FlatBuffers)
- `../scry-platform` - Platform that receives events and manages shadow databases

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
- [x] Core traits (BackfillProtocol, SourceConnector)
- [x] Resilience layer (retry with exponential backoff, circuit breaker)
- [x] Rate limiter (token bucket with dual row/byte limits)
- [x] Observability (metrics with CDC-specific fields, health checks)
- [x] CLI binary (validate-config, check-connections, slot-status, checkpoint, cleanup)
- [x] File-based progress checkpoints (JSON format)

### PostgreSQL Source Implementation (Complete)
- [x] Type system (`types.rs`) - OID constants, binary encode/decode for all major types
- [x] pgoutput decoder (`pgoutput.rs`) - Full logical decoding protocol
- [x] COPY binary decoder (`copy_decoder.rs`) - Streaming snapshot reads
- [x] Replication management (`replication.rs`) - Slot create/drop/status, CDC streaming
- [x] Source connector (`source/mod.rs`) - snapshot_table(), start_cdc(), stop_cdc()

### Producer / Event Streaming (Complete)
- [x] HTTP/2 streaming client for scry-platform
- [x] FlatBuffers `DatabaseEventBatch` serialization
- [x] Control signals (DisableForeignKeys, EnableForeignKeys, SequenceSync)
- [x] Retry with backoff on connection failures
- [x] Shadow ID routing headers

### CDC Streaming (Complete)
- [x] CDC client (`cdc_client.rs`) - PostgreSQL replication protocol implementation
- [x] WAL monitor (`wal_monitor.rs`) - Background WAL retention monitoring
- [x] Slot-based consistency - Create slot BEFORE snapshot to hold WAL
- [x] Seamless snapshot-to-CDC transition
- [x] WAL retention safeguards (configurable thresholds, auto-cleanup on critical)
- [x] Full observability (mode indicator, lag metrics, throughput, keepalives, restarts)
- [x] Transaction boundary preservation (Begin/Commit events)

### Orchestrator (Complete)
- [x] Hybrid orchestrator - Stream events to producer
- [x] DDL/Schema extraction phase (schemas, types, sequences, tables, indexes, constraints, FKs, triggers, views)
- [x] Graceful shutdown handling with checkpoint persistence
- [x] Resume from file-based checkpoint with DDL category tracking
- [x] Table filtering (include/exclude lists)
- [x] Rate limiting integration
- [x] WAL monitor integration with emergency shutdown on critical alerts
- [x] Clear phase transition logging

### Unified FlatBuffers Event Format (Complete)
- [x] FlatBuffers schema (`../scry-protocol/schema/database_event.fbs`)
- [x] COPY decoder emits `DatabaseEvent`
- [x] pgoutput decoder emits `DatabaseEvent`
- [x] Zero-copy binary passthrough for PostgreSQL types

## PostgreSQL Module Structure

```
scry-backfill-pg/src/
├── main.rs              # CLI entry point & PostgresOrchestrator
├── protocol.rs          # BackfillProtocol implementation
├── types.rs             # PostgreSQL type OIDs, binary encode/decode (~900 lines)
├── producer/
│   └── stream.rs        # HTTP/2 streaming client for scry-platform
└── source/
    ├── mod.rs           # PostgresSourceConnector implementation
    ├── cdc_client.rs    # CDC streaming client (replication protocol)
    ├── copy_decoder.rs  # COPY binary format streaming decoder
    ├── ddl_extractor.rs # DDL extraction from PostgreSQL system catalogs
    ├── pgoutput.rs      # pgoutput logical decoding protocol decoder
    ├── replication.rs   # Replication slot management & stream
    └── wal_monitor.rs   # Background WAL retention monitoring
```

## Default Workflow (Hybrid Mode)

When `shadow_id` is configured and the backfill runs in hybrid mode, the complete workflow is:

```
1. Setup replication (create slot + publication)
2. Capture snapshot LSN position
3. DDL/Schema extraction phase:
   - Schemas (CREATE SCHEMA IF NOT EXISTS)
   - Enum types (wrapped in exception handler)
   - Sequences (CREATE SEQUENCE IF NOT EXISTS)
   - Tables (CREATE TABLE IF NOT EXISTS with PKs)
   - Indexes (CREATE INDEX IF NOT EXISTS)
   - Constraints (check, unique via DO blocks)
   - Foreign keys (via DO blocks - sent last)
   - Triggers (DROP IF EXISTS + CREATE)
   - Views (CREATE OR REPLACE)
4. Emit DisableForeignKeys signal
5. Snapshot all tables (COPY binary protocol)
6. Emit SequenceSync signal
7. Emit EnableForeignKeys signal
8. Start CDC streaming from captured LSN
```

All DDL statements are idempotent and safe to replay on restart.

### Durable Restart Support

The checkpoint tracks progress at multiple levels:
- `state`: Current phase (Idle, ExtractingSchema, Snapshotting, Streaming, Completed)
- `ddl_phase_complete`: Whether DDL extraction finished
- `ddl_categories_sent`: Which DDL categories have been transmitted
- `completed_tables`: Tables fully snapshotted
- `last_position`: LSN for CDC resume

On restart:
- If crashed during DDL: skip sent categories, re-send current category (idempotent)
- If crashed during snapshot: skip DDL, skip completed tables, resume current table
- If crashed during CDC: skip DDL + snapshot, resume from last LSN

## Key Implementation Details

### Authentication
- Supports cleartext, MD5, and SCRAM-SHA-256 (PostgreSQL 14+ default)
- Uses `postgres-protocol` SASL implementation for SCRAM
- Channel binding not supported (NoTls connections only)

### Snapshot (COPY Protocol)
- Uses `COPY table TO STDOUT WITH (FORMAT binary)` for efficient bulk reads
- Streaming decoder that yields rows as they arrive (no full table buffering)
- Supports exported snapshots for consistency with replication slot
- Events streamed to producer in batches

### CDC Streaming
- Implements PostgreSQL replication protocol directly (no libpq dependency)
- Handles XLogData and PrimaryKeepalive messages
- Sends StandbyStatusUpdate feedback for LSN acknowledgment
- Reconnection with backoff on stream errors
- Events sent to producer in real-time

### WAL Retention Monitoring
- Background task monitors `pg_wal_lsn_diff()` and disk usage via `sysinfo`
- Warning threshold: logs warning, emits metric
- Critical threshold: drops replication slot, saves progress, exits with error
- Prevents disk exhaustion from slow consumers

### Type Handling
- Binary format encode/decode for: bool, int2/4/8, float4/8, text, bytea, uuid, json/jsonb, timestamp, timestamptz, date, numeric, arrays
- Zero-copy binary passthrough for all PostgreSQL types
- TOAST unchanged values handled correctly in CDC UPDATE operations

### Progress Checkpoints
- File-based JSON checkpoints (auto-detected path, see Configuration section)
- Atomic writes (temp file + rename)
- Tracks: state, DDL phase completion, DDL categories sent, completed tables, last LSN position, CDC event counts

## Configuration

Environment variables use `SCRY_BACKFILL_` prefix with `__` for nesting:
- `SCRY_BACKFILL_SOURCE__HOST` - Source database host
- `SCRY_BACKFILL_SOURCE__PASSWORD` - Source database password (secret)
- `SCRY_BACKFILL_PRODUCER__SHADOW_ID` - Shadow instance ID (required)
- `SCRY_BACKFILL_PRODUCER__ENDPOINT` - Platform endpoint URL
- `SCRY_BACKFILL_PRODUCER__AUTH_TOKEN` - Optional auth token
- `SCRY_BACKFILL_BACKFILL__MODE` - Operation mode (snapshot, cdc, hybrid)
- `SCRY_BACKFILL_BACKFILL__CHECKPOINT_PATH` - Checkpoint file path (auto-detected if not set)
- `SCRY_BACKFILL_RATE_LIMITER__MAX_ROWS_PER_SECOND` - Rate limit
- `SCRY_BACKFILL_RESILIENCE__CONNECTION_RETRY_TIMEOUT_SECS` - Connection retry timeout (default: 60)
- `SCRY_BACKFILL_WAL_MONITOR__ENABLED` - Enable WAL monitoring
- `SCRY_BACKFILL_WAL_MONITOR__DISK_CRITICAL_THRESHOLD_PERCENT` - Critical disk threshold
- `SCRY_BACKFILL_LOG` - Log level filter (e.g., "info,scry_backfill=debug")

### Checkpoint Path Auto-Detection

The checkpoint file path is automatically detected using this priority:
1. `/var/lib/scry-backfill/checkpoint.json` - if directory exists (Docker/production)
2. `~/.scry-backfill/checkpoint.json` - if home directory is available
3. `.scry-backfill/checkpoint.json` - fallback (relative to current directory)

The Dockerfile creates `/var/lib/scry-backfill` with correct permissions, so Docker deployments work without configuration.

## Testing

- **Unit tests**: `cargo test --workspace` (48+ tests, no Docker, <1s)
- **Integration tests**: `cargo test --workspace -- --include-ignored` (requires Docker)
- **Coverage target**: 70%+

### Integration Test Structure
```
scry-backfill-pg/tests/
├── common/mod.rs             # Test infrastructure (PostgresContainer, CdcPostgresContainer)
├── integration_connection.rs # Connection lifecycle, concurrent connections
├── integration_types.rs      # All PostgreSQL types end-to-end
├── integration_copy.rs       # COPY binary protocol reads
├── integration_schema.rs     # Foreign keys, constraints, indexes
├── integration_replication.rs # Replication slot management
├── integration_e2e.rs        # Full snapshot workflows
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

### Unsupported Types
- **Large objects**: `OID` references to pg_largeobject
- **Full-text search**: `TSVECTOR`, `TSQUERY` (can be added if needed)

# Debugging Guide

This document provides troubleshooting guidance for common issues, diagnostic commands, and performance tuning.

## CLI Diagnostic Commands

### Validate Configuration

```bash
scry-backfill-pg validate-config
```

Checks:
- Configuration file syntax
- All validation rules
- Reports specific validation errors

### Check Database Connectivity

```bash
scry-backfill-pg check-connections
```

Tests:
- Source database connection
- Target database connection
- Reports connection errors with context

### View Replication Slot Status

```bash
scry-backfill-pg slot-status
```

Shows:
- Slot existence
- Active status
- Restart LSN
- Confirmed flush LSN

### View Current Progress

```bash
scry-backfill-pg checkpoint
```

Displays:
- Current backfill state
- Completed tables count
- Last LSN position

### Cleanup Replication Resources

```bash
scry-backfill-pg cleanup
```

Removes:
- Replication slot
- Publication

Use when:
- Starting fresh
- Slot is stuck/abandoned
- Changing configuration

## Log Levels

### Setting Log Level

```bash
# Via environment variable (recommended)
SCRY_BACKFILL_LOG="info" scry-backfill-pg

# Via CLI flag
scry-backfill-pg --log debug

# Via config file
[observability]
log_filter = "info"
```

### Log Level Reference

| Level | Use Case |
|-------|----------|
| `error` | Only errors |
| `warn` | Errors and warnings |
| `info` | Normal operation (default) |
| `debug` | Detailed operation info |
| `trace` | Very verbose, including data |

### Module-Specific Logging

```bash
# Debug specific module
SCRY_BACKFILL_LOG="info,scry_backfill_pg::source=debug"

# Debug multiple modules
SCRY_BACKFILL_LOG="info,scry_backfill_pg::source=debug,scry_backfill_pg::target=debug"

# Trace type conversion
SCRY_BACKFILL_LOG="info,scry_backfill_pg::types=trace"

# Debug rate limiting
SCRY_BACKFILL_LOG="info,scry_backfill_core::rate_limiter=debug"

# Debug circuit breaker
SCRY_BACKFILL_LOG="info,scry_backfill_core::resilience=debug"
```

### Log Output Examples

**Info level (normal operation):**
```
INFO Starting scry-backfill-pg mode=Hybrid source_host="localhost" target_host="localhost"
INFO Connecting to source database... host="localhost"
INFO Connected to PostgreSQL source host="localhost"
INFO Setting up replication...
INFO Creating publication publication="scry_backfill"
INFO Snapshot position captured position="0/16B9188"
INFO Tables to snapshot count=5
INFO Starting table snapshot table="public.users"
INFO Table metadata retrieved table="public.users" columns=4 estimated_rows=1000
INFO Table snapshot completed table="public.users" rows=1000 bytes=45000
INFO Snapshot phase completed
INFO Starting CDC streaming from="0/16B9188"
```

**Debug level (detailed):**
```
DEBUG Connecting to PostgreSQL source host="localhost"
DEBUG COPY query="COPY public.users TO STDOUT WITH (FORMAT binary)"
DEBUG Snapshot progress table="public.users" rows=500 bytes=22500
DEBUG Rate limiter wait rows=1000 bytes=50000 waited_ms=15
DEBUG CDC checkpoint saved position="0/16BA000" events=150
```

**Trace level (very verbose):**
```
TRACE Decoding row field=0 type_oid=23 length=4
TRACE Decoded value field="id" value=Int32(42)
TRACE Writing COPY row columns=4 bytes=45
```

## Common Issues

### Connection Failures

**Symptom:**
```
ERROR Failed to connect to PostgreSQL source
```

**Diagnostic steps:**

1. Verify connectivity:
   ```bash
   pg_isready -h <host> -p <port>
   ```

2. Check credentials:
   ```bash
   psql -h <host> -p <port> -U <user> -d <database>
   ```

3. Verify SSL settings match server requirements:
   ```bash
   # If server requires SSL
   export SCRY_BACKFILL_SOURCE__SSL_MODE="require"
   ```

4. Check `pg_hba.conf` allows connection:
   ```
   # Should include line like:
   host    all    all    <client_ip>/32    md5
   ```

5. Check firewall rules

### Replication Slot Issues

**Symptom:**
```
ERROR Failed to create replication slot
```

**Diagnostic queries:**

```sql
-- Check WAL level
SHOW wal_level;
-- Should be "logical"

-- Check slot limits
SHOW max_replication_slots;
SHOW max_wal_senders;

-- List existing slots
SELECT slot_name, active, restart_lsn
FROM pg_replication_slots;

-- Check user has replication privilege
SELECT rolreplication FROM pg_roles WHERE rolname = 'your_user';
```

**Solutions:**

```sql
-- Set WAL level (requires restart)
ALTER SYSTEM SET wal_level = logical;

-- Increase slot limit (requires restart)
ALTER SYSTEM SET max_replication_slots = 10;
ALTER SYSTEM SET max_wal_senders = 10;

-- Grant replication privilege
ALTER USER your_user REPLICATION;

-- Drop stuck slot
SELECT pg_drop_replication_slot('scry_backfill');

-- Drop publication
DROP PUBLICATION IF EXISTS scry_backfill;
```

**Cleanup command:**
```bash
scry-backfill-pg cleanup
```

### Slot Already Exists

**Symptom:**
```
ERROR slot "scry_backfill" already exists
```

**Solutions:**

1. If abandoned, drop and recreate:
   ```bash
   scry-backfill-pg cleanup
   ```

2. If active from another instance, use different slot name:
   ```toml
   [source]
   replication_slot = "scry_backfill_2"
   ```

### Type Conversion Errors

**Symptom:**
```
ERROR Invalid UTF-8 in text column
ERROR INT4 requires 4 bytes, got 2
```

**Diagnostic:**
```bash
SCRY_BACKFILL_LOG="debug,scry_backfill_pg::types=trace" scry-backfill-pg
```

**Check column types:**
```sql
SELECT a.attname, a.atttypid, pg_catalog.format_type(a.atttypid, a.atttypmod)
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relname = 'your_table' AND a.attnum > 0;
```

**Common causes:**
- Binary/text format mismatch
- Custom type not supported
- Corrupt data in source

**Solutions:**
- Exclude problematic table
- Report unsupported type for implementation

### Rate Limiting Slowness

**Symptom:** Replication is much slower than expected

**Diagnostic:**
```bash
SCRY_BACKFILL_LOG="debug,scry_backfill_core::rate_limiter=debug" scry-backfill-pg
```

Look for:
```
DEBUG Rate limiter wait rows=1000 bytes=50000 waited_ms=500
```

**Solutions:**

```toml
[rate_limiter]
# Increase limits
max_rows_per_second = 50000
max_bytes_per_second = 104857600  # 100 MB/s

# Allow larger bursts
burst_multiplier = 3.0

# Or disable entirely
enabled = false
```

### Progress Not Saving

**Symptom:** Restart always begins from scratch

**Diagnostic:**
```sql
-- Check progress table exists
SELECT * FROM _scry_backfill_progress;

-- Check for data
SELECT progress_data, updated_at FROM _scry_backfill_progress WHERE id = 1;
```

**Common causes:**
- Target database connectivity issues
- Transaction rollback before checkpoint
- Checkpoint interval too long

**Solutions:**
- Verify target connection stays open
- Reduce checkpoint interval:
  ```toml
  [backfill]
  checkpoint_interval_secs = 5
  ```

### CDC Not Receiving Changes

**Symptom:** CDC phase shows no events despite source changes

**Diagnostic queries:**

```sql
-- Check publication includes tables
SELECT * FROM pg_publication_tables WHERE pubname = 'scry_backfill';

-- Check slot is active and advancing
SELECT slot_name, active, restart_lsn, confirmed_flush_lsn
FROM pg_replication_slots WHERE slot_name = 'scry_backfill';

-- Check replica identity
SELECT relname, relreplident FROM pg_class WHERE relname = 'your_table';
-- 'd' = default (PK only), 'f' = full, 'n' = nothing, 'i' = index

-- Check WAL is being generated
SELECT pg_current_wal_lsn();
-- Make a change, then check again
```

**Solutions:**

```sql
-- Add table to publication
ALTER PUBLICATION scry_backfill ADD TABLE your_table;

-- Set replica identity for UPDATE/DELETE old values
ALTER TABLE your_table REPLICA IDENTITY FULL;
```

### Memory Usage

**Symptom:** High memory consumption

**Causes:**
- Large batch size
- Wide rows (BYTEA, JSON, TEXT)
- Buffer accumulation

**Solutions:**

1. Reduce batch size (requires code change):
   ```rust
   const SNAPSHOT_BATCH_SIZE: usize = 500;  // Default is 1000
   ```

2. Exclude large tables:
   ```toml
   [backfill]
   exclude_tables = ["large_blob_table", "audit_log"]
   ```

3. Monitor memory:
   ```bash
   # Linux
   while true; do ps -o pid,rss,vsz -p $(pgrep scry-backfill); sleep 5; done
   ```

### Target Write Failures

**Symptom:**
```
ERROR Failed to execute INSERT
ERROR COPY failed: duplicate key
```

**Diagnostic:**
```bash
SCRY_BACKFILL_LOG="debug,scry_backfill_pg::target=trace" scry-backfill-pg
```

**Common causes:**
- Target table has existing data with conflicting keys
- Schema mismatch between source and target
- Constraint violations

**Solutions:**

```sql
-- Truncate target table before snapshot
TRUNCATE TABLE your_table CASCADE;

-- Or drop and let scry-backfill recreate
DROP TABLE your_table;
```

## Performance Tuning

### Snapshot Performance

| Factor | Recommendation |
|--------|----------------|
| Network | Use same datacenter, minimize latency |
| Batch size | Increase for throughput, decrease for memory |
| Rate limits | Increase or disable if source can handle it |
| PostgreSQL | Tune `work_mem`, `shared_buffers` |
| Target | Use SSD, increase `checkpoint_timeout` |

### CDC Performance

| Factor | Recommendation |
|--------|----------------|
| Transaction batching | Group changes to reduce commit overhead |
| Checkpoint frequency | Balance recovery time vs. overhead |
| Rate limits | Match to target write capacity |
| Replica identity | Use PRIMARY KEY if possible (smaller WAL) |

### PostgreSQL Tuning

**Source database:**
```sql
-- Increase WAL buffers for heavy write loads
ALTER SYSTEM SET wal_buffers = '64MB';

-- Ensure enough WAL for slot lag
ALTER SYSTEM SET max_slot_wal_keep_size = '10GB';
```

**Target database:**
```sql
-- Increase checkpoint timeout during bulk load
ALTER SYSTEM SET checkpoint_timeout = '30min';

-- Increase WAL size
ALTER SYSTEM SET max_wal_size = '4GB';

-- Disable synchronous commit for speed (if data loss acceptable)
SET synchronous_commit = off;
```

## Known Limitations

### CDC Streaming

Full CDC streaming requires PostgreSQL's `COPY BOTH` mode for bidirectional streaming. `tokio-postgres` doesn't expose this directly.

**Workarounds:**
1. Use `postgres_replication` crate (wraps libpq)
2. Custom protocol handler with raw TCP sockets
3. Wait for tokio-postgres to add COPY BOTH support

### Multi-Dimensional Arrays

PostgreSQL arrays with multiple dimensions (e.g., `integer[][]`) are stored as bytes, not fully decoded.

**Workaround:** Flatten arrays in source or exclude tables with multi-dimensional arrays.

### NUMERIC Precision

The NUMERIC type is decoded to string representation. Very large scale/precision values may have formatting issues.

**Workaround:** Cast to FLOAT8 if precision loss is acceptable.

### Sequences

Table sequences are not automatically synchronized.

**Manual fix after snapshot:**
```sql
SELECT setval('table_id_seq', (SELECT MAX(id) FROM table));
```

### Large Objects

PostgreSQL large objects (OID references) are not replicated. Only inline BYTEA columns are supported.

**Workaround:** Migrate large objects separately or convert to BYTEA.

### Foreign Keys

Foreign key constraints are created but not deferred during bulk load.

**Workaround:**
```sql
-- Disable constraints during load
ALTER TABLE child_table DISABLE TRIGGER ALL;

-- Re-enable after load
ALTER TABLE child_table ENABLE TRIGGER ALL;
```

Or order tables by dependency in `include_tables`.

### Concurrent Schema Changes

Schema changes (DDL) during replication are not handled.

**Best practice:** Ensure source schema is stable during initial snapshot.

## Getting Help

1. Check logs with debug level:
   ```bash
   SCRY_BACKFILL_LOG="debug" scry-backfill-pg 2>&1 | tee backfill.log
   ```

2. Validate configuration:
   ```bash
   scry-backfill-pg validate-config
   ```

3. Check connectivity:
   ```bash
   scry-backfill-pg check-connections
   ```

4. Check PostgreSQL logs for errors

5. Review progress:
   ```bash
   scry-backfill-pg checkpoint
   ```

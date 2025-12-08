# Configuration

This document describes the configuration system, all available settings, and validation rules.

## Loading Priority

Configuration follows 12-factor app principles with this priority (highest to lowest):

1. **Environment variables** - `SCRY_BACKFILL_*` prefix, `__` for nesting
2. **Config file** - `scry-backfill.toml` (TOML format)
3. **Compiled defaults** - Sensible defaults for all settings

## Configuration File

Default location: `scry-backfill.toml` in the current directory.

Override with CLI: `scry-backfill-pg --config /path/to/config.toml`

## Complete Configuration Reference

### Backfill Settings

```toml
[backfill]
# Operation mode: "snapshot", "cdc", or "hybrid"
mode = "hybrid"

# Tables to include (empty = all tables)
# Accepts simple names or schema-qualified: "users" or "public.users"
include_tables = []

# Tables to exclude from replication
exclude_tables = []

# How often to save progress checkpoints (seconds)
checkpoint_interval_secs = 10
```

### Source Database

```toml
[source]
# Database host
host = "localhost"

# Database port
port = 5432

# Database name
database = "postgres"

# Database user
user = "postgres"

# Password - USE ENVIRONMENT VARIABLE INSTEAD
# password = "secret"

# Replication slot name (created automatically)
replication_slot = "scry_backfill"

# Publication name for logical replication
publication_name = "scry_backfill"

# Connection timeout in seconds
connect_timeout_secs = 30

# SSL mode: "disable", "allow", "prefer", "require", "verify-ca", "verify-full"
ssl_mode = "prefer"
```

### Target Database

```toml
[target]
# Database host
host = "localhost"

# Database port
port = 5432

# Database name
database = "postgres"

# Database user
user = "postgres"

# Password - USE ENVIRONMENT VARIABLE INSTEAD
# password = "secret"

# Connection timeout in seconds
connect_timeout_secs = 30

# SSL mode
ssl_mode = "prefer"

# Number of connections in the pool (future use)
pool_size = 4
```

### Rate Limiting

```toml
[rate_limiter]
# Enable/disable rate limiting
enabled = true

# Maximum rows per second
max_rows_per_second = 10000

# Maximum bytes per second (10 MB/s default)
max_bytes_per_second = 10485760

# Burst multiplier - allows temporary bursts above the limit
# burst_capacity = limit * burst_multiplier
burst_multiplier = 2.0
```

### WAL Retention Monitoring

```toml
[wal_monitor]
# Enable WAL retention monitoring
enabled = true

# Check interval in seconds
check_interval_secs = 30

# Warning threshold for disk usage percent
# Logs warning when exceeded
disk_warning_threshold_percent = 70

# Critical threshold for disk usage percent
# Drops replication slot and exits when exceeded
disk_critical_threshold_percent = 85

# Maximum WAL retention in bytes before warning (10 GB default)
max_wal_bytes_warning = 10737418240

# Maximum WAL retention in bytes before dropping slot (50 GB default)
max_wal_bytes_critical = 53687091200

# Optional: Path to PostgreSQL data directory for disk monitoring
# If not set, monitors the disk with highest usage
# pg_data_path = "/var/lib/postgresql/16/main"
```

**WAL Monitor Behavior:**

| Threshold | Disk Usage | WAL Retention | Action |
|-----------|------------|---------------|--------|
| Normal | < 70% | < 10 GB | Normal operation |
| Warning | >= 70% | >= 10 GB | Log warning, emit metric |
| Critical | >= 85% | >= 50 GB | Drop slot, save progress, exit with error |

The WAL monitor prevents disk exhaustion when the backfill process falls behind.
When critical thresholds are exceeded, it performs an emergency cleanup:
1. Logs error with details
2. Drops the replication slot (releases WAL)
3. Saves current progress
4. Exits with error code

### Resilience

```toml
[resilience]
# === Retry Settings ===

# Enable retry for transient failures
retry_enabled = true

# Maximum number of retry attempts
retry_max_attempts = 3

# Initial backoff duration (milliseconds)
retry_initial_backoff_ms = 50

# Maximum backoff duration (milliseconds)
retry_max_backoff_ms = 5000

# Backoff multiplier for exponential growth
# Sequence: 50ms → 100ms → 200ms → 400ms → ... → 5000ms (capped)
retry_backoff_multiplier = 2.0

# Jitter factor (0.0 - 1.0) to add randomness and prevent thundering herd
retry_jitter_factor = 0.1


# === Circuit Breaker Settings ===

# Enable circuit breaker for fail-fast behavior
circuit_breaker_enabled = true

# Number of failures before opening the circuit
circuit_breaker_failure_threshold = 5

# Number of successes in half-open state before closing
circuit_breaker_success_threshold = 2

# Time to wait in open state before trying half-open (seconds)
circuit_breaker_open_timeout_secs = 30

# Sliding window for counting failures (seconds)
circuit_breaker_window_secs = 60
```

### Dead Letter Queue (Stub)

```toml
[dlq]
# Enable DLQ for failed events
enabled = true

# Max retries before sending to DLQ
max_retries = 3

# Storage type: "file" or "database"
storage = "file"

# File path for file-based DLQ
file_path = "/var/lib/scry-backfill/dlq"

# Maximum DLQ size in bytes (100 MB default)
max_size_bytes = 104857600

# Maximum number of entries
max_entries = 100000

# Retention period in hours (7 days default)
retention_hours = 168

# Overflow policy: "drop_oldest", "drop_newest", "pause_ingestion"
overflow_policy = "drop_oldest"
```

### Event Receiver (Stub)

```toml
[event_receiver]
# Enable HTTP event receiver
enabled = true

# Listen address (host:port)
listen_address = "0.0.0.0:8080"

# Force HTTP/2 only
http2_only = true

# Auth token - USE ENVIRONMENT VARIABLE INSTEAD
# auth_token = "secret"

# Maximum request body size in bytes (10 MB default)
max_body_size = 10485760

# Request timeout in seconds
request_timeout_secs = 30
```

### Observability

```toml
[observability]
# Enable Prometheus metrics server
enable_metrics_server = true

# Metrics server listen address
metrics_server_address = "0.0.0.0:9090"

# Log level filter
# Examples: "info", "debug", "info,scry_backfill=debug"
log_filter = "info"

# Enable JSON log format (for log aggregation)
json_logs = false
```

## Environment Variables

All configuration values can be set via environment variables with the `SCRY_BACKFILL_` prefix. Use `__` (double underscore) for nested keys.

### Secrets (Always Use Environment Variables)

```bash
# Database passwords
export SCRY_BACKFILL_SOURCE__PASSWORD="source_db_password"
export SCRY_BACKFILL_TARGET__PASSWORD="target_db_password"

# API authentication
export SCRY_BACKFILL_EVENT_RECEIVER__AUTH_TOKEN="api_token"
```

### Common Overrides

```bash
# Source database
export SCRY_BACKFILL_SOURCE__HOST="prod-db.example.com"
export SCRY_BACKFILL_SOURCE__PORT="5432"
export SCRY_BACKFILL_SOURCE__DATABASE="production"
export SCRY_BACKFILL_SOURCE__USER="replication_user"

# Target database
export SCRY_BACKFILL_TARGET__HOST="test-db.example.com"
export SCRY_BACKFILL_TARGET__DATABASE="test_copy"

# Operation mode
export SCRY_BACKFILL_BACKFILL__MODE="snapshot"

# Rate limiting
export SCRY_BACKFILL_RATE_LIMITER__MAX_ROWS_PER_SECOND="5000"
export SCRY_BACKFILL_RATE_LIMITER__MAX_BYTES_PER_SECOND="5242880"

# Logging
export SCRY_BACKFILL_LOG="debug"
# Or more specific:
export SCRY_BACKFILL_LOG="info,scry_backfill_pg::source=debug"
```

### Array Values

For array configuration like `include_tables`, use JSON format:

```bash
export SCRY_BACKFILL_BACKFILL__INCLUDE_TABLES='["users","orders","products"]'
```

## Validation Rules

Configuration is validated on load. The following rules are enforced:

### Rate Limiter (when enabled)

| Rule | Error |
|------|-------|
| `max_rows_per_second > 0` | `ZeroRowRate` |
| `max_bytes_per_second > 0` | `ZeroByteRate` |
| `burst_multiplier >= 1.0` | `InvalidBurstMultiplier` |

### Resilience (when retry enabled)

| Rule | Error |
|------|-------|
| `retry_max_attempts > 0` | `ZeroRetryAttempts` |
| `retry_jitter_factor` in `[0.0, 1.0]` | `InvalidJitterFactor` |
| `retry_backoff_multiplier >= 1.0` | `InvalidBackoffMultiplier` |
| `retry_initial_backoff_ms <= retry_max_backoff_ms` | `BackoffRangeInvalid` |

### Circuit Breaker (when enabled)

| Rule | Error |
|------|-------|
| `circuit_breaker_failure_threshold > 0` | `ZeroFailureThreshold` |
| `circuit_breaker_success_threshold > 0` | `ZeroSuccessThreshold` |

### DLQ (when enabled)

| Rule | Error |
|------|-------|
| `max_entries > 0` | `ZeroDlqEntries` |
| `max_size_bytes > 0` | `ZeroDlqSize` |

### Database Connections

| Rule | Error |
|------|-------|
| `source.host` not empty | `EmptySourceHost` |
| `target.host` not empty | `EmptyTargetHost` |

### Event Receiver (when enabled)

| Rule | Error |
|------|-------|
| `listen_address` not empty | `EmptyListenAddress` |

### Observability (when metrics enabled)

| Rule | Error |
|------|-------|
| `metrics_server_address` not empty | `EmptyMetricsAddress` |

### Backfill

| Rule | Error |
|------|-------|
| `checkpoint_interval_secs > 0` | `ZeroCheckpointInterval` |

## Configuration in Code

### Loading Configuration

```rust
use scry_backfill_core::Config;

// Load from default locations
let config = Config::load()?;

// Load from specific path
let config = Config::load_from_path("my-config")?;  // Loads my-config.toml

// Access values
println!("Mode: {:?}", config.backfill.mode);
println!("Source: {}:{}", config.source.host, config.source.port);
```

### Building Connection Strings

```rust
// Source connection string
let conn_str = config.source.connection_string();
// "host=localhost port=5432 dbname=postgres user=postgres password=secret ..."

// Target connection string
let conn_str = config.target.connection_string();
```

### Duration Helpers

```rust
// Resilience config has helper methods
let initial = config.resilience.initial_backoff();      // Duration
let max = config.resilience.max_backoff();              // Duration
let timeout = config.resilience.circuit_breaker_open_timeout();  // Duration
let window = config.resilience.circuit_breaker_window();         // Duration
```

## Example Configurations

### Minimal Production Config

```toml
[source]
host = "prod-db.example.com"
database = "production"
user = "replication"

[target]
host = "test-db.example.com"
database = "test_copy"
user = "admin"
```

With environment variables:
```bash
export SCRY_BACKFILL_SOURCE__PASSWORD="prod_password"
export SCRY_BACKFILL_TARGET__PASSWORD="test_password"
```

### High-Throughput Config

```toml
[backfill]
mode = "snapshot"
checkpoint_interval_secs = 30

[rate_limiter]
enabled = true
max_rows_per_second = 50000
max_bytes_per_second = 104857600  # 100 MB/s
burst_multiplier = 3.0

[resilience]
retry_max_attempts = 5
retry_initial_backoff_ms = 100
retry_max_backoff_ms = 10000
```

### Conservative/Safe Config

```toml
[backfill]
mode = "hybrid"
checkpoint_interval_secs = 5

[rate_limiter]
enabled = true
max_rows_per_second = 1000
max_bytes_per_second = 1048576  # 1 MB/s
burst_multiplier = 1.5

[resilience]
retry_enabled = true
retry_max_attempts = 5
circuit_breaker_enabled = true
circuit_breaker_failure_threshold = 3
```

### Development Config

```toml
[backfill]
mode = "snapshot"
include_tables = ["users", "orders"]

[source]
host = "localhost"
database = "myapp_dev"
user = "postgres"

[target]
host = "localhost"
database = "myapp_test"
user = "postgres"

[rate_limiter]
enabled = false

[observability]
log_filter = "debug"
```

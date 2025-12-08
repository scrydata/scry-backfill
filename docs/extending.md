# Extending the System

This document describes how to extend scry-backfill with new database backends, PostgreSQL types, metrics, and testing strategies.

## Adding a New Database Backend

### Step 1: Create a New Crate

```bash
cargo new scry-backfill-mysql --lib
```

Add to workspace `Cargo.toml`:
```toml
[workspace]
members = [
    "scry-backfill-core",
    "scry-backfill-pg",
    "scry-backfill-mysql",  # New
]
```

### Step 2: Add Dependencies

In `scry-backfill-mysql/Cargo.toml`:
```toml
[dependencies]
scry-backfill-core = { path = "../scry-backfill-core" }
tokio = { workspace = true }
async-trait = { workspace = true }
anyhow = { workspace = true }
tracing = { workspace = true }

# MySQL-specific
sqlx = { version = "0.7", features = ["mysql", "runtime-tokio"] }
```

### Step 3: Implement SourceConnector

```rust
// scry-backfill-mysql/src/source.rs

use async_trait::async_trait;
use anyhow::{Context, Result};
use scry_backfill_core::config::SourceConfig;
use scry_backfill_core::protocol::{
    ChangeStream, ColumnMetadata, ReplicationPosition, Row, RowStream,
    SourceConnector, TableMetadata, TableRef,
};

pub struct MySqlSourceConnector {
    config: SourceConfig,
    pool: Option<sqlx::MySqlPool>,
}

impl MySqlSourceConnector {
    pub fn new(config: SourceConfig) -> Self {
        Self { config, pool: None }
    }
}

#[async_trait]
impl SourceConnector for MySqlSourceConnector {
    async fn connect(&mut self) -> Result<()> {
        let url = format!(
            "mysql://{}:{}@{}:{}/{}",
            self.config.user,
            self.config.password.as_deref().unwrap_or(""),
            self.config.host,
            self.config.port,
            self.config.database
        );

        let pool = sqlx::MySqlPool::connect(&url)
            .await
            .context("Failed to connect to MySQL")?;

        self.pool = Some(pool);
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        if let Some(pool) = self.pool.take() {
            pool.close().await;
        }
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.pool.is_some()
    }

    async fn get_current_position(&self) -> Result<ReplicationPosition> {
        let pool = self.pool.as_ref()
            .ok_or_else(|| anyhow::anyhow!("Not connected"))?;

        // MySQL uses GTID or binlog position
        let row: (String, u64) = sqlx::query_as("SHOW MASTER STATUS")
            .fetch_one(pool)
            .await?;

        // Encode binlog position as u64
        let position = /* encode position */;
        Ok(ReplicationPosition::new(position))
    }

    async fn list_tables(&self) -> Result<Vec<TableRef>> {
        let pool = self.pool.as_ref()
            .ok_or_else(|| anyhow::anyhow!("Not connected"))?;

        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT table_schema, table_name
             FROM information_schema.tables
             WHERE table_schema NOT IN ('mysql', 'information_schema', 'performance_schema')"
        )
        .fetch_all(pool)
        .await?;

        Ok(rows.into_iter().map(|(s, n)| TableRef::new(s, n)).collect())
    }

    async fn get_table_metadata(&self, table: &TableRef) -> Result<TableMetadata> {
        // Query information_schema.columns for column info
        // Query information_schema.key_column_usage for PKs
        todo!()
    }

    async fn snapshot_table(&self, table: &TableRef) -> Result<RowStream> {
        // Use SELECT * with streaming cursor
        // Or LOAD DATA for bulk operations
        todo!()
    }

    async fn start_cdc(&mut self, from_position: ReplicationPosition) -> Result<ChangeStream> {
        // Connect to MySQL replication stream
        // Parse binlog events
        todo!()
    }

    async fn stop_cdc(&mut self) -> Result<()> {
        todo!()
    }

    async fn setup_replication(&mut self) -> Result<()> {
        // No slot needed for MySQL, but may need GTID setup
        Ok(())
    }

    async fn cleanup_replication(&mut self) -> Result<()> {
        Ok(())
    }
}
```

### Step 4: Implement TargetWriter

```rust
// scry-backfill-mysql/src/target.rs

pub struct MySqlTargetWriter {
    config: TargetConfig,
    pool: Option<sqlx::MySqlPool>,
    in_transaction: bool,
}

#[async_trait]
impl TargetWriter for MySqlTargetWriter {
    async fn write_batch(&mut self, table: &TableRef, rows: Vec<Row>) -> Result<WriteResult> {
        // Use LOAD DATA INFILE or batch INSERT
        // MySQL has 16MB packet limit by default
        todo!()
    }

    async fn apply_change(&mut self, event: &ChangeEvent) -> Result<()> {
        match event.operation {
            ChangeOperation::Insert => {
                // INSERT INTO ... VALUES (...)
            }
            ChangeOperation::Update => {
                // UPDATE ... SET ... WHERE pk = ...
            }
            ChangeOperation::Delete => {
                // DELETE FROM ... WHERE pk = ...
            }
            _ => {}
        }
        Ok(())
    }

    // Implement remaining methods...
}
```

### Step 5: Implement BackfillProtocol

```rust
// scry-backfill-mysql/src/protocol.rs

pub struct MySqlBackfillProtocol;

impl BackfillProtocol for MySqlBackfillProtocol {
    fn name(&self) -> &'static str {
        "mysql"
    }

    fn default_port(&self) -> u16 {
        3306
    }

    fn create_source_connector(&self, config: &SourceConfig) -> Result<Box<dyn SourceConnector>> {
        Ok(Box::new(MySqlSourceConnector::new(config.clone())))
    }

    fn create_target_writer(&self, config: &TargetConfig) -> Result<Box<dyn TargetWriter>> {
        Ok(Box::new(MySqlTargetWriter::new(config.clone())))
    }
}
```

### Step 6: Create CLI Binary

```rust
// scry-backfill-mysql/src/main.rs

use clap::Parser;
use scry_backfill_core::Config;

#[derive(Parser)]
#[command(name = "scry-backfill-mysql")]
struct Cli {
    #[arg(short, long, default_value = "scry-backfill.toml")]
    config: PathBuf,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = Config::load_from_path(/* ... */)?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let mut orchestrator = MySqlOrchestrator::new(config);
        orchestrator.run().await
    })
}
```

## Adding New PostgreSQL Types

### Step 1: Add OID Constant

In `scry-backfill-pg/src/types.rs`:

```rust
pub mod oid {
    // Existing types...

    // New type
    pub const TSQUERY: u32 = 3615;
    pub const TSVECTOR: u32 = 3614;

    // Array variant if needed
    pub const TSQUERY_ARRAY: u32 = 3645;
}
```

### Step 2: Add Decode Function

```rust
pub fn decode_pg_binary(data: &[u8], type_oid: u32) -> Result<Value> {
    match type_oid {
        // Existing cases...

        oid::TSVECTOR => {
            // TSVector binary format:
            // - 4 bytes: number of lexemes
            // - For each lexeme:
            //   - null-terminated string
            //   - 2 bytes: number of positions
            //   - For each position: 2 bytes

            let mut buf = Bytes::copy_from_slice(data);
            let num_lexemes = buf.get_i32();

            let mut lexemes = Vec::new();
            for _ in 0..num_lexemes {
                // Read null-terminated string
                let mut lexeme = String::new();
                loop {
                    let byte = buf.get_u8();
                    if byte == 0 { break; }
                    lexeme.push(byte as char);
                }

                // Read positions
                let num_positions = buf.get_i16();
                let positions: Vec<i16> = (0..num_positions)
                    .map(|_| buf.get_i16())
                    .collect();

                lexemes.push((lexeme, positions));
            }

            // Store as text representation
            let text = lexemes.iter()
                .map(|(l, p)| format!("'{}'{}", l, format_positions(p)))
                .collect::<Vec<_>>()
                .join(" ");

            Ok(Value::Text(text))
        }

        oid::TSQUERY => {
            // TSQuery is more complex - store as text for now
            let text = String::from_utf8(data.to_vec())?;
            Ok(Value::Text(text))
        }

        // ...
    }
}
```

### Step 3: Add Encode Function (if needed)

```rust
pub fn encode_pg_binary(value: &Value, type_oid: u32) -> Result<Option<Vec<u8>>> {
    match (value, type_oid) {
        // Existing cases...

        (Value::Text(s), oid::TSVECTOR) => {
            // Parse text representation back to binary
            // This is complex - may want to just use text format
            todo!()
        }

        // ...
    }
}
```

### Step 4: Add Text Parsing (for CDC)

```rust
pub fn parse_pg_text(text: &str, type_oid: u32) -> Result<Value> {
    match type_oid {
        // Existing cases...

        oid::TSVECTOR | oid::TSQUERY => {
            // Store text representation directly
            Ok(Value::Text(text.to_string()))
        }

        // ...
    }
}
```

### Step 5: Add Array Support (if applicable)

```rust
pub fn is_array(type_oid: u32) -> bool {
    matches!(type_oid,
        // Existing arrays...
        | oid::TSQUERY_ARRAY
        | oid::TSVECTOR_ARRAY
    )
}

pub fn array_element_type(array_oid: u32) -> Option<u32> {
    match array_oid {
        // Existing...
        oid::TSQUERY_ARRAY => Some(oid::TSQUERY),
        oid::TSVECTOR_ARRAY => Some(oid::TSVECTOR),
        _ => None,
    }
}
```

### Step 6: Add Tests

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decode_tsvector() {
        // Binary representation of 'cat':2 'dog':1
        let data = /* construct binary */;
        let result = decode_pg_binary(&data, oid::TSVECTOR).unwrap();

        match result {
            Value::Text(s) => assert!(s.contains("cat")),
            _ => panic!("Expected Text"),
        }
    }

    #[test]
    fn test_tsvector_roundtrip() {
        let original = Value::Text("'cat':2 'dog':1".to_string());
        let encoded = encode_pg_binary(&original, oid::TSVECTOR).unwrap().unwrap();
        let decoded = decode_pg_binary(&encoded, oid::TSVECTOR).unwrap();
        assert_eq!(original, decoded);
    }
}
```

## Adding Metrics

### Step 1: Define Metric Types

In `scry-backfill-core/src/observability/metrics.rs`:

```rust
use std::sync::atomic::{AtomicU64, Ordering};

pub struct Metrics {
    // Counters
    pub rows_snapshot_total: AtomicU64,
    pub rows_cdc_total: AtomicU64,
    pub bytes_transferred: AtomicU64,

    // Gauges
    pub replication_lag_bytes: AtomicU64,
    pub tables_completed: AtomicU64,
    pub tables_remaining: AtomicU64,

    // Error counters
    pub errors_total: AtomicU64,
    pub retries_total: AtomicU64,
    pub circuit_breaker_trips: AtomicU64,

    // Histograms (simplified as counters per bucket)
    pub write_latency_buckets: [AtomicU64; 10],
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            rows_snapshot_total: AtomicU64::new(0),
            rows_cdc_total: AtomicU64::new(0),
            bytes_transferred: AtomicU64::new(0),
            replication_lag_bytes: AtomicU64::new(0),
            tables_completed: AtomicU64::new(0),
            tables_remaining: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
            retries_total: AtomicU64::new(0),
            circuit_breaker_trips: AtomicU64::new(0),
            write_latency_buckets: Default::default(),
        }
    }

    pub fn inc_rows_snapshot(&self, count: u64) {
        self.rows_snapshot_total.fetch_add(count, Ordering::Relaxed);
    }

    pub fn inc_bytes(&self, bytes: u64) {
        self.bytes_transferred.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn set_replication_lag(&self, bytes: u64) {
        self.replication_lag_bytes.store(bytes, Ordering::Relaxed);
    }

    pub fn record_write_latency(&self, duration: Duration) {
        let bucket = match duration.as_millis() {
            0..=1 => 0,
            2..=5 => 1,
            6..=10 => 2,
            11..=25 => 3,
            26..=50 => 4,
            51..=100 => 5,
            101..=250 => 6,
            251..=500 => 7,
            501..=1000 => 8,
            _ => 9,
        };
        self.write_latency_buckets[bucket].fetch_add(1, Ordering::Relaxed);
    }
}
```

### Step 2: Expose Prometheus Endpoint

```rust
// scry-backfill-core/src/observability/server.rs

use axum::{routing::get, Router};
use std::sync::Arc;

pub async fn start_metrics_server(metrics: Arc<Metrics>, addr: &str) -> Result<()> {
    let app = Router::new()
        .route("/metrics", get(metrics_handler))
        .with_state(metrics);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn metrics_handler(State(metrics): State<Arc<Metrics>>) -> String {
    let mut output = String::new();

    // Counters
    writeln!(output, "# HELP scry_backfill_rows_snapshot_total Total rows transferred during snapshot");
    writeln!(output, "# TYPE scry_backfill_rows_snapshot_total counter");
    writeln!(output, "scry_backfill_rows_snapshot_total {}",
        metrics.rows_snapshot_total.load(Ordering::Relaxed));

    writeln!(output, "# HELP scry_backfill_bytes_transferred_total Total bytes transferred");
    writeln!(output, "# TYPE scry_backfill_bytes_transferred_total counter");
    writeln!(output, "scry_backfill_bytes_transferred_total {}",
        metrics.bytes_transferred.load(Ordering::Relaxed));

    // Gauges
    writeln!(output, "# HELP scry_backfill_replication_lag_bytes Replication lag in bytes");
    writeln!(output, "# TYPE scry_backfill_replication_lag_bytes gauge");
    writeln!(output, "scry_backfill_replication_lag_bytes {}",
        metrics.replication_lag_bytes.load(Ordering::Relaxed));

    // Histogram
    writeln!(output, "# HELP scry_backfill_write_latency_seconds Write latency histogram");
    writeln!(output, "# TYPE scry_backfill_write_latency_seconds histogram");
    let buckets = [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, f64::INFINITY];
    let mut cumulative = 0u64;
    for (i, &le) in buckets.iter().enumerate() {
        cumulative += metrics.write_latency_buckets[i].load(Ordering::Relaxed);
        writeln!(output, "scry_backfill_write_latency_seconds_bucket{{le=\"{}\"}} {}",
            if le == f64::INFINITY { "+Inf".to_string() } else { format!("{}", le) },
            cumulative);
    }

    output
}
```

### Step 3: Instrument Code

```rust
// In orchestrator
impl BackfillOrchestrator {
    async fn snapshot_table(&self, table: &TableRef, metrics: &Metrics) -> Result<()> {
        let start = Instant::now();

        // ... existing code ...

        for row in rows {
            // ... write row ...

            metrics.inc_rows_snapshot(1);
            metrics.inc_bytes(row.size_bytes() as u64);
        }

        metrics.record_write_latency(start.elapsed());
        metrics.tables_completed.fetch_add(1, Ordering::Relaxed);

        Ok(())
    }
}
```

## Adding Health Checks

### Define Health Check Trait

```rust
// scry-backfill-core/src/observability/health.rs

#[async_trait]
pub trait HealthCheck: Send + Sync {
    fn name(&self) -> &str;
    async fn check(&self) -> HealthStatus;
}

pub enum HealthStatus {
    Healthy,
    Degraded { message: String },
    Unhealthy { message: String },
}

pub struct HealthChecker {
    checks: Vec<Box<dyn HealthCheck>>,
}

impl HealthChecker {
    pub fn new() -> Self {
        Self { checks: Vec::new() }
    }

    pub fn add_check(&mut self, check: Box<dyn HealthCheck>) {
        self.checks.push(check);
    }

    pub async fn check_all(&self) -> HealthReport {
        let mut components = HashMap::new();
        let mut overall = HealthStatus::Healthy;

        for check in &self.checks {
            let status = check.check().await;

            if !matches!(status, HealthStatus::Healthy) {
                overall = match &overall {
                    HealthStatus::Healthy => status.clone(),
                    HealthStatus::Degraded { .. } if matches!(status, HealthStatus::Unhealthy { .. }) => status.clone(),
                    _ => overall,
                };
            }

            components.insert(check.name().to_string(), status);
        }

        HealthReport { overall, components }
    }
}
```

### Implement Database Health Check

```rust
pub struct DatabaseHealthCheck {
    name: String,
    connector: Arc<RwLock<dyn SourceConnector>>,
}

#[async_trait]
impl HealthCheck for DatabaseHealthCheck {
    fn name(&self) -> &str {
        &self.name
    }

    async fn check(&self) -> HealthStatus {
        let start = Instant::now();

        match self.connector.read().await.is_connected() {
            true => {
                let latency = start.elapsed();
                if latency > Duration::from_secs(5) {
                    HealthStatus::Degraded {
                        message: format!("High latency: {:?}", latency)
                    }
                } else {
                    HealthStatus::Healthy
                }
            }
            false => HealthStatus::Unhealthy {
                message: "Not connected".to_string()
            }
        }
    }
}
```

### Expose Health Endpoint

```rust
async fn health_handler(State(checker): State<Arc<HealthChecker>>) -> impl IntoResponse {
    let report = checker.check_all().await;

    let status_code = match report.overall {
        HealthStatus::Healthy => StatusCode::OK,
        HealthStatus::Degraded { .. } => StatusCode::OK,
        HealthStatus::Unhealthy { .. } => StatusCode::SERVICE_UNAVAILABLE,
    };

    (status_code, Json(report))
}
```

## Testing Strategies

### Unit Tests

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_type_conversion() {
        let value = Value::Int32(42);
        let encoded = encode_pg_binary(&value, oid::INT4).unwrap().unwrap();
        let decoded = decode_pg_binary(&encoded, oid::INT4).unwrap();
        assert_eq!(value, decoded);
    }

    #[tokio::test]
    async fn test_rate_limiter() {
        let limiter = RateLimiter::new(RateLimiterConfig {
            enabled: true,
            max_rows_per_second: 100,
            ..Default::default()
        });

        let start = Instant::now();
        for _ in 0..200 {
            limiter.acquire(1, 100).await;
        }
        let elapsed = start.elapsed();

        // Should take at least 1 second for 200 rows at 100/s
        assert!(elapsed >= Duration::from_secs(1));
    }
}
```

### Integration Tests with testcontainers

```rust
#[cfg(test)]
mod integration_tests {
    use testcontainers::{clients, images::postgres::Postgres};

    #[tokio::test]
    #[ignore]  // Requires Docker
    async fn test_snapshot_table() {
        let docker = clients::Cli::default();
        let postgres = docker.run(Postgres::default());

        let port = postgres.get_host_port_ipv4(5432);
        let config = SourceConfig {
            host: "localhost".to_string(),
            port,
            database: "postgres".to_string(),
            user: "postgres".to_string(),
            password: Some("postgres".to_string()),
            ..Default::default()
        };

        // Set up test data
        let mut connector = PostgresSourceConnector::new(config);
        connector.connect().await.unwrap();

        // Create and populate test table
        // ...

        // Test snapshot
        let stream = connector.snapshot_table(&TableRef::public("test")).await.unwrap();
        let rows: Vec<_> = stream.collect().await;

        assert_eq!(rows.len(), expected_count);
    }
}
```

### Property-Based Testing

```rust
use proptest::prelude::*;

proptest! {
    #[test]
    fn test_lsn_roundtrip(high: u32, low: u32) {
        let original = format!("{:X}/{:X}", high, low);
        let pos = ReplicationPosition::from_pg_lsn(&original).unwrap();
        let back = pos.to_pg_lsn();

        // Normalize (uppercase, no leading zeros)
        assert_eq!(
            original.to_uppercase(),
            back.to_uppercase()
        );
    }

    #[test]
    fn test_int_encode_decode(value: i32) {
        let encoded = encode_pg_binary(&Value::Int32(value), oid::INT4)
            .unwrap()
            .unwrap();
        let decoded = decode_pg_binary(&encoded, oid::INT4).unwrap();
        assert_eq!(Value::Int32(value), decoded);
    }
}
```

### Benchmark Tests

```rust
use criterion::{criterion_group, criterion_main, Criterion};

fn benchmark_copy_decode(c: &mut Criterion) {
    let type_oids = vec![oid::INT4, oid::TEXT, oid::TIMESTAMP];
    let mut decoder = CopyBinaryDecoder::new(type_oids);

    // Pre-generate test data
    let test_data = generate_copy_data(10000);

    c.bench_function("decode 10k rows", |b| {
        b.iter(|| {
            decoder.feed(&test_data);
            while decoder.decode_row().unwrap().is_some() {}
        });
    });
}

fn benchmark_rate_limiter(c: &mut Criterion) {
    let limiter = RateLimiter::new(RateLimiterConfig {
        enabled: true,
        max_rows_per_second: 1_000_000,
        ..Default::default()
    });

    c.bench_function("acquire tokens", |b| {
        b.iter(|| {
            limiter.try_acquire(1, 100);
        });
    });
}

criterion_group!(benches, benchmark_copy_decode, benchmark_rate_limiter);
criterion_main!(benches);
```

## Code Style Guidelines

### Error Handling

```rust
// Good: Context for errors
connection
    .execute(query, &[])
    .await
    .context("Failed to execute query")?;

// Good: Custom error types for public APIs
#[derive(Debug, Error)]
pub enum ValidationError {
    #[error("Invalid port: {0}")]
    InvalidPort(u16),
}

// Bad: unwrap/expect
let result = something.unwrap();  // Denied by lint
```

### Async Patterns

```rust
// Good: Pin streams
let stream = connector.snapshot_table(&table).await?;
tokio::pin!(stream);
while let Some(row) = stream.next().await { /* ... */ }

// Good: Select with shutdown
tokio::select! {
    biased;
    _ = shutdown_rx.changed() => { /* handle shutdown */ }
    event = stream.next() => { /* process event */ }
}
```

### Documentation

```rust
/// Decode a PostgreSQL binary value into our Value enum.
///
/// # Arguments
/// * `data` - The binary data from PostgreSQL
/// * `type_oid` - The PostgreSQL type OID
///
/// # Returns
/// The decoded Value, or an error if decoding fails.
///
/// # Examples
/// ```
/// let value = decode_pg_binary(&[0, 0, 0, 42], oid::INT4)?;
/// assert_eq!(value, Value::Int32(42));
/// ```
pub fn decode_pg_binary(data: &[u8], type_oid: u32) -> Result<Value> {
    // ...
}
```

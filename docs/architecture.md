# Architecture

This document describes the system architecture, core abstractions, and data flow in scry-backfill.

## System Overview

```
┌────────────────────────────────────────────────────────────────────────────┐
│                          PostgresOrchestrator                              │
│                                                                            │
│  ┌──────────────┐    ┌───────────────┐    ┌──────────────────┐            │
│  │SourceConnector│──>│  Rate Limiter │──>│  StreamProducer  │            │
│  │  (Snapshot)   │   │ (Token Bucket)│   │  (HTTP/2)        │───> scry-platform
│  └──────────────┘    └───────────────┘    └──────────────────┘            │
│         │                                          │                       │
│         │                                          │                       │
│  ┌──────────────┐                                  │                       │
│  │  CdcClient   │─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ >│                       │
│  │ (Replication)│                                  │                       │
│  └──────────────┘                                  │                       │
│         │                                          │                       │
│         │              Progress                    │                       │
│         └─────────────┬──────────────────────────►│                       │
│                       │                                                    │
│               ┌───────┴───────┐    ┌───────────────┐                       │
│               │ Checkpointing │    │  WAL Monitor  │──> Alerts             │
│               └───────────────┘    │  (Background) │                       │
│                                    └───────────────┘                       │
│                                                                            │
│               ┌───────────────┐                                            │
│               │    Metrics    │──> Mode, Lag, Throughput, LSN tracking     │
│               └───────────────┘                                            │
└────────────────────────────────────────────────────────────────────────────┘
```

## Design Principles

1. **Trait-based Abstraction** - Core traits enable multiple database backends
2. **Streaming** - Data processed in streams, not buffered entirely in memory
3. **Resumable** - Progress checkpoints enable restart from interruption
4. **Rate-limited** - Protects source/target from overload
5. **Observable** - Structured logging and metrics throughout

## Core Traits

### BackfillProtocol

Factory trait for creating database-specific connectors:

```rust
#[async_trait]
pub trait BackfillProtocol: Send + Sync + 'static {
    /// Protocol name (e.g., "postgres", "mysql")
    fn name(&self) -> &'static str;

    /// Default port for this database
    fn default_port(&self) -> u16;

    /// Create a source connector for reading from the source database
    fn create_source_connector(
        &self,
        config: &SourceConfig,
    ) -> Result<Box<dyn SourceConnector>>;
}
```

> **Note:** Events are streamed to scry-platform via HTTP/2 using the `StreamProducer` in the PostgreSQL implementation, rather than writing directly to a target database.

### SourceConnector

Interface for reading from source databases:

```rust
#[async_trait]
pub trait SourceConnector: Send + Sync {
    // Connection lifecycle
    async fn connect(&mut self) -> Result<()>;
    async fn disconnect(&mut self) -> Result<()>;
    fn is_connected(&self) -> bool;

    // Metadata operations
    async fn get_current_position(&self) -> Result<ReplicationPosition>;
    async fn list_tables(&self) -> Result<Vec<TableRef>>;
    async fn get_table_metadata(&self, table: &TableRef) -> Result<TableMetadata>;

    // Data operations
    async fn snapshot_table(&self, table: &TableRef) -> Result<RowStream>;
    async fn start_cdc(&mut self, from_position: ReplicationPosition) -> Result<ChangeStream>;
    async fn stop_cdc(&mut self) -> Result<()>;

    // Replication management
    async fn setup_replication(&mut self) -> Result<()>;
    async fn cleanup_replication(&mut self) -> Result<()>;
}
```

### StreamProducer

HTTP/2 client for streaming events to scry-platform:

```rust
pub struct StreamProducer {
    client: reqwest::Client,
    endpoint: String,
    shadow_id: String,
    batch_seq: AtomicU64,
}

impl StreamProducer {
    /// Send a batch of database events to the platform.
    pub async fn send_batch(&self, batch: DatabaseEventBatch) -> Result<()>;

    /// Emit a control signal (DisableForeignKeys, EnableForeignKeys, SequenceSync).
    pub async fn emit_control(&self, signal: ControlDirective) -> Result<()>;
}
```

Events are serialized using FlatBuffers (`DatabaseEventBatch`) and streamed to the configured scry-platform endpoint. The producer handles retries with exponential backoff.

## Core Types

### Value Enum

Represents database values with type safety:

```rust
pub enum Value {
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Text(String),
    Bytes(Vec<u8>),
    Json(String),
    Uuid(uuid::Uuid),
    Timestamp(i64),      // Unix microseconds
    Date(i32),           // Unix days
    Array(Vec<Value>),
}
```

### TableRef

Reference to a database table:

```rust
pub struct TableRef {
    pub schema: String,  // e.g., "public"
    pub name: String,    // e.g., "users"
}

impl TableRef {
    pub fn new(schema: impl Into<String>, name: impl Into<String>) -> Self;
    pub fn public(name: impl Into<String>) -> Self;  // public schema
    pub fn qualified_name(&self) -> String;          // "schema.table"
}

// Conversion from strings
let t1: TableRef = "users".into();           // public.users
let t2: TableRef = "myschema.orders".into(); // myschema.orders
```

### ReplicationPosition

Represents a position in the replication stream:

```rust
pub struct ReplicationPosition {
    pub value: u64,  // High 32 bits | Low 32 bits for PostgreSQL LSN
}

impl ReplicationPosition {
    pub const MIN: Self = Self { value: 0 };

    // PostgreSQL LSN conversion
    pub fn from_pg_lsn(lsn: &str) -> Option<Self>;  // "0/16B9188" -> u64
    pub fn to_pg_lsn(&self) -> String;              // u64 -> "0/16B9188"
}
```

### ChangeEvent

Represents a CDC change event:

```rust
pub struct ChangeEvent {
    pub table: TableRef,
    pub operation: ChangeOperation,  // Insert, Update, Delete, Begin, Commit
    pub position: ReplicationPosition,
    pub transaction_id: Option<u64>,
    pub timestamp: Option<SystemTime>,
    pub new_row: Option<Row>,        // For INSERT, UPDATE
    pub old_row: Option<Row>,        // For UPDATE, DELETE
    pub columns: Vec<String>,
}

pub enum ChangeOperation {
    Insert,
    Update,
    Delete,
    Begin,   // Transaction boundary
    Commit,  // Transaction boundary
}
```

### Progress

Checkpoint for resumable operations:

```rust
pub struct Progress {
    pub state: BackfillState,
    pub last_position: Option<ReplicationPosition>,
    pub completed_tables: Vec<TableRef>,
    pub current_table: Option<TableRef>,
    pub current_table_rows: u64,
    pub timestamp: SystemTime,
    pub metadata: HashMap<String, String>,
}

pub enum BackfillState {
    Idle,
    Snapshotting,
    Streaming,
    Paused,
    Error,
    Completed,
}
```

## Orchestrator State Machine

The `BackfillOrchestrator` manages the backfill lifecycle:

### State Transitions

```
Snapshot Mode:
  Idle → Snapshotting → Completed

CDC Mode:
  (requires checkpoint with LSN) → Streaming → (continuous)

Hybrid Mode:
  Idle → Start WAL Monitor → Setup Replication → Snapshotting → Streaming → (continuous)
       │                                                              │
       │                    ┌──────────────────────────────────────────┘
       │                    │
       │                    v
       └─────────────────> On WAL Critical Alert:
                           → Drop Slot → Save Progress → Exit with Error
```

### Operational Modes

The orchestrator tracks the current mode in metrics:

| Mode | Value | Description |
|------|-------|-------------|
| Idle | 0 | Not started |
| Snapshotting | 1 | Bulk copying tables |
| Streaming | 2 | CDC streaming changes |
| Error | 3 | Error state |
| ShuttingDown | 4 | Graceful shutdown in progress |

### Orchestrator Structure

The PostgresOrchestrator manages the full hybrid workflow:

```rust
pub struct PostgresOrchestrator {
    config: Config,
    source: PostgresSourceConnector,
    producer: StreamProducer,
    rate_limiter: RateLimiter,
    progress: Progress,
    shutdown_rx: watch::Receiver<bool>,
    wal_monitor_handle: Option<JoinHandle<()>>,
}
```

### Initialization

```rust
let orchestrator = PostgresOrchestrator::new(
    config,
    source_connector,
    producer,
    shutdown_rx,
)?;

orchestrator.run().await?;
```

## Data Flow

### Snapshot Phase

```
1. Setup replication (create slot + publication)
2. Capture current LSN position (for later CDC)
3. For each table:
   a. Get table metadata from source
   b. Create table on target (if not exists)
   c. Start COPY TO STDOUT (binary)
   d. Stream rows through decoder
   e. Batch rows (1000 per batch)
   f. Rate limit each row
   g. COPY FROM STDIN to target
   h. Save progress checkpoint periodically
   i. Mark table complete
4. Save final position for CDC
```

### CDC Phase

```
1. Start replication from saved position
2. Loop:
   a. Receive pgoutput message
   b. Decode message type (Begin, Commit, Insert, Update, Delete)
   c. For DML operations:
      - Rate limit
      - Apply to target
      - Update position
   d. For Begin/Commit:
      - Maintain transaction boundaries
   e. Periodic checkpoint
3. On shutdown: save progress, stop CDC
```

### Progress Tracking

Progress is stored in a `_scry_backfill_progress` table on the target:

```sql
CREATE TABLE IF NOT EXISTS _scry_backfill_progress (
    id INTEGER PRIMARY KEY,
    progress_data JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

Progress JSON structure:
```json
{
  "state": "snapshotting",
  "last_position": {"value": 23456789},
  "completed_tables": [
    {"schema": "public", "name": "users"},
    {"schema": "public", "name": "orders"}
  ],
  "current_table": {"schema": "public", "name": "products"},
  "current_table_rows": 15000,
  "timestamp": "2024-01-15T10:30:45.123Z",
  "metadata": {}
}
```

## Crate Dependencies

### scry-backfill-core

- **Async**: tokio, async-trait, futures, pin-project
- **Serialization**: serde, serde_json, config, toml
- **Resilience**: rand (for jitter)
- **Observability**: tracing, tracing-subscriber
- **Utilities**: anyhow, thiserror, parking_lot, uuid, bytes

### scry-backfill-pg

- **PostgreSQL**: tokio-postgres, postgres-protocol, postgres-types
- **CLI**: clap
- All core dependencies

## Error Handling

- Uses `anyhow::Result<T>` for error propagation
- `anyhow::Context` trait for adding context
- Custom error types via `thiserror` where needed
- No `unwrap()` or `expect()` in production code (lint-enforced)

## Concurrency Model

- **Async runtime**: tokio multi-threaded
- **Shared state**: `Arc<RwLock<T>>` for async client access
- **Shutdown signaling**: `watch` channels
- **Connection handlers**: Spawned as async tasks

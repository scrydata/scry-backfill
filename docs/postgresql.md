# PostgreSQL Implementation

This document describes the PostgreSQL-specific implementation details including the type system, COPY protocol handling, logical decoding, and replication management.

## Module Structure

```
scry-backfill-pg/src/
├── main.rs              # CLI entry point & PostgresOrchestrator
├── protocol.rs          # BackfillProtocol implementation
├── types.rs             # PostgreSQL type OIDs and encoding/decoding
├── source/
│   ├── mod.rs           # PostgresSourceConnector
│   ├── cdc_client.rs    # CDC streaming client (replication protocol)
│   ├── copy_decoder.rs  # COPY binary format decoder
│   ├── pgoutput.rs      # pgoutput logical decoding
│   ├── replication.rs   # Replication slot management & streaming
│   └── wal_monitor.rs   # Background WAL retention monitoring
└── target/
    ├── mod.rs           # PostgresTargetWriter
    ├── copy_writer.rs   # COPY binary format writer
    └── ddl.rs           # DDL generation
```

## Type System

### Type OID Constants

PostgreSQL uses Object IDs (OIDs) to identify types. Common OIDs:

```rust
pub mod oid {
    // Boolean
    pub const BOOL: u32 = 16;

    // Binary
    pub const BYTEA: u32 = 17;

    // Character types
    pub const CHAR: u32 = 18;
    pub const NAME: u32 = 19;
    pub const TEXT: u32 = 25;
    pub const BPCHAR: u32 = 1042;   // blank-padded char
    pub const VARCHAR: u32 = 1043;

    // Integer types
    pub const INT2: u32 = 21;
    pub const INT4: u32 = 23;
    pub const INT8: u32 = 20;

    // Floating point
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;
    pub const NUMERIC: u32 = 1700;

    // Date/time types
    pub const DATE: u32 = 1082;
    pub const TIME: u32 = 1083;
    pub const TIMESTAMP: u32 = 1114;
    pub const TIMESTAMPTZ: u32 = 1184;
    pub const INTERVAL: u32 = 1186;

    // JSON types
    pub const JSON: u32 = 114;
    pub const JSONB: u32 = 3802;

    // UUID
    pub const UUID: u32 = 2950;

    // Array types
    pub const INT4_ARRAY: u32 = 1007;
    pub const TEXT_ARRAY: u32 = 1009;
    pub const UUID_ARRAY: u32 = 2951;
    // ... many more
}
```

### Epoch Conversion

PostgreSQL uses a different epoch (2000-01-01) than Unix (1970-01-01):

```rust
// Microseconds from Unix epoch to PostgreSQL epoch
pub const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;

// Days from Unix epoch to PostgreSQL epoch
pub const PG_EPOCH_OFFSET_DAYS: i32 = 10957;
```

Conversion:
```rust
// PostgreSQL → Unix
let unix_micros = pg_micros + PG_EPOCH_OFFSET_MICROS;
let unix_days = pg_days + PG_EPOCH_OFFSET_DAYS;

// Unix → PostgreSQL
let pg_micros = unix_micros - PG_EPOCH_OFFSET_MICROS;
let pg_days = unix_days - PG_EPOCH_OFFSET_DAYS;
```

### Binary Encoding/Decoding

```rust
/// Decode PostgreSQL binary to Value
pub fn decode_pg_binary(data: &[u8], type_oid: u32) -> Result<Value> {
    match type_oid {
        oid::BOOL => Ok(Value::Bool(data[0] != 0)),
        oid::INT2 => Ok(Value::Int16(i16::from_be_bytes(...))),
        oid::INT4 => Ok(Value::Int32(i32::from_be_bytes(...))),
        oid::INT8 => Ok(Value::Int64(i64::from_be_bytes(...))),
        oid::FLOAT4 => Ok(Value::Float32(f32::from_be_bytes(...))),
        oid::FLOAT8 => Ok(Value::Float64(f64::from_be_bytes(...))),
        oid::TEXT | oid::VARCHAR => Ok(Value::Text(String::from_utf8(...))),
        oid::BYTEA => Ok(Value::Bytes(data.to_vec())),
        oid::JSONB => {
            // JSONB has 1-byte version prefix
            let json_data = &data[1..];
            Ok(Value::Json(String::from_utf8(json_data)?))
        }
        oid::UUID => Ok(Value::Uuid(Uuid::from_slice(data)?)),
        oid::TIMESTAMP | oid::TIMESTAMPTZ => {
            let pg_micros = i64::from_be_bytes(...);
            Ok(Value::Timestamp(pg_micros + PG_EPOCH_OFFSET_MICROS))
        }
        oid::DATE => {
            let pg_days = i32::from_be_bytes(...);
            Ok(Value::Date(pg_days + PG_EPOCH_OFFSET_DAYS))
        }
        _ if oid::is_array(type_oid) => decode_pg_array(data, type_oid),
        _ => Ok(Value::Bytes(data.to_vec())),  // Unknown type
    }
}

/// Encode Value to PostgreSQL binary
pub fn encode_pg_binary(value: &Value, type_oid: u32) -> Result<Option<Vec<u8>>> {
    match value {
        Value::Null => Ok(None),
        Value::Bool(b) => Ok(Some(vec![if *b { 1 } else { 0 }])),
        Value::Int16(i) => Ok(Some(i.to_be_bytes().to_vec())),
        // ... etc
    }
}
```

### Identifier Quoting

```rust
/// Quote a PostgreSQL identifier to prevent SQL injection
pub fn quote_ident(name: &str) -> String {
    // Quote if contains special chars or is a keyword
    if needs_quotes(name) {
        let escaped = name.replace('"', "\"\"");
        format!("\"{}\"", escaped)
    } else {
        name.to_string()
    }
}

// Examples:
quote_ident("users")        // "users"
quote_ident("User")         // "\"User\""
quote_ident("table")        // "\"table\"" (reserved keyword)
quote_ident("my-table")     // "\"my-table\""
quote_ident("with\"quote")  // "\"with\"\"quote\""
```

## COPY Protocol

### Binary Format Structure

```
Header (19 bytes total):
  ├─ Signature (11 bytes): "PGCOPY\n\xff\r\n\0"
  ├─ Flags (4 bytes): i32, big-endian
  └─ Extension length (4 bytes): i32, big-endian

Extension data: (N bytes if extension length > 0)

Tuples (repeated):
  ├─ Field count (2 bytes): i16, big-endian (-1 = end marker)
  └─ For each field:
      ├─ Length (4 bytes): i32, big-endian (-1 = NULL)
      └─ Data (N bytes): if length >= 0

Trailer:
  └─ -1 (2 bytes): i16, end marker
```

### CopyBinaryDecoder

Streaming decoder for `COPY table TO STDOUT WITH (FORMAT binary)`:

```rust
pub struct CopyBinaryDecoder {
    buffer: BytesMut,
    state: DecoderState,
    column_types: Vec<u32>,  // OIDs for each column
    rows_decoded: u64,
    bytes_processed: u64,
}

pub enum DecoderState {
    WaitingForHeader,
    ReadingHeaderExtension { remaining: usize },
    ReadingTuples,
    Done,
}

impl CopyBinaryDecoder {
    /// Create decoder with column type OIDs
    pub fn new(column_types: Vec<u32>) -> Self;

    /// Feed bytes from the COPY stream
    pub fn feed(&mut self, data: &[u8]);

    /// Try to decode the next row
    pub fn decode_row(&mut self) -> Result<Option<Row>>;

    /// Check if stream is complete
    pub fn is_done(&self) -> bool;

    /// Statistics
    pub fn rows_decoded(&self) -> u64;
    pub fn bytes_processed(&self) -> u64;
}
```

Usage:
```rust
let type_oids = source.get_column_type_oids(&table).await?;
let mut decoder = CopyBinaryDecoder::new(type_oids);

let copy_stream = client.copy_out("COPY table TO STDOUT WITH (FORMAT binary)").await?;
pin_mut!(copy_stream);

while let Some(chunk) = copy_stream.next().await {
    decoder.feed(&chunk?);
    while let Some(row) = decoder.decode_row()? {
        process_row(row);
    }
}
```

### CopyBinaryWriter

Writer for `COPY table FROM STDIN WITH (FORMAT binary)`:

```rust
pub struct CopyBinaryWriter {
    column_types: Vec<u32>,
    buffer: BytesMut,
    rows_written: u64,
    header_written: bool,
}

impl CopyBinaryWriter {
    /// Create writer with column type OIDs
    pub fn new(column_types: Vec<u32>) -> Self;

    /// Write a row to the buffer
    pub fn write_row(&mut self, row: &Row) -> Result<usize>;

    /// Check if buffer should be flushed
    pub fn should_flush(&self) -> bool;  // > 64KB

    /// Take buffered bytes (for sending)
    pub fn take_bytes(&mut self) -> Bytes;

    /// Finish and get final bytes with trailer
    pub fn finish(self) -> Bytes;
}
```

Usage:
```rust
let mut writer = CopyBinaryWriter::new(type_oids);

for row in rows {
    writer.write_row(&row)?;
    if writer.should_flush() {
        sink.send(writer.take_bytes()).await?;
    }
}

sink.send(writer.finish()).await?;
```

## pgoutput Logical Decoding

### Message Types

| Byte | Type | Description |
|------|------|-------------|
| `B` | Begin | Transaction start |
| `C` | Commit | Transaction commit |
| `R` | Relation | Table schema definition |
| `I` | Insert | New row |
| `U` | Update | Row update |
| `D` | Delete | Row deletion |
| `T` | Truncate | Table truncation |
| `O` | Origin | Replication origin |
| `Y` | Type | Custom type definition |

### PgOutputDecoder

```rust
pub struct PgOutputDecoder {
    relation_cache: HashMap<u32, RelationMetadata>,
    transaction_id: Option<u64>,
}

pub struct RelationMetadata {
    pub id: u32,
    pub schema: String,
    pub table: String,
    pub columns: Vec<ColumnInfo>,
}

pub struct ColumnInfo {
    pub name: String,
    pub type_oid: u32,
    pub type_modifier: i32,
}

impl PgOutputDecoder {
    pub fn new() -> Self;

    /// Decode a message from the replication stream
    pub fn decode_message(&mut self, data: &[u8]) -> Result<PgOutputMessage>;
}

pub enum PgOutputMessage {
    Begin {
        xid: u64,
        timestamp: i64,
        lsn: u64,
    },
    Commit {
        xid: u64,
        timestamp: i64,
        lsn: u64,
    },
    Relation {
        id: u32,
        schema: String,
        table: String,
        columns: Vec<ColumnInfo>,
    },
    Insert {
        relation_id: u32,
        new_tuple: Vec<Value>,
    },
    Update {
        relation_id: u32,
        old_tuple: Option<Vec<Value>>,
        new_tuple: Vec<Value>,
    },
    Delete {
        relation_id: u32,
        old_tuple: Vec<Value>,
    },
    Truncate {
        relation_ids: Vec<u32>,
    },
}
```

### Message Flow

```
BEGIN (xid=1234)
  │
  ├─ RELATION (id=16384, schema="public", table="users", columns=[...])
  │     │
  │     └─ INSERT (relation_id=16384, new_tuple=[...])
  │     └─ UPDATE (relation_id=16384, old_tuple=[...], new_tuple=[...])
  │
  ├─ RELATION (id=16385, schema="public", table="orders", columns=[...])
  │     │
  │     └─ INSERT (relation_id=16385, new_tuple=[...])
  │
COMMIT (xid=1234)
```

Key points:
- Relation messages are sent once per table, then cached
- Insert/Update/Delete reference relation by ID
- Old tuple in Update/Delete requires `REPLICA IDENTITY FULL`

## Replication Management

### Slot Operations

```rust
pub struct SlotInfo {
    pub slot_name: String,
    pub consistent_point: ReplicationPosition,
    pub snapshot_name: Option<String>,  // For exported snapshot
    pub output_plugin: String,
}

pub struct SlotStatus {
    pub active: bool,
    pub restart_lsn: Option<ReplicationPosition>,
    pub confirmed_flush_lsn: Option<ReplicationPosition>,
}

impl ReplicationStream {
    /// Create a replication slot
    pub async fn create_slot(
        config: &SourceConfig,
        temporary: bool,
    ) -> Result<SlotInfo>;

    /// Drop a replication slot
    pub async fn drop_slot(config: &SourceConfig) -> Result<()>;

    /// Get slot status
    pub async fn get_slot_status(
        config: &SourceConfig,
    ) -> Result<Option<SlotStatus>>;
}
```

### SQL Commands

```sql
-- Create slot with snapshot export
SELECT * FROM pg_create_logical_replication_slot(
    'scry_backfill',
    'pgoutput',
    false,      -- temporary
    false       -- two_phase
);
-- Returns: slot_name, consistent_point, snapshot_name, output_plugin

-- Drop slot
SELECT pg_drop_replication_slot('scry_backfill');

-- Check slot status
SELECT slot_name, active, restart_lsn, confirmed_flush_lsn
FROM pg_replication_slots
WHERE slot_name = 'scry_backfill';
```

### Publication Management

```sql
-- Create publication for all tables
CREATE PUBLICATION scry_backfill FOR ALL TABLES;

-- Check publication
SELECT * FROM pg_publication WHERE pubname = 'scry_backfill';

-- Check publication tables
SELECT * FROM pg_publication_tables WHERE pubname = 'scry_backfill';

-- Drop publication
DROP PUBLICATION IF EXISTS scry_backfill;
```

## CDC Streaming

### CdcClient

The CDC client implements the PostgreSQL replication protocol directly:

```rust
pub struct CdcClient {
    config: CdcClientConfig,
    stream: Option<TcpStream>,
    decoder: PgOutputDecoder,
    // LSN tracking
    last_received_lsn: u64,
    last_processed_lsn: u64,
    last_flushed_lsn: u64,
}

pub enum ReplicationMessage {
    XLogData {
        start_lsn: u64,
        end_lsn: u64,
        server_time: i64,
        data: Bytes,
    },
    PrimaryKeepalive {
        end_lsn: u64,
        server_time: i64,
        reply_requested: bool,
    },
}

impl CdcClient {
    /// Connect to PostgreSQL using replication protocol
    pub async fn connect(&mut self) -> Result<()>;

    /// Start streaming from the given LSN
    pub async fn start_streaming(&mut self, from_lsn: u64) -> Result<()>;

    /// Receive next replication message
    pub async fn recv_message(&mut self) -> Result<Option<ReplicationMessage>>;

    /// Send standby status update (LSN feedback)
    pub async fn send_status(&mut self) -> Result<()>;

    /// Close the connection gracefully
    pub async fn close(&mut self) -> Result<()>;
}
```

### Replication Protocol Flow

```
Client                                  Server
  │                                        │
  │──── Startup (replication=database) ───>│
  │<─── AuthenticationMD5Password ─────────│
  │──── PasswordMessage (MD5 hash) ───────>│
  │<─── AuthenticationOk ──────────────────│
  │<─── ParameterStatus (multiple) ────────│
  │<─── BackendKeyData ────────────────────│
  │<─── ReadyForQuery ─────────────────────│
  │                                        │
  │──── START_REPLICATION SLOT ... ───────>│
  │<─── CopyBothResponse ──────────────────│
  │                                        │
  │<─── XLogData (WAL changes) ────────────│
  │<─── PrimaryKeepalive ──────────────────│
  │──── StandbyStatusUpdate (feedback) ───>│
  │                                        │
  │         ... continuous streaming ...   │
  │                                        │
  │<─── XLogData ──────────────────────────│
  │──── StandbyStatusUpdate ──────────────>│
  │                                        │
```

### LSN Feedback

The client periodically sends status updates to acknowledge received WAL:

```rust
// StandbyStatusUpdate message format (34 bytes)
struct StandbyStatusUpdate {
    msg_type: u8,           // 'r'
    write_lsn: u64,         // Last WAL written to disk
    flush_lsn: u64,         // Last WAL flushed to disk
    apply_lsn: u64,         // Last WAL applied to replica
    timestamp: i64,         // Client timestamp
    reply_requested: u8,    // 0 = no reply needed
}
```

This prevents WAL accumulation on the server by telling it which WAL can be recycled.

## WAL Retention Monitoring

### WalMonitor

Background task that monitors WAL retention and disk usage:

```rust
pub struct WalMonitor {
    config: WalMonitorConfig,
    source_config: SourceConfig,
    alert_tx: mpsc::Sender<WalAlert>,
    shutdown_rx: watch::Receiver<bool>,
}

pub enum WalAlertLevel {
    Normal,     // Within acceptable limits
    Warning,    // Approaching limits
    Critical,   // Immediate action required
}

pub struct WalAlert {
    pub level: WalAlertLevel,
    pub reason: String,
    pub wal_retention_bytes: u64,
    pub disk_usage_percent: u8,
}

impl WalMonitor {
    /// Start the monitor as a background task
    pub fn start(
        config: WalMonitorConfig,
        source_config: SourceConfig,
        shutdown_rx: watch::Receiver<bool>,
    ) -> (mpsc::Receiver<WalAlert>, JoinHandle<()>);
}
```

### Monitoring Queries

```sql
-- Get WAL retention for a slot
SELECT
    pg_current_wal_lsn()::text as current_lsn,
    restart_lsn::text as restart_lsn,
    COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint as wal_diff
FROM pg_replication_slots
WHERE slot_name = 'scry_backfill';
```

### Disk Monitoring

Uses the `sysinfo` crate to monitor disk usage:

```rust
let disks = Disks::new_with_refreshed_list();
for disk in disks.list() {
    let total = disk.total_space();
    let available = disk.available_space();
    let used_percent = ((total - available) as f64 / total as f64) * 100.0;
}
```

## DDL Generation

### Table Creation

```rust
pub fn generate_create_table(metadata: &TableMetadata) -> String;
```

Generated DDL includes:
- Schema-qualified table name
- Column definitions with types
- NOT NULL constraints
- Default values (except sequences)
- PRIMARY KEY constraint

Example output:
```sql
CREATE TABLE IF NOT EXISTS public.users (
    id integer NOT NULL,
    email text NOT NULL,
    name text,
    created_at timestamp with time zone NOT NULL DEFAULT now(),
    PRIMARY KEY (id)
)
```

### Excluded from DDL

- Foreign key constraints
- Check constraints
- Indexes (except PK)
- Triggers
- Sequences (created separately on target)

### Schema Creation

```rust
pub fn generate_create_schema(schema: &str) -> String;
// "CREATE SCHEMA IF NOT EXISTS {schema}"
```

## Source Connector

### PostgresSourceConnector

```rust
pub struct PostgresSourceConnector {
    config: SourceConfig,
    client: Arc<RwLock<Option<Client>>>,
    connected: bool,
    exported_snapshot: Option<String>,
    replication_stream: Option<ReplicationStream>,
}
```

Key operations:

```rust
// Snapshot a table
async fn snapshot_table(&self, table: &TableRef) -> Result<RowStream> {
    // 1. Get column type OIDs
    let type_oids = self.get_column_type_oids(table).await?;

    // 2. Begin transaction with snapshot isolation
    if let Some(snapshot) = &self.exported_snapshot {
        // Use exported snapshot for consistency with slot
        client.execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ", &[]).await?;
        client.execute(&format!("SET TRANSACTION SNAPSHOT '{}'", snapshot), &[]).await?;
    } else {
        client.execute(
            "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE",
            &[]
        ).await?;
    }

    // 3. Execute COPY
    let stream = client.copy_out(
        &format!("COPY {}.{} TO STDOUT WITH (FORMAT binary)", schema, table)
    ).await?;

    // 4. Return streaming decoder
    Ok(create_copy_row_stream(stream, type_oids))
}
```

## Target Writer

### PostgresTargetWriter

```rust
pub struct PostgresTargetWriter {
    config: TargetConfig,
    client: Arc<RwLock<Option<Client>>>,
    connected: bool,
    table_metadata_cache: HashMap<TableRef, CachedTableInfo>,
    in_transaction: bool,
}

struct CachedTableInfo {
    column_names: Vec<String>,
    column_types: Vec<u32>,
    primary_key: Vec<String>,
}
```

Key operations:

```rust
// Bulk write using COPY
async fn write_batch(&mut self, table: &TableRef, rows: Vec<Row>) -> Result<WriteResult> {
    let info = self.get_cached_info(table)?;

    // Start COPY
    let sink = client.copy_in(
        &format!("COPY {}.{} ({}) FROM STDIN WITH (FORMAT binary)",
            schema, table, columns.join(", "))
    ).await?;

    // Write rows
    let mut writer = CopyBinaryWriter::new(info.column_types.clone());
    for row in &rows {
        writer.write_row(row)?;
        if writer.should_flush() {
            sink.send(writer.take_bytes()).await?;
        }
    }
    sink.send(writer.finish()).await?;

    // Finish COPY
    let rows_written = sink.finish().await?;
    Ok(WriteResult::success(rows_written, bytes_written))
}

// Apply single change (CDC)
async fn apply_change(&mut self, event: &ChangeEvent) -> Result<()> {
    match event.operation {
        ChangeOperation::Insert => self.apply_insert(event).await,
        ChangeOperation::Update => self.apply_update(event).await,
        ChangeOperation::Delete => self.apply_delete(event).await,
        ChangeOperation::Begin => self.begin_transaction().await,
        ChangeOperation::Commit => self.commit_transaction().await,
    }
}
```

## Performance Notes

### COPY vs INSERT

Binary COPY is 5-10x faster than individual INSERTs:
- No SQL parsing per row
- Binary format more compact than text
- Batched I/O
- No per-statement overhead

### Batch Size

Default batch size is 1000 rows. Trade-offs:
- Larger batches: Higher throughput, more memory
- Smaller batches: More checkpoints, faster recovery

### Buffer Flush Threshold

COPY writer flushes at 64KB to balance:
- Network efficiency (larger packets)
- Memory usage (bounded buffer)
- Latency (don't wait too long)

## Requirements

### PostgreSQL Server

- Version: PostgreSQL 10+ (for pgoutput)
- Configuration:
  ```
  wal_level = logical
  max_replication_slots = 4  # or more
  max_wal_senders = 4        # or more
  ```

### User Permissions

```sql
-- For replication
ALTER USER replication_user REPLICATION;

-- For reading all tables
GRANT SELECT ON ALL TABLES IN SCHEMA public TO replication_user;

-- For creating publications
GRANT CREATE ON DATABASE mydb TO replication_user;
```

### Replica Identity

For UPDATE/DELETE to include old row values:
```sql
-- Full replica identity (includes all columns)
ALTER TABLE users REPLICA IDENTITY FULL;

-- Or using an index
ALTER TABLE users REPLICA IDENTITY USING INDEX users_pkey;
```

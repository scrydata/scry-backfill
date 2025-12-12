//! Protocol types for database replication.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::time::SystemTime;

/// Reference to a database table.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TableRef {
    /// Schema name (e.g., "public").
    pub schema: String,
    /// Table name.
    pub name: String,
}

impl TableRef {
    /// Create a new table reference.
    pub fn new(schema: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            name: name.into(),
        }
    }

    /// Create a table reference in the public schema.
    pub fn public(name: impl Into<String>) -> Self {
        Self::new("public", name)
    }

    /// Get the fully qualified name (schema.table).
    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }
}

impl std::fmt::Display for TableRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.schema, self.name)
    }
}

impl From<&str> for TableRef {
    fn from(s: &str) -> Self {
        if let Some((schema, table)) = s.split_once('.') {
            Self::new(schema, table)
        } else {
            Self::public(s)
        }
    }
}

impl From<String> for TableRef {
    fn from(s: String) -> Self {
        TableRef::from(s.as_str())
    }
}

/// Table metadata including schema information.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableMetadata {
    /// Table reference.
    pub table: TableRef,
    /// Column definitions.
    pub columns: Vec<ColumnMetadata>,
    /// Primary key column names.
    pub primary_key: Vec<String>,
    /// Estimated row count (for progress tracking).
    pub estimated_row_count: Option<u64>,
}

impl TableMetadata {
    /// Get column names in order.
    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(|c| c.name.as_str()).collect()
    }

    /// Find a column by name.
    pub fn get_column(&self, name: &str) -> Option<&ColumnMetadata> {
        self.columns.iter().find(|c| c.name == name)
    }
}

/// Column metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnMetadata {
    /// Column name.
    pub name: String,
    /// Column position (0-indexed).
    pub position: u32,
    /// Data type name.
    pub data_type: String,
    /// Whether the column is nullable.
    pub nullable: bool,
    /// Whether this column is part of the primary key.
    pub is_primary_key: bool,
    /// Default value expression (if any).
    pub default_value: Option<String>,
}

/// A row of data from the database.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Row {
    /// Column values in order.
    pub values: Vec<Value>,
}

impl Row {
    /// Create a new row from values.
    pub fn new(values: Vec<Value>) -> Self {
        Self { values }
    }

    /// Get a value by index.
    pub fn get(&self, index: usize) -> Option<&Value> {
        self.values.get(index)
    }

    /// Estimate the size of this row in bytes.
    pub fn size_bytes(&self) -> usize {
        self.values.iter().map(|v| v.size_bytes()).sum()
    }
}

/// A database value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value")]
pub enum Value {
    /// NULL value.
    Null,
    /// Boolean value.
    Bool(bool),
    /// 16-bit integer.
    Int16(i16),
    /// 32-bit integer.
    Int32(i32),
    /// 64-bit integer.
    Int64(i64),
    /// 32-bit float.
    Float32(f32),
    /// 64-bit float.
    Float64(f64),
    /// Text string.
    Text(String),
    /// Binary data (stored as Vec<u8> for serialization).
    Bytes(Vec<u8>),
    /// JSON value.
    Json(String),
    /// UUID.
    Uuid(uuid::Uuid),
    /// Timestamp (microseconds since Unix epoch).
    Timestamp(i64),
    /// Date (days since Unix epoch).
    Date(i32),
    /// Array of values.
    Array(Vec<Value>),
}

impl Value {
    /// Check if this value is null.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Estimate the size of this value in bytes.
    pub fn size_bytes(&self) -> usize {
        match self {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Int16(_) => 2,
            Value::Int32(_) | Value::Float32(_) | Value::Date(_) => 4,
            Value::Int64(_) | Value::Float64(_) | Value::Timestamp(_) => 8,
            Value::Text(s) | Value::Json(s) => s.len(),
            Value::Bytes(b) => b.len(),
            Value::Uuid(_) => 16,
            Value::Array(arr) => arr.iter().map(|v| v.size_bytes()).sum(),
        }
    }
}

/// Replication position (e.g., PostgreSQL LSN).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReplicationPosition {
    /// Position value (interpretation depends on database).
    /// For PostgreSQL, this is the LSN as a u64.
    pub value: u64,
}

impl ReplicationPosition {
    /// Minimum position (start of WAL).
    pub const MIN: Self = Self { value: 0 };

    /// Create a new position.
    pub fn new(value: u64) -> Self {
        Self { value }
    }

    /// Create from PostgreSQL LSN string (e.g., "0/16B9188").
    pub fn from_pg_lsn(lsn: &str) -> Option<Self> {
        let parts: Vec<&str> = lsn.split('/').collect();
        if parts.len() != 2 {
            return None;
        }
        let high = u64::from_str_radix(parts[0], 16).ok()?;
        let low = u64::from_str_radix(parts[1], 16).ok()?;
        Some(Self::new((high << 32) | low))
    }

    /// Convert to PostgreSQL LSN string.
    pub fn to_pg_lsn(&self) -> String {
        format!("{:X}/{:X}", self.value >> 32, self.value & 0xFFFFFFFF)
    }
}

impl std::fmt::Display for ReplicationPosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.to_pg_lsn())
    }
}

/// A change event from CDC.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangeEvent {
    /// The table affected.
    pub table: TableRef,
    /// Type of change.
    pub operation: ChangeOperation,
    /// Replication position of this change.
    pub position: ReplicationPosition,
    /// Transaction ID (if available).
    pub transaction_id: Option<u64>,
    /// Timestamp of the change.
    pub timestamp: Option<SystemTime>,
    /// The row data for INSERT and UPDATE (new values).
    pub new_row: Option<Row>,
    /// The old row data for UPDATE and DELETE.
    pub old_row: Option<Row>,
    /// Column names (in order matching row values).
    pub columns: Vec<String>,
}

impl ChangeEvent {
    /// Estimate the size of this event in bytes.
    pub fn size_bytes(&self) -> usize {
        let mut size = 64; // Base overhead
        size += self.table.qualified_name().len();
        if let Some(ref row) = self.new_row {
            size += row.size_bytes();
        }
        if let Some(ref row) = self.old_row {
            size += row.size_bytes();
        }
        size += self.columns.iter().map(|c| c.len()).sum::<usize>();
        size
    }
}

/// Type of change operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeOperation {
    /// Row inserted.
    Insert,
    /// Row updated.
    Update,
    /// Row deleted.
    Delete,
    /// Transaction begin.
    Begin,
    /// Transaction commit.
    Commit,
}

impl std::fmt::Display for ChangeOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Insert => write!(f, "INSERT"),
            Self::Update => write!(f, "UPDATE"),
            Self::Delete => write!(f, "DELETE"),
            Self::Begin => write!(f, "BEGIN"),
            Self::Commit => write!(f, "COMMIT"),
        }
    }
}

/// Result of a write operation.
#[derive(Debug, Clone, Default)]
pub struct WriteResult {
    /// Number of rows written.
    pub rows_written: u64,
    /// Number of bytes written.
    pub bytes_written: u64,
    /// Number of rows that failed.
    pub rows_failed: u64,
    /// Errors encountered (if any).
    pub errors: Vec<String>,
}

impl WriteResult {
    /// Create a successful result.
    pub fn success(rows: u64, bytes: u64) -> Self {
        Self {
            rows_written: rows,
            bytes_written: bytes,
            rows_failed: 0,
            errors: Vec::new(),
        }
    }

    /// Check if the write was fully successful.
    pub fn is_success(&self) -> bool {
        self.rows_failed == 0 && self.errors.is_empty()
    }

    /// Merge another result into this one.
    pub fn merge(&mut self, other: WriteResult) {
        self.rows_written += other.rows_written;
        self.bytes_written += other.bytes_written;
        self.rows_failed += other.rows_failed;
        self.errors.extend(other.errors);
    }
}

/// Progress checkpoint for resume support.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Progress {
    /// Current state of the backfill.
    pub state: BackfillState,
    /// Last successfully processed replication position.
    pub last_position: Option<ReplicationPosition>,
    /// Tables that have been fully snapshotted.
    pub completed_tables: Vec<TableRef>,
    /// Current table being snapshotted (if in snapshot phase).
    pub current_table: Option<TableRef>,
    /// Rows processed in current table.
    pub current_table_rows: u64,
    /// Timestamp of this checkpoint.
    pub timestamp: SystemTime,
    /// Additional metadata.
    pub metadata: HashMap<String, String>,

    // ---- CDC-specific fields ----

    /// Detailed mode description (e.g., "snapshot:users", "cdc:streaming")
    #[serde(default)]
    pub mode_detail: Option<String>,

    /// CDC lag in bytes (current server LSN - last applied LSN)
    #[serde(default)]
    pub cdc_lag_bytes: Option<u64>,

    /// CDC lag in milliseconds (estimated based on server timestamp)
    #[serde(default)]
    pub cdc_lag_ms: Option<u64>,

    /// Last server timestamp from CDC stream
    #[serde(default)]
    pub server_timestamp: Option<SystemTime>,

    /// Total CDC events processed since start
    #[serde(default)]
    pub cdc_events_processed: u64,

    /// Total CDC transactions completed
    #[serde(default)]
    pub cdc_transactions_completed: u64,

    // ---- DDL/Schema extraction fields ----

    /// Whether DDL/schema phase has been completed
    #[serde(default)]
    pub ddl_phase_complete: bool,

    /// DDL categories successfully sent (for resume)
    #[serde(default)]
    pub ddl_categories_sent: HashSet<String>,

    /// Current DDL category being processed
    #[serde(default)]
    pub ddl_current_category: Option<String>,

    /// Number of statements sent in current category (for progress display)
    #[serde(default)]
    pub ddl_current_category_sent: u64,
}

impl Progress {
    /// Create a new initial progress.
    pub fn new() -> Self {
        Self {
            state: BackfillState::Idle,
            last_position: None,
            completed_tables: Vec::new(),
            current_table: None,
            current_table_rows: 0,
            timestamp: SystemTime::now(),
            metadata: HashMap::new(),
            mode_detail: None,
            cdc_lag_bytes: None,
            cdc_lag_ms: None,
            server_timestamp: None,
            cdc_events_processed: 0,
            cdc_transactions_completed: 0,
            ddl_phase_complete: false,
            ddl_categories_sent: HashSet::new(),
            ddl_current_category: None,
            ddl_current_category_sent: 0,
        }
    }

    /// Set the mode detail string.
    pub fn set_mode_detail(&mut self, detail: impl Into<String>) {
        self.mode_detail = Some(detail.into());
    }

    /// Update CDC lag information.
    pub fn update_cdc_lag(&mut self, lag_bytes: u64, lag_ms: u64) {
        self.cdc_lag_bytes = Some(lag_bytes);
        self.cdc_lag_ms = Some(lag_ms);
    }

    /// Update CDC event counts.
    pub fn update_cdc_counts(&mut self, events: u64, transactions: u64) {
        self.cdc_events_processed = events;
        self.cdc_transactions_completed = transactions;
    }

    /// Check if currently in CDC/streaming mode.
    pub fn is_streaming(&self) -> bool {
        self.state == BackfillState::Streaming
    }

    /// Check if snapshot is complete.
    pub fn is_snapshot_complete(&self) -> bool {
        matches!(self.state, BackfillState::Streaming | BackfillState::Completed)
    }
}

impl Default for Progress {
    fn default() -> Self {
        Self::new()
    }
}

/// Current state of the backfill process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BackfillState {
    /// Not started.
    Idle,
    /// Extracting and sending schema DDL.
    ExtractingSchema,
    /// Performing initial snapshot.
    Snapshotting,
    /// Streaming CDC changes.
    Streaming,
    /// Temporarily paused.
    Paused,
    /// Error state (requires intervention).
    Error,
    /// Completed successfully.
    Completed,
}

impl std::fmt::Display for BackfillState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Idle => write!(f, "idle"),
            Self::ExtractingSchema => write!(f, "extracting_schema"),
            Self::Snapshotting => write!(f, "snapshotting"),
            Self::Streaming => write!(f, "streaming"),
            Self::Paused => write!(f, "paused"),
            Self::Error => write!(f, "error"),
            Self::Completed => write!(f, "completed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_table_ref_from_str() {
        let t1: TableRef = "users".into();
        assert_eq!(t1.schema, "public");
        assert_eq!(t1.name, "users");

        let t2: TableRef = "myschema.orders".into();
        assert_eq!(t2.schema, "myschema");
        assert_eq!(t2.name, "orders");
    }

    #[test]
    fn test_table_ref_qualified_name() {
        let t = TableRef::new("app", "users");
        assert_eq!(t.qualified_name(), "app.users");
        assert_eq!(t.to_string(), "app.users");
    }

    #[test]
    fn test_replication_position_from_pg_lsn() {
        let pos = ReplicationPosition::from_pg_lsn("0/16B9188").expect("valid LSN");
        assert_eq!(pos.to_pg_lsn(), "0/16B9188");

        let pos2 = ReplicationPosition::from_pg_lsn("1/ABCD1234").expect("valid LSN");
        assert_eq!(pos2.to_pg_lsn(), "1/ABCD1234");
    }

    #[test]
    fn test_replication_position_ordering() {
        let pos1 = ReplicationPosition::new(100);
        let pos2 = ReplicationPosition::new(200);
        assert!(pos1 < pos2);
        assert!(ReplicationPosition::MIN < pos1);
    }

    #[test]
    fn test_value_size_bytes() {
        assert_eq!(Value::Null.size_bytes(), 0);
        assert_eq!(Value::Bool(true).size_bytes(), 1);
        assert_eq!(Value::Int64(42).size_bytes(), 8);
        assert_eq!(Value::Text("hello".to_string()).size_bytes(), 5);
    }

    #[test]
    fn test_write_result_merge() {
        let mut r1 = WriteResult::success(10, 1000);
        let r2 = WriteResult::success(5, 500);
        r1.merge(r2);
        assert_eq!(r1.rows_written, 15);
        assert_eq!(r1.bytes_written, 1500);
    }

    #[test]
    fn test_change_operation_display() {
        assert_eq!(ChangeOperation::Insert.to_string(), "INSERT");
        assert_eq!(ChangeOperation::Update.to_string(), "UPDATE");
        assert_eq!(ChangeOperation::Delete.to_string(), "DELETE");
    }
}

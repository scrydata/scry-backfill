//! SQLite metadata store for tracking files, sequences, and schema versions.

use crate::error::ReceiverError;
use parking_lot::Mutex;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::path::Path;

const SCHEMA_SQL: &str = r#"
-- files: track parquet files
CREATE TABLE IF NOT EXISTS files (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    file_path TEXT NOT NULL UNIQUE,
    start_batch_seq INTEGER,
    end_batch_seq INTEGER,
    event_count INTEGER NOT NULL DEFAULT 0,
    byte_size INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    closed_at TEXT,
    is_complete INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_files_source_id ON files(source_id);
CREATE INDEX IF NOT EXISTS idx_files_batch_seq ON files(source_id, start_batch_seq);

-- sequence_state: last seen batch per source
CREATE TABLE IF NOT EXISTS sequence_state (
    source_id TEXT PRIMARY KEY,
    last_batch_seq INTEGER NOT NULL,
    total_events INTEGER NOT NULL DEFAULT 0,
    total_bytes INTEGER NOT NULL DEFAULT 0,
    first_seen_at TEXT NOT NULL DEFAULT (datetime('now')),
    last_updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- schema_versions: track column changes
CREATE TABLE IF NOT EXISTS schema_versions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    columns_json TEXT NOT NULL,
    first_seen_batch_seq INTEGER NOT NULL,
    detected_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(source_id, schema_name, table_name, columns_json)
);

CREATE INDEX IF NOT EXISTS idx_schema_versions_table ON schema_versions(source_id, schema_name, table_name);

-- verification_warnings: log issues
CREATE TABLE IF NOT EXISTS verification_warnings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    warning_type TEXT NOT NULL,
    batch_seq INTEGER,
    details_json TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_warnings_source_id ON verification_warnings(source_id, created_at);
"#;

/// SQLite metadata store.
pub struct MetadataStore {
    conn: Mutex<Connection>,
}

impl MetadataStore {
    /// Create a new metadata store, initializing the database schema.
    pub fn new(db_path: &str) -> Result<Self, ReceiverError> {
        // Create parent directory if needed
        if let Some(parent) = Path::new(db_path).parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                ReceiverError::MetadataStoreFailed(format!(
                    "Failed to create directory for database: {}",
                    e
                ))
            })?;
        }

        let conn = Connection::open(db_path).map_err(|e| {
            ReceiverError::MetadataStoreFailed(format!("Failed to open database: {}", e))
        })?;

        // Enable WAL mode for better concurrent read performance
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")
            .map_err(|e| {
                ReceiverError::MetadataStoreFailed(format!("Failed to set pragmas: {}", e))
            })?;

        // Initialize schema
        conn.execute_batch(SCHEMA_SQL).map_err(|e| {
            ReceiverError::MetadataStoreFailed(format!("Failed to initialize schema: {}", e))
        })?;

        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Create an in-memory metadata store (for testing).
    pub fn new_in_memory() -> Result<Self, ReceiverError> {
        let conn = Connection::open_in_memory().map_err(|e| {
            ReceiverError::MetadataStoreFailed(format!("Failed to open in-memory database: {}", e))
        })?;

        conn.execute_batch(SCHEMA_SQL).map_err(|e| {
            ReceiverError::MetadataStoreFailed(format!("Failed to initialize schema: {}", e))
        })?;

        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Record a batch received from a source.
    pub fn record_batch(
        &self,
        source_id: &str,
        batch_seq: u64,
        event_count: u64,
        bytes: u64,
    ) -> Result<(), ReceiverError> {
        let conn = self.conn.lock();

        conn.execute(
            r#"
            INSERT INTO sequence_state (source_id, last_batch_seq, total_events, total_bytes, first_seen_at, last_updated_at)
            VALUES (?1, ?2, ?3, ?4, datetime('now'), datetime('now'))
            ON CONFLICT(source_id) DO UPDATE SET
                last_batch_seq = ?2,
                total_events = total_events + ?3,
                total_bytes = total_bytes + ?4,
                last_updated_at = datetime('now')
            "#,
            params![source_id, batch_seq as i64, event_count as i64, bytes as i64],
        )?;

        Ok(())
    }

    /// Get the last batch sequence number for a source.
    pub fn get_last_batch_seq(&self, source_id: &str) -> Result<Option<u64>, ReceiverError> {
        let conn = self.conn.lock();

        let result: Option<i64> = conn
            .query_row(
                "SELECT last_batch_seq FROM sequence_state WHERE source_id = ?1",
                params![source_id],
                |row| row.get(0),
            )
            .ok();

        Ok(result.map(|v| v as u64))
    }

    /// Get sequence state for all sources.
    pub fn get_all_sequence_states(&self) -> Result<Vec<SequenceState>, ReceiverError> {
        let conn = self.conn.lock();

        let mut stmt = conn.prepare(
            "SELECT source_id, last_batch_seq, total_events, total_bytes, first_seen_at, last_updated_at FROM sequence_state",
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(SequenceState {
                source_id: row.get(0)?,
                last_batch_seq: row.get::<_, i64>(1)? as u64,
                total_events: row.get::<_, i64>(2)? as u64,
                total_bytes: row.get::<_, i64>(3)? as u64,
                first_seen_at: row.get(4)?,
                last_updated_at: row.get(5)?,
            })
        })?;

        let mut states = Vec::new();
        for row in rows {
            states.push(row?);
        }

        Ok(states)
    }

    /// Record a new Parquet file.
    pub fn record_file_start(
        &self,
        source_id: &str,
        file_path: &str,
        start_batch_seq: u64,
    ) -> Result<i64, ReceiverError> {
        let conn = self.conn.lock();

        conn.execute(
            r#"
            INSERT INTO files (source_id, file_path, start_batch_seq, created_at)
            VALUES (?1, ?2, ?3, datetime('now'))
            "#,
            params![source_id, file_path, start_batch_seq as i64],
        )?;

        Ok(conn.last_insert_rowid())
    }

    /// Mark a file as complete.
    pub fn record_file_complete(
        &self,
        file_id: i64,
        end_batch_seq: u64,
        event_count: u64,
        byte_size: u64,
    ) -> Result<(), ReceiverError> {
        let conn = self.conn.lock();

        conn.execute(
            r#"
            UPDATE files SET
                end_batch_seq = ?1,
                event_count = ?2,
                byte_size = ?3,
                closed_at = datetime('now'),
                is_complete = 1
            WHERE id = ?4
            "#,
            params![
                end_batch_seq as i64,
                event_count as i64,
                byte_size as i64,
                file_id
            ],
        )?;

        Ok(())
    }

    /// Record a schema version.
    pub fn record_schema_version(
        &self,
        source_id: &str,
        schema_name: &str,
        table_name: &str,
        columns_json: &str,
        batch_seq: u64,
    ) -> Result<bool, ReceiverError> {
        let conn = self.conn.lock();

        let result = conn.execute(
            r#"
            INSERT OR IGNORE INTO schema_versions (source_id, schema_name, table_name, columns_json, first_seen_batch_seq)
            VALUES (?1, ?2, ?3, ?4, ?5)
            "#,
            params![source_id, schema_name, table_name, columns_json, batch_seq as i64],
        )?;

        // Returns true if a new row was inserted (new schema version)
        Ok(result > 0)
    }

    /// Get schema versions for a table.
    pub fn get_schema_versions(
        &self,
        source_id: &str,
        schema_name: &str,
        table_name: &str,
    ) -> Result<Vec<SchemaVersion>, ReceiverError> {
        let conn = self.conn.lock();

        let mut stmt = conn.prepare(
            r#"
            SELECT id, columns_json, first_seen_batch_seq, detected_at
            FROM schema_versions
            WHERE source_id = ?1 AND schema_name = ?2 AND table_name = ?3
            ORDER BY first_seen_batch_seq
            "#,
        )?;

        let rows = stmt.query_map(params![source_id, schema_name, table_name], |row| {
            Ok(SchemaVersion {
                id: row.get(0)?,
                columns_json: row.get(1)?,
                first_seen_batch_seq: row.get::<_, i64>(2)? as u64,
                detected_at: row.get(3)?,
            })
        })?;

        let mut versions = Vec::new();
        for row in rows {
            versions.push(row?);
        }

        Ok(versions)
    }

    /// Record a verification warning.
    pub fn record_warning(
        &self,
        source_id: &str,
        warning_type: &str,
        batch_seq: Option<u64>,
        details_json: &str,
    ) -> Result<(), ReceiverError> {
        let conn = self.conn.lock();

        conn.execute(
            r#"
            INSERT INTO verification_warnings (source_id, warning_type, batch_seq, details_json)
            VALUES (?1, ?2, ?3, ?4)
            "#,
            params![
                source_id,
                warning_type,
                batch_seq.map(|v| v as i64),
                details_json
            ],
        )?;

        Ok(())
    }

    /// Get recent warnings for a source.
    pub fn get_recent_warnings(
        &self,
        source_id: &str,
        limit: usize,
    ) -> Result<Vec<VerificationWarning>, ReceiverError> {
        let conn = self.conn.lock();

        let mut stmt = conn.prepare(
            r#"
            SELECT id, warning_type, batch_seq, details_json, created_at
            FROM verification_warnings
            WHERE source_id = ?1
            ORDER BY created_at DESC
            LIMIT ?2
            "#,
        )?;

        let rows = stmt.query_map(params![source_id, limit as i64], |row| {
            Ok(VerificationWarning {
                id: row.get(0)?,
                warning_type: row.get(1)?,
                batch_seq: row.get::<_, Option<i64>>(2)?.map(|v| v as u64),
                details_json: row.get(3)?,
                created_at: row.get(4)?,
            })
        })?;

        let mut warnings = Vec::new();
        for row in rows {
            warnings.push(row?);
        }

        Ok(warnings)
    }
}

/// Sequence state for a source.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SequenceState {
    pub source_id: String,
    pub last_batch_seq: u64,
    pub total_events: u64,
    pub total_bytes: u64,
    pub first_seen_at: String,
    pub last_updated_at: String,
}

/// Schema version record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaVersion {
    pub id: i64,
    pub columns_json: String,
    pub first_seen_batch_seq: u64,
    pub detected_at: String,
}

/// Verification warning record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerificationWarning {
    pub id: i64,
    pub warning_type: String,
    pub batch_seq: Option<u64>,
    pub details_json: String,
    pub created_at: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_in_memory() {
        let store = MetadataStore::new_in_memory().expect("should create in-memory store");
        assert!(store.get_last_batch_seq("test").expect("should query").is_none());
    }

    #[test]
    fn test_record_batch() {
        let store = MetadataStore::new_in_memory().expect("should create store");

        store
            .record_batch("source1", 1, 100, 1000)
            .expect("should record batch");

        let seq = store
            .get_last_batch_seq("source1")
            .expect("should query")
            .expect("should have value");
        assert_eq!(seq, 1);

        // Record another batch
        store
            .record_batch("source1", 2, 200, 2000)
            .expect("should record batch");

        let seq = store
            .get_last_batch_seq("source1")
            .expect("should query")
            .expect("should have value");
        assert_eq!(seq, 2);

        // Check totals
        let states = store.get_all_sequence_states().expect("should get states");
        assert_eq!(states.len(), 1);
        assert_eq!(states[0].total_events, 300);
        assert_eq!(states[0].total_bytes, 3000);
    }

    #[test]
    fn test_record_schema_version() {
        let store = MetadataStore::new_in_memory().expect("should create store");

        let is_new = store
            .record_schema_version("source1", "public", "users", r#"["id","name"]"#, 1)
            .expect("should record");
        assert!(is_new);

        // Same schema should not be new
        let is_new = store
            .record_schema_version("source1", "public", "users", r#"["id","name"]"#, 2)
            .expect("should record");
        assert!(!is_new);

        // Different schema should be new
        let is_new = store
            .record_schema_version("source1", "public", "users", r#"["id","name","email"]"#, 3)
            .expect("should record");
        assert!(is_new);

        let versions = store
            .get_schema_versions("source1", "public", "users")
            .expect("should get versions");
        assert_eq!(versions.len(), 2);
    }

    #[test]
    fn test_record_warning() {
        let store = MetadataStore::new_in_memory().expect("should create store");

        store
            .record_warning("source1", "sequence_gap", Some(5), r#"{"expected":4,"actual":5}"#)
            .expect("should record");

        let warnings = store.get_recent_warnings("source1", 10).expect("should get warnings");
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].warning_type, "sequence_gap");
        assert_eq!(warnings[0].batch_seq, Some(5));
    }

    #[test]
    fn test_file_tracking() {
        let store = MetadataStore::new_in_memory().expect("should create store");

        let file_id = store
            .record_file_start("source1", "/data/file1.parquet", 1)
            .expect("should record start");

        store
            .record_file_complete(file_id, 10, 1000, 50000)
            .expect("should record complete");
    }
}

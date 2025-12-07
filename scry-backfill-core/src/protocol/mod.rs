//! Protocol traits for database replication.
//!
//! Defines the core abstractions for source connectors and target writers.

use anyhow::Result;
use async_trait::async_trait;
use futures::Stream;
use std::pin::Pin;

mod types;

pub use types::*;

/// Protocol-specific implementation for backfill operations.
///
/// This trait follows the pattern from scry's Protocol trait,
/// providing factory methods for creating connectors and writers.
#[async_trait]
pub trait BackfillProtocol: Send + Sync + 'static {
    /// Protocol name (e.g., "postgres", "mysql").
    fn name(&self) -> &'static str;

    /// Default port for this database.
    fn default_port(&self) -> u16;

    /// Create a source connector for reading from the source database.
    fn create_source_connector(
        &self,
        config: &crate::config::SourceConfig,
    ) -> Result<Box<dyn SourceConnector>>;

    /// Create a target writer for writing to the target database.
    fn create_target_writer(
        &self,
        config: &crate::config::TargetConfig,
    ) -> Result<Box<dyn TargetWriter>>;
}

/// Row stream type alias.
pub type RowStream = Pin<Box<dyn Stream<Item = Result<Row>> + Send>>;

/// Change event stream type alias.
pub type ChangeStream = Pin<Box<dyn Stream<Item = Result<ChangeEvent>> + Send>>;

/// Source database connector for reading data.
///
/// Handles both snapshot (COPY) and CDC (logical replication) operations.
#[async_trait]
pub trait SourceConnector: Send + Sync {
    /// Connect to the source database.
    async fn connect(&mut self) -> Result<()>;

    /// Disconnect from the source database.
    async fn disconnect(&mut self) -> Result<()>;

    /// Check if connected.
    fn is_connected(&self) -> bool;

    /// Get the current replication position (e.g., PostgreSQL LSN).
    async fn get_current_position(&self) -> Result<ReplicationPosition>;

    /// List all tables available for replication.
    async fn list_tables(&self) -> Result<Vec<TableRef>>;

    /// Get metadata for a specific table.
    async fn get_table_metadata(&self, table: &TableRef) -> Result<TableMetadata>;

    /// Start a snapshot of a table, returning a stream of rows.
    ///
    /// Uses COPY protocol for efficient bulk reading.
    async fn snapshot_table(&self, table: &TableRef) -> Result<RowStream>;

    /// Start CDC streaming from a given position.
    ///
    /// Returns a stream of change events (INSERT, UPDATE, DELETE).
    async fn start_cdc(&mut self, from_position: ReplicationPosition) -> Result<ChangeStream>;

    /// Stop CDC streaming.
    async fn stop_cdc(&mut self) -> Result<()>;

    /// Setup replication infrastructure (create publication, slot, etc.).
    async fn setup_replication(&mut self) -> Result<()>;

    /// Cleanup replication infrastructure.
    async fn cleanup_replication(&mut self) -> Result<()>;
}

/// Target database writer for applying changes.
#[async_trait]
pub trait TargetWriter: Send + Sync {
    /// Connect to the target database.
    async fn connect(&mut self) -> Result<()>;

    /// Disconnect from the target database.
    async fn disconnect(&mut self) -> Result<()>;

    /// Check if connected.
    fn is_connected(&self) -> bool;

    /// Write a batch of rows during snapshot.
    async fn write_batch(&mut self, table: &TableRef, rows: Vec<Row>) -> Result<WriteResult>;

    /// Apply a single change event (INSERT, UPDATE, DELETE).
    async fn apply_change(&mut self, event: &ChangeEvent) -> Result<()>;

    /// Apply a batch of change events.
    async fn apply_changes(&mut self, events: Vec<ChangeEvent>) -> Result<WriteResult>;

    /// Save progress/checkpoint to enable resume.
    async fn save_progress(&mut self, progress: &Progress) -> Result<()>;

    /// Load the last saved progress.
    async fn load_progress(&self) -> Result<Option<Progress>>;

    /// Begin a transaction.
    async fn begin_transaction(&mut self) -> Result<()>;

    /// Commit the current transaction.
    async fn commit_transaction(&mut self) -> Result<()>;

    /// Rollback the current transaction.
    async fn rollback_transaction(&mut self) -> Result<()>;

    /// Ensure target table exists with matching schema.
    async fn ensure_table(&mut self, metadata: &TableMetadata) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    // Basic compile-time checks that traits are object-safe
    fn _assert_source_connector_object_safe(_: &dyn SourceConnector) {}
    fn _assert_target_writer_object_safe(_: &dyn TargetWriter) {}
    fn _assert_backfill_protocol_object_safe(_: &dyn BackfillProtocol) {}
}

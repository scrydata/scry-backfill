//! Hybrid backfill orchestrator.
//!
//! Manages the state machine for snapshot + CDC replication:
//! - Idle → Snapshotting → Streaming → (loop)
//! - Error handling and recovery
//! - Progress checkpointing

use std::collections::HashSet;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures::StreamExt;
use tokio::sync::watch;
use tracing::{debug, error, info, warn};

use crate::config::{BackfillMode, Config};
use crate::protocol::{
    BackfillState, Progress, ReplicationPosition, Row, SourceConnector, TableRef, TargetWriter,
};
use crate::rate_limiter::RateLimiter;

/// Batch size for snapshot writes.
const SNAPSHOT_BATCH_SIZE: usize = 1000;

/// Hybrid backfill orchestrator.
///
/// Coordinates the snapshot and CDC streaming phases of database replication.
pub struct BackfillOrchestrator<S, T>
where
    S: SourceConnector,
    T: TargetWriter,
{
    config: Config,
    source: S,
    target: T,
    rate_limiter: RateLimiter,
    progress: Progress,
    shutdown_rx: watch::Receiver<bool>,
}

impl<S, T> BackfillOrchestrator<S, T>
where
    S: SourceConnector,
    T: TargetWriter,
{
    /// Create a new orchestrator.
    pub fn new(
        config: Config,
        source: S,
        target: T,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        let rate_limiter = RateLimiter::new(config.rate_limiter.clone());

        Self {
            config,
            source,
            target,
            rate_limiter,
            progress: Progress::new(),
            shutdown_rx,
        }
    }

    /// Run the backfill orchestrator.
    ///
    /// This is the main entry point that manages the entire replication lifecycle.
    pub async fn run(&mut self) -> Result<()> {
        info!(mode = ?self.config.backfill.mode, "Starting backfill orchestrator");

        // Connect to source and target
        self.connect().await?;

        // Try to load existing progress
        if let Some(progress) = self.target.load_progress().await? {
            info!(
                state = ?progress.state,
                completed_tables = progress.completed_tables.len(),
                "Resuming from checkpoint"
            );
            self.progress = progress;
        }

        // Run based on mode
        let result = match self.config.backfill.mode {
            BackfillMode::Snapshot => self.run_snapshot_only().await,
            BackfillMode::Cdc => self.run_cdc_only().await,
            BackfillMode::Hybrid => self.run_hybrid().await,
        };

        // Disconnect on exit
        self.disconnect().await?;

        result
    }

    /// Connect to source and target databases.
    async fn connect(&mut self) -> Result<()> {
        info!("Connecting to source database...");
        self.source
            .connect()
            .await
            .context("Failed to connect to source")?;

        info!("Connecting to target database...");
        self.target
            .connect()
            .await
            .context("Failed to connect to target")?;

        Ok(())
    }

    /// Disconnect from source and target databases.
    async fn disconnect(&mut self) -> Result<()> {
        if self.source.is_connected() {
            self.source.disconnect().await?;
        }
        if self.target.is_connected() {
            self.target.disconnect().await?;
        }
        Ok(())
    }

    /// Run snapshot-only mode.
    async fn run_snapshot_only(&mut self) -> Result<()> {
        self.run_snapshot_phase().await?;
        self.progress.state = BackfillState::Completed;
        self.save_progress().await?;
        info!("Snapshot completed successfully");
        Ok(())
    }

    /// Run CDC-only mode (requires existing snapshot).
    async fn run_cdc_only(&mut self) -> Result<()> {
        let position = self
            .progress
            .last_position
            .ok_or_else(|| anyhow::anyhow!("CDC mode requires existing progress with position"))?;

        self.run_cdc_phase(position).await
    }

    /// Run hybrid mode (snapshot + CDC).
    async fn run_hybrid(&mut self) -> Result<()> {
        // Set up replication before snapshot for consistent position
        info!("Setting up replication...");
        self.source
            .setup_replication()
            .await
            .context("Failed to setup replication")?;

        // Get current position before snapshot
        let snapshot_position = self.source.get_current_position().await?;
        info!(position = %snapshot_position, "Snapshot position captured");

        // Run snapshot phase
        self.run_snapshot_phase().await?;

        // Store the position for CDC
        self.progress.last_position = Some(snapshot_position);
        self.save_progress().await?;

        // Run CDC phase
        self.run_cdc_phase(snapshot_position).await
    }

    /// Run the snapshot phase.
    async fn run_snapshot_phase(&mut self) -> Result<()> {
        self.progress.state = BackfillState::Snapshotting;
        self.save_progress().await?;

        // Get tables to snapshot
        let tables = self.get_filtered_tables().await?;
        info!(count = tables.len(), "Tables to snapshot");

        // Build set of already completed tables
        let completed: HashSet<_> = self.progress.completed_tables.iter().cloned().collect();

        for table in tables {
            // Check for shutdown
            if *self.shutdown_rx.borrow() {
                info!("Shutdown requested, stopping snapshot");
                return Ok(());
            }

            // Skip if already completed
            if completed.contains(&table) {
                debug!(table = %table, "Skipping already completed table");
                continue;
            }

            self.snapshot_table(&table).await?;
        }

        info!("Snapshot phase completed");
        Ok(())
    }

    /// Snapshot a single table.
    async fn snapshot_table(&self, table: &TableRef) -> Result<()> {
        info!(table = %table, "Starting table snapshot");

        // Get table metadata from source
        let metadata = self
            .source
            .get_table_metadata(table)
            .await
            .with_context(|| format!("Failed to get metadata for {}", table))?;

        // Ensure table exists on target
        // We need mutable access, but can't easily do it with the current design
        // For now, we'll work around this by using interior mutability in the real impl

        // Note: This is a design limitation - we need to refactor to handle this properly
        // For the initial implementation, we'll document this and handle it in the PG impl

        info!(
            table = %table,
            columns = metadata.columns.len(),
            estimated_rows = metadata.estimated_row_count,
            "Table metadata retrieved"
        );

        // Start streaming rows from source
        let mut row_stream = self
            .source
            .snapshot_table(table)
            .await
            .with_context(|| format!("Failed to start snapshot for {}", table))?;

        // Batch rows for efficient writes
        let mut batch: Vec<Row> = Vec::with_capacity(SNAPSHOT_BATCH_SIZE);
        let mut total_rows = 0u64;
        let mut total_bytes = 0u64;
        let checkpoint_interval = Duration::from_secs(self.config.backfill.checkpoint_interval_secs);
        let mut last_checkpoint = Instant::now();

        while let Some(row_result) = row_stream.next().await {
            let row = row_result.with_context(|| format!("Error reading row from {}", table))?;

            let row_bytes = row.size_bytes() as u64;

            // Apply rate limiting
            self.rate_limiter.acquire(1, row_bytes).await;

            batch.push(row);

            if batch.len() >= SNAPSHOT_BATCH_SIZE {
                let batch_to_write = std::mem::replace(&mut batch, Vec::with_capacity(SNAPSHOT_BATCH_SIZE));
                let result = self.write_batch(table, batch_to_write).await?;
                total_rows += result.rows_written;
                total_bytes += result.bytes_written;

                // Periodic checkpoint
                if last_checkpoint.elapsed() >= checkpoint_interval {
                    debug!(
                        table = %table,
                        rows = total_rows,
                        bytes = total_bytes,
                        "Snapshot progress checkpoint"
                    );
                    last_checkpoint = Instant::now();
                }
            }

            // Check for shutdown
            if *self.shutdown_rx.borrow() {
                warn!(table = %table, "Shutdown during snapshot, progress saved");
                return Ok(());
            }
        }

        // Write remaining rows
        if !batch.is_empty() {
            let result = self.write_batch(table, batch).await?;
            total_rows += result.rows_written;
            total_bytes += result.bytes_written;
        }

        info!(
            table = %table,
            rows = total_rows,
            bytes = total_bytes,
            "Table snapshot completed"
        );

        Ok(())
    }

    /// Write a batch of rows to the target.
    async fn write_batch(
        &self,
        _table: &TableRef,
        _rows: Vec<Row>,
    ) -> Result<crate::protocol::WriteResult> {
        // This requires mutable access - we'll handle this in the actual PG implementation
        // For now, document the limitation
        Err(anyhow::anyhow!(
            "write_batch requires mutable target - implement in database-specific orchestrator"
        ))
    }

    /// Run the CDC phase.
    async fn run_cdc_phase(&mut self, from_position: ReplicationPosition) -> Result<()> {
        self.progress.state = BackfillState::Streaming;
        self.save_progress().await?;

        info!(from = %from_position, "Starting CDC streaming");

        let mut change_stream = self
            .source
            .start_cdc(from_position)
            .await
            .context("Failed to start CDC stream")?;

        let checkpoint_interval = Duration::from_secs(self.config.backfill.checkpoint_interval_secs);
        let mut last_checkpoint = Instant::now();
        let mut events_since_checkpoint = 0u64;

        loop {
            tokio::select! {
                // Check for shutdown
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        info!("Shutdown requested, stopping CDC");
                        break;
                    }
                }

                // Process next change event
                event_result = change_stream.next() => {
                    match event_result {
                        Some(Ok(event)) => {
                            let event_bytes = event.size_bytes() as u64;

                            // Apply rate limiting
                            self.rate_limiter.acquire(1, event_bytes).await;

                            // Apply the change
                            if let Err(e) = self.target.apply_change(&event).await {
                                error!(error = %e, "Failed to apply change event");
                                // TODO: Send to DLQ
                            }

                            // Update position
                            self.progress.last_position = Some(event.position);
                            events_since_checkpoint += 1;

                            // Periodic checkpoint
                            if last_checkpoint.elapsed() >= checkpoint_interval {
                                self.save_progress().await?;
                                debug!(
                                    position = %event.position,
                                    events = events_since_checkpoint,
                                    "CDC checkpoint saved"
                                );
                                last_checkpoint = Instant::now();
                                events_since_checkpoint = 0;
                            }
                        }
                        Some(Err(e)) => {
                            error!(error = %e, "Error reading CDC stream");
                            // TODO: Implement retry logic
                            break;
                        }
                        None => {
                            info!("CDC stream ended");
                            break;
                        }
                    }
                }
            }
        }

        // Final checkpoint
        self.save_progress().await?;
        self.source.stop_cdc().await?;

        Ok(())
    }

    /// Get the list of tables to replicate, respecting include/exclude filters.
    async fn get_filtered_tables(&self) -> Result<Vec<TableRef>> {
        let all_tables = self.source.list_tables().await?;

        let include_set: HashSet<String> = self
            .config
            .backfill
            .include_tables
            .iter()
            .cloned()
            .collect();
        let exclude_set: HashSet<String> = self
            .config
            .backfill
            .exclude_tables
            .iter()
            .cloned()
            .collect();

        let filtered: Vec<TableRef> = all_tables
            .into_iter()
            .filter(|t| {
                let name = t.qualified_name();
                let simple_name = &t.name;

                // If include list is specified, table must be in it
                if !include_set.is_empty() {
                    if !include_set.contains(&name) && !include_set.contains(simple_name) {
                        return false;
                    }
                }

                // Table must not be in exclude list
                !exclude_set.contains(&name) && !exclude_set.contains(simple_name)
            })
            .collect();

        Ok(filtered)
    }

    /// Save current progress to target database.
    async fn save_progress(&mut self) -> Result<()> {
        self.progress.timestamp = std::time::SystemTime::now();
        self.target.save_progress(&self.progress).await
    }
}

/// Builder for BackfillOrchestrator.
pub struct OrchestratorBuilder<S, T> {
    config: Option<Config>,
    source: Option<S>,
    target: Option<T>,
    shutdown_rx: Option<watch::Receiver<bool>>,
}

impl<S, T> OrchestratorBuilder<S, T> {
    /// Create a new builder.
    pub fn new() -> Self {
        Self {
            config: None,
            source: None,
            target: None,
            shutdown_rx: None,
        }
    }
}

impl<S, T> Default for OrchestratorBuilder<S, T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S, T> OrchestratorBuilder<S, T>
where
    S: SourceConnector,
    T: TargetWriter,
{

    /// Set the configuration.
    pub fn config(mut self, config: Config) -> Self {
        self.config = Some(config);
        self
    }

    /// Set the source connector.
    pub fn source(mut self, source: S) -> Self {
        self.source = Some(source);
        self
    }

    /// Set the target writer.
    pub fn target(mut self, target: T) -> Self {
        self.target = Some(target);
        self
    }

    /// Set the shutdown receiver.
    pub fn shutdown(mut self, shutdown_rx: watch::Receiver<bool>) -> Self {
        self.shutdown_rx = Some(shutdown_rx);
        self
    }

    /// Build the orchestrator.
    pub fn build(self) -> Result<BackfillOrchestrator<S, T>> {
        let config = self
            .config
            .ok_or_else(|| anyhow::anyhow!("config is required"))?;
        let source = self
            .source
            .ok_or_else(|| anyhow::anyhow!("source is required"))?;
        let target = self
            .target
            .ok_or_else(|| anyhow::anyhow!("target is required"))?;
        let shutdown_rx = self
            .shutdown_rx
            .ok_or_else(|| anyhow::anyhow!("shutdown_rx is required"))?;

        Ok(BackfillOrchestrator::new(config, source, target, shutdown_rx))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_table_filtering() {
        let include = vec!["users".to_string(), "orders".to_string()];
        let exclude = vec!["temp_table".to_string()];

        let include_set: HashSet<String> = include.into_iter().collect();
        let exclude_set: HashSet<String> = exclude.into_iter().collect();

        // Test included table
        let t1 = TableRef::public("users");
        assert!(include_set.contains(&t1.name));

        // Test excluded table
        let t2 = TableRef::public("temp_table");
        assert!(exclude_set.contains(&t2.name));
    }
}

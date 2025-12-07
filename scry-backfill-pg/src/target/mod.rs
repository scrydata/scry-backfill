//! PostgreSQL target writer for applying changes to the target database.

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use scry_backfill_core::config::TargetConfig;
use scry_backfill_core::protocol::{
    ChangeEvent, ChangeOperation, Progress, Row, TableMetadata, TableRef, TargetWriter,
    WriteResult,
};
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio_postgres::{Client, NoTls, Transaction};
use tracing::{debug, info, warn};

/// PostgreSQL target writer.
pub struct PostgresTargetWriter {
    config: TargetConfig,
    client: Arc<RwLock<Option<Client>>>,
    connected: bool,
}

impl PostgresTargetWriter {
    /// Create a new PostgreSQL target writer.
    pub fn new(config: TargetConfig) -> Self {
        Self {
            config,
            client: Arc::new(RwLock::new(None)),
            connected: false,
        }
    }

    /// Get the connection string.
    fn connection_string(&self) -> String {
        self.config.connection_string()
    }
}

#[async_trait]
impl TargetWriter for PostgresTargetWriter {
    async fn connect(&mut self) -> Result<()> {
        let conn_str = self.connection_string();
        debug!(host = %self.config.host, "Connecting to PostgreSQL target");

        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .context("Failed to connect to PostgreSQL target")?;

        // Spawn the connection handler
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                warn!(error = %e, "PostgreSQL connection error");
            }
        });

        *self.client.write().await = Some(client);
        self.connected = true;
        info!(host = %self.config.host, "Connected to PostgreSQL target");
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        *self.client.write().await = None;
        self.connected = false;
        info!("Disconnected from PostgreSQL target");
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    async fn write_batch(&mut self, table: &TableRef, rows: Vec<Row>) -> Result<WriteResult> {
        if rows.is_empty() {
            return Ok(WriteResult::default());
        }

        // TODO: Implement batch write using COPY or multi-row INSERT
        // For now, return a placeholder
        let row_count = rows.len() as u64;
        let byte_count: u64 = rows.iter().map(|r| r.size_bytes() as u64).sum();

        debug!(
            table = %table,
            rows = row_count,
            bytes = byte_count,
            "Write batch (not yet implemented)"
        );

        Ok(WriteResult::success(row_count, byte_count))
    }

    async fn apply_change(&mut self, event: &ChangeEvent) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        match event.operation {
            ChangeOperation::Insert => {
                // TODO: Implement INSERT
                debug!(table = %event.table, "INSERT (not yet implemented)");
            }
            ChangeOperation::Update => {
                // TODO: Implement UPDATE
                debug!(table = %event.table, "UPDATE (not yet implemented)");
            }
            ChangeOperation::Delete => {
                // TODO: Implement DELETE
                debug!(table = %event.table, "DELETE (not yet implemented)");
            }
            ChangeOperation::Begin | ChangeOperation::Commit => {
                // Transaction markers - handled separately
            }
        }

        Ok(())
    }

    async fn apply_changes(&mut self, events: Vec<ChangeEvent>) -> Result<WriteResult> {
        let mut result = WriteResult::default();

        for event in events {
            match self.apply_change(&event).await {
                Ok(()) => {
                    result.rows_written += 1;
                    result.bytes_written += event.size_bytes() as u64;
                }
                Err(e) => {
                    result.rows_failed += 1;
                    result.errors.push(e.to_string());
                }
            }
        }

        Ok(result)
    }

    async fn save_progress(&mut self, progress: &Progress) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        // Store progress in a metadata table
        let progress_json =
            serde_json::to_string(progress).context("Failed to serialize progress")?;

        client
            .execute(
                r#"
                INSERT INTO _scry_backfill_progress (id, progress_data, updated_at)
                VALUES (1, $1::jsonb, NOW())
                ON CONFLICT (id) DO UPDATE SET
                    progress_data = $1::jsonb,
                    updated_at = NOW()
                "#,
                &[&progress_json],
            )
            .await
            .context("Failed to save progress")?;

        debug!(state = ?progress.state, "Progress saved");
        Ok(())
    }

    async fn load_progress(&self) -> Result<Option<Progress>> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let result = client
            .query_opt(
                "SELECT progress_data::text FROM _scry_backfill_progress WHERE id = 1",
                &[],
            )
            .await
            .context("Failed to load progress")?;

        match result {
            Some(row) => {
                let json: String = row.get(0);
                let progress: Progress =
                    serde_json::from_str(&json).context("Failed to parse progress")?;
                Ok(Some(progress))
            }
            None => Ok(None),
        }
    }

    async fn begin_transaction(&mut self) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        client
            .execute("BEGIN", &[])
            .await
            .context("Failed to begin transaction")?;
        Ok(())
    }

    async fn commit_transaction(&mut self) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        client
            .execute("COMMIT", &[])
            .await
            .context("Failed to commit transaction")?;
        Ok(())
    }

    async fn rollback_transaction(&mut self) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        client
            .execute("ROLLBACK", &[])
            .await
            .context("Failed to rollback transaction")?;
        Ok(())
    }

    async fn ensure_table(&mut self, metadata: &TableMetadata) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        // Check if table exists
        let exists: bool = client
            .query_one(
                r#"
                SELECT EXISTS(
                    SELECT 1 FROM information_schema.tables
                    WHERE table_schema = $1 AND table_name = $2
                )
                "#,
                &[&metadata.table.schema, &metadata.table.name],
            )
            .await?
            .get(0);

        if !exists {
            // TODO: Create table with matching schema
            warn!(
                table = %metadata.table,
                "Table does not exist in target (auto-creation not yet implemented)"
            );
        }

        // Ensure progress tracking table exists
        client
            .execute(
                r#"
                CREATE TABLE IF NOT EXISTS _scry_backfill_progress (
                    id INTEGER PRIMARY KEY,
                    progress_data JSONB NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                "#,
                &[],
            )
            .await
            .context("Failed to create progress table")?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_writer_creation() {
        let config = TargetConfig::default();
        let writer = PostgresTargetWriter::new(config);
        assert!(!writer.is_connected());
    }
}

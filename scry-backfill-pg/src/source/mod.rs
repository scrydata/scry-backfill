//! PostgreSQL source connector for reading data via COPY and logical replication.

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use scry_backfill_core::config::SourceConfig;
use scry_backfill_core::protocol::{
    ChangeEvent, ChangeStream, ReplicationPosition, Row, RowStream, SourceConnector,
    TableMetadata, TableRef,
};
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio_postgres::{Client, NoTls};
use tracing::{debug, info, warn};

/// PostgreSQL source connector.
pub struct PostgresSourceConnector {
    config: SourceConfig,
    client: Arc<RwLock<Option<Client>>>,
    connected: bool,
}

impl PostgresSourceConnector {
    /// Create a new PostgreSQL source connector.
    pub fn new(config: SourceConfig) -> Self {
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
impl SourceConnector for PostgresSourceConnector {
    async fn connect(&mut self) -> Result<()> {
        let conn_str = self.connection_string();
        debug!(host = %self.config.host, "Connecting to PostgreSQL source");

        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .context("Failed to connect to PostgreSQL source")?;

        // Spawn the connection handler
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                warn!(error = %e, "PostgreSQL connection error");
            }
        });

        *self.client.write().await = Some(client);
        self.connected = true;
        info!(host = %self.config.host, "Connected to PostgreSQL source");
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        *self.client.write().await = None;
        self.connected = false;
        info!("Disconnected from PostgreSQL source");
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    async fn get_current_position(&self) -> Result<ReplicationPosition> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let row = client
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await
            .context("Failed to get current WAL position")?;

        let lsn: String = row.get(0);
        ReplicationPosition::from_pg_lsn(&lsn)
            .ok_or_else(|| anyhow!("Invalid LSN format: {}", lsn))
    }

    async fn list_tables(&self) -> Result<Vec<TableRef>> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let rows = client
            .query(
                r#"
                SELECT schemaname, tablename
                FROM pg_tables
                WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY schemaname, tablename
                "#,
                &[],
            )
            .await
            .context("Failed to list tables")?;

        let tables = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let name: String = row.get(1);
                TableRef::new(schema, name)
            })
            .collect();

        Ok(tables)
    }

    async fn get_table_metadata(&self, table: &TableRef) -> Result<TableMetadata> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        // Get column info
        let rows = client
            .query(
                r#"
                SELECT
                    a.attname as column_name,
                    a.attnum as position,
                    pg_catalog.format_type(a.atttypid, a.atttypmod) as data_type,
                    NOT a.attnotnull as nullable,
                    COALESCE(pk.is_pk, false) as is_primary_key,
                    pg_get_expr(d.adbin, d.adrelid) as default_value
                FROM pg_attribute a
                JOIN pg_class c ON c.oid = a.attrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
                LEFT JOIN (
                    SELECT unnest(conkey) as attnum, conrelid, true as is_pk
                    FROM pg_constraint
                    WHERE contype = 'p'
                ) pk ON pk.conrelid = c.oid AND pk.attnum = a.attnum
                WHERE n.nspname = $1
                  AND c.relname = $2
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                ORDER BY a.attnum
                "#,
                &[&table.schema, &table.name],
            )
            .await
            .context("Failed to get table metadata")?;

        let mut columns = Vec::new();
        let mut primary_key = Vec::new();

        for row in rows {
            let name: String = row.get(0);
            let position: i16 = row.get(1);
            let data_type: String = row.get(2);
            let nullable: bool = row.get(3);
            let is_primary_key: bool = row.get(4);
            let default_value: Option<String> = row.get(5);

            if is_primary_key {
                primary_key.push(name.clone());
            }

            columns.push(scry_backfill_core::protocol::ColumnMetadata {
                name,
                position: position as u32,
                data_type,
                nullable,
                is_primary_key,
                default_value,
            });
        }

        // Get estimated row count
        let count_row = client
            .query_one(
                r#"
                SELECT reltuples::bigint as estimate
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = $2
                "#,
                &[&table.schema, &table.name],
            )
            .await
            .ok();

        let estimated_row_count = count_row.and_then(|r| {
            let count: i64 = r.get(0);
            if count >= 0 {
                Some(count as u64)
            } else {
                None
            }
        });

        Ok(TableMetadata {
            table: table.clone(),
            columns,
            primary_key,
            estimated_row_count,
        })
    }

    async fn snapshot_table(&self, _table: &TableRef) -> Result<RowStream> {
        // TODO: Implement COPY-based snapshot
        // 1. Begin serializable read-only transaction
        // 2. Get snapshot and LSN
        // 3. COPY table TO STDOUT WITH (FORMAT binary)
        // 4. Stream rows through decoder
        Err(anyhow!("Snapshot not yet implemented"))
    }

    async fn start_cdc(&mut self, _from_position: ReplicationPosition) -> Result<ChangeStream> {
        // TODO: Implement logical replication streaming
        // 1. Ensure publication exists
        // 2. Ensure replication slot exists
        // 3. START_REPLICATION
        // 4. Decode pgoutput messages
        Err(anyhow!("CDC not yet implemented"))
    }

    async fn stop_cdc(&mut self) -> Result<()> {
        // TODO: Stop the CDC stream
        Ok(())
    }

    async fn setup_replication(&mut self) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let publication = &self.config.publication_name;
        let slot = &self.config.replication_slot;

        // Create publication if it doesn't exist
        let pub_exists: bool = client
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1)",
                &[publication],
            )
            .await?
            .get(0);

        if !pub_exists {
            info!(publication = %publication, "Creating publication");
            client
                .execute(
                    &format!("CREATE PUBLICATION {} FOR ALL TABLES", publication),
                    &[],
                )
                .await
                .context("Failed to create publication")?;
        }

        // Check if replication slot exists
        let slot_exists: bool = client
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
                &[slot],
            )
            .await?
            .get(0);

        if !slot_exists {
            info!(slot = %slot, "Replication slot will be created on first CDC start");
        }

        Ok(())
    }

    async fn cleanup_replication(&mut self) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let slot = &self.config.replication_slot;

        // Drop replication slot if it exists
        let _ = client
            .execute(
                &format!("SELECT pg_drop_replication_slot('{}')", slot),
                &[],
            )
            .await;

        info!(slot = %slot, "Cleaned up replication slot");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_connector_creation() {
        let config = SourceConfig::default();
        let connector = PostgresSourceConnector::new(config);
        assert!(!connector.is_connected());
    }
}

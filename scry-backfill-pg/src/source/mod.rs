//! PostgreSQL source connector for reading data via COPY and logical replication.

pub mod cdc_client;
pub mod copy_decoder;
pub mod ddl_extractor;
pub mod pgoutput;
pub mod replication;
pub mod wal_monitor;

pub use ddl_extractor::{DdlExtractor, DdlObjectType, DdlStatement};

use anyhow::{anyhow, Context, Result};
use async_stream::try_stream;
use async_trait::async_trait;
use futures::Stream;
use scry_backfill_core::config::SourceConfig;
use scry_backfill_core::protocol::{
    ChangeStream, ColumnMetadata, ReplicationPosition, Row, RowStream,
    SourceConnector, TableMetadata, TableRef,
};
use scry_protocol::database_event::{DatabaseEvent, SequenceValue};
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio_postgres::{Client, NoTls};
use tracing::{debug, info, warn};

use copy_decoder::{CopyBinaryDecoder, CopyTableContext};
use replication::ReplicationStream;

use crate::types::quote_ident;

/// Stream of DatabaseEvents for unified event handling.
pub type DatabaseEventStream = Pin<Box<dyn Stream<Item = Result<DatabaseEvent>> + Send>>;

/// PostgreSQL source connector.
pub struct PostgresSourceConnector {
    config: SourceConfig,
    client: Arc<RwLock<Option<Client>>>,
    connected: bool,
    /// Exported snapshot name for consistent reads
    exported_snapshot: Option<String>,
    /// Active replication stream
    replication_stream: Option<ReplicationStream>,
}

impl PostgresSourceConnector {
    /// Create a new PostgreSQL source connector.
    pub fn new(config: SourceConfig) -> Self {
        Self {
            config,
            client: Arc::new(RwLock::new(None)),
            connected: false,
            exported_snapshot: None,
            replication_stream: None,
        }
    }

    /// Get the connection string.
    fn connection_string(&self) -> String {
        self.config.connection_string()
    }

    /// Get column type OIDs for a table.
    pub async fn get_column_type_oids(&self, table: &TableRef) -> Result<Vec<u32>> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let rows = client
            .query(
                r#"
                SELECT a.atttypid
                FROM pg_attribute a
                JOIN pg_class c ON c.oid = a.attrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND c.relname = $2
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                ORDER BY a.attnum
                "#,
                &[&table.schema, &table.name],
            )
            .await
            .context("Failed to get column type OIDs")?;

        let oids: Vec<u32> = rows.iter().map(|row| row.get::<_, u32>(0)).collect();
        Ok(oids)
    }

    /// Build a CopyTableContext with column names and type OIDs for a table.
    pub async fn build_copy_context(&self, table: &TableRef) -> Result<CopyTableContext> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let rows = client
            .query(
                r#"
                SELECT a.attname, a.atttypid
                FROM pg_attribute a
                JOIN pg_class c ON c.oid = a.attrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND c.relname = $2
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                ORDER BY a.attnum
                "#,
                &[&table.schema, &table.name],
            )
            .await
            .context("Failed to get column metadata")?;

        let mut context = CopyTableContext::new(&table.schema, &table.name);
        for row in rows {
            let name: String = row.get(0);
            let type_oid: u32 = row.get(1);
            context.add_column(name, type_oid);
        }

        Ok(context)
    }

    /// Query all sequences in the database.
    ///
    /// Returns sequence values from all non-system schemas for synchronization
    /// with the target database after a snapshot completes.
    pub async fn query_sequences(&self) -> Result<Vec<SequenceValue>> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let rows = client
            .query(
                r#"
                SELECT
                    schemaname,
                    sequencename,
                    COALESCE(last_value, start_value) as last_value,
                    last_value IS NOT NULL as is_called,
                    increment_by,
                    min_value,
                    max_value
                FROM pg_sequences
                WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY schemaname, sequencename
                "#,
                &[],
            )
            .await
            .context("Failed to query sequences")?;

        let sequences: Vec<SequenceValue> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let name: String = row.get(1);
                let last_value: i64 = row.get(2);
                let is_called: bool = row.get(3);
                let increment_by: i64 = row.get(4);
                let min_value: i64 = row.get(5);
                let max_value: i64 = row.get(6);

                SequenceValue {
                    schema,
                    name,
                    last_value,
                    is_called,
                    increment_by,
                    min_value,
                    max_value,
                }
            })
            .collect();

        info!(count = sequences.len(), "Queried sequence values");
        Ok(sequences)
    }

    /// Snapshot a table as a stream of DatabaseEvents.
    ///
    /// This is the preferred method for new code, returning DatabaseEvents
    /// with preserved PostgreSQL binary format for zero-copy efficiency.
    pub async fn snapshot_table_events(&self, table: &TableRef) -> Result<DatabaseEventStream> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        // Build context with column names and type OIDs
        let context = self.build_copy_context(table).await?;

        info!(
            table = %table,
            columns = context.columns.len(),
            "Starting table snapshot (DatabaseEvent mode)"
        );

        // Use exported snapshot if available for consistency
        if let Some(ref snapshot) = self.exported_snapshot {
            debug!(snapshot = %snapshot, "Using exported snapshot for consistency");
            client
                .execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ", &[])
                .await
                .context("Failed to begin snapshot transaction")?;
            client
                .execute(&format!("SET TRANSACTION SNAPSHOT '{}'", snapshot), &[])
                .await
                .context("Failed to set transaction snapshot")?;
        } else {
            // Use serializable read-only transaction for point-in-time consistency
            client
                .execute(
                    "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE",
                    &[],
                )
                .await
                .context("Failed to begin snapshot transaction")?;
        }

        // Execute COPY with binary format
        let copy_query = format!(
            "COPY {}.{} TO STDOUT WITH (FORMAT binary)",
            quote_ident(&table.schema),
            quote_ident(&table.name)
        );

        let copy_stream = client
            .copy_out(&copy_query)
            .await
            .context("Failed to start COPY")?;

        // Create the event stream
        let stream = create_copy_event_stream(copy_stream, context, self.client.clone());

        Ok(Box::pin(stream))
    }

    /// Set the exported snapshot name for consistent reads.
    pub fn set_exported_snapshot(&mut self, snapshot: String) {
        self.exported_snapshot = Some(snapshot);
    }

    /// Extract DDL statements of a specific type.
    ///
    /// Returns DDL statements for the given object type (schemas, tables, etc.).
    pub async fn extract_ddl(&self, object_type: DdlObjectType) -> Result<Vec<DdlStatement>> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let extractor = DdlExtractor::new(client);

        match object_type {
            DdlObjectType::Extension => extractor.extract_extensions().await,
            DdlObjectType::Schema => extractor.extract_schemas().await,
            DdlObjectType::Function => extractor.extract_functions().await,
            DdlObjectType::Type => extractor.extract_types().await,
            DdlObjectType::Sequence => extractor.extract_sequences().await,
            DdlObjectType::Table => extractor.extract_tables().await,
            DdlObjectType::Index => extractor.extract_indexes().await,
            DdlObjectType::Constraint => extractor.extract_constraints().await,
            DdlObjectType::ForeignKey => extractor.extract_foreign_keys().await,
            DdlObjectType::Trigger => extractor.extract_triggers().await,
            DdlObjectType::View => extractor.extract_views().await,
        }
    }

    /// Extract all DDL statements in dependency order.
    pub async fn extract_all_ddl(&self) -> Result<Vec<DdlStatement>> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let extractor = DdlExtractor::new(client);
        extractor.extract_all().await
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
        // Stop CDC if running
        if self.replication_stream.is_some() {
            self.stop_cdc().await?;
        }

        *self.client.write().await = None;
        self.connected = false;
        self.exported_snapshot = None;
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

            columns.push(ColumnMetadata {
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

    async fn snapshot_table(&self, table: &TableRef) -> Result<RowStream> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        // Build context with column names and type OIDs
        let context = self.build_copy_context(table).await?;

        info!(
            table = %table,
            columns = context.columns.len(),
            "Starting table snapshot"
        );

        // Use exported snapshot if available for consistency
        if let Some(ref snapshot) = self.exported_snapshot {
            debug!(snapshot = %snapshot, "Using exported snapshot for consistency");
            client
                .execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ", &[])
                .await
                .context("Failed to begin snapshot transaction")?;
            client
                .execute(&format!("SET TRANSACTION SNAPSHOT '{}'", snapshot), &[])
                .await
                .context("Failed to set transaction snapshot")?;
        } else {
            // Use serializable read-only transaction for point-in-time consistency
            client
                .execute(
                    "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE",
                    &[],
                )
                .await
                .context("Failed to begin snapshot transaction")?;
        }

        // Execute COPY with binary format
        let copy_query = format!(
            "COPY {}.{} TO STDOUT WITH (FORMAT binary)",
            quote_ident(&table.schema),
            quote_ident(&table.name)
        );

        let copy_stream = client
            .copy_out(&copy_query)
            .await
            .context("Failed to start COPY")?;

        // Create the row stream (with backward compatibility conversion)
        let stream = create_copy_row_stream(copy_stream, context, self.client.clone());

        Ok(Box::pin(stream))
    }

    async fn start_cdc(&mut self, from_position: ReplicationPosition) -> Result<ChangeStream> {
        info!(
            from_lsn = %from_position.to_pg_lsn(),
            "Starting CDC stream"
        );

        // Start the replication stream
        let mut stream = ReplicationStream::start(&self.config, from_position).await?;

        // Convert to ChangeStream using async-stream
        let event_stream = try_stream! {
            loop {
                match stream.next_event().await {
                    Ok(Some(event)) => {
                        yield event;
                    }
                    Ok(None) => {
                        break;
                    }
                    Err(e) => {
                        Err(e)?;
                    }
                }
            }
        };

        Ok(Box::pin(event_stream))
    }

    async fn stop_cdc(&mut self) -> Result<()> {
        if let Some(mut stream) = self.replication_stream.take() {
            stream.stop().await?;
        }
        info!("CDC stream stopped");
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
                    &format!("CREATE PUBLICATION {} FOR ALL TABLES", quote_ident(publication)),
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
            info!(slot = %slot, "Creating replication slot with snapshot export");

            // Create slot and get the exported snapshot
            let slot_info = ReplicationStream::create_slot(&self.config, false).await?;

            if let Some(snapshot) = slot_info.snapshot_name {
                self.exported_snapshot = Some(snapshot);
            }
        }

        Ok(())
    }

    async fn cleanup_replication(&mut self) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let slot = &self.config.replication_slot;
        let publication = &self.config.publication_name;

        // Drop replication slot if it exists
        let _ = client
            .execute(
                "SELECT pg_drop_replication_slot($1) WHERE EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
                &[slot],
            )
            .await;

        info!(slot = %slot, "Cleaned up replication slot");

        // Drop publication if it exists
        let _ = client
            .execute(
                &format!("DROP PUBLICATION IF EXISTS {}", quote_ident(publication)),
                &[],
            )
            .await;

        info!(publication = %publication, "Cleaned up publication");

        Ok(())
    }
}

/// Create a stream of Rows from a COPY binary stream.
///
/// Note: This function converts DatabaseEvents back to the core Row type
/// for backward compatibility. New code should use `create_copy_event_stream`.
fn create_copy_row_stream(
    copy_stream: tokio_postgres::CopyOutStream,
    context: CopyTableContext,
    client: Arc<RwLock<Option<Client>>>,
) -> impl Stream<Item = Result<Row>> {
    use crate::types::decode_pg_binary;
    use scry_backfill_core::protocol::Value;

    try_stream! {
        let mut decoder = CopyBinaryDecoder::new(context);

        use futures::StreamExt;
        tokio::pin!(copy_stream);
        while let Some(chunk) = copy_stream.next().await {
            let chunk = chunk.context("Error reading COPY data")?;
            decoder.feed(&chunk);

            // Yield all complete rows (converted from DatabaseEvent)
            while let Some(event) = decoder.decode_event()? {
                if let Some(db_row) = event.new_row {
                    // Convert ColumnValue back to Value for backward compatibility
                    let values: Vec<Value> = db_row.values.into_iter().map(|cv| {
                        if cv.is_null() {
                            Value::Null
                        } else if let Some(bytes) = cv.data {
                            // Decode the binary data back to Value
                            decode_pg_binary(&bytes, cv.type_oid).unwrap_or(Value::Bytes(bytes))
                        } else {
                            Value::Null
                        }
                    }).collect();
                    yield Row::new(values);
                }
            }
        }

        // Check for any remaining data
        while let Some(event) = decoder.decode_event()? {
            if let Some(db_row) = event.new_row {
                let values: Vec<Value> = db_row.values.into_iter().map(|cv| {
                    if cv.is_null() {
                        Value::Null
                    } else if let Some(bytes) = cv.data {
                        decode_pg_binary(&bytes, cv.type_oid).unwrap_or(Value::Bytes(bytes))
                    } else {
                        Value::Null
                    }
                }).collect();
                yield Row::new(values);
            }
        }

        // Commit the transaction
        if let Some(ref client) = *client.read().await {
            client.execute("COMMIT", &[]).await.context("Failed to commit snapshot transaction")?;
        }

        debug!(
            rows = decoder.rows_decoded(),
            bytes = decoder.bytes_processed(),
            "Snapshot complete"
        );
    }
}

/// Create a stream of DatabaseEvents from a COPY binary stream.
///
/// This is the preferred function for new code, preserving raw PostgreSQL
/// binary format for zero-copy efficiency.
fn create_copy_event_stream(
    copy_stream: tokio_postgres::CopyOutStream,
    context: CopyTableContext,
    client: Arc<RwLock<Option<Client>>>,
) -> impl Stream<Item = Result<DatabaseEvent>> + Send {
    try_stream! {
        let mut decoder = CopyBinaryDecoder::new(context);

        use futures::StreamExt;
        tokio::pin!(copy_stream);
        while let Some(chunk) = copy_stream.next().await {
            let chunk = chunk.context("Error reading COPY data")?;
            decoder.feed(&chunk);

            // Yield all complete events
            while let Some(event) = decoder.decode_event()? {
                yield event;
            }
        }

        // Check for any remaining data
        while let Some(event) = decoder.decode_event()? {
            yield event;
        }

        // Commit the transaction
        if let Some(ref client) = *client.read().await {
            client.execute("COMMIT", &[]).await.context("Failed to commit snapshot transaction")?;
        }

        debug!(
            rows = decoder.rows_decoded(),
            bytes = decoder.bytes_processed(),
            "Snapshot complete (DatabaseEvent mode)"
        );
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

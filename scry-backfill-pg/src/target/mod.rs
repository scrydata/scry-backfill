//! PostgreSQL target writer for applying changes to the target database.

pub mod copy_writer;
pub mod ddl;

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use futures::SinkExt;
use scry_backfill_core::config::TargetConfig;
use scry_backfill_core::protocol::{
    ChangeEvent, ChangeOperation, Progress, Row, TableMetadata, TableRef, TargetWriter,
    Value, WriteResult,
};
use scry_protocol::database_event::{
    ColumnValue, DatabaseEvent, OperationType, Row as DbRow,
};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls};
use tracing::{debug, info, trace, warn};

use copy_writer::CopyBinaryWriter;
use ddl::{generate_create_schema, generate_create_table};

use crate::types::{decode_pg_binary, oid, quote_ident};

/// PostgreSQL target writer.
pub struct PostgresTargetWriter {
    config: TargetConfig,
    client: Arc<RwLock<Option<Client>>>,
    connected: bool,
    /// Cached table metadata for writing
    table_metadata_cache: HashMap<TableRef, CachedTableInfo>,
    /// Whether we're currently in a transaction
    in_transaction: bool,
}

/// Cached information about a table for efficient writes.
#[derive(Debug, Clone)]
struct CachedTableInfo {
    /// Column names in order
    column_names: Vec<String>,
    /// Column type OIDs
    column_types: Vec<u32>,
    /// Primary key column names
    primary_key: Vec<String>,
}

impl PostgresTargetWriter {
    /// Create a new PostgreSQL target writer.
    pub fn new(config: TargetConfig) -> Self {
        Self {
            config,
            client: Arc::new(RwLock::new(None)),
            connected: false,
            table_metadata_cache: HashMap::new(),
            in_transaction: false,
        }
    }

    /// Get the connection string.
    fn connection_string(&self) -> String {
        self.config.connection_string()
    }

    /// Get column type OIDs for a table.
    async fn get_column_type_oids(&self, table: &TableRef) -> Result<Vec<u32>> {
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

        Ok(rows.iter().map(|row| row.get::<_, u32>(0)).collect())
    }

    /// Cache table information for efficient writes.
    async fn cache_table_info(&mut self, metadata: &TableMetadata) -> Result<()> {
        // Get type OIDs from target database
        let type_oids = self.get_column_type_oids(&metadata.table).await?;

        let info = CachedTableInfo {
            column_names: metadata.columns.iter().map(|c| c.name.clone()).collect(),
            column_types: type_oids,
            primary_key: metadata.primary_key.clone(),
        };

        self.table_metadata_cache.insert(metadata.table.clone(), info);
        Ok(())
    }

    /// Get cached table info, or return error if not cached.
    fn get_cached_info(&self, table: &TableRef) -> Result<&CachedTableInfo> {
        self.table_metadata_cache
            .get(table)
            .ok_or_else(|| anyhow!("Table {} not in metadata cache. Call ensure_table first.", table))
    }

    /// Check if a table exists.
    async fn table_exists(&self, table: &TableRef) -> Result<bool> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let exists: bool = client
            .query_one(
                r#"
                SELECT EXISTS(
                    SELECT 1 FROM information_schema.tables
                    WHERE table_schema = $1 AND table_name = $2
                )
                "#,
                &[&table.schema, &table.name],
            )
            .await?
            .get(0);

        Ok(exists)
    }

    /// Ensure the progress tracking table exists.
    async fn ensure_progress_table(&self) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        debug!("Ensuring progress table _scry_backfill_progress exists");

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

        debug!("Progress table ready");
        Ok(())
    }

    /// Apply a single INSERT event.
    async fn apply_insert(&self, event: &ChangeEvent) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let row = event
            .new_row
            .as_ref()
            .ok_or_else(|| anyhow!("INSERT event missing new_row"))?;

        // Build INSERT statement
        let columns: Vec<String> = event.columns.iter().map(|c| quote_ident(c)).collect();
        let placeholders: Vec<String> = (1..=columns.len())
            .map(|i| format!("${}", i))
            .collect();

        let sql = format!(
            "INSERT INTO {}.{} ({}) VALUES ({})",
            quote_ident(&event.table.schema),
            quote_ident(&event.table.name),
            columns.join(", "),
            placeholders.join(", ")
        );

        // Convert values to parameters
        let params = self.values_to_params(&row.values, &event.columns, &event.table)?;
        let param_refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| &**p as &(dyn ToSql + Sync)).collect();

        client
            .execute(&sql, &param_refs)
            .await
            .context("Failed to execute INSERT")?;

        trace!(table = %event.table, "Applied INSERT");
        Ok(())
    }

    /// Apply a single UPDATE event.
    async fn apply_update(&self, event: &ChangeEvent) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let new_row = event
            .new_row
            .as_ref()
            .ok_or_else(|| anyhow!("UPDATE event missing new_row"))?;
        let old_row = event
            .old_row
            .as_ref()
            .ok_or_else(|| anyhow!("UPDATE event missing old_row (REPLICA IDENTITY FULL required)"))?;

        let info = self.get_cached_info(&event.table)?;

        // SET clause: all columns
        let set_clauses: Vec<String> = event
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| format!("{} = ${}", quote_ident(col), i + 1))
            .collect();

        // WHERE clause: primary key columns from old_row
        let base_idx = event.columns.len();
        let where_clauses: Vec<String> = info
            .primary_key
            .iter()
            .enumerate()
            .map(|(i, col)| format!("{} = ${}", quote_ident(col), base_idx + i + 1))
            .collect();

        if where_clauses.is_empty() {
            return Err(anyhow!("Cannot apply UPDATE without primary key"));
        }

        let sql = format!(
            "UPDATE {}.{} SET {} WHERE {}",
            quote_ident(&event.table.schema),
            quote_ident(&event.table.name),
            set_clauses.join(", "),
            where_clauses.join(" AND ")
        );

        // Build parameters: new values + old PK values
        let mut params = self.values_to_params(&new_row.values, &event.columns, &event.table)?;

        // Add old PK values
        for pk_col in &info.primary_key {
            if let Some(idx) = event.columns.iter().position(|c| c == pk_col) {
                let pk_param = self.value_to_param(&old_row.values[idx], &event.table, pk_col)?;
                params.push(pk_param);
            } else {
                return Err(anyhow!("Primary key column {} not found in event", pk_col));
            }
        }

        let param_refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| &**p as &(dyn ToSql + Sync)).collect();

        client
            .execute(&sql, &param_refs)
            .await
            .context("Failed to execute UPDATE")?;

        trace!(table = %event.table, "Applied UPDATE");
        Ok(())
    }

    /// Apply a single DELETE event.
    async fn apply_delete(&self, event: &ChangeEvent) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let old_row = event
            .old_row
            .as_ref()
            .ok_or_else(|| anyhow!("DELETE event missing old_row"))?;

        let info = self.get_cached_info(&event.table)?;

        // WHERE clause: primary key columns
        let where_clauses: Vec<String> = info
            .primary_key
            .iter()
            .enumerate()
            .map(|(i, col)| format!("{} = ${}", quote_ident(col), i + 1))
            .collect();

        if where_clauses.is_empty() {
            return Err(anyhow!("Cannot apply DELETE without primary key"));
        }

        let sql = format!(
            "DELETE FROM {}.{} WHERE {}",
            quote_ident(&event.table.schema),
            quote_ident(&event.table.name),
            where_clauses.join(" AND ")
        );

        // Build parameters: old PK values
        let mut params = Vec::new();
        for pk_col in &info.primary_key {
            if let Some(idx) = event.columns.iter().position(|c| c == pk_col) {
                let pk_param = self.value_to_param(&old_row.values[idx], &event.table, pk_col)?;
                params.push(pk_param);
            } else {
                return Err(anyhow!("Primary key column {} not found in event", pk_col));
            }
        }

        let param_refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| &**p as &(dyn ToSql + Sync)).collect();

        client
            .execute(&sql, &param_refs)
            .await
            .context("Failed to execute DELETE")?;

        trace!(table = %event.table, "Applied DELETE");
        Ok(())
    }

    /// Convert Value slice to ToSql parameters.
    fn values_to_params(
        &self,
        values: &[Value],
        columns: &[String],
        table: &TableRef,
    ) -> Result<Vec<Box<dyn ToSql + Sync + Send>>> {
        let info = self.get_cached_info(table)?;
        let mut params: Vec<Box<dyn ToSql + Sync + Send>> = Vec::with_capacity(values.len());

        for (i, value) in values.iter().enumerate() {
            let col_name = columns.get(i).map(|s| s.as_str()).unwrap_or("?");
            let type_oid = info.column_types.get(i).copied().unwrap_or(oid::TEXT);
            let param = self.value_to_sql_box(value, type_oid, col_name)?;
            params.push(param);
        }

        Ok(params)
    }

    /// Convert a single Value to a ToSql parameter.
    fn value_to_param(
        &self,
        value: &Value,
        table: &TableRef,
        col_name: &str,
    ) -> Result<Box<dyn ToSql + Sync + Send>> {
        let info = self.get_cached_info(table)?;
        let col_idx = info.column_names.iter().position(|c| c == col_name);
        let type_oid = col_idx
            .and_then(|i| info.column_types.get(i))
            .copied()
            .unwrap_or(oid::TEXT);

        self.value_to_sql_box(value, type_oid, col_name)
    }

    /// Convert a Value to a boxed ToSql.
    fn value_to_sql_box(
        &self,
        value: &Value,
        _type_oid: u32,
        _col_name: &str,
    ) -> Result<Box<dyn ToSql + Sync + Send>> {
        match value {
            Value::Null => Ok(Box::new(None::<String>)),
            Value::Bool(b) => Ok(Box::new(*b)),
            Value::Int16(i) => Ok(Box::new(*i)),
            Value::Int32(i) => Ok(Box::new(*i)),
            Value::Int64(i) => Ok(Box::new(*i)),
            Value::Float32(f) => Ok(Box::new(*f)),
            Value::Float64(f) => Ok(Box::new(*f)),
            Value::Text(s) => Ok(Box::new(s.clone())),
            Value::Bytes(b) => Ok(Box::new(b.clone())),
            Value::Json(s) => {
                // Use serde_json::Value for JSON types
                let json: serde_json::Value = serde_json::from_str(s)
                    .unwrap_or_else(|_| serde_json::Value::String(s.clone()));
                Ok(Box::new(json))
            }
            Value::Uuid(u) => Ok(Box::new(*u)),
            Value::Timestamp(micros) => {
                // Convert to chrono timestamp - using NaiveDateTime for simplicity
                use std::time::{Duration, UNIX_EPOCH};
                let duration = if *micros >= 0 {
                    Duration::from_micros(*micros as u64)
                } else {
                    Duration::from_micros(0)
                };
                let system_time = UNIX_EPOCH + duration;
                Ok(Box::new(system_time))
            }
            Value::Date(days) => {
                // Store as i32 days - PostgreSQL will handle conversion
                Ok(Box::new(*days))
            }
            Value::Array(elements) => {
                // For arrays, convert to Vec of the inner type
                // This is simplified - full implementation would handle all array types
                let strings: Vec<String> = elements
                    .iter()
                    .filter_map(|v| match v {
                        Value::Text(s) => Some(s.clone()),
                        Value::Null => None,
                        _ => Some(format!("{:?}", v)),
                    })
                    .collect();
                Ok(Box::new(strings))
            }
        }
    }

    // ========================================================================
    // DatabaseEvent handling methods (new unified event format)
    // ========================================================================

    /// Apply a single DatabaseEvent to the target.
    pub async fn apply_database_event(&mut self, event: &DatabaseEvent) -> Result<()> {
        match event.operation {
            OperationType::Insert => self.apply_db_insert(event).await,
            OperationType::Update => self.apply_db_update(event).await,
            OperationType::Delete => self.apply_db_delete(event).await,
            OperationType::Truncate => self.apply_db_truncate(event).await,
            OperationType::SnapshotRow => self.apply_db_insert(event).await, // Snapshot rows are inserts
            OperationType::Begin => {
                self.begin_transaction().await?;
                Ok(())
            }
            OperationType::Commit => {
                self.commit_transaction().await?;
                Ok(())
            }
            OperationType::Rollback => {
                self.rollback_transaction().await?;
                Ok(())
            }
            OperationType::SnapshotBegin | OperationType::SnapshotEnd => {
                // These are markers, no action needed
                Ok(())
            }
            OperationType::SequenceSync
            | OperationType::DisableForeignKeys
            | OperationType::EnableForeignKeys => {
                // Control directives are handled at the batch level by the receiver,
                // not as individual events. If we see them here, just skip.
                Ok(())
            }
        }
    }

    /// Apply multiple DatabaseEvents to the target.
    pub async fn apply_database_events(&mut self, events: Vec<DatabaseEvent>) -> Result<WriteResult> {
        let mut result = WriteResult::default();

        for event in events {
            match self.apply_database_event(&event).await {
                Ok(()) => {
                    if !matches!(
                        event.operation,
                        OperationType::Begin
                            | OperationType::Commit
                            | OperationType::Rollback
                            | OperationType::SnapshotBegin
                            | OperationType::SnapshotEnd
                            | OperationType::SequenceSync
                            | OperationType::DisableForeignKeys
                            | OperationType::EnableForeignKeys
                    ) {
                        result.rows_written += 1;
                    }
                }
                Err(e) => {
                    result.rows_failed += 1;
                    result.errors.push(e.to_string());
                    warn!(error = %e, "Failed to apply DatabaseEvent");
                }
            }
        }

        Ok(result)
    }

    /// Write a batch of snapshot rows using COPY.
    pub async fn write_database_events_batch(
        &mut self,
        table: &TableRef,
        events: Vec<DatabaseEvent>,
    ) -> Result<WriteResult> {
        if events.is_empty() {
            return Ok(WriteResult::default());
        }

        let info = self.get_cached_info(table)?.clone();
        let mut client = self.client.write().await;
        let client = client
            .as_mut()
            .ok_or_else(|| anyhow!("Not connected"))?;

        // Build COPY command
        let columns: Vec<String> = info.column_names.iter().map(|c| quote_ident(c)).collect();
        let copy_cmd = format!(
            "COPY {}.{} ({}) FROM STDIN WITH (FORMAT binary)",
            quote_ident(&table.schema),
            quote_ident(&table.name),
            columns.join(", ")
        );

        debug!(
            table = %table,
            events = events.len(),
            "Starting COPY batch write from DatabaseEvents"
        );

        // Start COPY
        let sink = client
            .copy_in(&copy_cmd)
            .await
            .context("Failed to start COPY")?;

        let mut pin_sink = std::pin::pin!(sink);

        // Create writer and encode rows
        let mut writer = CopyBinaryWriter::new(info.column_types.clone());

        let mut bytes_written = 0u64;
        for event in &events {
            if let Some(ref db_row) = event.new_row {
                // Convert DbRow to Row for the writer
                let row = self.db_row_to_row(db_row, &info.column_types)?;
                bytes_written += writer.write_row(&row)? as u64;

                // Flush periodically
                if writer.should_flush() {
                    let data = writer.take_bytes();
                    pin_sink.send(data).await.context("Failed to send COPY data")?;
                }
            }
        }

        // Send remaining data with trailer
        let final_data = writer.finish();
        if !final_data.is_empty() {
            pin_sink.send(final_data).await.context("Failed to send final COPY data")?;
        }

        // Close COPY stream
        let rows_written = pin_sink.finish().await.context("Failed to finish COPY")?;

        debug!(
            table = %table,
            rows = rows_written,
            bytes = bytes_written,
            "Completed COPY batch write from DatabaseEvents"
        );

        Ok(WriteResult::success(rows_written, bytes_written))
    }

    /// Apply INSERT from a DatabaseEvent.
    async fn apply_db_insert(&self, event: &DatabaseEvent) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let db_row = event
            .new_row
            .as_ref()
            .ok_or_else(|| anyhow!("INSERT event missing new_row"))?;

        let table = TableRef::new(&event.schema, &event.table);
        let info = self.get_cached_info(&table)?;

        // Build INSERT statement
        let columns: Vec<String> = event.columns.iter().map(|c| quote_ident(c)).collect();
        let placeholders: Vec<String> = (1..=columns.len())
            .map(|i| format!("${}", i))
            .collect();

        let sql = format!(
            "INSERT INTO {}.{} ({}) VALUES ({})",
            quote_ident(&event.schema),
            quote_ident(&event.table),
            columns.join(", "),
            placeholders.join(", ")
        );

        // Convert ColumnValues to parameters
        let params = self.db_row_to_params(db_row, &info.column_types)?;
        let param_refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| &**p as &(dyn ToSql + Sync)).collect();

        client
            .execute(&sql, &param_refs)
            .await
            .context("Failed to execute INSERT")?;

        trace!(table = %table, "Applied INSERT from DatabaseEvent");
        Ok(())
    }

    /// Apply UPDATE from a DatabaseEvent.
    async fn apply_db_update(&self, event: &DatabaseEvent) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let new_row = event
            .new_row
            .as_ref()
            .ok_or_else(|| anyhow!("UPDATE event missing new_row"))?;
        let old_row = event
            .old_row
            .as_ref()
            .ok_or_else(|| anyhow!("UPDATE event missing old_row"))?;

        let table = TableRef::new(&event.schema, &event.table);
        let info = self.get_cached_info(&table)?;

        // SET clause: only columns that are not unchanged TOAST values
        // Collect (column_index, column_name) for columns we'll update
        let columns_to_update: Vec<(usize, &String)> = event
            .columns
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                // Skip columns marked as unchanged (TOAST values that weren't modified)
                new_row
                    .values
                    .get(*i)
                    .map(|cv| !cv.is_unchanged())
                    .unwrap_or(true)
            })
            .collect();

        if columns_to_update.is_empty() {
            // All columns are unchanged - nothing to update
            trace!(table = %table, "Skipping UPDATE - all columns unchanged");
            return Ok(());
        }

        let set_clauses: Vec<String> = columns_to_update
            .iter()
            .enumerate()
            .map(|(param_idx, (_, col))| format!("{} = ${}", quote_ident(col), param_idx + 1))
            .collect();

        // WHERE clause: primary key columns from old_row
        let base_idx = columns_to_update.len();
        let where_clauses: Vec<String> = info
            .primary_key
            .iter()
            .enumerate()
            .map(|(i, col)| format!("{} = ${}", quote_ident(col), base_idx + i + 1))
            .collect();

        if where_clauses.is_empty() {
            return Err(anyhow!("Cannot apply UPDATE without primary key"));
        }

        let sql = format!(
            "UPDATE {}.{} SET {} WHERE {}",
            quote_ident(&event.schema),
            quote_ident(&event.table),
            set_clauses.join(", "),
            where_clauses.join(" AND ")
        );

        // Build parameters: only non-unchanged new values + old PK values
        let mut params: Vec<Box<dyn ToSql + Send + Sync>> = Vec::new();

        for (col_idx, _) in &columns_to_update {
            let type_oid = info.column_types.get(*col_idx).copied().unwrap_or(oid::TEXT);
            let param = self.column_value_to_sql(&new_row.values[*col_idx], type_oid)?;
            params.push(param);
        }

        // Add old PK values
        for pk_col in &info.primary_key {
            if let Some(idx) = event.columns.iter().position(|c| c == pk_col) {
                let type_oid = info.column_types.get(idx).copied().unwrap_or(oid::TEXT);
                let pk_param = self.column_value_to_sql(&old_row.values[idx], type_oid)?;
                params.push(pk_param);
            } else {
                return Err(anyhow!("Primary key column {} not found in event", pk_col));
            }
        }

        let param_refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| &**p as &(dyn ToSql + Sync)).collect();

        client
            .execute(&sql, &param_refs)
            .await
            .context("Failed to execute UPDATE")?;

        trace!(table = %table, "Applied UPDATE from DatabaseEvent");
        Ok(())
    }

    /// Apply DELETE from a DatabaseEvent.
    async fn apply_db_delete(&self, event: &DatabaseEvent) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let old_row = event
            .old_row
            .as_ref()
            .ok_or_else(|| anyhow!("DELETE event missing old_row"))?;

        let table = TableRef::new(&event.schema, &event.table);
        let info = self.get_cached_info(&table)?;

        // WHERE clause: primary key columns
        let where_clauses: Vec<String> = info
            .primary_key
            .iter()
            .enumerate()
            .map(|(i, col)| format!("{} = ${}", quote_ident(col), i + 1))
            .collect();

        if where_clauses.is_empty() {
            return Err(anyhow!("Cannot apply DELETE without primary key"));
        }

        let sql = format!(
            "DELETE FROM {}.{} WHERE {}",
            quote_ident(&event.schema),
            quote_ident(&event.table),
            where_clauses.join(" AND ")
        );

        // Build parameters: old PK values
        let mut params: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
        for pk_col in &info.primary_key {
            if let Some(idx) = event.columns.iter().position(|c| c == pk_col) {
                let type_oid = info.column_types.get(idx).copied().unwrap_or(oid::TEXT);
                let pk_param = self.column_value_to_sql(&old_row.values[idx], type_oid)?;
                params.push(pk_param);
            } else {
                return Err(anyhow!("Primary key column {} not found in event", pk_col));
            }
        }

        let param_refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| &**p as &(dyn ToSql + Sync)).collect();

        client
            .execute(&sql, &param_refs)
            .await
            .context("Failed to execute DELETE")?;

        trace!(table = %table, "Applied DELETE from DatabaseEvent");
        Ok(())
    }

    /// Apply TRUNCATE from a DatabaseEvent.
    async fn apply_db_truncate(&self, event: &DatabaseEvent) -> Result<()> {
        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        let sql = format!(
            "TRUNCATE {}.{}",
            quote_ident(&event.schema),
            quote_ident(&event.table)
        );

        client
            .execute(&sql, &[])
            .await
            .context("Failed to execute TRUNCATE")?;

        debug!(schema = %event.schema, table = %event.table, "Applied TRUNCATE");
        Ok(())
    }

    /// Convert DbRow (with ColumnValues) to Row (with Values).
    fn db_row_to_row(&self, db_row: &DbRow, type_oids: &[u32]) -> Result<Row> {
        let mut values = Vec::with_capacity(db_row.values.len());

        for (i, cv) in db_row.values.iter().enumerate() {
            let type_oid = type_oids.get(i).copied().unwrap_or(oid::TEXT);
            let value = self.column_value_to_value(cv, type_oid)?;
            values.push(value);
        }

        Ok(Row::new(values))
    }

    /// Convert DbRow to SQL parameters.
    fn db_row_to_params(
        &self,
        db_row: &DbRow,
        type_oids: &[u32],
    ) -> Result<Vec<Box<dyn ToSql + Sync + Send>>> {
        let mut params = Vec::with_capacity(db_row.values.len());

        for (i, cv) in db_row.values.iter().enumerate() {
            let type_oid = type_oids.get(i).copied().unwrap_or(oid::TEXT);
            let param = self.column_value_to_sql(cv, type_oid)?;
            params.push(param);
        }

        Ok(params)
    }

    /// Convert ColumnValue to Value by decoding the binary data.
    fn column_value_to_value(&self, cv: &ColumnValue, type_oid: u32) -> Result<Value> {
        if cv.is_null() {
            return Ok(Value::Null);
        }

        if let Some(ref bytes) = cv.data {
            decode_pg_binary(bytes, type_oid)
        } else {
            Ok(Value::Null)
        }
    }

    /// Convert ColumnValue to a boxed ToSql parameter.
    fn column_value_to_sql(
        &self,
        cv: &ColumnValue,
        type_oid: u32,
    ) -> Result<Box<dyn ToSql + Sync + Send>> {
        let value = self.column_value_to_value(cv, type_oid)?;
        self.value_to_sql_box(&value, type_oid, "")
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
        self.table_metadata_cache.clear();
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

        let info = self.get_cached_info(table)?.clone();
        let mut client = self.client.write().await;
        let client = client
            .as_mut()
            .ok_or_else(|| anyhow!("Not connected"))?;

        // Build COPY command
        let columns: Vec<String> = info.column_names.iter().map(|c| quote_ident(c)).collect();
        let copy_cmd = format!(
            "COPY {}.{} ({}) FROM STDIN WITH (FORMAT binary)",
            quote_ident(&table.schema),
            quote_ident(&table.name),
            columns.join(", ")
        );

        debug!(
            table = %table,
            rows = rows.len(),
            "Starting COPY batch write"
        );

        // Start COPY
        let sink = client
            .copy_in(&copy_cmd)
            .await
            .context("Failed to start COPY")?;

        let mut pin_sink = std::pin::pin!(sink);

        // Create writer and encode rows
        let mut writer = CopyBinaryWriter::new(info.column_types.clone());

        let mut bytes_written = 0u64;
        for row in &rows {
            bytes_written += writer.write_row(row)? as u64;

            // Flush periodically
            if writer.should_flush() {
                let data = writer.take_bytes();
                pin_sink.send(data).await.context("Failed to send COPY data")?;
            }
        }

        // Send remaining data with trailer
        let final_data = writer.finish();
        if !final_data.is_empty() {
            pin_sink.send(final_data).await.context("Failed to send final COPY data")?;
        }

        // Close COPY stream
        let rows_written = pin_sink.finish().await.context("Failed to finish COPY")?;

        debug!(
            table = %table,
            rows = rows_written,
            bytes = bytes_written,
            "Completed COPY batch write"
        );

        Ok(WriteResult::success(rows_written, bytes_written))
    }

    async fn apply_change(&mut self, event: &ChangeEvent) -> Result<()> {
        match event.operation {
            ChangeOperation::Insert => self.apply_insert(event).await,
            ChangeOperation::Update => self.apply_update(event).await,
            ChangeOperation::Delete => self.apply_delete(event).await,
            ChangeOperation::Begin => {
                self.begin_transaction().await?;
                Ok(())
            }
            ChangeOperation::Commit => {
                self.commit_transaction().await?;
                Ok(())
            }
        }
    }

    async fn apply_changes(&mut self, events: Vec<ChangeEvent>) -> Result<WriteResult> {
        let mut result = WriteResult::default();

        for event in events {
            match self.apply_change(&event).await {
                Ok(()) => {
                    if !matches!(event.operation, ChangeOperation::Begin | ChangeOperation::Commit) {
                        result.rows_written += 1;
                        result.bytes_written += event.size_bytes() as u64;
                    }
                }
                Err(e) => {
                    result.rows_failed += 1;
                    result.errors.push(e.to_string());
                    // For transaction safety, we should probably abort here
                    // but we continue to match the trait signature
                    warn!(error = %e, "Failed to apply change");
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
        // Use serde_json::Value for proper JSONB parameter support
        let progress_json: serde_json::Value =
            serde_json::to_value(progress).context("Failed to serialize progress")?;

        client
            .execute(
                r#"
                INSERT INTO _scry_backfill_progress (id, progress_data, updated_at)
                VALUES (1, $1, NOW())
                ON CONFLICT (id) DO UPDATE SET
                    progress_data = $1,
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
            .await;

        // Handle "relation does not exist" error gracefully - table will be created later
        let result = match result {
            Ok(r) => r,
            Err(e) => {
                // Check if this is a "relation does not exist" error (SQLSTATE 42P01)
                if let Some(db_err) = e.as_db_error() {
                    if db_err.code() == &tokio_postgres::error::SqlState::UNDEFINED_TABLE {
                        debug!(
                            "Progress table does not exist yet (first run), \
                             will be created on first ensure_table() call"
                        );
                        return Ok(None);
                    }
                }
                return Err(e).context("Failed to load progress");
            }
        };

        match result {
            Some(row) => {
                let json: String = row.get(0);
                let progress: Progress =
                    serde_json::from_str(&json).context("Failed to parse progress")?;
                info!(
                    state = ?progress.state,
                    completed_tables = progress.completed_tables.len(),
                    "Loaded existing progress from checkpoint"
                );
                Ok(Some(progress))
            }
            None => {
                debug!("Progress table exists but no checkpoint found (fresh start)");
                Ok(None)
            }
        }
    }

    async fn begin_transaction(&mut self) -> Result<()> {
        if self.in_transaction {
            return Ok(()); // Already in transaction
        }

        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        client
            .execute("BEGIN", &[])
            .await
            .context("Failed to begin transaction")?;

        self.in_transaction = true;
        trace!("Began transaction");
        Ok(())
    }

    async fn commit_transaction(&mut self) -> Result<()> {
        if !self.in_transaction {
            return Ok(()); // Not in transaction
        }

        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        client
            .execute("COMMIT", &[])
            .await
            .context("Failed to commit transaction")?;

        self.in_transaction = false;
        trace!("Committed transaction");
        Ok(())
    }

    async fn rollback_transaction(&mut self) -> Result<()> {
        if !self.in_transaction {
            return Ok(());
        }

        let client = self.client.read().await;
        let client = client
            .as_ref()
            .ok_or_else(|| anyhow!("Not connected"))?;

        client
            .execute("ROLLBACK", &[])
            .await
            .context("Failed to rollback transaction")?;

        self.in_transaction = false;
        trace!("Rolled back transaction");
        Ok(())
    }

    async fn ensure_table(&mut self, metadata: &TableMetadata) -> Result<()> {
        // Check if table exists
        let exists = self.table_exists(&metadata.table).await?;

        if !exists {
            let client = self.client.read().await;
            let client = client
                .as_ref()
                .ok_or_else(|| anyhow!("Not connected"))?;

            // Create schema if needed
            let create_schema = generate_create_schema(&metadata.table.schema);
            client
                .execute(&create_schema, &[])
                .await
                .context("Failed to create schema")?;

            // Create table
            let create_table = generate_create_table(metadata);
            info!(
                table = %metadata.table,
                "Creating table"
            );
            debug!(ddl = %create_table, "Generated DDL");

            client
                .execute(&create_table, &[])
                .await
                .context("Failed to create table")?;

            info!(table = %metadata.table, "Created table");
        }

        // Cache table info (get fresh type OIDs from the created/existing table)
        self.cache_table_info(metadata).await?;

        // Ensure progress table exists
        self.ensure_progress_table().await?;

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

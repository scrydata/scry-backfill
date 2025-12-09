//! Parquet writer for storing database events.

use crate::config::ReceiverConfig;
use crate::error::ReceiverError;
use crate::metadata_store::MetadataStore;
use crate::metrics::ReceiverMetrics;
use arrow::array::{
    ArrayRef, BinaryBuilder, StringBuilder, UInt64Builder, UInt8Builder,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use scry_protocol::database_event::{DatabaseEvent, DatabaseEventBatch};
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Create the Arrow schema for database events.
fn event_schema() -> Schema {
    Schema::new(vec![
        Field::new("event_id", DataType::Utf8, true),
        Field::new("timestamp_us", DataType::UInt64, false),
        Field::new("operation", DataType::UInt8, false),
        Field::new("schema", DataType::Utf8, false),
        Field::new("table", DataType::Utf8, false),
        Field::new("position", DataType::UInt64, false),
        Field::new("transaction_id", DataType::UInt64, false),
        Field::new("source_id", DataType::Utf8, true),
        Field::new("batch_seq", DataType::UInt64, false),
        Field::new("new_row_data", DataType::Binary, true),
        Field::new("old_row_data", DataType::Binary, true),
        Field::new("columns_json", DataType::Utf8, true),
        Field::new("row_checksum", DataType::UInt64, true),
        Field::new("received_at_us", DataType::UInt64, false),
    ])
}

/// Parse compression codec from string.
fn parse_compression(codec: &str) -> Compression {
    match codec.to_lowercase().as_str() {
        "snappy" => Compression::SNAPPY,
        "gzip" => Compression::GZIP(Default::default()),
        "lz4" => Compression::LZ4,
        "zstd" => Compression::ZSTD(Default::default()),
        "none" => Compression::UNCOMPRESSED,
        _ => Compression::SNAPPY,
    }
}

/// Pool of Parquet writers, one per source.
pub struct ParquetWriterPool {
    writers: DashMap<String, mpsc::Sender<WriterCommand>>,
    config: ReceiverConfig,
    metadata_store: Arc<MetadataStore>,
    metrics: Arc<ReceiverMetrics>,
}

enum WriterCommand {
    WriteBatch {
        batch: DatabaseEventBatch,
        checksums: Vec<Option<u64>>,
        respond: tokio::sync::oneshot::Sender<Result<u64, ReceiverError>>,
    },
    Flush {
        respond: tokio::sync::oneshot::Sender<Result<(), ReceiverError>>,
    },
    Shutdown,
}

impl ParquetWriterPool {
    /// Create a new writer pool.
    pub fn new(
        config: ReceiverConfig,
        metadata_store: Arc<MetadataStore>,
        metrics: Arc<ReceiverMetrics>,
    ) -> Self {
        Self {
            writers: DashMap::new(),
            config,
            metadata_store,
            metrics,
        }
    }

    /// Get or create a writer for a source.
    async fn get_writer(&self, source_id: &str) -> mpsc::Sender<WriterCommand> {
        if let Some(tx) = self.writers.get(source_id) {
            return tx.clone();
        }

        // Create new writer
        let (tx, rx) = mpsc::channel(1000);
        let config = self.config.clone();
        let metadata_store = self.metadata_store.clone();
        let metrics = self.metrics.clone();
        let source_id_owned = source_id.to_string();

        tokio::spawn(async move {
            if let Err(e) = writer_task(source_id_owned.clone(), rx, config, metadata_store, metrics).await
            {
                error!(source_id = %source_id_owned, error = %e, "Writer task failed");
            }
        });

        self.writers.insert(source_id.to_string(), tx.clone());
        tx
    }

    /// Write a batch to the appropriate writer.
    pub async fn write_batch(
        &self,
        batch: &DatabaseEventBatch,
        checksums: Vec<Option<u64>>,
    ) -> Result<u64, ReceiverError> {
        let source_id = batch.source_id.as_deref().unwrap_or("unknown");
        let tx = self.get_writer(source_id).await;

        let (respond_tx, respond_rx) = tokio::sync::oneshot::channel();
        tx.send(WriterCommand::WriteBatch {
            batch: batch.clone(),
            checksums,
            respond: respond_tx,
        })
        .await
        .map_err(|e| ReceiverError::ParquetWriteFailed(format!("Failed to send to writer: {}", e)))?;

        respond_rx
            .await
            .map_err(|e| ReceiverError::ParquetWriteFailed(format!("Writer did not respond: {}", e)))?
    }

    /// Flush all writers.
    pub async fn flush_all(&self) -> Result<(), ReceiverError> {
        let mut errors = Vec::new();

        for entry in self.writers.iter() {
            let (respond_tx, respond_rx) = tokio::sync::oneshot::channel();
            if let Err(e) = entry.send(WriterCommand::Flush { respond: respond_tx }).await {
                errors.push(format!("Failed to send flush to {}: {}", entry.key(), e));
                continue;
            }
            if let Err(e) = respond_rx.await {
                errors.push(format!("Flush failed for {}: {}", entry.key(), e));
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(ReceiverError::ParquetWriteFailed(errors.join("; ")))
        }
    }

    /// Shutdown all writers.
    pub async fn shutdown(&self) {
        for entry in self.writers.iter() {
            let _ = entry.send(WriterCommand::Shutdown).await;
        }
        self.writers.clear();
    }
}

/// Background writer task for a single source.
async fn writer_task(
    source_id: String,
    mut rx: mpsc::Receiver<WriterCommand>,
    config: ReceiverConfig,
    metadata_store: Arc<MetadataStore>,
    metrics: Arc<ReceiverMetrics>,
) -> Result<(), ReceiverError> {
    let mut state = WriterState::new(&source_id, &config, metadata_store, metrics)?;

    while let Some(cmd) = rx.recv().await {
        match cmd {
            WriterCommand::WriteBatch {
                batch,
                checksums,
                respond,
            } => {
                let result = state.write_batch(&batch, &checksums).await;
                let _ = respond.send(result);
            }
            WriterCommand::Flush { respond } => {
                let result = state.flush().await;
                let _ = respond.send(result);
            }
            WriterCommand::Shutdown => {
                let _ = state.flush().await;
                break;
            }
        }

        // Check if we need to rotate the file
        if state.should_rotate() {
            if let Err(e) = state.rotate().await {
                warn!(source_id = %source_id, error = %e, "Failed to rotate file");
            }
        }
    }

    info!(source_id = %source_id, "Writer task shutting down");
    Ok(())
}

/// State for a single source writer.
struct WriterState {
    source_id: String,
    config: ReceiverConfig,
    metadata_store: Arc<MetadataStore>,
    metrics: Arc<ReceiverMetrics>,
    schema: Arc<Schema>,
    compression: Compression,

    // Current file state
    current_file_path: Option<PathBuf>,
    current_file_id: Option<i64>,
    current_writer: Option<ArrowWriter<File>>,
    current_start_batch_seq: Option<u64>,
    current_end_batch_seq: Option<u64>,
    current_event_count: u64,
    current_byte_size: u64,
    file_started_at: Instant,

    // Buffered events
    buffer: Vec<BufferedEvent>,
}

struct BufferedEvent {
    event: DatabaseEvent,
    source_id: String,
    batch_seq: u64,
    checksum: Option<u64>,
    received_at_us: u64,
}

impl WriterState {
    fn new(
        source_id: &str,
        config: &ReceiverConfig,
        metadata_store: Arc<MetadataStore>,
        metrics: Arc<ReceiverMetrics>,
    ) -> Result<Self, ReceiverError> {
        // Create output directory
        std::fs::create_dir_all(&config.output_dir).map_err(|e| {
            ReceiverError::ParquetWriteFailed(format!("Failed to create output directory: {}", e))
        })?;

        Ok(Self {
            source_id: source_id.to_string(),
            config: config.clone(),
            metadata_store,
            metrics,
            schema: Arc::new(event_schema()),
            compression: parse_compression(&config.parquet_compression),
            current_file_path: None,
            current_file_id: None,
            current_writer: None,
            current_start_batch_seq: None,
            current_end_batch_seq: None,
            current_event_count: 0,
            current_byte_size: 0,
            file_started_at: Instant::now(),
            buffer: Vec::with_capacity(config.flush_batch_size as usize),
        })
    }

    async fn write_batch(
        &mut self,
        batch: &DatabaseEventBatch,
        checksums: &[Option<u64>],
    ) -> Result<u64, ReceiverError> {
        let received_at_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as u64)
            .unwrap_or(0);

        let source_id = batch.source_id.clone().unwrap_or_else(|| self.source_id.clone());

        for (i, event) in batch.events.iter().enumerate() {
            let checksum = checksums.get(i).copied().flatten();
            self.buffer.push(BufferedEvent {
                event: event.clone(),
                source_id: source_id.clone(),
                batch_seq: batch.batch_seq,
                checksum,
                received_at_us,
            });
        }

        // Update sequence tracking
        if self.current_start_batch_seq.is_none() {
            self.current_start_batch_seq = Some(batch.batch_seq);
        }
        self.current_end_batch_seq = Some(batch.batch_seq);

        // Flush if buffer is large enough
        if self.buffer.len() >= self.config.flush_batch_size as usize {
            self.flush_buffer().await?;
        }

        Ok(batch.events.len() as u64)
    }

    async fn flush(&mut self) -> Result<(), ReceiverError> {
        self.flush_buffer().await?;

        // Close current writer if exists
        if let Some(writer) = self.current_writer.take() {
            let start = Instant::now();
            writer.close().map_err(|e| {
                ReceiverError::ParquetWriteFailed(format!("Failed to close writer: {}", e))
            })?;

            // Get file size
            if let Some(ref path) = self.current_file_path {
                if let Ok(metadata) = std::fs::metadata(path) {
                    self.current_byte_size = metadata.len();
                    self.metrics.record_parquet_write(self.current_byte_size, start.elapsed());
                }
            }

            // Update metadata
            if let Some(file_id) = self.current_file_id {
                self.metadata_store.record_file_complete(
                    file_id,
                    self.current_end_batch_seq.unwrap_or(0),
                    self.current_event_count,
                    self.current_byte_size,
                )?;
            }

            info!(
                source_id = %self.source_id,
                path = ?self.current_file_path,
                events = self.current_event_count,
                bytes = self.current_byte_size,
                "Closed Parquet file"
            );
        }

        Ok(())
    }

    async fn flush_buffer(&mut self) -> Result<(), ReceiverError> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        // Ensure we have a writer
        if self.current_writer.is_none() {
            self.open_new_file()?;
        }

        // Build record batch from buffer first (before mutable borrow of writer)
        let batch = self.build_record_batch()?;
        let event_count = batch.num_rows();

        let writer = self.current_writer.as_mut().ok_or_else(|| {
            ReceiverError::ParquetWriteFailed("No writer available".to_string())
        })?;

        writer.write(&batch).map_err(|e| {
            ReceiverError::ParquetWriteFailed(format!("Failed to write batch: {}", e))
        })?;

        self.current_event_count += event_count as u64;
        self.buffer.clear();

        debug!(
            source_id = %self.source_id,
            events = event_count,
            "Flushed buffer to Parquet"
        );

        Ok(())
    }

    fn build_record_batch(&self) -> Result<RecordBatch, ReceiverError> {
        let len = self.buffer.len();

        let mut event_id_builder = StringBuilder::with_capacity(len, len * 36);
        let mut timestamp_us_builder = UInt64Builder::with_capacity(len);
        let mut operation_builder = UInt8Builder::with_capacity(len);
        let mut schema_builder = StringBuilder::with_capacity(len, len * 32);
        let mut table_builder = StringBuilder::with_capacity(len, len * 32);
        let mut position_builder = UInt64Builder::with_capacity(len);
        let mut transaction_id_builder = UInt64Builder::with_capacity(len);
        let mut source_id_builder = StringBuilder::with_capacity(len, len * 32);
        let mut batch_seq_builder = UInt64Builder::with_capacity(len);
        let mut new_row_data_builder = BinaryBuilder::with_capacity(len, len * 256);
        let mut old_row_data_builder = BinaryBuilder::with_capacity(len, len * 256);
        let mut columns_json_builder = StringBuilder::with_capacity(len, len * 128);
        let mut row_checksum_builder = UInt64Builder::with_capacity(len);
        let mut received_at_us_builder = UInt64Builder::with_capacity(len);

        for buffered in &self.buffer {
            let event = &buffered.event;

            // event_id
            if let Some(ref id) = event.event_id {
                event_id_builder.append_value(id);
            } else {
                event_id_builder.append_null();
            }

            // timestamp_us
            timestamp_us_builder.append_value(event.timestamp_us);

            // operation
            operation_builder.append_value(event.operation as u8);

            // schema
            schema_builder.append_value(&event.schema);

            // table
            table_builder.append_value(&event.table);

            // position
            position_builder.append_value(event.position);

            // transaction_id
            transaction_id_builder.append_value(event.transaction_id);

            // source_id
            source_id_builder.append_value(&buffered.source_id);

            // batch_seq
            batch_seq_builder.append_value(buffered.batch_seq);

            // new_row_data - serialize row to FlexBuffer
            if let Some(ref row) = event.new_row {
                let data = flexbuffers::to_vec(row).unwrap_or_default();
                new_row_data_builder.append_value(&data);
            } else {
                new_row_data_builder.append_null();
            }

            // old_row_data
            if let Some(ref row) = event.old_row {
                let data = flexbuffers::to_vec(row).unwrap_or_default();
                old_row_data_builder.append_value(&data);
            } else {
                old_row_data_builder.append_null();
            }

            // columns_json
            if !event.columns.is_empty() {
                let json = serde_json::to_string(&event.columns).unwrap_or_default();
                columns_json_builder.append_value(&json);
            } else {
                columns_json_builder.append_null();
            }

            // row_checksum
            if let Some(checksum) = buffered.checksum {
                row_checksum_builder.append_value(checksum);
            } else {
                row_checksum_builder.append_null();
            }

            // received_at_us
            received_at_us_builder.append_value(buffered.received_at_us);
        }

        let columns: Vec<ArrayRef> = vec![
            Arc::new(event_id_builder.finish()),
            Arc::new(timestamp_us_builder.finish()),
            Arc::new(operation_builder.finish()),
            Arc::new(schema_builder.finish()),
            Arc::new(table_builder.finish()),
            Arc::new(position_builder.finish()),
            Arc::new(transaction_id_builder.finish()),
            Arc::new(source_id_builder.finish()),
            Arc::new(batch_seq_builder.finish()),
            Arc::new(new_row_data_builder.finish()),
            Arc::new(old_row_data_builder.finish()),
            Arc::new(columns_json_builder.finish()),
            Arc::new(row_checksum_builder.finish()),
            Arc::new(received_at_us_builder.finish()),
        ];

        RecordBatch::try_new(self.schema.clone(), columns).map_err(|e| {
            ReceiverError::ParquetWriteFailed(format!("Failed to create record batch: {}", e))
        })
    }

    fn open_new_file(&mut self) -> Result<(), ReceiverError> {
        let now: DateTime<Utc> = Utc::now();
        let date_str = now.format("%Y-%m-%d").to_string();
        let time_str = now.format("%H%M%S%3f").to_string();

        let dir = PathBuf::from(&self.config.output_dir)
            .join(&self.source_id)
            .join(&date_str);

        std::fs::create_dir_all(&dir).map_err(|e| {
            ReceiverError::ParquetWriteFailed(format!("Failed to create directory: {}", e))
        })?;

        let filename = format!("{}_{}.parquet", self.source_id, time_str);
        let path = dir.join(&filename);

        let file = File::create(&path).map_err(|e| {
            ReceiverError::ParquetWriteFailed(format!("Failed to create file: {}", e))
        })?;

        let props = WriterProperties::builder()
            .set_compression(self.compression)
            .build();

        let writer = ArrowWriter::try_new(file, self.schema.clone(), Some(props)).map_err(|e| {
            ReceiverError::ParquetWriteFailed(format!("Failed to create writer: {}", e))
        })?;

        // Record in metadata
        let file_id = self.metadata_store.record_file_start(
            &self.source_id,
            path.to_str().unwrap_or(""),
            self.current_start_batch_seq.unwrap_or(0),
        )?;

        self.current_file_path = Some(path.clone());
        self.current_file_id = Some(file_id);
        self.current_writer = Some(writer);
        self.current_event_count = 0;
        self.current_byte_size = 0;
        self.file_started_at = Instant::now();

        info!(
            source_id = %self.source_id,
            path = %path.display(),
            "Opened new Parquet file"
        );

        Ok(())
    }

    fn should_rotate(&self) -> bool {
        if self.current_writer.is_none() {
            return false;
        }

        // Rotate by event count
        if self.current_event_count >= self.config.max_events_per_file {
            return true;
        }

        // Rotate by age
        if self.file_started_at.elapsed() >= Duration::from_secs(self.config.max_file_age_secs) {
            return true;
        }

        false
    }

    async fn rotate(&mut self) -> Result<(), ReceiverError> {
        self.flush().await?;
        self.current_start_batch_seq = None;
        self.current_end_batch_seq = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scry_protocol::database_event::DatabaseEventBuilder;

    #[test]
    fn test_event_schema() {
        let schema = event_schema();
        assert_eq!(schema.fields().len(), 14);
        assert!(schema.field_with_name("event_id").is_ok());
        assert!(schema.field_with_name("timestamp_us").is_ok());
    }

    #[test]
    fn test_parse_compression() {
        assert!(matches!(parse_compression("snappy"), Compression::SNAPPY));
        assert!(matches!(parse_compression("SNAPPY"), Compression::SNAPPY));
        assert!(matches!(parse_compression("none"), Compression::UNCOMPRESSED));
        assert!(matches!(parse_compression("invalid"), Compression::SNAPPY));
    }

    #[tokio::test]
    async fn test_writer_state_build_batch() {
        let config = ReceiverConfig::default();
        let metadata_store = Arc::new(MetadataStore::new_in_memory().expect("should create store"));
        let metrics = Arc::new(ReceiverMetrics::new());

        let mut state = WriterState::new("test", &config, metadata_store, metrics)
            .expect("should create state");

        // Add some events
        let event = DatabaseEventBuilder::insert("public", "users")
            .position(100)
            .transaction_id(1)
            .build();

        state.buffer.push(BufferedEvent {
            event,
            source_id: "test".to_string(),
            batch_seq: 1,
            checksum: Some(12345),
            received_at_us: 1000000,
        });

        let batch = state.build_record_batch().expect("should build batch");
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 14);
    }
}

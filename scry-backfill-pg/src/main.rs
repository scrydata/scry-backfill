//! scry-backfill-pg: PostgreSQL database replication tool.
//!
//! Creates and maintains a copy of production PostgreSQL databases for testing.

use anyhow::{anyhow, Context, Result};
use clap::{Parser, Subcommand};
use futures::StreamExt;
use scry_backfill_core::config::BackfillMode;
use scry_backfill_core::observability::metrics::{Metrics, OperationalMode};
use scry_backfill_core::observability::MetricsServer;
use scry_backfill_core::protocol::{
    BackfillState, Progress, ReplicationPosition, SourceConnector, TableRef,
};
use scry_backfill_core::progress;
use scry_backfill_core::rate_limiter::RateLimiter;
use scry_backfill_core::resilience::{RetryConfig, RetryStrategy};
use scry_backfill_core::Config;
use scry_protocol::database_event::{
    ControlDirective, DatabaseEvent, DatabaseEventBatch, SequenceValue,
};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::signal;
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

use scry_backfill_pg::producer::{ProducerConfig, ProducerStream, StreamProducer};
use scry_backfill_pg::source;
use scry_backfill_pg::source::wal_monitor::{WalAlert, WalAlertLevel, WalMonitor};
use scry_backfill_pg::source::{DdlObjectType, DdlStatement, PostgresSourceConnector};

/// PostgreSQL database replication tool for scry-backfill.
#[derive(Parser)]
#[command(name = "scry-backfill-pg")]
#[command(about = "Database replication for creating test copies of production databases")]
#[command(version)]
struct Cli {
    /// Path to configuration file
    #[arg(short, long, default_value = "scry-backfill.toml")]
    config: PathBuf,

    /// Log level filter (overrides config)
    #[arg(long, env = "SCRY_BACKFILL_LOG")]
    log: Option<String>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Run the backfill process (default)
    Run,

    /// Validate configuration file
    ValidateConfig,

    /// Check source and target connectivity
    CheckConnections,

    /// Show replication slot status
    SlotStatus,

    /// Force a checkpoint save
    Checkpoint,

    /// Clean up replication resources (slot and publication)
    Cleanup,
}

fn main() -> Result<()> {
    // rustls needs a process-default CryptoProvider before any TLS client is
    // built (the producer may speak TLS to an https:// receiver).
    let _ = rustls::crypto::ring::default_provider().install_default();

    let cli = Cli::parse();

    // Initialize logging
    let log_filter = cli.log.as_deref().unwrap_or("info");
    init_logging(log_filter)?;

    // Load configuration
    let config_name = cli
        .config
        .to_str()
        .context("Invalid config path")?
        .trim_end_matches(".toml");

    let config = Config::load_from_path(config_name).context("Failed to load configuration")?;

    // Execute command
    match cli.command.unwrap_or(Command::Run) {
        Command::Run => run_backfill(config),
        Command::ValidateConfig => validate_config(config),
        Command::CheckConnections => check_connections(config),
        Command::SlotStatus => slot_status(config),
        Command::Checkpoint => checkpoint(config),
        Command::Cleanup => cleanup(config),
    }
}

fn init_logging(filter: &str) -> Result<()> {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(filter));

    tracing_subscriber::registry()
        .with(fmt::layer())
        .with(env_filter)
        .try_init()
        .ok(); // Ignore error if already initialized

    Ok(())
}

fn run_backfill(config: Config) -> Result<()> {
    info!(
        mode = ?config.backfill.mode,
        source_host = %config.source.host,
        endpoint = %config.producer.endpoint,
        shadow_id = ?config.producer.shadow_id,
        "Starting scry-backfill-pg"
    );

    // Build the async runtime
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("Failed to create Tokio runtime")?;

    runtime.block_on(async move {
        // Set up shutdown signal handling
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        // Spawn signal handler
        tokio::spawn(async move {
            match signal::ctrl_c().await {
                Ok(()) => {
                    info!("Shutdown signal received");
                    let _ = shutdown_tx.send(true);
                }
                Err(e) => {
                    error!(error = %e, "Failed to listen for shutdown signal");
                }
            }
        });

        // Create and run orchestrator
        let mut orchestrator = PostgresOrchestrator::new(config, shutdown_rx)?;
        orchestrator.run().await
    })
}

fn validate_config(config: Config) -> Result<()> {
    info!("Configuration validated successfully");
    info!(
        mode = ?config.backfill.mode,
        source = %config.source.host,
        endpoint = %config.producer.endpoint,
        shadow_id = ?config.producer.shadow_id,
        rate_limit_rows = config.rate_limiter.max_rows_per_second,
        "Configuration summary"
    );
    Ok(())
}

fn check_connections(config: Config) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("Failed to create Tokio runtime")?;

    runtime.block_on(async move {
        // Check source connection
        info!("Checking source connection...");
        let mut source = PostgresSourceConnector::new(config.source.clone());
        match source.connect().await {
            Ok(()) => {
                info!(host = %config.source.host, database = %config.source.database, "Source connection: OK");
                source.disconnect().await?;
            }
            Err(e) => {
                error!(host = %config.source.host, error = %e, "Source connection: FAILED");
            }
        }

        // Check producer endpoint (just validate config for now)
        info!("Checking producer configuration...");
        info!(
            endpoint = %config.producer.endpoint,
            shadow_id = ?config.producer.shadow_id,
            "Producer configuration: OK"
        );

        Ok(())
    })
}

fn slot_status(config: Config) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("Failed to create Tokio runtime")?;

    runtime.block_on(async move {
        let mut source = PostgresSourceConnector::new(config.source.clone());
        source.connect().await?;

        let slot = &config.source.replication_slot;
        info!(slot = %slot, "Checking replication slot status...");

        // Get slot info using replication module
        match source::replication::ReplicationStream::get_slot_status(&config.source).await {
            Ok(Some(status)) => {
                info!(
                    slot = %slot,
                    active = status.active,
                    restart_lsn = %status.restart_lsn.map(|l| l.to_pg_lsn()).unwrap_or_default(),
                    confirmed_flush_lsn = %status.confirmed_flush_lsn.map(|l| l.to_pg_lsn()).unwrap_or_default(),
                    "Slot status"
                );
            }
            Ok(None) => {
                info!(slot = %slot, "Slot does not exist");
            }
            Err(e) => {
                error!(slot = %slot, error = %e, "Failed to get slot status");
            }
        }

        source.disconnect().await?;
        Ok(())
    })
}

fn checkpoint(config: Config) -> Result<()> {
    let checkpoint_path = config.backfill.checkpoint_path
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or_else(progress::default_checkpoint_path);

    // Load current progress from file and display it
    match progress::load_progress(&checkpoint_path)? {
        Some(p) => {
            info!(
                state = ?p.state,
                completed_tables = p.completed_tables.len(),
                last_position = ?p.last_position.map(|pos| pos.to_pg_lsn()),
                checkpoint_file = ?checkpoint_path,
                "Current progress"
            );
        }
        None => {
            info!(
                checkpoint_file = ?checkpoint_path,
                "No existing progress found. This is expected if backfill \
                 has not been run yet or if this is a fresh start."
            );
        }
    }

    Ok(())
}

fn cleanup(config: Config) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("Failed to create Tokio runtime")?;

    runtime.block_on(async move {
        let mut source = PostgresSourceConnector::new(config.source.clone());
        source.connect().await?;

        info!("Cleaning up replication resources...");
        source.cleanup_replication().await?;

        source.disconnect().await?;
        info!("Cleanup complete");
        Ok(())
    })
}

/// Batch size for snapshot writes.
const SNAPSHOT_BATCH_SIZE: usize = 1000;

/// PostgreSQL-specific backfill orchestrator.
///
/// Streams database events to scry-platform via the producer.
struct PostgresOrchestrator {
    config: Config,
    source: PostgresSourceConnector,
    rate_limiter: RateLimiter,
    progress: Progress,
    metrics: Arc<Metrics>,
    shutdown_rx: watch::Receiver<bool>,
    /// WAL alert receiver (set when WAL monitor is active)
    wal_alert_rx: Option<mpsc::Receiver<WalAlert>>,
    /// WAL monitor task handle
    wal_monitor_handle: Option<tokio::task::JoinHandle<()>>,
    /// Producer for streaming to scry-platform (required)
    producer: StreamProducer,
    /// Active producer stream handle
    producer_stream: Option<ProducerStream>,
    /// Batch sequence counter for control signals
    control_batch_seq: u64,
    /// Checkpoint file path
    checkpoint_path: PathBuf,
}

impl PostgresOrchestrator {
    /// Create a new PostgreSQL orchestrator.
    ///
    /// Requires producer configuration with shadow_id for streaming events to scry-platform.
    fn new(config: Config, shutdown_rx: watch::Receiver<bool>) -> Result<Self> {
        let source = PostgresSourceConnector::new(config.source.clone());
        let rate_limiter = RateLimiter::new(config.rate_limiter.clone());
        let metrics = Arc::new(Metrics::new());

        // Producer is required - shadow_id must be set (validated in config)
        let shadow_id = config.producer.shadow_id.as_ref()
            .ok_or_else(|| anyhow!("Producer shadow_id is required"))?;

        info!(
            endpoint = %config.producer.endpoint,
            shadow_id = %shadow_id,
            "Initializing producer for scry-platform"
        );

        let mut producer_config = ProducerConfig::new(&config.producer.endpoint)
            .with_auth_token_opt(config.producer.auth_token.as_deref())
            .with_shadow_id_opt(config.producer.shadow_id.as_deref())
            .with_connect_timeout(config.producer.connect_timeout_secs)
            .with_request_timeout(config.producer.request_timeout_secs)
            .with_max_retries(config.producer.max_retries);

        if let Some(ca_path) = config.producer.tls_ca_cert_path.as_deref() {
            producer_config = producer_config.with_tls_ca_cert(ca_path);
        }

        let producer = StreamProducer::new(producer_config)
            .map_err(|e| anyhow!("Failed to create producer: {}", e))?;

        let checkpoint_path = config.backfill.checkpoint_path
            .as_ref()
            .map(PathBuf::from)
            .unwrap_or_else(progress::default_checkpoint_path);

        Ok(Self {
            config,
            source,
            rate_limiter,
            progress: Progress::new(),
            metrics,
            shutdown_rx,
            wal_alert_rx: None,
            wal_monitor_handle: None,
            producer,
            producer_stream: None,
            control_batch_seq: 0,
            checkpoint_path,
        })
    }

    /// Emit a control directive to the receiver.
    async fn emit_control_signal(&mut self, directive: ControlDirective) -> Result<()> {
        let batch = DatabaseEventBatch::control(directive)
            .with_batch_seq(self.control_batch_seq);
        self.control_batch_seq += 1;

        info!(directive = %directive, batch_seq = batch.batch_seq, "Emitting control signal");

        // Ensure we have an active stream
        if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
            self.producer_stream = Some(self.producer.connect().await
                .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
        }

        if let Some(ref mut stream) = self.producer_stream {
            self.producer.send_batch(stream, &batch).await
                .map_err(|e| anyhow!("Failed to send control batch: {}", e))?;
        }

        Ok(())
    }

    /// Emit sequence synchronization signal with sequence values.
    async fn emit_sequence_sync(&mut self, sequences: Vec<SequenceValue>) -> Result<()> {
        let batch = DatabaseEventBatch::sequence_sync(sequences.clone())
            .with_batch_seq(self.control_batch_seq);
        self.control_batch_seq += 1;

        info!(
            sequences = sequences.len(),
            batch_seq = batch.batch_seq,
            "Emitting sequence sync signal"
        );

        // Ensure we have an active stream
        if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
            self.producer_stream = Some(self.producer.connect().await
                .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
        }

        if let Some(ref mut stream) = self.producer_stream {
            self.producer.send_batch(stream, &batch).await
                .map_err(|e| anyhow!("Failed to send sequence sync batch: {}", e))?;
        }

        Ok(())
    }

    /// Send DDL statements via the producer.
    ///
    /// DDL statements are encoded as DatabaseEvents with:
    /// - operation: Ddl (dedicated DDL operation type)
    /// - ddl_sql: The SQL statement to execute
    /// - ddl_object_type: Object category (e.g., "table", "index", "schema")
    ///
    /// The receiver executes each DDL statement in order.
    async fn send_ddl_batch(&mut self, category: &str, statements: &[DdlStatement]) -> Result<()> {
        use scry_protocol::database_event::OperationType;

        if statements.is_empty() {
            debug!(category = category, "No DDL statements to send");
            return Ok(());
        }

        info!(
            category = category,
            count = statements.len(),
            "Sending DDL statements"
        );

        // Convert each DDL statement to a DatabaseEvent with Ddl operation type
        // Use unique event_id to prevent NATS JetStream deduplication from dropping events
        let events: Vec<DatabaseEvent> = statements
            .iter()
            .enumerate()
            .map(|(index, stmt)| {
                DatabaseEvent {
                    event_id: Some(format!("ddl-{}-{}", self.control_batch_seq, index)),
                    timestamp_us: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_micros() as u64)
                        .unwrap_or(0),
                    operation: OperationType::Ddl,
                    schema: stmt.schema.clone(),
                    table: stmt.object_name.clone(),
                    position: 0,
                    transaction_id: 0,
                    new_row: None,
                    old_row: None,
                    columns: Vec::new(),
                    relation_meta: None,
                    ddl_sql: Some(stmt.sql.clone()),
                    ddl_object_type: Some(stmt.object_type.to_string().to_lowercase()),
                }
            })
            .collect();

        // Build the batch
        let batch = DatabaseEventBatch::with_events(events)
            .with_batch_seq(self.control_batch_seq)
            .with_source_id("scry-backfill");
        self.control_batch_seq += 1;

        // Ensure we have an active stream
        if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
            self.producer_stream = Some(self.producer.connect().await
                .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
        }

        if let Some(ref mut stream) = self.producer_stream {
            self.producer.send_ddl_batch(stream, &batch).await
                .map_err(|e| anyhow!("Failed to send DDL batch: {}", e))?;
        }

        debug!(
            category = category,
            count = statements.len(),
            batch_seq = batch.batch_seq,
            "DDL batch sent"
        );

        Ok(())
    }

    /// Emit a DdlComplete event to signal that the DDL phase is finished.
    ///
    /// This event tells the receiver that all DDL statements have been sent
    /// and the receiver can proceed with subsequent phases.
    async fn emit_ddl_complete(&mut self) -> Result<()> {
        use scry_protocol::database_event::OperationType;

        info!("Emitting DdlComplete signal");

        // Create a single DdlComplete event with unique ID to prevent NATS deduplication
        let event = DatabaseEvent {
            event_id: Some(format!("ddl-complete-{}", self.control_batch_seq)),
            timestamp_us: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_micros() as u64)
                .unwrap_or(0),
            operation: OperationType::DdlComplete,
            schema: String::new(),
            table: String::new(),
            position: 0,
            transaction_id: 0,
            new_row: None,
            old_row: None,
            columns: Vec::new(),
            relation_meta: None,
            ddl_sql: None,
            ddl_object_type: None,
        };

        let batch = DatabaseEventBatch::with_events(vec![event])
            .with_batch_seq(self.control_batch_seq)
            .with_source_id("scry-backfill");
        self.control_batch_seq += 1;

        // Ensure we have an active stream
        if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
            self.producer_stream = Some(self.producer.connect().await
                .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
        }

        if let Some(ref mut stream) = self.producer_stream {
            self.producer.send_ddl_batch(stream, &batch).await
                .map_err(|e| anyhow!("Failed to send DdlComplete: {}", e))?;
        }

        debug!(batch_seq = batch.batch_seq, "DdlComplete signal sent");
        Ok(())
    }

    /// Emit a BackfillStart event with estimated table/row counts.
    ///
    /// This event tells the receiver that backfill is starting and provides
    /// metadata for progress tracking (estimated total rows, table count).
    async fn emit_backfill_start(&mut self, tables: &[TableRef]) -> Result<()> {
        use scry_protocol::database_event::{BackfillMetadata, OperationType};

        info!("Emitting BackfillStart signal");

        // Gather estimated row counts from pg_class.reltuples for each table
        let mut estimated_total_rows: u64 = 0;
        for table in tables {
            match self.source.get_table_metadata(table).await {
                Ok(metadata) => {
                    if let Some(count) = metadata.estimated_row_count {
                        estimated_total_rows = estimated_total_rows.saturating_add(count);
                    }
                }
                Err(e) => {
                    warn!(
                        table = %table,
                        error = %e,
                        "failed to get metadata for row estimate, skipping"
                    );
                }
            }
        }

        let metadata = BackfillMetadata {
            table_count: tables.len() as u32,
            estimated_total_rows,
        };

        info!(
            table_count = metadata.table_count,
            estimated_total_rows = metadata.estimated_total_rows,
            "BackfillStart metadata computed"
        );

        // Create a BackfillStart event
        let event = DatabaseEvent {
            event_id: Some(format!("backfill-start-{}", self.control_batch_seq)),
            timestamp_us: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_micros() as u64)
                .unwrap_or(0),
            operation: OperationType::BackfillStart,
            schema: String::new(),
            table: String::new(),
            position: 0,
            transaction_id: 0,
            new_row: None,
            old_row: None,
            columns: Vec::new(),
            relation_meta: None,
            ddl_sql: None,
            ddl_object_type: None,
        };

        let batch = DatabaseEventBatch::with_events(vec![event])
            .with_batch_seq(self.control_batch_seq)
            .with_source_id("scry-backfill")
            .with_backfill_metadata(metadata);
        self.control_batch_seq += 1;

        // Ensure we have an active stream
        if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
            self.producer_stream = Some(self.producer.connect().await
                .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
        }

        if let Some(ref mut stream) = self.producer_stream {
            self.producer.send_batch(stream, &batch).await
                .map_err(|e| anyhow!("Failed to send BackfillStart: {}", e))?;
        }

        debug!(batch_seq = batch.batch_seq, "BackfillStart signal sent");
        Ok(())
    }

    /// Emit a BackfillComplete event to signal that the backfill phase is finished.
    ///
    /// This event tells the receiver that the initial snapshot is complete and
    /// the shadow can transition to the ready state for query replay.
    async fn emit_backfill_complete(&mut self) -> Result<()> {
        use scry_protocol::database_event::OperationType;

        info!("Emitting BackfillComplete signal");

        // Create a single BackfillComplete event with unique ID
        let event = DatabaseEvent {
            event_id: Some(format!("backfill-complete-{}", self.control_batch_seq)),
            timestamp_us: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_micros() as u64)
                .unwrap_or(0),
            operation: OperationType::BackfillComplete,
            schema: String::new(),
            table: String::new(),
            position: 0,
            transaction_id: 0,
            new_row: None,
            old_row: None,
            columns: Vec::new(),
            relation_meta: None,
            ddl_sql: None,
            ddl_object_type: None,
        };

        let batch = DatabaseEventBatch::with_events(vec![event])
            .with_batch_seq(self.control_batch_seq)
            .with_source_id("scry-backfill");
        self.control_batch_seq += 1;

        // Ensure we have an active stream
        if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
            self.producer_stream = Some(self.producer.connect().await
                .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
        }

        if let Some(ref mut stream) = self.producer_stream {
            self.producer.send_batch(stream, &batch).await
                .map_err(|e| anyhow!("Failed to send BackfillComplete: {}", e))?;
        }

        debug!(batch_seq = batch.batch_seq, "BackfillComplete signal sent");
        Ok(())
    }

    /// Convert a Value to (TypeTag, bytes) for the producer.
    fn value_to_proto(v: &scry_backfill_core::protocol::Value) -> (scry_protocol::database_event::TypeTag, Vec<u8>) {
        use scry_backfill_core::protocol::Value;
        use scry_protocol::database_event::TypeTag;

        match v {
            Value::Null => (TypeTag::Null, Vec::new()),
            Value::Bool(b) => (TypeTag::Bool, vec![if *b { 1 } else { 0 }]),
            Value::Int16(i) => (TypeTag::Int16, i.to_be_bytes().to_vec()),
            Value::Int32(i) => (TypeTag::Int32, i.to_be_bytes().to_vec()),
            Value::Int64(i) => (TypeTag::Int64, i.to_be_bytes().to_vec()),
            Value::Float32(f) => (TypeTag::Float32, f.to_be_bytes().to_vec()),
            Value::Float64(f) => (TypeTag::Float64, f.to_be_bytes().to_vec()),
            Value::Text(s) => (TypeTag::Text, s.as_bytes().to_vec()),
            Value::Bytes(b) => (TypeTag::Bytea, b.clone()),
            Value::Json(s) => (TypeTag::Jsonb, s.as_bytes().to_vec()),
            Value::Uuid(u) => (TypeTag::Uuid, u.as_bytes().to_vec()),
            Value::Timestamp(t) => (TypeTag::Timestamp, t.to_be_bytes().to_vec()),
            Value::Date(d) => (TypeTag::Date, d.to_be_bytes().to_vec()),
            Value::Array(_) => (TypeTag::Array, serde_json::to_vec(v).unwrap_or_default()),
        }
    }

    /// Convert a ChangeEvent to DatabaseEvent for sending to the producer.
    fn change_event_to_database_event(event: &scry_backfill_core::protocol::ChangeEvent) -> DatabaseEvent {
        use scry_backfill_core::protocol::ChangeOperation;
        use scry_protocol::database_event::OperationType;
        use scry_protocol::database_event::{Row as ProtoRow, ColumnValue};

        let operation = match event.operation {
            ChangeOperation::Insert => OperationType::Insert,
            ChangeOperation::Update => OperationType::Update,
            ChangeOperation::Delete => OperationType::Delete,
            ChangeOperation::Begin => OperationType::Begin,
            ChangeOperation::Commit => OperationType::Commit,
        };

        // Convert Row from scry-backfill-core format to scry-protocol format
        let new_row = event.new_row.as_ref().map(|r| {
            let values = r.values.iter().map(|v| {
                if v.is_null() {
                    ColumnValue::null()
                } else {
                    let (type_tag, data) = Self::value_to_proto(v);
                    ColumnValue::from_pg_binary(type_tag, 0, data)
                }
            }).collect();
            ProtoRow::new(values)
        });

        let old_row = event.old_row.as_ref().map(|r| {
            let values = r.values.iter().map(|v| {
                if v.is_null() {
                    ColumnValue::null()
                } else {
                    let (type_tag, data) = Self::value_to_proto(v);
                    ColumnValue::from_pg_binary(type_tag, 0, data)
                }
            }).collect();
            ProtoRow::new(values)
        });

        let timestamp_us = event.timestamp
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_micros() as u64)
            .unwrap_or(0);

        DatabaseEvent {
            event_id: None,
            timestamp_us,
            operation,
            schema: event.table.schema.clone(),
            table: event.table.name.clone(),
            position: event.position.value,
            transaction_id: event.transaction_id.unwrap_or(0),
            new_row,
            old_row,
            columns: event.columns.clone(),
            relation_meta: None,
            ddl_sql: None,
            ddl_object_type: None,
        }
    }

    /// Send a batch of DatabaseEvents via the producer.
    ///
    /// This is used to stream snapshot and CDC events to scry-platform.
    /// Returns the number of events sent.
    async fn send_events_batch(&mut self, events: Vec<DatabaseEvent>) -> Result<usize> {
        let count = events.len();
        if count == 0 {
            return Ok(0);
        }

        // Build the batch
        let batch = DatabaseEventBatch::with_events(events)
            .with_batch_seq(self.control_batch_seq)
            .with_source_id("scry-backfill");
        self.control_batch_seq += 1;

        // Ensure we have an active stream
        if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
            self.producer_stream = Some(self.producer.connect().await
                .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
        }

        if let Some(ref mut stream) = self.producer_stream {
            self.producer.send_batch_with_retry(stream, &batch).await
                .map_err(|e| anyhow!("Failed to send event batch: {}", e))?;
        }

        debug!(batch_seq = batch.batch_seq, event_count = count, "Sent event batch to producer");
        Ok(count)
    }

    /// Start the WAL monitor background task.
    fn start_wal_monitor(&mut self) {
        if !self.config.wal_monitor.enabled {
            info!("WAL monitor disabled by configuration");
            return;
        }

        let (alert_rx, handle) = WalMonitor::start(
            self.config.wal_monitor.clone(),
            self.config.source.clone(),
            self.shutdown_rx.clone(),
        );

        self.wal_alert_rx = Some(alert_rx);
        self.wal_monitor_handle = Some(handle);

        info!(
            check_interval_secs = self.config.wal_monitor.check_interval_secs,
            disk_warning_threshold = self.config.wal_monitor.disk_warning_threshold_percent,
            disk_critical_threshold = self.config.wal_monitor.disk_critical_threshold_percent,
            "WAL monitor started"
        );
    }

    /// Stop the WAL monitor.
    async fn stop_wal_monitor(&mut self) {
        self.wal_alert_rx = None;
        if let Some(handle) = self.wal_monitor_handle.take() {
            handle.abort();
        }
    }

    /// Check for WAL alerts (non-blocking).
    fn check_wal_alert(&mut self) -> Option<WalAlert> {
        if let Some(ref mut rx) = self.wal_alert_rx {
            match rx.try_recv() {
                Ok(alert) => Some(alert),
                Err(_) => None,
            }
        } else {
            None
        }
    }

    /// Run the orchestrator.
    async fn run(&mut self) -> Result<()> {
        info!(mode = ?self.config.backfill.mode, "Starting PostgreSQL backfill orchestrator");

        // Start metrics server if enabled
        if self.config.observability.enable_metrics_server {
            let metrics_server = MetricsServer::new(
                self.metrics.clone(),
                self.config.observability.metrics_server_address.clone(),
            );
            let shutdown = self.shutdown_rx.clone();
            tokio::spawn(async move {
                if let Err(e) = metrics_server.run(shutdown).await {
                    error!("Metrics server error: {}", e);
                }
            });
        }

        // Connect to source database with retry logic
        // This handles the case where PostgreSQL is still initializing
        self.connect_with_retry().await?;

        // Try to load existing progress from file
        if let Some(p) = progress::load_progress(&self.checkpoint_path)? {
            info!(
                state = ?p.state,
                completed_tables = p.completed_tables.len(),
                last_position = ?p.last_position.map(|pos| pos.to_pg_lsn()),
                "Resuming from checkpoint"
            );
            self.progress = p;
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

    /// Connect to source database.
    async fn connect(&mut self) -> Result<()> {
        info!(host = %self.config.source.host, "Connecting to source database...");
        self.source
            .connect()
            .await
            .context("Failed to connect to source")?;

        Ok(())
    }

    /// Connect to source database with retry logic.
    ///
    /// This handles transient connection failures that may occur when the
    /// database is still initializing (e.g., running init scripts).
    /// Retries for up to `connection_retry_timeout_secs` (default 60s),
    /// unless the error is non-retryable (e.g., bad credentials).
    async fn connect_with_retry(&mut self) -> Result<()> {
        // Extract config values upfront to avoid borrow conflicts
        let max_attempts = self.config.resilience.connection_max_attempts;
        let initial_backoff = self.config.resilience.connection_initial_backoff();
        let max_backoff = self.config.resilience.connection_max_backoff();
        let backoff_multiplier = self.config.resilience.retry_backoff_multiplier;
        let jitter_factor = self.config.resilience.retry_jitter_factor;
        let timeout = self.config.resilience.connection_retry_timeout();
        let host = self.config.source.host.clone();

        // Build retry config from connection-specific settings
        let retry_config = RetryConfig {
            max_attempts,
            initial_backoff,
            max_backoff,
            backoff_multiplier,
            jitter_factor,
        };

        let retry_strategy = RetryStrategy::new(retry_config);

        info!(
            host = %host,
            timeout_secs = timeout.as_secs(),
            initial_backoff_ms = initial_backoff.as_millis() as u64,
            max_backoff_ms = max_backoff.as_millis() as u64,
            "Connecting to source database with retry..."
        );

        let start = Instant::now();
        let mut attempt = 0u32;
        loop {
            match self.connect().await {
                Ok(()) => {
                    if attempt > 0 {
                        info!(
                            host = %host,
                            attempts = attempt + 1,
                            elapsed_secs = start.elapsed().as_secs(),
                            "Connected to source database after retries"
                        );
                    }
                    return Ok(());
                }
                Err(error) => {
                    // Fail immediately on non-retryable errors (bad credentials, etc.)
                    if is_connection_non_retryable(&error) {
                        return Err(error).context("Non-retryable connection error");
                    }

                    let elapsed = start.elapsed();
                    if elapsed >= timeout {
                        return Err(error).context(format!(
                            "Failed to connect to source database after {}s ({} attempts)",
                            elapsed.as_secs(),
                            attempt + 1
                        ));
                    }

                    let remaining = timeout - elapsed;
                    let backoff = retry_strategy.calculate_backoff(attempt).min(remaining);
                    warn!(
                        host = %host,
                        attempt = attempt + 1,
                        remaining_secs = remaining.as_secs(),
                        backoff_ms = backoff.as_millis() as u64,
                        error = %error,
                        "Connection failed, retrying..."
                    );

                    tokio::time::sleep(backoff).await;
                    attempt += 1;
                }
            }
        }
    }

    /// Disconnect from source database.
    async fn disconnect(&mut self) -> Result<()> {
        if self.source.is_connected() {
            self.source.disconnect().await?;
        }
        Ok(())
    }

    /// Run snapshot-only mode.
    async fn run_snapshot_only(&mut self) -> Result<()> {
        self.run_snapshot_phase().await?;

        // Emit EnableForeignKeys signal after snapshot is complete
        // This tells the receiver to recreate FK constraints
        self.emit_control_signal(ControlDirective::EnableForeignKeys)
            .await
            .context("Failed to emit EnableForeignKeys signal")?;

        self.progress.state = BackfillState::Completed;
        self.save_progress().await?;
        info!("Snapshot completed successfully");
        Ok(())
    }

    /// Run CDC-only mode.
    async fn run_cdc_only(&mut self) -> Result<()> {
        let position = self
            .progress
            .last_position
            .ok_or_else(|| anyhow::anyhow!("CDC mode requires existing progress with LSN position"))?;

        self.run_cdc_phase(position).await
    }

    /// Run the DDL/schema extraction phase.
    ///
    /// Extracts schema objects from the source database and sends them to the receiver
    /// in dependency order. Uses idempotent DDL statements that are safe to replay.
    async fn run_ddl_phase(&mut self) -> Result<()> {
        info!("=== PHASE: Schema/DDL Extraction ===");
        self.progress.state = BackfillState::ExtractingSchema;
        self.progress.set_mode_detail("ddl:extracting");
        self.save_progress().await?;

        // DDL categories in dependency order
        // Extensions must be first - other DDL may depend on extension functions
        // Functions must be before triggers that depend on them
        let categories: [(DdlObjectType, &str); 11] = [
            (DdlObjectType::Extension, "Extension"),
            (DdlObjectType::Schema, "Schema"),
            (DdlObjectType::Function, "Function"),
            (DdlObjectType::Type, "Type"),
            (DdlObjectType::Sequence, "Sequence"),
            (DdlObjectType::Table, "Table"),
            (DdlObjectType::Index, "Index"),
            (DdlObjectType::Constraint, "Constraint"),
            (DdlObjectType::ForeignKey, "ForeignKey"),
            (DdlObjectType::Trigger, "Trigger"),
            (DdlObjectType::View, "View"),
        ];

        for (object_type, category_name) in categories {
            // Check for shutdown
            if *self.shutdown_rx.borrow() {
                info!("Shutdown requested during DDL extraction");
                return Ok(());
            }

            // Skip if already sent
            if self.progress.ddl_categories_sent.contains(category_name) {
                debug!(category = category_name, "Skipping already-sent DDL category");
                continue;
            }

            // Mark current category
            self.progress.ddl_current_category = Some(category_name.to_string());
            self.progress.ddl_current_category_sent = 0;
            self.save_progress().await?;

            // Extract DDL statements
            info!(category = category_name, "Extracting DDL...");
            let statements = self.source.extract_ddl(object_type).await
                .with_context(|| format!("Failed to extract {} DDL", category_name))?;

            // Send the batch
            if !statements.is_empty() {
                self.send_ddl_batch(category_name, &statements).await?;
                self.progress.ddl_current_category_sent = statements.len() as u64;
            }

            // Mark category complete
            self.progress.ddl_categories_sent.insert(category_name.to_string());
            self.progress.ddl_current_category = None;
            self.save_progress().await?;
        }

        // Emit DdlComplete signal to notify receiver that DDL phase is finished
        self.emit_ddl_complete().await
            .context("Failed to emit DdlComplete signal")?;

        self.progress.ddl_phase_complete = true;
        self.save_progress().await?;

        info!("=== Schema/DDL extraction complete ===");
        Ok(())
    }

    /// Run hybrid mode (snapshot + CDC).
    ///
    /// The complete workflow:
    /// 1. Extract and send schema DDL (if starting fresh)
    /// 2. Disable foreign keys on receiver
    /// 3. Snapshot all tables
    /// 4. Re-enable foreign keys on receiver
    /// 5. Start CDC streaming
    async fn run_hybrid(&mut self) -> Result<()> {
        // Start WAL monitor before any replication work
        self.start_wal_monitor();

        // Skip all pre-CDC phases if we're resuming from streaming state
        if self.progress.state != BackfillState::Streaming {
            // Log the current state and plan
            if self.progress.state == BackfillState::Idle {
                info!("=== Starting Fresh Backfill ===");
                info!("  1. Schema/DDL extraction");
                info!("  2. Snapshot tables (FK constraints disabled)");
                info!("  3. Re-enable FK constraints");
                info!("  4. CDC streaming");
            } else {
                info!("=== Resuming Backfill ===");
                info!(
                    state = %self.progress.state,
                    ddl_complete = self.progress.ddl_phase_complete,
                    completed_tables = self.progress.completed_tables.len(),
                    last_position = ?self.progress.last_position.map(|p| p.to_pg_lsn()),
                    "Current checkpoint state"
                );
            }

            // Set up replication before snapshot
            info!("Setting up replication...");
            self.source
                .setup_replication()
                .await
                .context("Failed to setup replication")?;

            // Get snapshot position (captured before any reads)
            let snapshot_position = self.source.get_current_position().await?;
            info!(position = %snapshot_position.to_pg_lsn(), "Snapshot position captured");

            // DDL phase (if not already complete)
            if !self.progress.ddl_phase_complete {
                self.run_ddl_phase().await?;
            } else {
                info!("Skipping DDL phase (already complete)");
            }

            // Snapshot phase
            self.metrics.set_mode(OperationalMode::Snapshotting);
            info!("=== PHASE: Snapshot ===");
            self.run_snapshot_phase().await?;

            // Re-enable foreign keys after snapshot
            info!("Re-enabling foreign key constraints...");
            self.emit_control_signal(ControlDirective::EnableForeignKeys)
                .await
                .context("Failed to emit EnableForeignKeys signal")?;

            // Store position for CDC
            self.progress.last_position = Some(snapshot_position);
            self.save_progress().await?;

            info!(
                from_lsn = %snapshot_position.to_pg_lsn(),
                snapshot_tables = self.progress.completed_tables.len(),
                "=== Snapshot complete, transitioning to CDC streaming ==="
            );

            // Signal that backfill is complete - shadow can transition to ready state
            self.emit_backfill_complete().await
                .context("Failed to emit BackfillComplete signal")?;
        }

        // Run CDC phase
        let position = self.progress.last_position.ok_or_else(|| {
            anyhow!("No LSN position found after snapshot")
        })?;

        // Update metrics to streaming mode
        self.metrics.set_mode(OperationalMode::Streaming);
        self.progress.set_mode_detail("cdc:streaming");
        info!("=== PHASE: CDC Streaming from {} ===", position.to_pg_lsn());

        let result = self.run_cdc_phase(position).await;

        // Stop WAL monitor on exit
        self.stop_wal_monitor().await;

        result
    }

    /// Run the snapshot phase.
    async fn run_snapshot_phase(&mut self) -> Result<()> {
        self.progress.state = BackfillState::Snapshotting;
        self.save_progress().await?;

        // Emit DisableForeignKeys signal before starting snapshot
        // This tells the receiver to temporarily drop FK constraints
        self.emit_control_signal(ControlDirective::DisableForeignKeys)
            .await
            .context("Failed to emit DisableForeignKeys signal")?;

        // Get tables to snapshot
        let tables = self.get_filtered_tables().await?;
        info!(count = tables.len(), "Tables to snapshot");

        // Emit BackfillStart with estimated row counts for progress tracking
        self.emit_backfill_start(&tables).await
            .context("Failed to emit BackfillStart signal")?;

        // Build set of completed tables
        let completed: HashSet<_> = self.progress.completed_tables.iter().cloned().collect();

        for table in tables {
            // Check for shutdown
            if *self.shutdown_rx.borrow() {
                info!("Shutdown requested, stopping snapshot");
                return Ok(());
            }

            // Skip completed tables
            if completed.contains(&table) {
                debug!(table = %table, "Skipping already completed table");
                continue;
            }

            // Snapshot the table
            self.progress.current_table = Some(table.clone());
            self.progress.current_table_rows = 0;
            self.save_progress().await?;

            // Snapshot using DatabaseEvent mode for streaming to scry-platform
            self.snapshot_table_with_events(&table).await?;

            // Mark table as completed
            self.progress.completed_tables.push(table.clone());
            self.progress.current_table = None;
            self.save_progress().await?;
        }

        // Query and emit sequence values after all tables are snapshotted
        let sequences = self
            .source
            .query_sequences()
            .await
            .context("Failed to query sequences")?;

        if !sequences.is_empty() {
            self.emit_sequence_sync(sequences)
                .await
                .context("Failed to emit sequence sync signal")?;
        }

        info!("Snapshot phase completed");
        Ok(())
    }

    /// Snapshot a single table using the DatabaseEvent stream.
    ///
    /// This method uses the unified DatabaseEvent format with preserved
    /// PostgreSQL binary data for zero-copy efficiency. Events are streamed
    /// to scry-platform via the producer.
    async fn snapshot_table_with_events(&mut self, table: &TableRef) -> Result<()> {
        info!(table = %table, "Starting table snapshot");

        // Get metadata from source (for logging)
        let metadata = self
            .source
            .get_table_metadata(table)
            .await
            .with_context(|| format!("Failed to get metadata for {}", table))?;

        info!(
            table = %table,
            columns = metadata.columns.len(),
            estimated_rows = metadata.estimated_row_count,
            "Table metadata retrieved"
        );

        // Start streaming DatabaseEvents
        let mut event_stream = self
            .source
            .snapshot_table_events(table)
            .await
            .with_context(|| format!("Failed to start snapshot for {}", table))?;

        // Batch events for efficient streaming
        let mut batch: Vec<DatabaseEvent> = Vec::with_capacity(SNAPSHOT_BATCH_SIZE);
        let mut total_rows = 0u64;
        let mut total_bytes = 0u64;
        let checkpoint_interval = Duration::from_secs(self.config.backfill.checkpoint_interval_secs);
        let mut last_checkpoint = Instant::now();

        while let Some(event_result) = event_stream.next().await {
            let event = event_result.with_context(|| format!("Error reading event from {}", table))?;

            // Estimate event size (rough approximation)
            let event_bytes = event
                .new_row
                .as_ref()
                .map(|r| r.values.iter().map(|v| v.data.as_ref().map(|d| d.len()).unwrap_or(0)).sum())
                .unwrap_or(0) as u64;

            // Apply rate limiting
            self.rate_limiter.acquire(1, event_bytes).await;

            total_rows += 1;
            total_bytes += event_bytes;
            batch.push(event);

            if batch.len() >= SNAPSHOT_BATCH_SIZE {
                let batch_to_write =
                    std::mem::replace(&mut batch, Vec::with_capacity(SNAPSHOT_BATCH_SIZE));

                // Send to producer
                self.send_events_batch(batch_to_write).await?;

                self.progress.current_table_rows = total_rows;

                // Periodic checkpoint
                if last_checkpoint.elapsed() >= checkpoint_interval {
                    debug!(
                        table = %table,
                        rows = total_rows,
                        bytes = total_bytes,
                        "Snapshot progress"
                    );
                    self.save_progress().await?;
                    last_checkpoint = Instant::now();
                }
            }

            // Check for shutdown
            if *self.shutdown_rx.borrow() {
                // Send remaining batch before exiting
                if !batch.is_empty() {
                    let _ = self.send_events_batch(batch).await;
                }
                warn!(table = %table, rows = total_rows, "Shutdown during snapshot");
                return Ok(());
            }
        }

        // Send remaining events
        if !batch.is_empty() {
            self.send_events_batch(batch).await?;
        }

        info!(
            table = %table,
            rows = total_rows,
            bytes = total_bytes,
            "Table snapshot completed"
        );

        Ok(())
    }

    /// Run the CDC phase.
    async fn run_cdc_phase(&mut self, from_position: ReplicationPosition) -> Result<()> {
        self.progress.state = BackfillState::Streaming;
        self.save_progress().await?;

        info!(from = %from_position.to_pg_lsn(), "Starting CDC streaming");

        let mut change_stream = self
            .source
            .start_cdc(from_position)
            .await
            .context("Failed to start CDC stream")?;

        let checkpoint_interval = Duration::from_secs(self.config.backfill.checkpoint_interval_secs);
        let mut last_checkpoint = Instant::now();
        let mut events_since_checkpoint = 0u64;
        let mut total_events = self.progress.cdc_events_processed;
        let mut total_transactions = self.progress.cdc_transactions_completed;

        loop {
            // Check for WAL alerts (non-blocking)
            if let Some(alert) = self.check_wal_alert() {
                if alert.level == WalAlertLevel::Critical {
                    error!(
                        reason = %alert.reason,
                        wal_bytes = alert.wal_retention_bytes,
                        disk_percent = alert.disk_usage_percent,
                        "WAL retention CRITICAL - initiating emergency shutdown"
                    );

                    // Update metrics
                    self.metrics.set_mode(OperationalMode::Error);
                    self.metrics.update_wal_retention(alert.wal_retention_bytes, alert.disk_usage_percent);

                    // Drop the replication slot to free WAL
                    if let Err(e) = self.source.cleanup_replication().await {
                        error!(error = %e, "Failed to cleanup replication slot during emergency shutdown");
                    }

                    // Save progress before exit
                    self.save_progress().await?;

                    return Err(anyhow!(
                        "WAL retention exceeded critical threshold: {} ({} bytes WAL, {}% disk)",
                        alert.reason,
                        alert.wal_retention_bytes,
                        alert.disk_usage_percent
                    ));
                }
            }

            tokio::select! {
                biased;

                // Check for shutdown first
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        info!("Shutdown requested, stopping CDC");
                        self.metrics.set_mode(OperationalMode::ShuttingDown);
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

                            // Track transaction boundaries
                            match event.operation {
                                scry_backfill_core::protocol::ChangeOperation::Begin => {
                                    self.metrics.begin_transaction();
                                }
                                scry_backfill_core::protocol::ChangeOperation::Commit => {
                                    self.metrics.commit_transaction();
                                    total_transactions += 1;
                                }
                                _ => {}
                            }

                            // Send to producer (convert to DatabaseEvent)
                            let db_event = Self::change_event_to_database_event(&event);
                            // Send individual events immediately (CDC is real-time)
                            if let Err(e) = self.send_events_batch(vec![db_event]).await {
                                warn!(
                                    error = %e,
                                    table = %event.table,
                                    op = %event.operation,
                                    "Failed to send CDC event to producer (continuing)"
                                );
                                // Continue processing - we don't want producer errors to stop CDC
                            }

                            // Update position and metrics
                            self.progress.last_position = Some(event.position);
                            self.metrics.update_cdc_lsn(event.position.value, event.position.value, 0);
                            events_since_checkpoint += 1;
                            total_events += 1;

                            // Periodic checkpoint
                            if last_checkpoint.elapsed() >= checkpoint_interval {
                                // Update progress with CDC stats
                                self.progress.update_cdc_counts(total_events, total_transactions);
                                self.save_progress().await?;

                                debug!(
                                    position = %event.position.to_pg_lsn(),
                                    events = events_since_checkpoint,
                                    total_events = total_events,
                                    transactions = total_transactions,
                                    "CDC checkpoint"
                                );
                                last_checkpoint = Instant::now();
                                events_since_checkpoint = 0;
                            }
                        }
                        Some(Err(e)) => {
                            error!(error = %e, "Error reading CDC stream");
                            self.metrics.inc_stream_restart();

                            // TODO: Implement retry with backoff
                            break;
                        }
                        None => {
                            // No event available, yield briefly
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }
                }
            }
        }

        // Final checkpoint with CDC stats
        self.progress.update_cdc_counts(total_events, total_transactions);
        self.save_progress().await?;
        self.source.stop_cdc().await?;

        info!(
            total_events = total_events,
            total_transactions = total_transactions,
            final_position = ?self.progress.last_position.map(|p| p.to_pg_lsn()),
            "CDC streaming stopped"
        );

        Ok(())
    }

    /// Get filtered list of tables to replicate.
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
                let qualified = t.qualified_name();
                let simple = &t.name;

                // If include list specified, table must be in it
                if !include_set.is_empty()
                    && !include_set.contains(&qualified)
                    && !include_set.contains(simple)
                {
                    return false;
                }

                // Table must not be in exclude list
                !exclude_set.contains(&qualified) && !exclude_set.contains(simple)
            })
            .collect();

        Ok(filtered)
    }

    /// Save progress to checkpoint file.
    async fn save_progress(&mut self) -> Result<()> {
        self.progress.timestamp = std::time::SystemTime::now();
        progress::save_progress(&self.checkpoint_path, &self.progress)
    }
}

/// Check if a connection error is non-retryable (i.e., should fail immediately).
///
/// Non-retryable errors are permanent configuration issues like bad credentials,
/// missing databases, or permission problems. Everything else (connection refused,
/// DNS failures, timeouts, network errors) is retried until the deadline.
fn is_connection_non_retryable(error: &anyhow::Error) -> bool {
    let msg = error.to_string().to_lowercase();
    msg.contains("password authentication failed")
        || msg.contains("no pg_hba.conf entry")
        || msg.contains("authentication failed")
        || msg.contains("permission denied")
        || msg.contains("does not exist")
        || msg.contains("ssl/tls required")
        || msg.contains("ssl off")
}

#[cfg(test)]
mod tests {
    use scry_protocol::database_event::{DatabaseEvent, OperationType};
    use std::collections::HashSet;

    /// Helper to generate event_id using the same format as send_ddl_batch
    fn generate_ddl_event_id(batch_seq: u64, index: usize) -> String {
        format!("ddl-{}-{}", batch_seq, index)
    }

    /// Helper to generate event_id using the same format as emit_ddl_complete
    fn generate_ddl_complete_event_id(batch_seq: u64) -> String {
        format!("ddl-complete-{}", batch_seq)
    }

    /// Test that DDL events have unique event_ids to prevent NATS deduplication.
    ///
    /// This test verifies that the event_id generation pattern used in send_ddl_batch
    /// produces unique IDs for each event within a batch and across batches.
    #[test]
    fn test_ddl_events_have_unique_ids() {
        // Simulate multiple DDL batches with multiple events each
        let mut all_event_ids = HashSet::new();

        // Batch 0 with 5 events (like 5 sequences)
        for index in 0..5 {
            let event_id = generate_ddl_event_id(0, index);
            assert!(
                all_event_ids.insert(event_id.clone()),
                "Duplicate event_id found: {}",
                event_id
            );
        }

        // Batch 1 with 3 events
        for index in 0..3 {
            let event_id = generate_ddl_event_id(1, index);
            assert!(
                all_event_ids.insert(event_id.clone()),
                "Duplicate event_id found: {}",
                event_id
            );
        }

        // Batch 2 with 10 events
        for index in 0..10 {
            let event_id = generate_ddl_event_id(2, index);
            assert!(
                all_event_ids.insert(event_id.clone()),
                "Duplicate event_id found: {}",
                event_id
            );
        }

        // Total should be 5 + 3 + 10 = 18 unique IDs
        assert_eq!(all_event_ids.len(), 18);
    }

    /// Test that DdlComplete events have unique event_ids.
    #[test]
    fn test_ddl_complete_events_have_unique_ids() {
        let mut all_event_ids = HashSet::new();

        // Multiple DdlComplete events from different batch sequences
        for batch_seq in 0..10 {
            let event_id = generate_ddl_complete_event_id(batch_seq);
            assert!(
                all_event_ids.insert(event_id.clone()),
                "Duplicate DdlComplete event_id found: {}",
                event_id
            );
        }

        assert_eq!(all_event_ids.len(), 10);
    }

    /// Test that DDL and DdlComplete event_ids don't collide.
    #[test]
    fn test_ddl_and_ddl_complete_ids_dont_collide() {
        let mut all_event_ids = HashSet::new();

        // DDL events from batch 5
        for index in 0..5 {
            let event_id = generate_ddl_event_id(5, index);
            all_event_ids.insert(event_id);
        }

        // DdlComplete from batch 5
        let complete_id = generate_ddl_complete_event_id(5);
        assert!(
            all_event_ids.insert(complete_id.clone()),
            "DdlComplete event_id collided with DDL event_id: {}",
            complete_id
        );
    }

    /// Test that the NATS deduplication fallback would cause collisions without event_id.
    ///
    /// This demonstrates the bug that occurs when event_id is None.
    #[test]
    fn test_nats_dedup_collision_without_event_id() {
        // Simulate events without event_id (the bug scenario)
        let events: Vec<DatabaseEvent> = (0..5)
            .map(|_| DatabaseEvent {
                event_id: None, // BUG: No unique ID
                position: 0,    // Same position for all DDL
                timestamp_us: 1735220643302737, // Same timestamp (tight loop)
                operation: OperationType::Ddl,
                schema: String::new(),
                table: String::new(),
                transaction_id: 0,
                new_row: None,
                old_row: None,
                columns: Vec::new(),
                relation_meta: None,
                ddl_sql: None,
                ddl_object_type: None,
            })
            .collect();

        // Generate msg_ids using NATS fallback logic
        let msg_ids: Vec<String> = events
            .iter()
            .map(|event| {
                event.event_id.clone().unwrap_or_else(|| {
                    format!("{}-{}", event.position, event.timestamp_us)
                })
            })
            .collect();

        // All msg_ids should be the same (demonstrating the bug)
        let unique_ids: HashSet<_> = msg_ids.iter().collect();
        assert_eq!(
            unique_ids.len(),
            1,
            "Without event_id, all events get same msg_id - this is the bug!"
        );
    }

    /// Test that with unique event_ids, NATS deduplication works correctly.
    #[test]
    fn test_nats_dedup_works_with_event_id() {
        let batch_seq = 2u64;
        let events: Vec<DatabaseEvent> = (0..5)
            .map(|i| DatabaseEvent {
                event_id: Some(generate_ddl_event_id(batch_seq, i)), // FIX: Unique ID
                position: 0,    // Same position for all DDL
                timestamp_us: 1735220643302737, // Same timestamp (tight loop)
                operation: OperationType::Ddl,
                schema: String::new(),
                table: String::new(),
                transaction_id: 0,
                new_row: None,
                old_row: None,
                columns: Vec::new(),
                relation_meta: None,
                ddl_sql: None,
                ddl_object_type: None,
            })
            .collect();

        // Generate msg_ids using NATS logic
        let msg_ids: Vec<String> = events
            .iter()
            .map(|event| {
                event.event_id.clone().unwrap_or_else(|| {
                    format!("{}-{}", event.position, event.timestamp_us)
                })
            })
            .collect();

        // All msg_ids should be unique (fix works)
        let unique_ids: HashSet<_> = msg_ids.iter().collect();
        assert_eq!(
            unique_ids.len(),
            5,
            "With event_id, all events have unique msg_ids"
        );
    }
}

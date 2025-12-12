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
    BackfillState, Progress, ReplicationPosition, Row, SourceConnector, TableRef, TargetWriter,
};
use scry_backfill_core::rate_limiter::RateLimiter;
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
use scry_backfill_pg::source::PostgresSourceConnector;
use scry_backfill_pg::target::PostgresTargetWriter;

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
        target_host = %config.target.host,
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
        target = %config.target.host,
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

        // Check target connection
        info!("Checking target connection...");
        let mut target = PostgresTargetWriter::new(config.target.clone());
        match target.connect().await {
            Ok(()) => {
                info!(host = %config.target.host, database = %config.target.database, "Target connection: OK");
                target.disconnect().await?;
            }
            Err(e) => {
                error!(host = %config.target.host, error = %e, "Target connection: FAILED");
            }
        }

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
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("Failed to create Tokio runtime")?;

    runtime.block_on(async move {
        let mut target = PostgresTargetWriter::new(config.target.clone());
        target.connect().await?;

        // Load current progress and display it
        match target.load_progress().await? {
            Some(progress) => {
                info!(
                    state = ?progress.state,
                    completed_tables = progress.completed_tables.len(),
                    last_position = ?progress.last_position.map(|p| p.to_pg_lsn()),
                    "Current progress"
                );
            }
            None => {
                info!(
                    "No existing progress found. This is expected if backfill \
                     has not been run yet or if this is a fresh start."
                );
            }
        }

        target.disconnect().await?;
        Ok(())
    })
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
struct PostgresOrchestrator {
    config: Config,
    source: PostgresSourceConnector,
    target: PostgresTargetWriter,
    rate_limiter: RateLimiter,
    progress: Progress,
    metrics: Arc<Metrics>,
    shutdown_rx: watch::Receiver<bool>,
    /// WAL alert receiver (set when WAL monitor is active)
    wal_alert_rx: Option<mpsc::Receiver<WalAlert>>,
    /// WAL monitor task handle
    wal_monitor_handle: Option<tokio::task::JoinHandle<()>>,
    /// Optional producer for streaming to a receiver (e.g., scry-platform)
    producer: Option<StreamProducer>,
    /// Active producer stream handle
    producer_stream: Option<ProducerStream>,
    /// Batch sequence counter for control signals
    control_batch_seq: u64,
}

impl PostgresOrchestrator {
    /// Create a new PostgreSQL orchestrator.
    ///
    /// If producer is enabled in config, initializes the producer for streaming
    /// events to scry-platform.
    fn new(config: Config, shutdown_rx: watch::Receiver<bool>) -> Result<Self> {
        let source = PostgresSourceConnector::new(config.source.clone());
        let target = PostgresTargetWriter::new(config.target.clone());
        let rate_limiter = RateLimiter::new(config.rate_limiter.clone());
        let metrics = Arc::new(Metrics::new());

        // Initialize producer if shadow_id is configured
        let producer = if config.producer.shadow_id.is_some() {
            info!(
                endpoint = %config.producer.endpoint,
                shadow_id = ?config.producer.shadow_id,
                "Initializing producer for scry-platform"
            );
            let producer_config = ProducerConfig::new(&config.producer.endpoint)
                .with_auth_token_opt(config.producer.auth_token.as_deref())
                .with_shadow_id_opt(config.producer.shadow_id.as_deref())
                .with_connect_timeout(config.producer.connect_timeout_secs)
                .with_request_timeout(config.producer.request_timeout_secs)
                .with_max_retries(config.producer.max_retries);
            Some(StreamProducer::new(producer_config)
                .map_err(|e| anyhow!("Failed to create producer: {}", e))?)
        } else {
            debug!("Producer not configured (no shadow_id)");
            None
        };

        Ok(Self {
            config,
            source,
            target,
            rate_limiter,
            progress: Progress::new(),
            metrics,
            shutdown_rx,
            wal_alert_rx: None,
            wal_monitor_handle: None,
            producer,
            producer_stream: None,
            control_batch_seq: 0,
        })
    }

    /// Emit a control directive to the receiver.
    ///
    /// If a producer is configured, sends the control batch.
    /// Otherwise, just logs the control signal.
    async fn emit_control_signal(&mut self, directive: ControlDirective) -> Result<()> {
        let batch = DatabaseEventBatch::control(directive)
            .with_batch_seq(self.control_batch_seq);
        self.control_batch_seq += 1;

        info!(directive = %directive, batch_seq = batch.batch_seq, "Emitting control signal");

        if let Some(ref producer) = self.producer {
            // Ensure we have an active stream
            if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
                self.producer_stream = Some(producer.connect().await
                    .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
            }

            if let Some(ref mut stream) = self.producer_stream {
                producer.send_batch(stream, &batch).await
                    .map_err(|e| anyhow!("Failed to send control batch: {}", e))?;
            }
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

        if let Some(ref producer) = self.producer {
            // Ensure we have an active stream
            if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
                self.producer_stream = Some(producer.connect().await
                    .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
            }

            if let Some(ref mut stream) = self.producer_stream {
                producer.send_batch(stream, &batch).await
                    .map_err(|e| anyhow!("Failed to send sequence sync batch: {}", e))?;
            }
        }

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

        let Some(ref producer) = self.producer else {
            return Ok(0);
        };

        // Build the batch
        let batch = DatabaseEventBatch::with_events(events)
            .with_batch_seq(self.control_batch_seq)
            .with_source_id("scry-backfill");
        self.control_batch_seq += 1;

        // Ensure we have an active stream
        if self.producer_stream.is_none() || !self.producer_stream.as_ref().map(|s| s.is_active()).unwrap_or(false) {
            self.producer_stream = Some(producer.connect().await
                .map_err(|e| anyhow!("Failed to connect producer: {}", e))?);
        }

        if let Some(ref mut stream) = self.producer_stream {
            producer.send_batch_with_retry(stream, &batch).await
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

        // Connect to databases
        self.connect().await?;

        // Try to load existing progress
        if let Some(progress) = self.target.load_progress().await? {
            info!(
                state = ?progress.state,
                completed_tables = progress.completed_tables.len(),
                last_position = ?progress.last_position.map(|p| p.to_pg_lsn()),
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
        info!(host = %self.config.source.host, "Connecting to source database...");
        self.source
            .connect()
            .await
            .context("Failed to connect to source")?;

        info!(host = %self.config.target.host, "Connecting to target database...");
        self.target
            .connect()
            .await
            .context("Failed to connect to target")?;

        Ok(())
    }

    /// Disconnect from databases.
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

    /// Run hybrid mode (snapshot + CDC).
    async fn run_hybrid(&mut self) -> Result<()> {
        // Start WAL monitor before any replication work
        self.start_wal_monitor();

        // Skip replication setup if we're resuming from streaming state
        if self.progress.state != BackfillState::Streaming {
            // Set up replication before snapshot
            info!("Setting up replication...");
            self.source
                .setup_replication()
                .await
                .context("Failed to setup replication")?;

            // Get snapshot position
            let snapshot_position = self.source.get_current_position().await?;
            info!(position = %snapshot_position.to_pg_lsn(), "Snapshot position captured");

            // Update metrics to snapshotting mode
            self.metrics.set_mode(OperationalMode::Snapshotting);
            self.progress.set_mode_detail("snapshot:starting");

            // Run snapshot phase
            self.run_snapshot_phase().await?;

            // Store position for CDC
            self.progress.last_position = Some(snapshot_position);
            self.save_progress().await?;

            info!(
                from_lsn = %snapshot_position.to_pg_lsn(),
                snapshot_tables = self.progress.completed_tables.len(),
                "Snapshot complete, transitioning to CDC streaming"
            );
        }

        // Run CDC phase
        let position = self.progress.last_position.ok_or_else(|| {
            anyhow!("No LSN position found after snapshot")
        })?;

        // Update metrics to streaming mode
        self.metrics.set_mode(OperationalMode::Streaming);
        self.progress.set_mode_detail("cdc:streaming");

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

            // Use DatabaseEvent mode when producer is enabled (needed for scry-platform)
            if self.producer.is_some() {
                self.snapshot_table_with_events(&table).await?;
            } else {
                self.snapshot_table(&table).await?;
            }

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

    /// Snapshot a single table.
    async fn snapshot_table(&mut self, table: &TableRef) -> Result<()> {
        info!(table = %table, "Starting table snapshot");

        // Get metadata from source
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

        // Ensure table exists on target
        self.target
            .ensure_table(&metadata)
            .await
            .with_context(|| format!("Failed to ensure table {} exists", table))?;

        // Start streaming rows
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
                let batch_to_write =
                    std::mem::replace(&mut batch, Vec::with_capacity(SNAPSHOT_BATCH_SIZE));
                let result = self.target.write_batch(table, batch_to_write).await?;
                total_rows += result.rows_written;
                total_bytes += result.bytes_written;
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
                // Write remaining batch before exiting
                if !batch.is_empty() {
                    let _ = self.target.write_batch(table, batch).await;
                }
                warn!(table = %table, rows = total_rows, "Shutdown during snapshot");
                return Ok(());
            }
        }

        // Write remaining rows
        if !batch.is_empty() {
            let result = self.target.write_batch(table, batch).await?;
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

    /// Snapshot a single table using the new DatabaseEvent stream.
    ///
    /// This method uses the unified DatabaseEvent format with preserved
    /// PostgreSQL binary data for zero-copy efficiency.
    #[allow(dead_code)]
    async fn snapshot_table_with_events(&mut self, table: &TableRef) -> Result<()> {
        info!(table = %table, "Starting table snapshot (DatabaseEvent mode)");

        // Get metadata from source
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

        // Ensure table exists on target
        self.target
            .ensure_table(&metadata)
            .await
            .with_context(|| format!("Failed to ensure table {} exists", table))?;

        // Start streaming DatabaseEvents
        let mut event_stream = self
            .source
            .snapshot_table_events(table)
            .await
            .with_context(|| format!("Failed to start snapshot for {}", table))?;

        // Batch events for efficient writes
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

            batch.push(event);

            if batch.len() >= SNAPSHOT_BATCH_SIZE {
                let batch_to_write =
                    std::mem::replace(&mut batch, Vec::with_capacity(SNAPSHOT_BATCH_SIZE));

                // Send to producer if configured
                self.send_events_batch(batch_to_write.clone()).await?;

                // Write to local target
                let result = self.target.write_database_events_batch(table, batch_to_write).await?;
                total_rows += result.rows_written;
                total_bytes += result.bytes_written;
                self.progress.current_table_rows = total_rows;

                // Periodic checkpoint
                if last_checkpoint.elapsed() >= checkpoint_interval {
                    debug!(
                        table = %table,
                        rows = total_rows,
                        bytes = total_bytes,
                        "Snapshot progress (DatabaseEvent mode)"
                    );
                    self.save_progress().await?;
                    last_checkpoint = Instant::now();
                }
            }

            // Check for shutdown
            if *self.shutdown_rx.borrow() {
                // Write remaining batch before exiting
                if !batch.is_empty() {
                    let _ = self.send_events_batch(batch.clone()).await;
                    let _ = self.target.write_database_events_batch(table, batch).await;
                }
                warn!(table = %table, rows = total_rows, "Shutdown during snapshot");
                return Ok(());
            }
        }

        // Write remaining events
        if !batch.is_empty() {
            // Send to producer if configured
            self.send_events_batch(batch.clone()).await?;

            let result = self.target.write_database_events_batch(table, batch).await?;
            total_rows += result.rows_written;
            total_bytes += result.bytes_written;
        }

        info!(
            table = %table,
            rows = total_rows,
            bytes = total_bytes,
            "Table snapshot completed (DatabaseEvent mode)"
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

                            // Send to producer if configured (convert to DatabaseEvent)
                            if self.producer.is_some() {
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
                            }

                            // Apply the change to local target
                            if let Err(e) = self.target.apply_change(&event).await {
                                error!(
                                    error = %e,
                                    table = %event.table,
                                    op = %event.operation,
                                    "Failed to apply change event"
                                );
                                // TODO: Send to DLQ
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

    /// Save progress to target database.
    async fn save_progress(&mut self) -> Result<()> {
        self.progress.timestamp = std::time::SystemTime::now();
        self.target.save_progress(&self.progress).await
    }
}

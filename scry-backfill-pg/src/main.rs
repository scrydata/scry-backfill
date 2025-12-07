//! scry-backfill-pg: PostgreSQL database replication tool.
//!
//! Creates and maintains a copy of production PostgreSQL databases for testing.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use scry_backfill_core::Config;
use std::path::PathBuf;
use tracing::{error, info};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

mod protocol;
mod source;
mod target;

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
        // TODO: Implement main backfill loop
        // 1. Create PostgresBackfillProtocol
        // 2. Create source connector and target writer
        // 3. Create orchestrator
        // 4. Run orchestrator with graceful shutdown

        info!("Backfill process not yet implemented");
        Ok(())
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
        info!("Checking source connection...");
        // TODO: Implement connection check
        info!(host = %config.source.host, "Source connection: not yet implemented");

        info!("Checking target connection...");
        // TODO: Implement connection check
        info!(host = %config.target.host, "Target connection: not yet implemented");

        Ok(())
    })
}

fn slot_status(config: Config) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("Failed to create Tokio runtime")?;

    runtime.block_on(async move {
        info!(
            slot = %config.source.replication_slot,
            "Checking replication slot status..."
        );
        // TODO: Implement slot status check
        info!("Slot status: not yet implemented");
        Ok(())
    })
}

fn checkpoint(config: Config) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("Failed to create Tokio runtime")?;

    runtime.block_on(async move {
        info!("Forcing checkpoint...");
        // TODO: Implement checkpoint save
        info!("Checkpoint: not yet implemented");
        Ok(())
    })
}

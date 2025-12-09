//! CLI for the scry-test-receiver HTTP server.

use clap::{Parser, Subcommand};
use scry_test_receiver::{ReceiverConfig, TestReceiverServer};
use tokio::sync::watch;
use tracing::{error, info};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

#[derive(Parser)]
#[command(name = "scry-test-receiver")]
#[command(about = "HTTP FlatBuffer receiver for testing and verification")]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Commands,

    /// Path to configuration file
    #[arg(short, long, global = true)]
    config: Option<String>,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the test receiver server
    Run,

    /// Validate the configuration
    ValidateConfig,

    /// Show current status from the metadata database
    Status {
        /// Path to metadata database
        #[arg(short, long, default_value = "./data/metadata.sqlite")]
        db: String,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,scry_test_receiver=debug"));

    tracing_subscriber::registry()
        .with(fmt::layer())
        .with(filter)
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Run => run_server(cli.config.as_deref()).await,
        Commands::ValidateConfig => validate_config(cli.config.as_deref()),
        Commands::Status { db } => show_status(&db),
    }
}

async fn run_server(config_path: Option<&str>) -> anyhow::Result<()> {
    // Load configuration
    let config = ReceiverConfig::load(config_path)?;
    config.validate()?;

    info!(
        listen = %config.listen_address,
        output = %config.output_dir,
        "Starting test receiver"
    );

    // Create server
    let server = TestReceiverServer::new(config)?;

    // Set up shutdown signal
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Handle SIGINT/SIGTERM
    let shutdown_tx_clone = shutdown_tx.clone();
    tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {
                info!("Received shutdown signal");
                let _ = shutdown_tx_clone.send(true);
            }
            Err(e) => {
                error!(error = %e, "Failed to listen for shutdown signal");
            }
        }
    });

    // Run server
    server.run(shutdown_rx).await?;

    Ok(())
}

fn validate_config(config_path: Option<&str>) -> anyhow::Result<()> {
    match ReceiverConfig::load(config_path) {
        Ok(config) => {
            match config.validate() {
                Ok(()) => {
                    println!("Configuration is valid:");
                    println!("  Listen address: {}", config.listen_address);
                    println!("  Output directory: {}", config.output_dir);
                    println!("  Metadata database: {}", config.metadata_db_path);
                    println!("  Auth enabled: {}", config.auth_token.is_some());
                    println!("  Compression: {}", config.parquet_compression);
                    println!("  Max events per file: {}", config.max_events_per_file);
                    println!("  Checksums enabled: {}", config.enable_checksums);
                    println!("  Sequence validation: {}", config.enable_sequence_validation);
                    println!("  Schema detection: {}", config.enable_schema_detection);
                    Ok(())
                }
                Err(e) => {
                    eprintln!("Configuration validation failed: {}", e);
                    std::process::exit(1);
                }
            }
        }
        Err(e) => {
            eprintln!("Failed to load configuration: {}", e);
            std::process::exit(1);
        }
    }
}

fn show_status(db_path: &str) -> anyhow::Result<()> {
    use scry_test_receiver::metadata_store::MetadataStore;

    let store = match MetadataStore::new(db_path) {
        Ok(store) => store,
        Err(e) => {
            eprintln!("Failed to open metadata database: {}", e);
            std::process::exit(1);
        }
    };

    // Get sequence states
    let states = store.get_all_sequence_states()?;

    if states.is_empty() {
        println!("No sources found in metadata database.");
        return Ok(());
    }

    println!("Sources:");
    println!("{:-<80}", "");

    for state in &states {
        println!("  Source ID: {}", state.source_id);
        println!("    Last batch seq: {}", state.last_batch_seq);
        println!("    Total events: {}", state.total_events);
        println!("    Total bytes: {} ({:.2} MB)", state.total_bytes, state.total_bytes as f64 / 1_048_576.0);
        println!("    First seen: {}", state.first_seen_at);
        println!("    Last updated: {}", state.last_updated_at);

        // Get recent warnings
        let warnings = store.get_recent_warnings(&state.source_id, 5)?;
        if !warnings.is_empty() {
            println!("    Recent warnings:");
            for warning in &warnings {
                println!("      - [{}] {} (batch {})",
                    warning.created_at,
                    warning.warning_type,
                    warning.batch_seq.map(|v| v.to_string()).unwrap_or_else(|| "N/A".to_string())
                );
            }
        }

        println!();
    }

    // Summary
    let total_events: u64 = states.iter().map(|s| s.total_events).sum();
    let total_bytes: u64 = states.iter().map(|s| s.total_bytes).sum();

    println!("{:-<80}", "");
    println!("Summary:");
    println!("  Total sources: {}", states.len());
    println!("  Total events: {}", total_events);
    println!("  Total bytes: {} ({:.2} MB)", total_bytes, total_bytes as f64 / 1_048_576.0);

    Ok(())
}

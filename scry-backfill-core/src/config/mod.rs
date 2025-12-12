//! Configuration management for scry-backfill.
//!
//! Follows 12-factor app principles:
//! - Environment variables (SCRY_BACKFILL_*) take highest precedence
//! - Config file (scry-backfill.toml) provides defaults
//! - Compiled defaults as fallback
//!
//! All secrets (passwords, tokens) should be provided via environment variables.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::time::Duration;

mod validation;

pub use validation::ValidationError;

/// Root configuration for scry-backfill.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// Backfill operation settings
    pub backfill: BackfillConfig,

    /// Source database connection
    pub source: SourceConfig,

    /// Target database connection
    pub target: TargetConfig,

    /// Rate limiting configuration
    pub rate_limiter: RateLimiterConfig,

    /// WAL retention monitoring configuration
    pub wal_monitor: WalMonitorConfig,

    /// Event receiver (HTTP server) configuration
    pub event_receiver: EventReceiverConfig,

    /// Resilience configuration (retry, circuit breaker)
    pub resilience: ResilienceConfig,

    /// Dead letter queue configuration
    pub dlq: DlqConfig,

    /// Observability configuration
    pub observability: ObservabilityConfig,

    /// Producer configuration for streaming to scry-platform
    pub producer: ProducerSettings,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            backfill: BackfillConfig::default(),
            source: SourceConfig::default(),
            target: TargetConfig::default(),
            rate_limiter: RateLimiterConfig::default(),
            wal_monitor: WalMonitorConfig::default(),
            event_receiver: EventReceiverConfig::default(),
            resilience: ResilienceConfig::default(),
            dlq: DlqConfig::default(),
            observability: ObservabilityConfig::default(),
            producer: ProducerSettings::default(),
        }
    }
}

impl Config {
    /// Load configuration from environment and optional config file.
    ///
    /// Priority (highest to lowest):
    /// 1. Environment variables (SCRY_BACKFILL_*)
    /// 2. Config file (if exists)
    /// 3. Compiled defaults
    pub fn load() -> Result<Self> {
        Self::load_from_path("scry-backfill")
    }

    /// Load configuration from a specific file path.
    pub fn load_from_path(config_name: &str) -> Result<Self> {
        let builder = config::Config::builder()
            // Start with defaults
            .set_default("backfill.mode", "hybrid")?
            .set_default("backfill.checkpoint_interval_secs", 10)?
            .set_default("source.port", 5432)?
            .set_default("source.replication_slot", "scry_backfill")?
            .set_default("source.publication_name", "scry_backfill")?
            .set_default("target.port", 5432)?
            .set_default("rate_limiter.enabled", true)?
            .set_default("rate_limiter.max_rows_per_second", 10000)?
            .set_default("rate_limiter.max_bytes_per_second", 10_485_760i64)?
            .set_default("rate_limiter.burst_multiplier", 2.0)?
            .set_default("wal_monitor.enabled", true)?
            .set_default("wal_monitor.check_interval_secs", 30)?
            .set_default("wal_monitor.disk_warning_threshold_percent", 70)?
            .set_default("wal_monitor.disk_critical_threshold_percent", 85)?
            .set_default("wal_monitor.max_wal_bytes_warning", 10_737_418_240i64)?  // 10 GB
            .set_default("wal_monitor.max_wal_bytes_critical", 53_687_091_200i64)? // 50 GB
            .set_default("event_receiver.enabled", true)?
            .set_default("event_receiver.listen_address", "0.0.0.0:8080")?
            .set_default("event_receiver.http2_only", true)?
            .set_default("event_receiver.max_body_size", 10_485_760i64)?
            .set_default("producer.endpoint", "http://localhost:8080/events/cdc/binary")?
            .set_default("producer.connect_timeout_secs", 10)?
            .set_default("producer.request_timeout_secs", 30)?
            .set_default("producer.max_retries", 3)?
            .set_default("resilience.retry_enabled", true)?
            .set_default("resilience.retry_max_attempts", 3)?
            .set_default("resilience.retry_initial_backoff_ms", 50)?
            .set_default("resilience.retry_max_backoff_ms", 5000)?
            .set_default("resilience.retry_backoff_multiplier", 2.0)?
            .set_default("resilience.retry_jitter_factor", 0.1)?
            .set_default("resilience.circuit_breaker_enabled", true)?
            .set_default("resilience.circuit_breaker_failure_threshold", 5)?
            .set_default("resilience.circuit_breaker_success_threshold", 2)?
            .set_default("resilience.circuit_breaker_open_timeout_secs", 30)?
            .set_default("resilience.circuit_breaker_window_secs", 60)?
            .set_default("dlq.enabled", true)?
            .set_default("dlq.max_retries", 3)?
            .set_default("dlq.storage", "file")?
            .set_default("dlq.file_path", "/var/lib/scry-backfill/dlq")?
            .set_default("dlq.max_size_bytes", 104_857_600i64)?
            .set_default("dlq.max_entries", 100_000i64)?
            .set_default("dlq.retention_hours", 168)?
            .set_default("dlq.overflow_policy", "drop_oldest")?
            .set_default("observability.enable_metrics_server", true)?
            .set_default("observability.metrics_server_address", "0.0.0.0:9090")?
            // Add config file (optional)
            .add_source(config::File::with_name(config_name).required(false))
            // Add environment variables with SCRY_BACKFILL_ prefix
            // Use __ for nested keys: SCRY_BACKFILL_SOURCE__HOST
            // prefix_separator("_") ensures the single underscore after SCRY_BACKFILL is recognized
            .add_source(
                config::Environment::with_prefix("SCRY_BACKFILL")
                    .prefix_separator("_")
                    .separator("__")
                    .try_parsing(true),
            )
            .build()
            .context("Failed to build configuration")?;

        let config: Config = builder
            .try_deserialize()
            .context("Failed to deserialize configuration")?;

        config.validate()?;

        Ok(config)
    }

    /// Validate the configuration.
    pub fn validate(&self) -> Result<(), ValidationError> {
        validation::validate(self)
    }
}

/// Backfill operation mode and settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BackfillConfig {
    /// Backfill mode: snapshot, cdc, or hybrid
    pub mode: BackfillMode,

    /// Tables to include (empty = all tables)
    pub include_tables: Vec<String>,

    /// Tables to exclude
    pub exclude_tables: Vec<String>,

    /// Checkpoint save interval in seconds
    pub checkpoint_interval_secs: u64,
}

impl Default for BackfillConfig {
    fn default() -> Self {
        Self {
            mode: BackfillMode::Hybrid,
            include_tables: Vec::new(),
            exclude_tables: Vec::new(),
            checkpoint_interval_secs: 10,
        }
    }
}

/// Backfill operation mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BackfillMode {
    /// One-time snapshot only
    Snapshot,
    /// CDC streaming only (requires existing snapshot)
    Cdc,
    /// Snapshot followed by CDC streaming
    Hybrid,
}

impl Default for BackfillMode {
    fn default() -> Self {
        Self::Hybrid
    }
}

/// Source database connection configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SourceConfig {
    /// Database host
    pub host: String,

    /// Database port
    pub port: u16,

    /// Database name
    pub database: String,

    /// Database user
    pub user: String,

    /// Database password (use SCRY_BACKFILL_SOURCE__PASSWORD env var)
    #[serde(skip_serializing)]
    pub password: Option<String>,

    /// Replication slot name
    pub replication_slot: String,

    /// Publication name for logical replication
    pub publication_name: String,

    /// Connection timeout
    pub connect_timeout_secs: u64,

    /// SSL mode
    pub ssl_mode: SslMode,
}

impl Default for SourceConfig {
    fn default() -> Self {
        Self {
            host: "localhost".to_string(),
            port: 5432,
            database: "postgres".to_string(),
            user: "postgres".to_string(),
            password: None,
            replication_slot: "scry_backfill".to_string(),
            publication_name: "scry_backfill".to_string(),
            connect_timeout_secs: 30,
            ssl_mode: SslMode::Prefer,
        }
    }
}

impl SourceConfig {
    /// Build a connection string from this config.
    pub fn connection_string(&self) -> String {
        let mut parts = vec![
            format!("host={}", self.host),
            format!("port={}", self.port),
            format!("dbname={}", self.database),
            format!("user={}", self.user),
            format!("connect_timeout={}", self.connect_timeout_secs),
            format!("sslmode={}", self.ssl_mode.as_str()),
        ];

        if let Some(ref password) = self.password {
            parts.push(format!("password={}", password));
        }

        parts.join(" ")
    }
}

/// Target database connection configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TargetConfig {
    /// Database host
    pub host: String,

    /// Database port
    pub port: u16,

    /// Database name
    pub database: String,

    /// Database user
    pub user: String,

    /// Database password (use SCRY_BACKFILL_TARGET__PASSWORD env var)
    #[serde(skip_serializing)]
    pub password: Option<String>,

    /// Connection timeout
    pub connect_timeout_secs: u64,

    /// SSL mode
    pub ssl_mode: SslMode,

    /// Number of connections in the pool
    pub pool_size: u32,
}

impl Default for TargetConfig {
    fn default() -> Self {
        Self {
            host: "localhost".to_string(),
            port: 5432,
            database: "postgres".to_string(),
            user: "postgres".to_string(),
            password: None,
            connect_timeout_secs: 30,
            ssl_mode: SslMode::Prefer,
            pool_size: 4,
        }
    }
}

impl TargetConfig {
    /// Build a connection string from this config.
    pub fn connection_string(&self) -> String {
        let mut parts = vec![
            format!("host={}", self.host),
            format!("port={}", self.port),
            format!("dbname={}", self.database),
            format!("user={}", self.user),
            format!("connect_timeout={}", self.connect_timeout_secs),
            format!("sslmode={}", self.ssl_mode.as_str()),
        ];

        if let Some(ref password) = self.password {
            parts.push(format!("password={}", password));
        }

        parts.join(" ")
    }
}

/// SSL connection mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SslMode {
    Disable,
    Allow,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl Default for SslMode {
    fn default() -> Self {
        Self::Prefer
    }
}

impl SslMode {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Allow => "allow",
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::VerifyCa => "verify-ca",
            Self::VerifyFull => "verify-full",
        }
    }
}

/// Rate limiter configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RateLimiterConfig {
    /// Enable rate limiting
    pub enabled: bool,

    /// Maximum rows per second
    pub max_rows_per_second: u64,

    /// Maximum bytes per second
    pub max_bytes_per_second: u64,

    /// Burst multiplier (allows temporary bursts above the limit)
    pub burst_multiplier: f64,
}

impl Default for RateLimiterConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_rows_per_second: 10_000,
            max_bytes_per_second: 10_485_760, // 10 MB/s
            burst_multiplier: 2.0,
        }
    }
}

/// WAL retention monitoring configuration.
///
/// Monitors PostgreSQL WAL accumulation during CDC streaming.
/// When replication slots hold WAL, disk usage can grow unbounded.
/// This configuration allows automatic cleanup when thresholds are exceeded.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WalMonitorConfig {
    /// Enable WAL retention monitoring
    pub enabled: bool,

    /// Check interval in seconds
    pub check_interval_secs: u64,

    /// Warning threshold for disk usage percent.
    /// Logs a warning when disk usage exceeds this threshold.
    pub disk_warning_threshold_percent: u8,

    /// Critical threshold for disk usage percent.
    /// Drops replication slots and exits when exceeded.
    pub disk_critical_threshold_percent: u8,

    /// Maximum WAL retention in bytes before warning.
    /// Based on pg_wal_lsn_diff() between current LSN and slot's restart_lsn.
    pub max_wal_bytes_warning: u64,

    /// Maximum WAL retention in bytes before dropping slots (critical).
    /// Triggers emergency cleanup and graceful shutdown.
    pub max_wal_bytes_critical: u64,

    /// Path to the PostgreSQL data directory (for pg_wal size monitoring).
    /// If not set, uses disk usage of the root filesystem.
    pub pg_data_path: Option<String>,
}

impl Default for WalMonitorConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            check_interval_secs: 30,
            disk_warning_threshold_percent: 70,
            disk_critical_threshold_percent: 85,
            max_wal_bytes_warning: 10 * 1024 * 1024 * 1024,     // 10 GB
            max_wal_bytes_critical: 50 * 1024 * 1024 * 1024,    // 50 GB
            pg_data_path: None,
        }
    }
}

impl WalMonitorConfig {
    /// Get check interval as Duration.
    pub fn check_interval(&self) -> Duration {
        Duration::from_secs(self.check_interval_secs)
    }
}

/// Event receiver (HTTP server) configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct EventReceiverConfig {
    /// Enable event receiver
    pub enabled: bool,

    /// Listen address (host:port)
    pub listen_address: String,

    /// Force HTTP/2 only
    pub http2_only: bool,

    /// Auth token (use SCRY_BACKFILL_AUTH_TOKEN env var)
    #[serde(skip_serializing)]
    pub auth_token: Option<String>,

    /// Maximum request body size in bytes
    pub max_body_size: u64,

    /// Request timeout in seconds
    pub request_timeout_secs: u64,
}

impl Default for EventReceiverConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            listen_address: "0.0.0.0:8080".to_string(),
            http2_only: true,
            auth_token: None,
            max_body_size: 10_485_760, // 10 MB
            request_timeout_secs: 30,
        }
    }
}

  /// Producer configuration for streaming events to scry-platform.
  ///
  /// When `shadow_id` is set, the producer is activated and streams
  /// database events to the configured endpoint.
  #[derive(Debug, Clone, Serialize, Deserialize)]
  #[serde(default)]
  pub struct ProducerSettings {
      /// Shadow instance ID. Setting this activates the producer.
      pub shadow_id: Option<String>,

      /// Endpoint URL for the receiver (e.g., "http://scry-platform:8080/events/cdc/binary")
      pub endpoint: String,

      /// Auth token for receiver authentication
      #[serde(skip_serializing)]
      pub auth_token: Option<String>,

      /// Connection timeout in seconds
      pub connect_timeout_secs: u64,

      /// Request timeout in seconds
      pub request_timeout_secs: u64,

      /// Maximum retry attempts for failed requests
      pub max_retries: u32,
  }

  impl Default for ProducerSettings {
      fn default() -> Self {
          Self {
              shadow_id: None,
              endpoint: "http://localhost:8080/events/cdc/binary".to_string(),
              auth_token: None,
              connect_timeout_secs: 10,
              request_timeout_secs: 30,
              max_retries: 3,
          }
      }
  }

/// Resilience configuration (retry and circuit breaker).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ResilienceConfig {
    // Retry settings
    /// Enable retry
    pub retry_enabled: bool,

    /// Maximum retry attempts
    pub retry_max_attempts: u32,

    /// Initial backoff in milliseconds
    pub retry_initial_backoff_ms: u64,

    /// Maximum backoff in milliseconds
    pub retry_max_backoff_ms: u64,

    /// Backoff multiplier (exponential)
    pub retry_backoff_multiplier: f64,

    /// Jitter factor (0.0 - 1.0)
    pub retry_jitter_factor: f64,

    // Circuit breaker settings
    /// Enable circuit breaker
    pub circuit_breaker_enabled: bool,

    /// Failures before opening circuit
    pub circuit_breaker_failure_threshold: u32,

    /// Successes before closing circuit
    pub circuit_breaker_success_threshold: u32,

    /// Timeout before trying half-open (seconds)
    pub circuit_breaker_open_timeout_secs: u64,

    /// Sliding window for failure count (seconds)
    pub circuit_breaker_window_secs: u64,
}

impl Default for ResilienceConfig {
    fn default() -> Self {
        Self {
            retry_enabled: true,
            retry_max_attempts: 3,
            retry_initial_backoff_ms: 50,
            retry_max_backoff_ms: 5000,
            retry_backoff_multiplier: 2.0,
            retry_jitter_factor: 0.1,
            circuit_breaker_enabled: true,
            circuit_breaker_failure_threshold: 5,
            circuit_breaker_success_threshold: 2,
            circuit_breaker_open_timeout_secs: 30,
            circuit_breaker_window_secs: 60,
        }
    }
}

impl ResilienceConfig {
    /// Get initial backoff as Duration.
    pub fn initial_backoff(&self) -> Duration {
        Duration::from_millis(self.retry_initial_backoff_ms)
    }

    /// Get max backoff as Duration.
    pub fn max_backoff(&self) -> Duration {
        Duration::from_millis(self.retry_max_backoff_ms)
    }

    /// Get circuit breaker open timeout as Duration.
    pub fn circuit_breaker_open_timeout(&self) -> Duration {
        Duration::from_secs(self.circuit_breaker_open_timeout_secs)
    }

    /// Get circuit breaker window as Duration.
    pub fn circuit_breaker_window(&self) -> Duration {
        Duration::from_secs(self.circuit_breaker_window_secs)
    }
}

/// Dead letter queue configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DlqConfig {
    /// Enable DLQ
    pub enabled: bool,

    /// Max retries before sending to DLQ
    pub max_retries: u32,

    /// Storage type: "file" or "database"
    pub storage: String,

    /// File path for file-based DLQ
    pub file_path: String,

    /// Maximum DLQ size in bytes
    pub max_size_bytes: u64,

    /// Maximum number of entries
    pub max_entries: u64,

    /// Retention period in hours
    pub retention_hours: u64,

    /// Overflow policy: "drop_oldest", "drop_newest", or "pause_ingestion"
    pub overflow_policy: DlqOverflowPolicy,
}

impl Default for DlqConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_retries: 3,
            storage: "file".to_string(),
            file_path: "/var/lib/scry-backfill/dlq".to_string(),
            max_size_bytes: 104_857_600, // 100 MB
            max_entries: 100_000,
            retention_hours: 168, // 7 days
            overflow_policy: DlqOverflowPolicy::DropOldest,
        }
    }
}

/// DLQ overflow policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DlqOverflowPolicy {
    /// Remove oldest entries when full
    DropOldest,
    /// Reject new entries when full
    DropNewest,
    /// Stop accepting events when full
    PauseIngestion,
}

impl Default for DlqOverflowPolicy {
    fn default() -> Self {
        Self::DropOldest
    }
}

/// Observability configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservabilityConfig {
    /// Enable metrics HTTP server
    pub enable_metrics_server: bool,

    /// Metrics server listen address
    pub metrics_server_address: String,

    /// Log level filter (e.g., "info,scry_backfill=debug")
    pub log_filter: String,

    /// Enable JSON log format
    pub json_logs: bool,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            enable_metrics_server: true,
            metrics_server_address: "0.0.0.0:9090".to_string(),
            log_filter: "info".to_string(),
            json_logs: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_defaults() {
        let config = Config::default();
        assert_eq!(config.rate_limiter.max_rows_per_second, 10_000);
        assert!(config.resilience.retry_enabled);
        assert_eq!(config.backfill.mode, BackfillMode::Hybrid);
    }

    #[test]
    fn test_backfill_mode_serialization() {
        assert_eq!(
            serde_json::to_string(&BackfillMode::Hybrid).ok(),
            Some("\"hybrid\"".to_string())
        );
        assert_eq!(
            serde_json::to_string(&BackfillMode::Snapshot).ok(),
            Some("\"snapshot\"".to_string())
        );
        assert_eq!(
            serde_json::to_string(&BackfillMode::Cdc).ok(),
            Some("\"cdc\"".to_string())
        );
    }

    #[test]
    fn test_source_connection_string() {
        let source = SourceConfig {
            host: "db.example.com".to_string(),
            port: 5433,
            database: "mydb".to_string(),
            user: "admin".to_string(),
            password: Some("secret".to_string()),
            ..Default::default()
        };

        let conn_str = source.connection_string();
        assert!(conn_str.contains("host=db.example.com"));
        assert!(conn_str.contains("port=5433"));
        assert!(conn_str.contains("dbname=mydb"));
        assert!(conn_str.contains("user=admin"));
        assert!(conn_str.contains("password=secret"));
    }

    #[test]
    fn test_ssl_mode_as_str() {
        assert_eq!(SslMode::Disable.as_str(), "disable");
        assert_eq!(SslMode::Prefer.as_str(), "prefer");
        assert_eq!(SslMode::VerifyFull.as_str(), "verify-full");
    }

    #[test]
    fn test_resilience_duration_helpers() {
        let config = ResilienceConfig {
            retry_initial_backoff_ms: 100,
            retry_max_backoff_ms: 5000,
            circuit_breaker_open_timeout_secs: 60,
            ..Default::default()
        };

        assert_eq!(config.initial_backoff(), Duration::from_millis(100));
        assert_eq!(config.max_backoff(), Duration::from_millis(5000));
        assert_eq!(
            config.circuit_breaker_open_timeout(),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn test_env_var_parsing() {
        // This test verifies that environment variables override defaults
        std::env::set_var("SCRY_BACKFILL_SOURCE__HOST", "env-host.example.com");
        std::env::set_var("SCRY_BACKFILL_SOURCE__PORT", "5433");
        std::env::set_var("SCRY_BACKFILL_TARGET__HOST", "target-host.example.com");

        // Use a unique config name to avoid file interference
        // NOTE: prefix_separator("_") is critical - it tells the config crate that
        // a single underscore separates the prefix from the key, while "__" separates
        // nested key segments. Without this, SCRY_BACKFILL_SOURCE__HOST would not be parsed.
        let builder = config::Config::builder()
            .set_default("source.host", "localhost").unwrap()
            .set_default("source.port", 5432).unwrap()
            .set_default("target.host", "localhost").unwrap()
            .set_default("target.port", 5432).unwrap()
            .add_source(config::File::with_name("nonexistent-test-config").required(false))
            .add_source(
                config::Environment::with_prefix("SCRY_BACKFILL")
                    .prefix_separator("_")
                    .separator("__")
                    .try_parsing(true),
            )
            .build()
            .unwrap();

        let source_host: String = builder.get("source.host").unwrap();
        let source_port: u16 = builder.get("source.port").unwrap();
        let target_host: String = builder.get("target.host").unwrap();

        // Clean up env vars
        std::env::remove_var("SCRY_BACKFILL_SOURCE__HOST");
        std::env::remove_var("SCRY_BACKFILL_SOURCE__PORT");
        std::env::remove_var("SCRY_BACKFILL_TARGET__HOST");

        assert_eq!(source_host, "env-host.example.com", "SOURCE__HOST env var not applied");
        assert_eq!(source_port, 5433, "SOURCE__PORT env var not applied");
        assert_eq!(target_host, "target-host.example.com", "TARGET__HOST env var not applied");
    }
}

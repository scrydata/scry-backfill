//! Configuration for the test receiver.

use serde::{Deserialize, Serialize};

/// Configuration for the test receiver server.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ReceiverConfig {
    /// Listen address for the HTTP server.
    pub listen_address: String,

    /// Bearer token for authentication.
    /// If None, authentication is disabled.
    #[serde(skip_serializing)]
    pub auth_token: Option<String>,

    /// Directory for Parquet output files.
    pub output_dir: String,

    /// Path to SQLite metadata database.
    pub metadata_db_path: String,

    /// Maximum events per Parquet file before rotation.
    pub max_events_per_file: u64,

    /// Maximum file age in seconds before rotation.
    pub max_file_age_secs: u64,

    /// Number of events to buffer before flushing to Parquet.
    pub flush_batch_size: u64,

    /// Parquet compression codec: "snappy", "gzip", "lz4", "zstd", "none".
    pub parquet_compression: String,

    /// Enable row checksum computation and storage.
    pub enable_checksums: bool,

    /// Enable sequence validation (gap/duplicate detection).
    pub enable_sequence_validation: bool,

    /// Enable schema drift detection.
    pub enable_schema_detection: bool,

    /// Maximum request body size in bytes (for single-batch endpoint).
    pub max_body_size: u64,

    /// Request timeout in seconds.
    pub request_timeout_secs: u64,
}

impl Default for ReceiverConfig {
    fn default() -> Self {
        Self {
            listen_address: "0.0.0.0:8080".to_string(),
            auth_token: None,
            output_dir: "./data/parquet".to_string(),
            metadata_db_path: "./data/metadata.sqlite".to_string(),
            max_events_per_file: 100_000,
            max_file_age_secs: 300,
            flush_batch_size: 1000,
            parquet_compression: "snappy".to_string(),
            enable_checksums: true,
            enable_sequence_validation: true,
            enable_schema_detection: true,
            max_body_size: 10_485_760, // 10 MB
            request_timeout_secs: 30,
        }
    }
}

impl ReceiverConfig {
    /// Load configuration from file and environment variables.
    ///
    /// Environment variables use the prefix `SCRY_TEST_RECEIVER__` with `__` for nesting.
    pub fn load(config_path: Option<&str>) -> anyhow::Result<Self> {
        let mut builder = config::Config::builder();

        // Add config file if provided
        if let Some(path) = config_path {
            builder = builder.add_source(config::File::with_name(path).required(false));
        }

        // Add environment variables with prefix
        // prefix_separator("_") ensures SCRY_TEST_RECEIVER_LISTEN_ADDRESS works
        // separator("__") allows nested keys if the config ever expands
        builder = builder.add_source(
            config::Environment::with_prefix("SCRY_TEST_RECEIVER")
                .prefix_separator("_")
                .separator("__")
                .try_parsing(true),
        );

        let config = builder.build()?;
        let receiver_config: ReceiverConfig = config.try_deserialize()?;

        Ok(receiver_config)
    }

    /// Validate the configuration.
    pub fn validate(&self) -> anyhow::Result<()> {
        // Validate listen address
        self.listen_address
            .parse::<std::net::SocketAddr>()
            .map_err(|e| anyhow::anyhow!("Invalid listen_address '{}': {}", self.listen_address, e))?;

        // Validate compression codec
        match self.parquet_compression.as_str() {
            "snappy" | "gzip" | "lz4" | "zstd" | "none" => {}
            other => {
                return Err(anyhow::anyhow!(
                    "Invalid parquet_compression '{}'. Must be one of: snappy, gzip, lz4, zstd, none",
                    other
                ));
            }
        }

        // Validate numeric limits
        if self.max_events_per_file == 0 {
            return Err(anyhow::anyhow!("max_events_per_file must be greater than 0"));
        }

        if self.flush_batch_size == 0 {
            return Err(anyhow::anyhow!("flush_batch_size must be greater than 0"));
        }

        if self.max_body_size == 0 {
            return Err(anyhow::anyhow!("max_body_size must be greater than 0"));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = ReceiverConfig::default();
        assert_eq!(config.listen_address, "0.0.0.0:8080");
        assert!(config.auth_token.is_none());
        assert!(config.enable_checksums);
    }

    #[test]
    fn test_validate_valid_config() {
        let config = ReceiverConfig::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_invalid_address() {
        let mut config = ReceiverConfig::default();
        config.listen_address = "invalid".to_string();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_invalid_compression() {
        let mut config = ReceiverConfig::default();
        config.parquet_compression = "invalid".to_string();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_zero_events_per_file() {
        let mut config = ReceiverConfig::default();
        config.max_events_per_file = 0;
        assert!(config.validate().is_err());
    }
}

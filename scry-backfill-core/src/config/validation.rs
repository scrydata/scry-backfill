//! Configuration validation.

use super::Config;
use thiserror::Error;

/// Configuration validation error.
#[derive(Debug, Error)]
pub enum ValidationError {
    #[error("Rate limiter: max_rows_per_second must be greater than 0")]
    ZeroRowRate,

    #[error("Rate limiter: max_bytes_per_second must be greater than 0")]
    ZeroByteRate,

    #[error("Rate limiter: burst_multiplier must be >= 1.0")]
    InvalidBurstMultiplier,

    #[error("Resilience: retry_max_attempts must be greater than 0")]
    ZeroRetryAttempts,

    #[error("Resilience: retry_jitter_factor must be between 0.0 and 1.0")]
    InvalidJitterFactor,

    #[error("Resilience: retry_backoff_multiplier must be >= 1.0")]
    InvalidBackoffMultiplier,

    #[error("Resilience: retry_initial_backoff_ms must be <= retry_max_backoff_ms")]
    BackoffRangeInvalid,

    #[error("Circuit breaker: failure_threshold must be greater than 0")]
    ZeroFailureThreshold,

    #[error("Circuit breaker: success_threshold must be greater than 0")]
    ZeroSuccessThreshold,

    #[error("DLQ: max_entries must be greater than 0")]
    ZeroDlqEntries,

    #[error("DLQ: max_size_bytes must be greater than 0")]
    ZeroDlqSize,

    #[error("Source: host cannot be empty")]
    EmptySourceHost,

    #[error("Producer: shadow_id is required")]
    EmptyShadowId,

    #[error("Producer: endpoint cannot be empty")]
    EmptyProducerEndpoint,

    #[error("Event receiver: listen_address cannot be empty when enabled")]
    EmptyListenAddress,

    #[error("Observability: metrics_server_address cannot be empty when metrics enabled")]
    EmptyMetricsAddress,

    #[error("Backfill: checkpoint_interval_secs must be greater than 0")]
    ZeroCheckpointInterval,
}

/// Validate configuration.
pub fn validate(config: &Config) -> Result<(), ValidationError> {
    // Rate limiter validation
    if config.rate_limiter.enabled {
        if config.rate_limiter.max_rows_per_second == 0 {
            return Err(ValidationError::ZeroRowRate);
        }
        if config.rate_limiter.max_bytes_per_second == 0 {
            return Err(ValidationError::ZeroByteRate);
        }
        if config.rate_limiter.burst_multiplier < 1.0 {
            return Err(ValidationError::InvalidBurstMultiplier);
        }
    }

    // Resilience validation
    if config.resilience.retry_enabled {
        if config.resilience.retry_max_attempts == 0 {
            return Err(ValidationError::ZeroRetryAttempts);
        }
        if !(0.0..=1.0).contains(&config.resilience.retry_jitter_factor) {
            return Err(ValidationError::InvalidJitterFactor);
        }
        if config.resilience.retry_backoff_multiplier < 1.0 {
            return Err(ValidationError::InvalidBackoffMultiplier);
        }
        if config.resilience.retry_initial_backoff_ms > config.resilience.retry_max_backoff_ms {
            return Err(ValidationError::BackoffRangeInvalid);
        }
    }

    // Circuit breaker validation
    if config.resilience.circuit_breaker_enabled {
        if config.resilience.circuit_breaker_failure_threshold == 0 {
            return Err(ValidationError::ZeroFailureThreshold);
        }
        if config.resilience.circuit_breaker_success_threshold == 0 {
            return Err(ValidationError::ZeroSuccessThreshold);
        }
    }

    // DLQ validation
    if config.dlq.enabled {
        if config.dlq.max_entries == 0 {
            return Err(ValidationError::ZeroDlqEntries);
        }
        if config.dlq.max_size_bytes == 0 {
            return Err(ValidationError::ZeroDlqSize);
        }
    }

    // Source validation
    if config.source.host.is_empty() {
        return Err(ValidationError::EmptySourceHost);
    }

    // Producer validation (required for streaming to scry-platform)
    match &config.producer.shadow_id {
        Some(id) if id.is_empty() => return Err(ValidationError::EmptyShadowId),
        None => return Err(ValidationError::EmptyShadowId),
        _ => {}
    }
    if config.producer.endpoint.is_empty() {
        return Err(ValidationError::EmptyProducerEndpoint);
    }

    // Event receiver validation
    if config.event_receiver.enabled && config.event_receiver.listen_address.is_empty() {
        return Err(ValidationError::EmptyListenAddress);
    }

    // Observability validation
    if config.observability.enable_metrics_server
        && config.observability.metrics_server_address.is_empty()
    {
        return Err(ValidationError::EmptyMetricsAddress);
    }

    // Backfill validation
    if config.backfill.checkpoint_interval_secs == 0 {
        return Err(ValidationError::ZeroCheckpointInterval);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Create a valid config for testing (with required shadow_id set)
    fn valid_test_config() -> Config {
        let mut config = Config::default();
        config.producer.shadow_id = Some("test-shadow".to_string());
        config
    }

    #[test]
    fn test_valid_config() {
        let config = valid_test_config();
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_zero_row_rate() {
        let mut config = valid_test_config();
        config.rate_limiter.max_rows_per_second = 0;
        assert!(matches!(validate(&config), Err(ValidationError::ZeroRowRate)));
    }

    #[test]
    fn test_zero_byte_rate() {
        let mut config = valid_test_config();
        config.rate_limiter.max_bytes_per_second = 0;
        assert!(matches!(
            validate(&config),
            Err(ValidationError::ZeroByteRate)
        ));
    }

    #[test]
    fn test_invalid_burst_multiplier() {
        let mut config = valid_test_config();
        config.rate_limiter.burst_multiplier = 0.5;
        assert!(matches!(
            validate(&config),
            Err(ValidationError::InvalidBurstMultiplier)
        ));
    }

    #[test]
    fn test_zero_retry_attempts() {
        let mut config = valid_test_config();
        config.resilience.retry_max_attempts = 0;
        assert!(matches!(
            validate(&config),
            Err(ValidationError::ZeroRetryAttempts)
        ));
    }

    #[test]
    fn test_invalid_jitter_factor() {
        let mut config = valid_test_config();
        config.resilience.retry_jitter_factor = 1.5;
        assert!(matches!(
            validate(&config),
            Err(ValidationError::InvalidJitterFactor)
        ));
    }

    #[test]
    fn test_backoff_range_invalid() {
        let mut config = valid_test_config();
        config.resilience.retry_initial_backoff_ms = 10000;
        config.resilience.retry_max_backoff_ms = 100;
        assert!(matches!(
            validate(&config),
            Err(ValidationError::BackoffRangeInvalid)
        ));
    }

    #[test]
    fn test_disabled_rate_limiter_skips_validation() {
        let mut config = valid_test_config();
        config.rate_limiter.enabled = false;
        config.rate_limiter.max_rows_per_second = 0; // Would fail if enabled
        assert!(validate(&config).is_ok());
    }

    #[test]
    fn test_empty_source_host() {
        let mut config = valid_test_config();
        config.source.host = String::new();
        assert!(matches!(
            validate(&config),
            Err(ValidationError::EmptySourceHost)
        ));
    }

    #[test]
    fn test_empty_shadow_id() {
        let mut config = valid_test_config();
        config.producer.shadow_id = None;
        assert!(matches!(
            validate(&config),
            Err(ValidationError::EmptyShadowId)
        ));

        // Also test empty string
        config.producer.shadow_id = Some(String::new());
        assert!(matches!(
            validate(&config),
            Err(ValidationError::EmptyShadowId)
        ));
    }

    #[test]
    fn test_empty_producer_endpoint() {
        let mut config = valid_test_config();
        config.producer.endpoint = String::new();
        assert!(matches!(
            validate(&config),
            Err(ValidationError::EmptyProducerEndpoint)
        ));
    }

    #[test]
    fn test_zero_checkpoint_interval() {
        let mut config = valid_test_config();
        config.backfill.checkpoint_interval_secs = 0;
        assert!(matches!(
            validate(&config),
            Err(ValidationError::ZeroCheckpointInterval)
        ));
    }
}
